package backup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"

	"oap-backup/internal/annotations"
	"oap-backup/internal/humanize"
	"oap-backup/internal/metrics"
	"oap-backup/internal/progress"
	"oap-backup/internal/sidecar"
)

// remoteParts reads the part folders of t from the storage, sorted by id.
// Folders whose name is not a valid part id are not parts and are ignored.
func (r *Runner) remoteParts(ctx context.Context, t annotations.Target, log *slog.Logger) ([]sidecar.StoredPart, error) {
	ids, err := r.Storage.ListDirs(ctx, t.FileFolder)
	if err != nil {
		return nil, fmt.Errorf("listing part folders: %w", err)
	}
	sort.Strings(ids)

	var parts []sidecar.StoredPart
	for _, id := range ids {
		if !annotations.ValidPartID(id) {
			log.Warn("ignoring folder that is not a valid part id", "name", id)
			continue
		}
		names, err := r.Storage.List(ctx, t.PartFolder(id))
		if err != nil {
			return nil, fmt.Errorf("listing part %s: %w", id, err)
		}
		part := sidecar.StoredPart{ID: id}
		for _, name := range names {
			if ts, ok := t.Timestamp(name); ok {
				// Fixed-width timestamps: string order is chronological.
				part.MT = max(part.MT, annotations.FormatTimestamp(ts))
			}
		}
		parts = append(parts, part)
	}
	return parts, nil
}

// partsAttempt runs one partitioned backup:
//
//  1. reads the stored parts and their newest backup timestamps;
//  2. creates a pod that gets them in PART<X>_ID / PART<X>_MT;
//  3. the pod runs the parts command, which prints "<part>=<YYYYMMDDHHMMSS>"
//     for every new or changed part and "<part>=SKIP" for every unchanged
//     one (a stored part it does not print no longer exists);
//  4. for every changed part the pod runs the backup command, with {PART_ID}
//     replaced, and uploads its output to
//     <file-folder>/<part>/backup-<that timestamp><suffix>.
//
// Step 1, listing the parts and every part backup are limited to
// BackupTimeout each. A failed part does not stop the others, but fails the
// attempt. A retry starts from step 1, so parts that were already uploaded
// are reported to the parts command with their new timestamp.
func (r *Runner) partsAttempt(ctx context.Context, t annotations.Target, log *slog.Logger) (Result, error) {
	listCtx, cancel := context.WithTimeout(ctx, r.BackupTimeout)
	defer cancel()
	stored, err := r.remoteParts(listCtx, t, log)
	if err != nil {
		return Result{}, err
	}

	// Scripts are logged only by reference: they may contain secrets.
	log.Info("running parts command", "image", t.ExternalImage, "command", t.PartsCommandDisplay(), "stored_parts", len(stored))
	tracker := progress.FromContext(ctx)
	res, err := r.Sidecars.RunParts(ctx, t, stored, log, func(e sidecar.Event) { partEvent(t, e, tracker, log) })
	if r.Metrics != nil && res.Listed {
		parts := func(state string, n int) {
			r.Metrics.Parts.WithLabelValues(t.Namespace, t.FileFolder, state).Set(float64(n))
		}
		parts(metrics.PartChanged, res.Changed)
		parts(metrics.PartUnchanged, res.Unchanged)
		parts(metrics.PartGone, res.Gone)
		r.Metrics.PartBackups.WithLabelValues(t.Namespace, t.FileFolder, metrics.ResultSuccess).Add(float64(res.Uploaded))
		r.Metrics.PartBackups.WithLabelValues(t.Namespace, t.FileFolder, metrics.ResultFailure).Add(float64(res.Failed))
	}
	return Result{SizeBytes: res.SizeBytes, Files: res.Uploaded}, err
}

// partEvent logs what the pod of a partitioned backup reports and follows
// its progress.
func partEvent(t annotations.Target, e sidecar.Event, tracker *progress.Tracker, log *slog.Logger) {
	if e.UploadedBytes != nil {
		tracker.SetUploaded(*e.UploadedBytes)
		return
	}
	switch e.Event {
	case sidecar.EventGone:
		log.Info("part no longer exists, not backed up", "part", e.Part, "last_backup", e.LastBackup)
	case sidecar.EventListed:
		log.Info("parts listed", "changed", e.Changed, "unchanged", e.Unchanged, "gone", e.Gone)
	case sidecar.EventPartStart:
		tracker.StartUpload()
		log.Info("running backup command", "part", e.Part, "command", annotations.ForPart(t.CommandDisplay(), e.Part),
			"dir", t.PartFolder(e.Part), "file", e.File)
	case sidecar.EventPartDone:
		tracker.FileDone(e.SizeBytes)
		log.Info("part backup complete", "part", e.Part, "file", e.File, "size", humanize.Bytes(e.SizeBytes), "location", e.Location)
	case sidecar.EventPartFailed:
		log.Error("part backup failed", "part", e.Part, "error", e.Error)
	}
}

// pruneParts applies t's retention to every part folder on the storage and
// removes the folders that end up empty. Folders that are not valid part ids
// and files directly in <file-folder> are left alone. An error in one part
// does not stop the others.
func (r *Runner) pruneParts(ctx context.Context, t annotations.Target, log *slog.Logger) error {
	ids, err := r.Storage.ListDirs(ctx, t.FileFolder)
	if err != nil {
		return fmt.Errorf("listing part folders: %w", err)
	}
	sort.Strings(ids)

	// Covers parts whose only content is an unfinished upload: they do not
	// show up as folders.
	r.abortIncomplete(ctx, t, t.FileFolder, func(path string) bool {
		id, name, ok := strings.Cut(path, "/")
		return ok && annotations.ValidPartID(id) && !strings.Contains(name, "/")
	}, log)

	var errs []error
	stored := 0
	for _, id := range ids {
		if !annotations.ValidPartID(id) {
			continue
		}
		stored++
		dir := t.PartFolder(id)
		res, err := r.pruneDir(ctx, t, dir)
		if err != nil {
			errs = append(errs, fmt.Errorf("part %s: %w", id, err))
			continue
		}
		if len(res.Kept) > 0 || len(res.Unfinished) > 0 {
			continue
		}
		if err := r.Storage.RemoveDir(ctx, dir); err != nil {
			errs = append(errs, fmt.Errorf("part %s: removing empty folder: %w", id, err))
			continue
		}
		stored--
		log.Info("removed empty part folder", "part", id)
		if r.Metrics != nil {
			r.Metrics.PartFoldersPruned.WithLabelValues(t.Namespace, t.FileFolder).Inc()
		}
	}
	if r.Metrics != nil {
		r.Metrics.PartsStored.WithLabelValues(t.Namespace, t.FileFolder).Set(float64(stored))
	}
	return errors.Join(errs...)
}
