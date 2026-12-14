package backup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"

	"oap-backup/internal/annotations"
	"oap-backup/internal/storage"
)

// PruneResult lists what Prune deleted and kept.
type PruneResult struct {
	Deleted []string
	// Kept are the backups that remain.
	Kept []string
	// Unfinished are temporary files that remain because their upload may
	// still be running.
	Unfinished []string
}

// Prune applies retention to <file-folder> (port of backup_pruner.py):
//   - deletes every file that does not end with one of the target's backup
//     suffixes (stale or foreign files). Backups made with another
//     compression codec count as backups;
//   - of the temporary files of unfinished uploads, and of S3 multipart
//     uploads, it deletes only those older than StaleUploadAge;
//   - deletes the oldest backups until at most RetentionKeepLast remain. The
//     fixed-width UTC timestamp in the file names makes lexicographic order
//     chronological.
//
// A missing folder is not an error. Deletion errors do not stop pruning of
// the remaining files; they are returned joined.
func (r *Runner) Prune(ctx context.Context, t annotations.Target) (PruneResult, error) {
	res, err := r.pruneDir(ctx, t, t.FileFolder)
	r.abortIncomplete(ctx, t, t.FileFolder, func(path string) bool {
		return !strings.Contains(path, "/") // not in a subfolder
	}, r.Logger.With("target", t.Key(), "folder", t.FileFolder))
	return res, err
}

// abortIncomplete drops the abandoned uploads below dir that are not files
// and whose path is selected by match. Failing to do so is only logged: the
// storage may not support it or not allow it, and they are no backups.
func (r *Runner) abortIncomplete(ctx context.Context, t annotations.Target, dir string, match func(path string) bool, log *slog.Logger) {
	aborted, err := r.Storage.AbortIncomplete(ctx, dir, r.now().Add(-r.StaleUploadAge), match)
	for _, path := range aborted {
		log.Warn("deleted the data of an interrupted upload", "file", path)
	}
	if err != nil {
		log.Warn("cannot clean up interrupted uploads", "error", err)
	}
	if r.Metrics != nil && len(aborted) > 0 {
		r.Metrics.PrunedFiles.WithLabelValues(t.Namespace, t.FileFolder).Add(float64(len(aborted)))
	}
}

// isTemporary reports whether name is the temporary file of an unfinished
// upload, and not a backup of t.
func isTemporary(t annotations.Target, name string) bool {
	return strings.HasSuffix(name, storage.TempSuffix) && !t.IsBackupFile(name)
}

// isStale reports whether the temporary file f is old enough to belong to an
// upload that was interrupted. A file of unknown age is not.
func (r *Runner) isStale(f storage.File) bool {
	return !f.ModTime.IsZero() && f.ModTime.Before(r.now().Add(-r.StaleUploadAge))
}

// pruneDir applies t's retention to the files of the storage folder dir:
// <file-folder> itself, or one part folder of a partitioned target.
func (r *Runner) pruneDir(ctx context.Context, t annotations.Target, dir string) (PruneResult, error) {
	log := r.Logger.With("target", t.Key(), "folder", dir)

	files, err := r.Storage.ListFiles(ctx, dir)
	if err != nil {
		return PruneResult{}, err
	}

	suffixes := strings.Join(t.Suffixes(), " or ")
	var res PruneResult
	var errs []error
	var matching []string

	del := func(name, reason string) {
		if err := r.Storage.Delete(ctx, dir, name); err != nil {
			errs = append(errs, fmt.Errorf("delete %s: %w", name, err))
			return
		}
		log.Info("pruned file", "file", name, "reason", reason)
		res.Deleted = append(res.Deleted, name)
	}

	for _, f := range files {
		switch {
		case t.IsBackupFile(f.Name):
			matching = append(matching, f.Name)
		case !isTemporary(t, f.Name):
			del(f.Name, "not a backup file (suffix "+suffixes+")")
		case r.isStale(f):
			// Left behind by an upload that did not finish (oap-backup was
			// killed, the connection broke): worth a warning, since a backup
			// did not make it to the storage.
			log.Warn("found a temporary file of an interrupted upload, deleting it", "file", f.Name, "modified", f.ModTime)
			del(f.Name, "temporary file of an interrupted upload")
		default:
			if f.ModTime.IsZero() {
				log.Warn("found a temporary file of unknown age, keeping it: the storage does not report when it was modified", "file", f.Name)
			}
			res.Unfinished = append(res.Unfinished, f.Name)
		}
	}

	sort.Strings(matching)
	for len(matching) > t.RetentionKeepLast {
		oldest := matching[0]
		matching = matching[1:]
		del(oldest, fmt.Sprintf("retention_keep_last=%d", t.RetentionKeepLast))
	}
	res.Kept = matching

	if r.Metrics != nil && len(res.Deleted) > 0 {
		r.Metrics.PrunedFiles.WithLabelValues(t.Namespace, t.FileFolder).Add(float64(len(res.Deleted)))
	}
	log.Info("prune complete", "deleted", len(res.Deleted), "kept", len(res.Kept))
	return res, errors.Join(errs...)
}
