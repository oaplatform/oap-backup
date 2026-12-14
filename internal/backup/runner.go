// Package backup runs one backup of an annotated pod: the backup command and
// the upload of its output, in a pod of their own, and then retention pruning.
package backup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"oap-backup/internal/annotations"
	"oap-backup/internal/humanize"
	"oap-backup/internal/metrics"
	"oap-backup/internal/progress"
	"oap-backup/internal/sidecar"
	"oap-backup/internal/storage"
)

// SidecarRunner makes backups, each in a pod that runs the commands and
// uploads their output (implemented by kube.Sidecars).
type SidecarRunner interface {
	// Run stores the output of t's backup command as file name in t's
	// folder. uploaded is called with the number of bytes sent so far.
	Run(ctx context.Context, t annotations.Target, name string, log *slog.Logger, uploaded func(total int64)) (sidecar.Result, error)
	// RunParts makes a partitioned backup of t. stored are the parts on the
	// storage, handle is called for every event. The result is also valid
	// with an error.
	RunParts(ctx context.Context, t annotations.Target, stored []sidecar.StoredPart, log *slog.Logger, handle func(sidecar.Event)) (sidecar.PartsResult, error)
}

// Runner executes backups. All fields except Metrics and Now are required.
type Runner struct {
	Sidecars SidecarRunner
	// Storage is what the pods upload to; here it is read and pruned.
	Storage storage.Storage
	Metrics *metrics.Metrics
	Logger  *slog.Logger

	Retries       int
	RetryDelay    time.Duration
	BackupTimeout time.Duration
	// StaleUploadAge is how old an unfinished upload must be for pruning to
	// delete it. Younger ones may belong to a backup that is still running,
	// e.g. of another target with the same folder.
	StaleUploadAge time.Duration

	// Now returns the current time; defaults to time.Now.
	Now func() time.Time
}

// Result describes what one backup run uploaded: a single file, or for a
// partitioned target the files of all changed parts (FileName and Location
// are then empty and SizeBytes is their total size).
type Result struct {
	FileName  string
	SizeBytes int64
	Location  string
	// Files is the number of uploaded files.
	Files int
}

func (r *Runner) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// Run performs the full pipeline for t: backup (with retries, each attempt
// in a new pod), then prune. As in the
// original DAG, pruning runs even when the backup failed; it only ever keeps
// the newest RetentionKeepLast files, so older good backups are not lost.
//
// A partitioned target (t.Parts) backs up every changed part into its own
// folder and prunes each part folder; see partsAttempt.
//
// The Result describes what the backup uploaded, also when pruning failed.
//
// tracker, which may be nil, follows how much the run has sent to the
// storage. It starts again with every attempt, since a retry uploads again.
func (r *Runner) Run(ctx context.Context, t annotations.Target, tracker *progress.Tracker) (Result, error) {
	log := r.Logger.With("target", t.Key(), "folder", t.FileFolder)
	start := r.now()
	ctx = progress.NewContext(ctx, tracker)

	attempt := r.attempt
	if t.Parts {
		attempt = r.partsAttempt
	}
	res, backupErr := r.withRetries(ctx, log, func() (Result, error) {
		tracker.Reset()
		return attempt(ctx, t, log)
	})

	duration := r.now().Sub(start)
	if r.Metrics != nil {
		r.Metrics.LastDuration.WithLabelValues(t.Namespace, t.FileFolder).Set(duration.Seconds())
	}
	if backupErr != nil {
		log.Error("backup failed", "duration", duration.Round(time.Millisecond), "error", backupErr)
		if r.Metrics != nil {
			r.Metrics.Runs.WithLabelValues(t.Namespace, t.FileFolder, metrics.ResultFailure).Inc()
		}
	} else {
		if t.Parts {
			log.Info("backup complete", "files", res.Files, "size", humanize.Bytes(res.SizeBytes),
				"duration", duration.Round(time.Millisecond))
		} else {
			log.Info("backup complete", "file", res.FileName, "size", humanize.Bytes(res.SizeBytes),
				"location", res.Location, "duration", duration.Round(time.Millisecond))
		}
		if r.Metrics != nil {
			r.Metrics.Runs.WithLabelValues(t.Namespace, t.FileFolder, metrics.ResultSuccess).Inc()
			r.Metrics.LastSuccess.WithLabelValues(t.Namespace, t.FileFolder).Set(float64(r.now().Unix()))
			r.Metrics.LastSize.WithLabelValues(t.Namespace, t.FileFolder).Set(float64(res.SizeBytes))
		}
	}

	if ctx.Err() != nil {
		return res, errors.Join(backupErr, ctx.Err())
	}
	pruneCtx, cancel := context.WithTimeout(ctx, r.BackupTimeout)
	defer cancel()
	var pruneErr error
	if t.Parts {
		pruneErr = r.pruneParts(pruneCtx, t, log)
	} else {
		_, pruneErr = r.Prune(pruneCtx, t)
	}
	if pruneErr != nil {
		log.Error("prune failed", "error", pruneErr)
		if r.Metrics != nil {
			r.Metrics.PruneFailures.WithLabelValues(t.Namespace, t.FileFolder).Inc()
		}
		return res, errors.Join(backupErr, fmt.Errorf("prune: %w", pruneErr))
	}
	return res, backupErr
}

// withRetries runs attempt until it succeeds, at most Retries+1 times,
// RetryDelay apart. It stops early when ctx is done.
func (r *Runner) withRetries(ctx context.Context, log *slog.Logger, attempt func() (Result, error)) (Result, error) {
	var err error
	for n := 0; n <= r.Retries; n++ {
		if n > 0 {
			log.Warn("backup attempt failed, retrying", "attempt", n, "of", r.Retries+1,
				"retry_delay", r.RetryDelay, "error", err)
			select {
			case <-ctx.Done():
				return Result{}, errors.Join(err, ctx.Err())
			case <-time.After(r.RetryDelay):
			}
		}
		var res Result
		res, err = attempt()
		if err == nil {
			return res, nil
		}
		if ctx.Err() != nil {
			return Result{}, err
		}
	}
	return Result{}, err
}

// attempt runs one backup, bounded by BackupTimeout: a pod runs the backup
// command and uploads its output by itself.
func (r *Runner) attempt(ctx context.Context, t annotations.Target, log *slog.Logger) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, r.BackupTimeout)
	defer cancel()

	name := t.FileName(r.now())
	// A script is logged only by reference: it may contain secrets.
	log.Info("running backup command", "image", t.ExternalImage, "command", t.CommandDisplay(),
		"dir", t.FileFolder, "file", name)
	tracker := progress.FromContext(ctx)
	tracker.StartUpload()
	res, err := r.Sidecars.Run(ctx, t, name, log, tracker.SetUploaded)
	if err != nil {
		return Result{}, err
	}
	tracker.FileDone(res.SizeBytes)
	return Result{FileName: name, SizeBytes: res.SizeBytes, Location: res.Location, Files: 1}, nil
}
