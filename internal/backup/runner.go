// Package backup runs one backup of an annotated pod: optional helper pod,
// exec of the backup command, upload to storage, and retention pruning.
package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"

	"oap-backup/internal/annotations"
	"oap-backup/internal/humanize"
	"oap-backup/internal/kube"
	"oap-backup/internal/metrics"
	"oap-backup/internal/pipeline"
	"oap-backup/internal/progress"
	"oap-backup/internal/sidecar"
	"oap-backup/internal/storage"
)

// HelperManager creates and deletes helper pods (implemented by kube.Helpers).
type HelperManager interface {
	Create(ctx context.Context, namespace, pod, container, image string, env []corev1.EnvVar) (string, error)
	Delete(ctx context.Context, namespace, name string) error
}

// ScriptResolver reads a command script from a ConfigMap or Secret
// (implemented by kube.Scripts).
type ScriptResolver interface {
	Resolve(ctx context.Context, namespace string, ref annotations.Ref) (string, error)
}

// SidecarRunner runs the backup of a target in sidecar mode (implemented by
// kube.Sidecars): it stores the output of t's command as file name in t's
// folder. uploaded is called with the number of bytes sent so far.
type SidecarRunner interface {
	Run(ctx context.Context, t annotations.Target, name string, log *slog.Logger, uploaded func(total int64)) (sidecar.Result, error)
}

// Runner executes backups. All fields except Metrics and Now are required;
// Scripts only for targets whose commands are scripts in a ConfigMap or
// Secret.
type Runner struct {
	Exec    kube.Executor
	Helpers HelperManager
	Scripts ScriptResolver
	Storage storage.Storage
	Metrics *metrics.Metrics
	Logger  *slog.Logger

	// Sidecars runs the backups of targets in sidecar mode; nil if that
	// mode is not configured.
	Sidecars SidecarRunner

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
// in a fresh helper pod when t.ExternalImage is set), then prune. As in the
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
	switch {
	case t.Parts:
		attempt = r.partsAttempt
	case t.Sidecar():
		attempt = r.sidecarAttempt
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

// attempt runs one backup, in a helper pod if configured, bounded by
// BackupTimeout. The helper pod is always deleted afterwards.
func (r *Runner) attempt(ctx context.Context, t annotations.Target, log *slog.Logger) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, r.BackupTimeout)
	defer cancel()

	command, err := r.script(ctx, t, "backup command", t.Command, t.CommandFrom)
	if err != nil {
		return Result{}, err
	}

	execPod, execContainer := t.Pod, t.Container
	if t.ExternalImage != "" {
		helper, cleanup, err := r.startHelper(ctx, t, nil, log)
		if err != nil {
			return Result{}, err
		}
		defer cleanup()
		execPod, execContainer = helper, kube.HelperContainer
	}

	return r.backupTo(ctx, t, t.FileFolder, t.FileName(r.now()), command, t.CommandDisplay(), execPod, execContainer, log)
}

// script returns the text of one of t's commands (what names it in errors):
// inline as is, or read now from the ConfigMap or Secret that ref points at.
// Reading it for every attempt means an edited script is used by the next
// backup, and by a retry. The text of a referenced script must not be
// logged: it may come from a Secret.
func (r *Runner) script(ctx context.Context, t annotations.Target, what, inline string, ref annotations.Ref) (string, error) {
	if ref.IsZero() {
		return inline, nil
	}
	if r.Scripts == nil {
		return "", fmt.Errorf("%s: reading scripts from a %s is not configured", what, ref.Kind)
	}
	text, err := r.Scripts.Resolve(ctx, t.Namespace, ref)
	if err != nil {
		return "", fmt.Errorf("%s: %w", what, err)
	}
	return text, nil
}

// startHelper creates t's helper pod with env on its container and returns
// its name and a cleanup func that deletes it. cleanup must always be called;
// it works even after ctx timed out or was cancelled.
func (r *Runner) startHelper(ctx context.Context, t annotations.Target, env []corev1.EnvVar, log *slog.Logger) (string, func(), error) {
	helper, err := r.Helpers.Create(ctx, t.Namespace, t.Pod, t.Container, t.ExternalImage, env)
	if err != nil {
		return "", nil, fmt.Errorf("prebackup: %w", err)
	}
	log.Info("created helper pod", "helper_pod", helper, "image", t.ExternalImage)
	cleanup := func() {
		// Fresh context: clean up even after a timeout or shutdown.
		delCtx, delCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer delCancel()
		if err := r.Helpers.Delete(delCtx, t.Namespace, helper); err != nil {
			log.Error("postbackup: deleting helper pod failed", "helper_pod", helper, "error", err)
			return
		}
		log.Info("deleted helper pod", "helper_pod", helper)
	}
	return helper, cleanup, nil
}

// backupTo execs command in namespace t.Namespace, pod execPod, container
// execContainer and streams its stdout (compressed with t.Codec, unless t's
// extension says it already is) to the storage as <dir>/<name>. The file is
// stored only if the command succeeded and its whole output arrived. display
// is what the log shows instead of command.
func (r *Runner) backupTo(ctx context.Context, t annotations.Target, dir, name, command, display, execPod, execContainer string, log *slog.Logger) (Result, error) {
	log.Info("running backup command", "pod", execPod, "container", execContainer, "command", display,
		"dir", dir, "file", name)

	tracker := progress.FromContext(ctx)
	tracker.StartUpload()
	file := pipeline.File{Dir: dir, Name: name, Codec: t.Codec(), Level: t.CompressionLevel}
	location, size, err := pipeline.Store(ctx, r.Storage, file, tracker.AddUploaded, func(ctx context.Context, out io.Writer) error {
		stderr := &lineLogger{log: log, pod: execPod}
		err := r.execChecked(ctx, t.Namespace, execPod, execContainer, command, out, stderr)
		stderr.Flush()
		var exitErr *kube.ExitError
		switch {
		case errors.As(err, &exitErr):
			return fmt.Errorf("backup command exited with code %d", exitErr.Code)
		case err != nil:
			return fmt.Errorf("exec backup command: %w", err)
		}
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	tracker.FileDone(size)
	return Result{FileName: name, SizeBytes: size, Location: location, Files: 1}, nil
}

// sidecarAttempt runs one backup in sidecar mode, bounded by BackupTimeout:
// a pod runs the backup command and uploads its output by itself.
func (r *Runner) sidecarAttempt(ctx context.Context, t annotations.Target, log *slog.Logger) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, r.BackupTimeout)
	defer cancel()
	if r.Sidecars == nil {
		return Result{}, errors.New("sidecar mode is not configured")
	}

	name := t.FileName(r.now())
	log.Info("running backup in a sidecar pod", "image", t.ExternalImage, "command", t.CommandDisplay(),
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

// lineLogger logs each line written to it (the backup command's stderr).
type lineLogger struct {
	log *slog.Logger
	pod string
	// mu: after a cancelled exec its output may still be arriving.
	mu  sync.Mutex
	buf []byte
}

const maxLine = 16 << 10

func (l *lineLogger) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buf = append(l.buf, p...)
	for {
		i := bytes.IndexByte(l.buf, '\n')
		if i < 0 {
			if len(l.buf) > maxLine {
				l.emit(l.buf)
				l.buf = l.buf[:0]
			}
			return len(p), nil
		}
		l.emit(l.buf[:i])
		l.buf = l.buf[i+1:]
	}
}

// Flush logs a trailing line without a newline.
func (l *lineLogger) Flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.buf) > 0 {
		l.emit(l.buf)
		l.buf = nil
	}
}

func (l *lineLogger) emit(line []byte) {
	line = bytes.TrimRight(line, "\r")
	if len(line) == 0 {
		return
	}
	l.log.Info("backup command stderr", "pod", l.pod, "line", string(line))
}
