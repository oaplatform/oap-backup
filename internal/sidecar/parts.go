package sidecar

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"oap-backup/internal/annotations"
	"oap-backup/internal/config"
	"oap-backup/internal/pipeline"
	"oap-backup/internal/storage"
)

// Layout of the shared volume in the pod of a partitioned backup. The upload
// container has the other one run commands, one after another. Every run has
// files of its own, so that a run that was given up cannot get in the way of
// the next one.
const (
	// NextPipe is the named pipe with the numbers of the runs, one per line.
	// Its end means that there is nothing left to do.
	NextPipe = "next"
	// Prefixes of the files of run <n>: the shell script to run, the named
	// pipe for its stdout, and the file for its exit code.
	commandPrefix = "command."
	dumpPrefix    = DumpPipe + "."
	exitPrefix    = ExitFile + "."
)

// PartsLoop is the shell script of the container that runs the commands.
// A command that fails does not end it.
const PartsLoop = "dir=" + Dir + partsLoop

const partsLoop = `
exec 3<"$dir/` + NextPipe + `" || exit 1
while read -r n <&3; do
  sh "$dir/` + commandPrefix + `$n" </dev/null >"$dir/` + dumpPrefix + `$n" 3<&-
  echo "$?" >"$dir/` + exitPrefix + `$n"
done`

// maxPartsOutput caps the output of the parts command.
const maxPartsOutput = 4 << 20

// Script is a shell script: the text itself, or a file with it.
type Script struct {
	Text, File string
}

// read returns the text. Errors must not contain it: it may be a secret.
func (s Script) read(what string) (string, error) {
	if s.File == "" {
		return s.Text, nil
	}
	raw, err := os.ReadFile(s.File)
	if err != nil {
		return "", fmt.Errorf("reading the script of the %s: %w", what, err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return "", fmt.Errorf("the script of the %s is empty", what)
	}
	return string(raw), nil
}

// StoredPart is a part that the storage has a folder for. MT is the
// timestamp (YYYYMMDDHHMMSS) of its newest backup, or "" if it has none.
type StoredPart struct {
	ID, MT string
}

// PartsJob describes a partitioned backup.
type PartsJob struct {
	// Dir is the folder with the part folders.
	Dir string
	// Suffix, Codec and Level describe the files; see annotations.Target
	// and pipeline.File.
	Suffix, Codec string
	Level         int
	// Timeout limits listing the parts, and every part.
	Timeout time.Duration
	// PartsCommand lists the parts, Command backs up the one whose id
	// replaces annotations.PartPlaceholder.
	PartsCommand, Command Script
	// Stored tells which parts no longer exist.
	Stored []StoredPart
}

// PartsResult is the outcome of a partitioned backup: the container's
// termination message, as JSON.
type PartsResult struct {
	// Listed is set if the parts command succeeded. Otherwise there are no
	// numbers.
	Listed bool `json:"listed"`
	// Parts by state; the first two are those the parts command printed.
	Changed   int `json:"changed"`
	Unchanged int `json:"unchanged"`
	Gone      int `json:"gone"`
	// Uploaded and Failed count the backups of changed parts, SizeBytes is
	// the total size of the uploaded ones.
	Uploaded  int   `json:"uploaded"`
	Failed    int   `json:"failed"`
	SizeBytes int64 `json:"size_bytes"`
	// Error is empty if every changed part was stored.
	Error string `json:"error,omitempty"`
}

// PartsArgs renders the command line for j with the storage of cfg.
func PartsArgs(cfg config.Config, j PartsJob) []string {
	args := append([]string{PartsCommand}, cfg.StorageArgs()...)
	args = append(args, "--dir="+j.Dir, "--suffix="+j.Suffix, "--codec="+j.Codec, fmt.Sprintf("--level=%d", j.Level),
		"--timeout="+j.Timeout.String(),
		"--parts_command="+j.PartsCommand.Text, "--parts_script="+j.PartsCommand.File,
		"--command="+j.Command.Text, "--script="+j.Command.File)
	for _, p := range j.Stored {
		args = append(args, "--stored="+p.ID+"="+p.MT)
	}
	return args
}

// parsePartsArgs is the inverse of PartsArgs (args without PartsCommand).
func parsePartsArgs(args []string, getenv func(string) string) (config.Config, PartsJob, error) {
	var cfg config.Config
	var j PartsJob
	fs := flag.NewFlagSet(PartsCommand, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	loadStorage := config.StorageFlags(fs)
	fs.StringVar(&j.Dir, "dir", "", "")
	fs.StringVar(&j.Suffix, "suffix", "", "")
	fs.StringVar(&j.Codec, "codec", "", "")
	fs.IntVar(&j.Level, "level", 0, "")
	fs.DurationVar(&j.Timeout, "timeout", 0, "")
	fs.StringVar(&j.PartsCommand.Text, "parts_command", "", "")
	fs.StringVar(&j.PartsCommand.File, "parts_script", "", "")
	fs.StringVar(&j.Command.Text, "command", "", "")
	fs.StringVar(&j.Command.File, "script", "", "")
	fs.Func("stored", "", func(s string) error {
		id, mt, _ := strings.Cut(s, "=")
		j.Stored = append(j.Stored, StoredPart{ID: id, MT: mt})
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return cfg, j, err
	}
	if j.Dir == "" || j.Suffix == "" || j.Timeout <= 0 {
		return cfg, j, errors.New("--dir, --suffix and --timeout are required")
	}
	return cfg, j, loadStorage(&cfg, getenv)
}

// runParts lists the parts and backs up every changed one into its folder,
// one after another. A part that fails does not stop the others. The result
// is also valid with an error.
func (u uploader) runParts(ctx context.Context, args []string, getenv func(string) string) (PartsResult, error) {
	var res PartsResult
	cfg, job, err := parsePartsArgs(args, getenv)
	if err != nil {
		return res, err
	}
	store, err := u.storage(cfg)
	if err != nil {
		return res, err
	}
	partsCommand, err := job.PartsCommand.read("parts command")
	if err != nil {
		return res, err
	}
	command, err := job.Command.read("backup command")
	if err != nil {
		return res, err
	}
	if !strings.Contains(command, annotations.PartPlaceholder) {
		return res, fmt.Errorf("the backup command must contain %s: without it every part would get the same backup", annotations.PartPlaceholder)
	}

	if u.start == nil {
		runs, err := u.openRuns()
		if err != nil {
			return res, err
		}
		defer runs.close()
		u.start = runs.start
	}
	parts, err := u.listParts(ctx, partsCommand, job.Timeout)
	if err != nil {
		return res, err
	}

	listed := map[string]bool{}
	var changed []annotations.Part
	for _, p := range parts {
		listed[p.ID] = true
		if !p.Skip {
			changed = append(changed, p)
		}
	}
	for _, p := range job.Stored {
		if !listed[p.ID] {
			res.Gone++
			u.log(Event{Event: EventGone, Part: p.ID, LastBackup: p.MT})
		}
	}
	res.Listed, res.Changed, res.Unchanged = true, len(changed), len(parts)-len(changed)
	u.log(Event{Event: EventListed, Changed: res.Changed, Unchanged: res.Unchanged, Gone: res.Gone})

	var errs []error
	for i, p := range changed {
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			break
		}
		size, blocked, err := u.backupPart(ctx, store, job, command, p)
		if err == nil {
			res.Uploaded++
			res.SizeBytes += size
			continue
		}
		res.Failed++
		errs = append(errs, fmt.Errorf("part %s: %w", p.ID, err))
		if left := len(changed) - i - 1; blocked && left > 0 {
			errs = append(errs, fmt.Errorf("gave up, %d more changed parts were not backed up", left))
		}
		if blocked {
			break
		}
	}
	return res, errors.Join(errs...)
}

func (u uploader) listParts(ctx context.Context, partsCommand string, timeout time.Duration) ([]annotations.Part, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	out, err := u.start(partsCommand, "parts command")
	if err != nil {
		return nil, err
	}
	defer out.release()
	var list cappedBuffer
	if err := out.read(ctx, &list); err != nil {
		return nil, timedOut(ctx, timeout, "parts command", err)
	}
	parts, err := annotations.ParsePartList(list.buf.String())
	if err != nil {
		return nil, fmt.Errorf("parts command output: %w", err)
	}
	return parts, nil
}

// backupPart backs up one part. blocked means that the other container is
// not ready for the next one.
func (u uploader) backupPart(ctx context.Context, store storage.Storage, job PartsJob, command string, p annotations.Part) (size int64, blocked bool, err error) {
	file := pipeline.File{
		Dir:   job.Dir + "/" + p.ID,
		Name:  annotations.FilePrefix + annotations.FormatTimestamp(p.Timestamp) + job.Suffix,
		Codec: job.Codec, Level: job.Level,
	}
	u.log(Event{Event: EventPartStart, Part: p.ID, File: file.Name})
	defer func() {
		if err != nil {
			u.log(Event{Event: EventPartFailed, Part: p.ID, File: file.Name, Error: truncate(err.Error(), maxErrorLen)})
		}
	}()

	partCtx, cancel := context.WithTimeout(ctx, job.Timeout)
	defer cancel()
	out, err := u.start(annotations.ForPart(command, p.ID), "backup command")
	if err != nil {
		return 0, true, err
	}
	location, size, err := u.upload(partCtx, store, file, out)
	if err != nil {
		err = timedOut(partCtx, job.Timeout, "backup", err)
		var noExit noExitCodeError
		if errors.As(err, &noExit) {
			out.release()
			return 0, true, err
		}
		// The upload may have failed while the command was running.
		if stuck := out.finish(ctx, partCtx); stuck != nil {
			return 0, true, errors.Join(err, stuck)
		}
		return 0, false, err
	}
	out.release()
	u.log(Event{Event: EventPartDone, Part: p.ID, File: file.Name, Location: location, SizeBytes: size})
	return size, false, nil
}

// timedOut explains err if ctx has reached its timeout.
func timedOut(ctx context.Context, timeout time.Duration, what string, err error) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("%s did not finish within %s: %w", what, timeout, err)
	}
	return err
}

// runs has the other container run commands; see PartsLoop.
type runs struct {
	u    uploader
	next *os.File
	n    int
}

func (u uploader) openRuns() (*runs, error) {
	// Open for reading too: so it neither waits for the other container nor
	// fails if that has not opened the pipe yet.
	next, err := os.OpenFile(u.dir+"/"+NextPipe, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	return &runs{u: u, next: next}, nil
}

// close ends the other container's loop.
func (r *runs) close() {
	r.remove()
	_ = r.next.Close()
}

// start runs script after the previous run has ended. what names it in
// errors.
func (r *runs) start(script, what string) (*output, error) {
	r.remove()
	r.n++
	command, dump, exit := r.paths()
	// The other container may run as any user.
	for path, data := range map[string]string{command: script, exit: ""} {
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			return nil, err
		}
	}
	if err := mkfifo(dump); err != nil {
		return nil, fmt.Errorf("creating the pipe %s: %w", dump, err)
	}
	for path, mode := range map[string]os.FileMode{command: 0o644, exit: 0o666, dump: 0o666} {
		if err := os.Chmod(path, mode); err != nil { // regardless of the umask
			return nil, err
		}
	}
	out := r.u.output(what, dump, exit)
	if _, err := r.next.WriteString(strconv.Itoa(r.n) + "\n"); err != nil {
		out.release()
		return nil, fmt.Errorf("starting the %s: %w", what, err)
	}
	return out, nil
}

// paths returns the files of the current run.
func (r *runs) paths() (command, dump, exit string) {
	n := strconv.Itoa(r.n)
	return r.u.dir + "/" + commandPrefix + n, r.u.dir + "/" + dumpPrefix + n, r.u.dir + "/" + exitPrefix + n
}

// remove deletes the files of the current run, which has ended.
func (r *runs) remove() {
	command, dump, exit := r.paths()
	for _, path := range []string{command, dump, exit} {
		_ = os.Remove(path)
	}
}

// cappedBuffer is a buffer that refuses to grow beyond maxPartsOutput. It does
// not embed bytes.Buffer, whose ReadFrom would bypass the limit.
type cappedBuffer struct{ buf bytes.Buffer }

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if b.buf.Len()+len(p) > maxPartsOutput {
		return 0, fmt.Errorf("output is larger than %d bytes", maxPartsOutput)
	}
	return b.buf.Write(p)
}
