// Package sidecar is the upload container of a sidecar pod: the hidden
// command "oap-backup upload". It reads the output of the backup command,
// which runs in another container of the pod, from a named pipe and stores
// it. The service (kube.Sidecars) creates the pod and learns the outcome from
// this container's log and termination message.
package sidecar

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"oap-backup/internal/config"
	"oap-backup/internal/pipeline"
	"oap-backup/internal/storage"
)

// Command is the subcommand of the binary that runs Main.
const Command = "upload"

// Layout of the volume shared by the containers.
const (
	// Dir is where the volume is mounted.
	Dir = "/oap-backup-pipe"
	// DumpPipe is the named pipe that carries the backup command's stdout.
	DumpPipe = "dump"
	// ExitFile receives the backup command's exit code and a newline after
	// the command has ended. It exists, empty, from the start.
	ExitFile = "exit"
)

// maxErrorLen keeps the termination message below the limit of 4096 bytes.
const maxErrorLen = 2000

// Result is the outcome of an upload: the container's termination message,
// as JSON.
type Result struct {
	Location  string `json:"location,omitempty"`
	SizeBytes int64  `json:"size_bytes"`
	// Error is empty if the file was stored.
	Error string `json:"error,omitempty"`
}

// Progress is a line of the container's log, as JSON.
type Progress struct {
	// UploadedBytes is how much has been sent to the storage so far.
	UploadedBytes *int64 `json:"uploaded_bytes"`
}

// Args renders the command line of the upload of f to the storage of cfg.
func Args(cfg config.Config, f pipeline.File) []string {
	args := append([]string{Command}, cfg.StorageArgs()...)
	return append(args, "--dir="+f.Dir, "--name="+f.Name, "--codec="+f.Codec, fmt.Sprintf("--level=%d", f.Level))
}

// parseArgs is the inverse of Args (args without Command). The credentials
// come from getenv.
func parseArgs(args []string, getenv func(string) string) (config.Config, pipeline.File, error) {
	var cfg config.Config
	var f pipeline.File
	fs := flag.NewFlagSet(Command, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	loadStorage := config.StorageFlags(fs)
	fs.StringVar(&f.Dir, "dir", "", "")
	fs.StringVar(&f.Name, "name", "", "")
	fs.StringVar(&f.Codec, "codec", "", "")
	fs.IntVar(&f.Level, "level", 0, "")
	if err := fs.Parse(args); err != nil {
		return cfg, f, err
	}
	if f.Dir == "" || f.Name == "" {
		return cfg, f, errors.New("--dir and --name are required")
	}
	return cfg, f, loadStorage(&cfg, getenv)
}

// Main runs the command with args (without Command) and returns the exit
// code.
func Main(args []string, getenv func(string) string) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	u := uploader{
		dir: Dir, stdout: os.Stdout, poll: 200 * time.Millisecond,
		exitTimeout: 30 * time.Second, report: 2 * time.Second,
	}
	res, err := u.run(ctx, args, getenv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "upload failed: %v\n", err)
		res = Result{Error: truncate(err.Error())}
	}
	message, _ := json.Marshal(res)
	if err := os.WriteFile("/dev/termination-log", message, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "cannot write the termination message: %v\n", err)
		return 1
	}
	if err != nil {
		return 1
	}
	return 0
}

func truncate(s string) string {
	if len(s) > maxErrorLen {
		return strings.ToValidUTF8(s[:maxErrorLen], "") + "..."
	}
	return s
}

type uploader struct {
	dir    string
	stdout io.Writer
	// store replaces the configured storage (tests).
	store storage.Storage
	// poll is how often ExitFile is checked.
	poll time.Duration
	// exitTimeout is how long after the end of the output the exit code may
	// take to appear.
	exitTimeout time.Duration
	// report is how often the progress is logged.
	report time.Duration
}

func (u uploader) run(ctx context.Context, args []string, getenv func(string) string) (Result, error) {
	cfg, file, err := parseArgs(args, getenv)
	if err != nil {
		return Result{}, err
	}
	store := u.store
	if store == nil {
		if store, err = storage.New(cfg); err != nil {
			return Result{}, err
		}
	}

	var sent atomic.Int64
	reportCtx, stopReport := context.WithCancel(ctx)
	reportDone := make(chan struct{})
	go func() {
		defer close(reportDone)
		u.reportProgress(reportCtx, &sent)
	}()
	location, size, err := pipeline.Store(ctx, store, file, func(n int64) { sent.Add(n) }, u.readDump)
	stopReport()
	<-reportDone
	if err != nil {
		return Result{}, err
	}
	return Result{Location: location, SizeBytes: size}, nil
}

func (u uploader) reportProgress(ctx context.Context, sent *atomic.Int64) {
	ticker := time.NewTicker(u.report)
	defer ticker.Stop()
	last := int64(-1)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if n := sent.Load(); n != last {
			last = n
			line, _ := json.Marshal(Progress{UploadedBytes: &n})
			fmt.Fprintf(u.stdout, "%s\n", line)
		}
	}
}

// readDump copies the backup command's output to out. It returns nil only if
// the command has exited with 0: the end of the pipe alone also comes when
// the command is killed.
func (u uploader) readDump(ctx context.Context, out io.Writer) error {
	dump, err := u.openDump(ctx)
	if err != nil {
		return err
	}
	defer dump.Close()
	stop := context.AfterFunc(ctx, func() { _ = dump.Close() }) // unblocks Read
	defer stop()

	if _, err := io.Copy(out, dump); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("reading the backup command's output: %w", err)
	}

	deadline := time.Now().Add(u.exitTimeout)
	for {
		code, ok, err := u.exitCode()
		switch {
		case err != nil:
			return err
		case ok && code == 0:
			return nil
		case ok:
			return exitError(code)
		case time.Now().After(deadline):
			return errors.New("the output of the backup command ended, but the command did not report its exit code (was its container killed?)")
		}
		if err := sleep(ctx, u.poll); err != nil {
			return err
		}
	}
}

// openDump opens the pipe, which blocks until the backup command's shell
// opens it too. If that fails, the shell only reports an exit code.
func (u uploader) openDump(ctx context.Context) (*os.File, error) {
	type opened struct {
		f   *os.File
		err error
	}
	ch := make(chan opened, 1)
	go func() {
		f, err := os.Open(u.dir + "/" + DumpPipe)
		ch <- opened{f, err}
	}()
	abandon := func() {
		go func() {
			if o := <-ch; o.f != nil {
				_ = o.f.Close()
			}
		}()
	}
	for {
		select {
		case o := <-ch:
			return o.f, o.err
		case <-ctx.Done():
			abandon()
			return nil, ctx.Err()
		case <-time.After(u.poll):
		}
		if code, ok, err := u.exitCode(); err != nil {
			abandon()
			return nil, err
		} else if ok && code != 0 {
			abandon()
			return nil, exitError(code)
		}
	}
}

// exitCode reads ExitFile; ok is false until the command has ended.
func (u uploader) exitCode() (code int, ok bool, err error) {
	raw, err := os.ReadFile(u.dir + "/" + ExitFile)
	if err != nil {
		return 0, false, fmt.Errorf("reading the backup command's exit code: %w", err)
	}
	line, complete := strings.CutSuffix(string(raw), "\n")
	if !complete {
		return 0, false, nil
	}
	code, err = strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		return 0, false, fmt.Errorf("the backup command's exit code is %q", line)
	}
	return code, true, nil
}

func exitError(code int) error {
	return fmt.Errorf("backup command exited with code %d", code)
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}
