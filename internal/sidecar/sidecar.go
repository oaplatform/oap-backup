// Package sidecar is the upload container of a backup pod: the hidden
// commands "oap-backup upload" and, for partitioned backups, "oap-backup
// upload-parts". It reads the output of the backup command, which runs in
// another container of the pod, from a named pipe and stores it. The service
// (kube.Sidecars) creates the pod and learns the outcome from this
// container's log and termination message.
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
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"oap-backup/internal/config"
	"oap-backup/internal/pipeline"
	"oap-backup/internal/storage"
)

// Subcommands of the binary that run Main.
const (
	// Command stores the output of one backup command.
	Command = "upload"
	// PartsCommand has the other container list the parts and back up every
	// changed one; see PartsLoop.
	PartsCommand = "upload-parts"
)

// IsCommand reports whether name is a subcommand for Main.
func IsCommand(name string) bool {
	return name == Command || name == PartsCommand
}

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

const (
	// maxMessage is the limit of Kubernetes for a termination message.
	maxMessage = 4096
	// maxErrorLen limits an error text in it, and in the log.
	maxErrorLen = 2000
)

// Result is the outcome of an upload: the container's termination message,
// as JSON.
type Result struct {
	Location  string `json:"location,omitempty"`
	SizeBytes int64  `json:"size_bytes"`
	// Error is empty if the file was stored.
	Error string `json:"error,omitempty"`
}

// Event is a line of the container's log, as JSON. The log is informational:
// what counts is the termination message.
type Event struct {
	// UploadedBytes is how much of the current file has been sent to the
	// storage so far.
	UploadedBytes *int64 `json:"uploaded_bytes,omitempty"`

	// Event is one of the Event* constants, or empty for UploadedBytes.
	Event string `json:"event,omitempty"`
	// Part is the part id, except for EventListed.
	Part string `json:"part,omitempty"`
	// File is the name of the part's backup file.
	File      string `json:"file,omitempty"`
	Location  string `json:"location,omitempty"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
	// LastBackup is the timestamp of the newest backup of a part that no
	// longer exists.
	LastBackup string `json:"last_backup,omitempty"`
	Error      string `json:"error,omitempty"`
	// Numbers of parts, for EventListed.
	Changed   int `json:"changed,omitempty"`
	Unchanged int `json:"unchanged,omitempty"`
	Gone      int `json:"gone,omitempty"`
}

// Events of a partitioned backup.
const (
	EventGone       = "part_gone"
	EventListed     = "parts_listed"
	EventPartStart  = "part_start"
	EventPartDone   = "part_done"
	EventPartFailed = "part_failed"
)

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

// Main runs the subcommand args[0] with the remaining args and returns the
// exit code.
func Main(args []string, getenv func(string) string) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	u := uploader{
		dir: Dir, stdout: os.Stdout, poll: 200 * time.Millisecond,
		exitTimeout: 30 * time.Second, report: 2 * time.Second,
	}
	var err error
	var message []byte
	if args[0] == PartsCommand {
		var res PartsResult
		res, err = u.runParts(ctx, args[1:], getenv)
		message = terminationMessage(err, func(text string) any { res.Error = text; return res })
	} else {
		var res Result
		res, err = u.run(ctx, args[1:], getenv)
		message = terminationMessage(err, func(text string) any { res.Error = text; return res })
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "upload failed: %v\n", err)
	}
	if err := os.WriteFile("/dev/termination-log", message, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "cannot write the termination message: %v\n", err)
		return 1
	}
	if err != nil {
		return 1
	}
	return 0
}

// terminationMessage renders the result that has the text of err, cut so
// that Kubernetes keeps the whole message: JSON escapes can make the text a
// lot longer.
func terminationMessage(err error, result func(text string) any) []byte {
	for limit := maxErrorLen; ; limit /= 2 {
		text := ""
		if err != nil {
			text = truncate(err.Error(), limit)
		}
		message, _ := json.Marshal(result(text))
		if len(message) <= maxMessage || limit < 100 {
			return message
		}
	}
}

func truncate(s string, limit int) string {
	if len(s) > limit {
		return strings.ToValidUTF8(s[:limit], "") + "..."
	}
	return s
}

type uploader struct {
	dir    string
	stdout io.Writer
	// store replaces the configured storage (tests).
	store storage.Storage
	// start replaces the other container of a partitioned backup (tests).
	start func(script, what string) (*output, error)
	// poll is how often an exit file is checked.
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
	store, err := u.storage(cfg)
	if err != nil {
		return Result{}, err
	}
	dump := u.output("backup command", u.dir+"/"+DumpPipe, u.dir+"/"+ExitFile)
	defer dump.release()
	location, size, err := u.upload(ctx, store, file, dump)
	if err != nil {
		return Result{}, err
	}
	return Result{Location: location, SizeBytes: size}, nil
}

func (u uploader) storage(cfg config.Config) (storage.Storage, error) {
	if u.store != nil {
		return u.store, nil
	}
	return storage.New(cfg)
}

// upload stores the output of dump as file and logs the progress.
func (u uploader) upload(ctx context.Context, store storage.Storage, file pipeline.File, dump *output) (location string, size int64, err error) {
	var sent atomic.Int64
	reportCtx, stopReport := context.WithCancel(ctx)
	reportDone := make(chan struct{})
	go func() {
		defer close(reportDone)
		u.reportProgress(reportCtx, &sent)
	}()
	location, size, err = pipeline.Store(ctx, store, file, func(n int64) { sent.Add(n) }, dump.read)
	stopReport()
	<-reportDone
	return location, size, err
}

// log writes e as a line of the container's log.
func (u uploader) log(e Event) {
	line, _ := json.Marshal(e)
	fmt.Fprintf(u.stdout, "%s\n", line)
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
			u.log(Event{UploadedBytes: &n})
		}
	}
}
