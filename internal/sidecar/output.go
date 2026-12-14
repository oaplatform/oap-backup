package sidecar

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"
)

// output is what one run of a command in the other container leaves: its
// stdout in a named pipe, and its exit code in a file once it has ended.
type output struct {
	// what names the command in errors.
	what string
	// pipe and exit are the paths of the named pipe and of the file. The
	// file exists, empty, from the start; the exit code is complete with the
	// newline after it.
	pipe, exit string
	// poll is how often the file is checked.
	poll time.Duration
	// exitTimeout is how long after the end of the output the exit code may
	// take to appear.
	exitTimeout time.Duration

	opening chan openedPipe
	file    *os.File
}

type openedPipe struct {
	f   *os.File
	err error
}

// output returns the output of a command that is about to run. release must
// be called in the end.
func (u uploader) output(what, pipe, exit string) *output {
	o := &output{what: what, pipe: pipe, exit: exit, poll: u.poll, exitTimeout: u.exitTimeout, opening: make(chan openedPipe, 1)}
	// Opening blocks until the command's shell opens the pipe too.
	go func() {
		f, err := os.Open(o.pipe)
		o.opening <- openedPipe{f, err}
	}()
	return o
}

// release closes the pipe, at the latest when the command opens it. A
// command that still writes to it gets SIGPIPE.
func (o *output) release() {
	if o.file != nil {
		_ = o.file.Close()
		return
	}
	go func() {
		if p := <-o.opening; p.f != nil {
			_ = p.f.Close()
		}
	}()
}

// noExitCodeError means that the output has ended, but nobody knows whether
// the command has.
type noExitCodeError struct{ what string }

func (e noExitCodeError) Error() string {
	return "the output of the " + e.what + " ended, but the command did not report its exit code (was its container killed?)"
}

// read copies the command's output to out. It returns nil only if the
// command has exited with 0: the end of the pipe alone also comes when the
// command is killed.
func (o *output) read(ctx context.Context, out io.Writer) error {
	if err := o.open(ctx); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = o.file.Close() }) // unblocks Read
	defer stop()

	if _, err := io.Copy(out, o.file); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("reading the output of the %s: %w", o.what, err)
	}

	deadline := time.Now().Add(o.exitTimeout)
	for {
		code, ok, err := o.exitCode()
		switch {
		case err != nil:
			return err
		case ok && code == 0:
			return nil
		case ok:
			return o.exitError(code)
		case time.Now().After(deadline):
			return noExitCodeError{o.what}
		}
		if err := sleep(ctx, o.poll); err != nil {
			return err
		}
	}
}

// open waits until the pipe is open. If the command's shell cannot open it,
// the shell only reports an exit code.
func (o *output) open(ctx context.Context) error {
	for {
		select {
		case p := <-o.opening:
			if p.err != nil {
				o.opening <- openedPipe{} // for release
				return p.err
			}
			o.file = p.f
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(o.poll):
		}
		if code, ok, err := o.exitCode(); err != nil {
			return err
		} else if ok && code != 0 {
			return o.exitError(code)
		}
	}
}

// finish releases the pipe and waits until the command has ended: at most
// exitTimeout longer than limit, which is derived from ctx.
func (o *output) finish(ctx, limit context.Context) error {
	o.release()
	var deadline time.Time
	for {
		if _, ended, err := o.exitCode(); err != nil || ended {
			return err
		}
		if limit.Err() != nil {
			if deadline.IsZero() {
				deadline = time.Now().Add(o.exitTimeout)
			}
			if time.Now().After(deadline) {
				return errors.New("the " + o.what + " is still running")
			}
		}
		if err := sleep(ctx, o.poll); err != nil {
			return err
		}
	}
}

// exitCode reads the exit code; ok is false until the command has ended.
func (o *output) exitCode() (code int, ok bool, err error) {
	raw, err := os.ReadFile(o.exit)
	if err != nil {
		return 0, false, fmt.Errorf("reading the exit code of the %s: %w", o.what, err)
	}
	line, complete := strings.CutSuffix(string(raw), "\n")
	if !complete {
		return 0, false, nil
	}
	code, err = strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		return 0, false, fmt.Errorf("the exit code of the %s is %q", o.what, line)
	}
	return code, true, nil
}

func (o *output) exitError(code int) error {
	return fmt.Errorf("%s exited with code %d", o.what, code)
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}
