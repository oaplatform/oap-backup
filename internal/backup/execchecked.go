package backup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"strconv"
	"sync/atomic"
	"time"

	"oap-backup/internal/kube"
)

// checkedScript runs the command $1 and then writes the marker $2 and the
// command's exit code, as three digits, to stdout. It exits only after a line
// arrives on stdin (or stdin is closed).
//
// Both are needed because the end of an exec'd command's output can get lost
// when it is read slowly, even with exit code 0
// (kubernetes/kubernetes#142376): the marker proves that everything arrived,
// and waiting keeps the process alive until it has, which avoids the loss.
const checkedScript = `sh -c "$1" </dev/null
rc=$?
printf '%s%03d' "$2" "$rc"
read -r _
exit "$rc"`

// exitCodeLen is the length of the exit code after the marker.
const exitCodeLen = 3

// endTimeout is how long the exec may take to end after the marker arrived.
const endTimeout = 30 * time.Second

// errIncomplete means that the exec ended without the end marker.
var errIncomplete = errors.New("the connection ended before the whole output arrived")

// execChecked runs command with "sh -c" in a container and writes its output
// to stdout and stderr. Unlike Exec it returns nil only if the command exited
// with 0 and all of its stdout has been written to stdout. A command that
// exits non-zero yields a *kube.ExitError.
func (r *Runner) execChecked(ctx context.Context, namespace, pod, container, command string, stdout, stderr io.Writer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	marker := newMarker()
	ackReader, ack := io.Pipe()
	defer ack.Close()
	out := &markedWriter{dst: stdout, marker: marker, onEnd: func() {
		// The command is done and its output is complete, so a connection
		// that hangs from here on does not matter.
		time.AfterFunc(endTimeout, cancel)
		go func() {
			_, _ = io.WriteString(ack, "\n")
			_ = ack.Close()
		}()
	}}

	err := r.Exec.Exec(ctx, namespace, pod, container,
		[]string{"sh", "-c", checkedScript, "oap-backup", command, marker}, ackReader, out, stderr)
	code, ended := out.exitCode()
	switch {
	case ended && code == 0:
		return nil
	case ended:
		return &kube.ExitError{Code: code}
	case err != nil:
		return err
	default:
		return errIncomplete
	}
}

// newMarker returns a marker that does not occur in any output.
func newMarker() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // never fails
	return "oap-backup-end-" + hex.EncodeToString(b[:]) + ":"
}

// markedWriter passes everything before the end marker on to dst. It holds
// back the newest bytes, which may be the beginning of the marker. What
// follows the marker and the exit code is dropped.
type markedWriter struct {
	dst    io.Writer
	marker string
	// onEnd is called once, when the marker has arrived.
	onEnd func()

	held []byte
	// end is the exit code + 1 once the marker has arrived. It is read while
	// a Write may still be running (after a cancelled exec).
	end atomic.Int32
}

func (w *markedWriter) exitCode() (code int, ended bool) {
	end := w.end.Load()
	return int(end) - 1, end > 0
}

func (w *markedWriter) Write(p []byte) (int, error) {
	if _, ended := w.exitCode(); ended {
		return len(p), nil
	}
	w.held = append(w.held, p...)
	if extra := len(w.held) - len(w.marker) - exitCodeLen; extra > 0 {
		if _, err := w.dst.Write(w.held[:extra]); err != nil {
			return 0, err
		}
		w.held = w.held[:copy(w.held, w.held[extra:])]
	}
	if len(w.held) == len(w.marker)+exitCodeLen && string(w.held[:len(w.marker)]) == w.marker {
		if code, err := strconv.Atoi(string(w.held[len(w.marker):])); err == nil {
			w.end.Store(int32(code) + 1)
			w.onEnd()
		}
	}
	return len(p), nil
}
