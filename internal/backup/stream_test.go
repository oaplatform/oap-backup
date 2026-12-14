package backup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"oap-backup/internal/annotations"
	"oap-backup/internal/kube"
	"oap-backup/internal/progress"
	"oap-backup/internal/sidecar"
)

func plainTarget() annotations.Target {
	tg := target(".sql")
	tg.Compression = annotations.None
	return tg
}

// runOnce runs a backup without retries.
func runOnce(ctx context.Context, ex kube.Executor, st *memStorage, tg annotations.Target) (Result, error) {
	r := newRunner(nil, st, &fakeHelpers{}, now)
	r.Exec = ex
	r.Retries = 0
	return r.Run(ctx, tg, nil)
}

// A dump that is cut off must never be stored, whatever the codec.
func TestRunStoresNothingIncomplete(t *testing.T) {
	half := func(err error) func(string, io.Writer) error {
		return func(_ string, out io.Writer) error {
			_, _ = io.WriteString(out, strings.Repeat("x", 100_000))
			return err
		}
	}
	for name, tc := range map[string]struct {
		ex   *fakeExec
		want string
	}{
		"command fails":   {&fakeExec{handler: half(&kube.ExitError{Code: 3})}, "backup command exited with code 3"},
		"connection lost": {&fakeExec{handler: half(errors.New("stream reset"))}, "exec backup command: stream reset"},
		// Kubernetes reports success although the end is missing.
		"end lost": {&fakeExec{handler: half(nil), noMarker: true}, "before the whole output arrived"},
	} {
		for _, codec := range []string{annotations.None, annotations.Gzip, annotations.Zstd} {
			st := newMem()
			tg := target(".sql")
			tg.Compression = codec
			_, err := runOnce(context.Background(), tc.ex, st, tg)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s, %s: err = %v, want %q", name, codec, err, tc.want)
			}
			if err != nil && strings.Contains(err.Error(), "put backup-") {
				t.Errorf("%s, %s: err = %v, want the cause only", name, codec, err)
			}
			if len(st.files) != 0 {
				t.Errorf("%s, %s: stored %v", name, codec, st.files)
			}
		}
	}
}

func TestRunEmptyDump(t *testing.T) {
	st := newMem()
	if _, err := runOnce(context.Background(), &fakeExec{}, st, plainTarget()); err != nil {
		t.Fatal(err)
	}
	if got := st.names("postgres"); len(got) != 1 {
		t.Errorf("files = %v, want one empty file", got)
	}
}

// endlessExec writes until its output or its context ends, like client-go,
// which does not stop a command because its output cannot be written.
type endlessExec struct{ cancelled chan struct{} }

func (e endlessExec) Exec(ctx context.Context, _, _, _ string, _ []string, _ io.Reader, stdout, _ io.Writer) error {
	go func() {
		for {
			if _, err := stdout.Write(make([]byte, 1000)); err != nil {
				return
			}
		}
	}()
	<-ctx.Done()
	close(e.cancelled)
	return ctx.Err()
}

// brokenStorage fails every upload after its first bytes.
type brokenStorage struct{ *memStorage }

func (brokenStorage) Upload(_ context.Context, _, _ string, body io.Reader, _ func(int64)) (string, int64, error) {
	_, _ = io.ReadFull(body, make([]byte, 5000))
	return "", 0, errors.New("disk full")
}

func TestRunStopsCommandWhenUploadFails(t *testing.T) {
	ex := endlessExec{make(chan struct{})}
	r := newRunner(nil, newMem(), &fakeHelpers{}, now)
	r.Exec, r.Storage, r.Retries = ex, brokenStorage{newMem()}, 0
	_, err := r.Run(context.Background(), target(".sql"), nil)
	if err == nil || err.Error() != "upload: disk full" {
		t.Errorf("err = %v, want the storage's error", err)
	}
	select {
	case <-ex.cancelled:
	default:
		t.Error("the exec was not cancelled")
	}
}

func TestRunCancelled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	st := newMem()
	_, err := runOnce(ctx, endlessExec{make(chan struct{})}, st, plainTarget())
	if !errors.Is(err, context.DeadlineExceeded) || len(st.files) != 0 {
		t.Errorf("err = %v, files = %v", err, st.files)
	}
}

func TestMarkedWriter(t *testing.T) {
	const marker = "end-0123:"
	// Output that contains the beginning of the marker, in all chunk sizes.
	output := "data end-0123 end-0 " + strings.Repeat("y", 50) + "end-"
	for size := 1; size <= 80; size++ {
		var got bytes.Buffer
		ends := 0
		w := &markedWriter{dst: &got, marker: marker, onEnd: func() { ends++ }}
		for rest := output + marker + "042"; rest != ""; {
			n := min(size, len(rest))
			if _, err := io.WriteString(w, rest[:n]); err != nil {
				t.Fatal(err)
			}
			rest = rest[n:]
		}
		_, _ = io.WriteString(w, "late")
		if code, ended := w.exitCode(); got.String() != output || !ended || code != 42 || ends != 1 {
			t.Fatalf("chunks of %d: output %q, code %d, ended %v, %d calls", size, got.String(), code, ended, ends)
		}
	}
}

func TestPruneIncompleteUploads(t *testing.T) {
	old, young := now.Add(-49*time.Hour), now.Add(-47*time.Hour)
	st := newMem()
	st.files["postgres/p1"] = map[string][]byte{"backup-20261109000000.sql.gz.tmp": nil}
	st.files["postgres/p2"] = map[string][]byte{"backup-20261101000000.sql.gz.tmp": nil}
	st.modTimes = map[string]time.Time{
		"postgres/p1/backup-20261109000000.sql.gz.tmp": young,
		"postgres/p2/backup-20261101000000.sql.gz.tmp": old,
	}
	reset := func() {
		st.incomplete = map[string]time.Time{
			"postgres/old": old, "postgres/young": young, // in the file folder
			"postgres/p3/old": old, "postgres/p3/young": young, // a part without files
			"postgres/p3/deep/old": old, "other/old": old,
		}
	}
	// onlyAborted checks that exactly the upload path is gone.
	onlyAborted := func(name, path string) {
		t.Helper()
		if _, left := st.incomplete[path]; left || len(st.incomplete) != 5 {
			t.Errorf("%s: left %v, want all but %s", name, st.incomplete, path)
		}
	}

	r := newRunner(&fakeExec{}, st, &fakeHelpers{}, now)
	reset()
	if _, err := r.Prune(context.Background(), target(".sql")); err != nil {
		t.Fatal(err)
	}
	onlyAborted("single", "postgres/old")

	reset()
	if err := r.pruneParts(context.Background(), partsTarget(), r.Logger); err != nil {
		t.Fatal(err)
	}
	onlyAborted("parts", "postgres/p3/old")
	// The folder with an upload that may still be running stays.
	if _, ok := st.files["postgres/p1"]; !ok {
		t.Error("the folder with a young temporary file was removed")
	}
	if _, ok := st.files["postgres/p2"]; ok {
		t.Error("the folder with only a stale temporary file was kept")
	}

	// No permission to list uploads: only a warning.
	st.abortErr = errors.New("access denied")
	log := withLog(r)
	if _, err := r.Prune(context.Background(), target(".sql")); err != nil {
		t.Errorf("Prune: %v", err)
	}
	if !strings.Contains(log.String(), `level=WARN msg="cannot clean up interrupted uploads"`) {
		t.Errorf("no warning:\n%s", log)
	}
}

func TestInspectUnfinished(t *testing.T) {
	st := newMem()
	st.files["postgres"] = map[string][]byte{"a.sql.tmp": nil, "b.sql.tmp": nil}
	st.modTimes = map[string]time.Time{"postgres/a.sql.tmp": now.Add(-time.Hour), "postgres/b.sql.tmp": now.Add(-72 * time.Hour)}
	folders, err := newRunner(&fakeExec{}, st, &fakeHelpers{}, now).Inspect(context.Background(), target(".sql"))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, f := range folders[0].Files {
		got[f.Name] = f.Unfinished
	}
	if want := map[string]bool{"a.sql.tmp": true, "b.sql.tmp": false}; !reflect.DeepEqual(got, want) {
		t.Errorf("unfinished = %v, want %v", got, want)
	}
}

type fakeSidecars struct {
	names []string
	errs  []error
}

func (f *fakeSidecars) Run(_ context.Context, _ annotations.Target, name string, _ *slog.Logger, uploaded func(int64)) (sidecar.Result, error) {
	f.names = append(f.names, name)
	uploaded(40)
	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		return sidecar.Result{}, err
	}
	return sidecar.Result{Location: "mem:x", SizeBytes: 100}, nil
}

func TestRunSidecar(t *testing.T) {
	ex, h := &fakeExec{}, &fakeHelpers{}
	side := &fakeSidecars{errs: []error{errors.New("boom")}}
	r := newRunner(ex, newMem(), h, now)
	r.Sidecars = side
	tg := target(".archive")
	tg.Mode, tg.ExternalImage = annotations.ModeSidecar, "mongo:8"
	tracker := progress.New()
	res, err := r.Run(context.Background(), tg, tracker)
	if err != nil || res.SizeBytes != 100 || res.Files != 1 || res.Location != "mem:x" {
		t.Fatalf("Run = %+v, %v", res, err)
	}
	if want := "backup-20261110013000.archive.gz"; len(side.names) != 2 || side.names[1] != want {
		t.Errorf("names = %v, want a retry with %s", side.names, want)
	}
	if len(ex.calls) != 0 || len(h.created) != 0 {
		t.Errorf("exec %v, helpers %v; want none", ex.calls, h.created)
	}
	if got, _ := tracker.Snapshot(); got != (progress.Snapshot{UploadedBytes: 100, FilesUploaded: 1}) {
		t.Errorf("progress = %+v", got)
	}
}
