package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"oap-backup/internal/annotations"
	"oap-backup/internal/progress"
	"oap-backup/internal/sidecar"
	"oap-backup/internal/storage"
)

type memStorage struct {
	mu      sync.Mutex
	files   map[string]map[string][]byte
	failDel map[string]bool
	// modTimes by "<dir>/<name>"; other files have none.
	modTimes map[string]time.Time
	// incomplete holds unfinished multipart uploads: start time by path.
	incomplete map[string]time.Time
	abortErr   error
}

func newMem() *memStorage {
	return &memStorage{files: map[string]map[string][]byte{}, failDel: map[string]bool{}}
}

func (m *memStorage) Upload(_ context.Context, dir, name string, body io.Reader, _ func(n int64)) (string, int64, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return "", 0, fmt.Errorf("put %s: %w", name, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.files[dir] == nil {
		m.files[dir] = map[string][]byte{}
	}
	m.files[dir][name] = data
	return "mem:" + dir + "/" + name, int64(len(data)), nil
}

func (m *memStorage) AbortIncomplete(_ context.Context, dir string, before time.Time, match func(string) bool) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for path, started := range m.incomplete {
		if rel, ok := strings.CutPrefix(path, dir+"/"); ok && started.Before(before) && match(rel) {
			delete(m.incomplete, path)
			out = append(out, rel)
		}
	}
	sort.Strings(out)
	return out, m.abortErr
}

func (m *memStorage) List(_ context.Context, dir string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for n := range m.files[dir] {
		out = append(out, n)
	}
	return out, nil
}

func (m *memStorage) ListFiles(_ context.Context, dir string) ([]storage.File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []storage.File
	for n, data := range m.files[dir] {
		out = append(out, storage.File{Name: n, Size: int64(len(data)), ModTime: m.modTimes[dir+"/"+n]})
	}
	return out, nil
}

func (m *memStorage) Delete(_ context.Context, dir, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failDel[name] {
		return errors.New("denied")
	}
	delete(m.files[dir], name)
	return nil
}

// ListDirs returns the folders directly inside dir, including empty ones
// (as on FTP) until RemoveDir removes them.
func (m *memStorage) ListDirs(_ context.Context, dir string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for d := range m.files {
		if name, ok := strings.CutPrefix(d, dir+"/"); ok && !strings.Contains(name, "/") {
			out = append(out, name)
		}
	}
	return out, nil
}

func (m *memStorage) RemoveDir(_ context.Context, dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.files[dir]) > 0 {
		return errors.New("directory not empty")
	}
	delete(m.files, dir)
	return nil
}

func (m *memStorage) names(dir string) []string {
	n, _ := m.List(context.Background(), dir)
	sort.Strings(n)
	return n
}

// fakeSidecars stands for the pods: it stores dump as every file.
type fakeSidecars struct {
	st   *memStorage
	dump string
	// errs are returned by successive runs; nil once exhausted.
	errs []error
	runs int

	// list returns the parts that the parts command prints.
	list func(stored []sidecar.StoredPart) []annotations.Part
	// stored records what every partitioned run got.
	stored [][]sidecar.StoredPart
	// failParts holds parts whose backup fails, once each.
	failParts map[string]bool
	backedUp  []string
}

func (f *fakeSidecars) nextErr() error {
	f.runs++
	if len(f.errs) == 0 {
		return nil
	}
	err := f.errs[0]
	f.errs = f.errs[1:]
	return err
}

func (f *fakeSidecars) Run(ctx context.Context, t annotations.Target, name string, _ *slog.Logger, uploaded func(int64)) (sidecar.Result, error) {
	uploaded(int64(len(f.dump) / 2))
	if err := f.nextErr(); err != nil {
		return sidecar.Result{}, err
	}
	loc, size, err := f.st.Upload(ctx, t.FileFolder, name, strings.NewReader(f.dump), nil)
	return sidecar.Result{Location: loc, SizeBytes: size}, err
}

func (f *fakeSidecars) RunParts(ctx context.Context, t annotations.Target, stored []sidecar.StoredPart, _ *slog.Logger, handle func(sidecar.Event)) (sidecar.PartsResult, error) {
	f.stored = append(f.stored, stored)
	if err := f.nextErr(); err != nil {
		return sidecar.PartsResult{}, err
	}
	res := sidecar.PartsResult{Listed: true}
	listed := map[string]bool{}
	var errs []error
	for _, p := range f.list(stored) {
		listed[p.ID] = true
		if p.Skip {
			res.Unchanged++
			continue
		}
		res.Changed++
		f.backedUp = append(f.backedUp, p.ID)
		name := t.FileName(p.Timestamp)
		handle(sidecar.Event{Event: sidecar.EventPartStart, Part: p.ID, File: name})
		half := int64(len(f.dump) / 2)
		handle(sidecar.Event{UploadedBytes: &half})
		if f.failParts[p.ID] {
			delete(f.failParts, p.ID)
			res.Failed++
			handle(sidecar.Event{Event: sidecar.EventPartFailed, Part: p.ID, File: name, Error: "exit code 1"})
			errs = append(errs, errors.New("part "+p.ID+": exit code 1"))
			continue
		}
		loc, size, _ := f.st.Upload(ctx, t.PartFolder(p.ID), name, strings.NewReader(f.dump), nil)
		res.Uploaded++
		res.SizeBytes += size
		handle(sidecar.Event{Event: sidecar.EventPartDone, Part: p.ID, File: name, Location: loc, SizeBytes: size})
	}
	for _, p := range stored {
		if !listed[p.ID] {
			res.Gone++
		}
	}
	return res, errors.Join(errs...)
}

func newRunner(side *fakeSidecars, st *memStorage, now time.Time) *Runner {
	side.st = st
	return &Runner{
		Sidecars: side, Storage: st,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Retries: 2, RetryDelay: time.Millisecond, BackupTimeout: time.Minute, StaleUploadAge: 48 * time.Hour,
		Now: func() time.Time { return now },
	}
}

func target(ext string) annotations.Target {
	return annotations.Target{
		Namespace: "db", Pod: "pg-0", Container: "postgres", Command: "pg_dumpall",
		FileFolder: "postgres", FileExtension: ext, RetentionKeepLast: 2, Schedule: "@daily",
		Compression: annotations.Gzip, ExternalImage: "postgres:17",
	}
}

var now = time.Date(2026, 11, 10, 1, 30, 0, 0, time.UTC)

func TestRun(t *testing.T) {
	// The first two attempts fail.
	side, st := &fakeSidecars{dump: "dump-data", errs: []error{errors.New("a"), errors.New("b")}}, newMem()
	r := newRunner(side, st, now)
	log := withLog(r)
	tracker := progress.New()
	res, err := r.Run(context.Background(), target(".sql"), tracker)
	want := Result{FileName: "backup-20261110013000.sql.gz", SizeBytes: 9, Location: "mem:postgres/backup-20261110013000.sql.gz", Files: 1}
	if err != nil || res != want || side.runs != 3 {
		t.Fatalf("Run = %+v, %v after %d runs", res, err, side.runs)
	}
	if got := st.names("postgres"); !reflect.DeepEqual(got, []string{want.FileName}) {
		t.Errorf("files = %v", got)
	}
	// Failed attempts do not count.
	if got, _ := tracker.Snapshot(); got != (progress.Snapshot{UploadedBytes: 9, FilesUploaded: 1}) {
		t.Errorf("progress = %+v", got)
	}
	// status --lines and run --wait rely on these.
	for _, want := range []string{
		`msg="running backup command" target=db/pg-0 folder=postgres image=postgres:17 command=pg_dumpall`,
		`msg="backup complete" target=db/pg-0 folder=postgres file=backup-20261110013000.sql.gz size="9 B"`,
	} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("log does not contain %q:\n%s", want, log)
		}
	}
}

func TestRunFailsAfterRetriesButStillPrunes(t *testing.T) {
	boom := errors.New("boom")
	side, st := &fakeSidecars{errs: []error{boom, boom, boom}}, newMem()
	st.files["postgres"] = map[string][]byte{
		"backup-20261101000000.sql.gz": nil,
		"backup-20261102000000.sql.gz": nil,
		"backup-20261103000000.sql.gz": nil,
	}
	if _, err := newRunner(side, st, now).Run(context.Background(), target(".sql"), nil); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if side.runs != 3 {
		t.Errorf("runs = %d, want 3", side.runs)
	}
	want := []string{"backup-20261102000000.sql.gz", "backup-20261103000000.sql.gz"}
	if got := st.names("postgres"); !reflect.DeepEqual(got, want) {
		t.Errorf("after prune = %v, want %v", got, want)
	}
}

// Backups made with another codec stay and count.
func TestRunCodecChanged(t *testing.T) {
	for codec, suffix := range map[string]string{"": ".sql", annotations.None: ".sql", annotations.Zstd: ".sql.zst"} {
		st := newMem()
		st.files["postgres"] = map[string][]byte{"backup-20261101000000.sql.gz": nil, "backup-20261102000000.sql.gz": nil}
		tg := target(".sql")
		tg.Compression = codec
		if _, err := newRunner(&fakeSidecars{dump: "x"}, st, now).Run(context.Background(), tg, nil); err != nil {
			t.Fatal(err)
		}
		if got, want := st.names("postgres"), []string{"backup-20261102000000.sql.gz", "backup-20261110013000" + suffix}; !reflect.DeepEqual(got, want) {
			t.Errorf("codec %q: files = %v, want %v", codec, got, want)
		}
	}
}

func TestPrune(t *testing.T) {
	st := newMem()
	st.files["postgres"] = map[string][]byte{
		"backup-20261103000000.sql.gz": nil,
		"backup-20261101000000.sql.gz": nil,
		"backup-20261104000000.sql.gz": nil,
		"backup-20261102000000.sql.gz": nil,
		"notes.txt":                    nil,
		"backup-20261105000000.sql":    nil,
	}
	st.files["other"] = map[string][]byte{"keep-me": nil}
	r := newRunner(&fakeSidecars{}, st, now)

	res, err := r.Prune(context.Background(), target(".sql"))
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	// The uncompressed file is a backup too (made without a codec), and it is
	// the newest one.
	if want := []string{"backup-20261104000000.sql.gz", "backup-20261105000000.sql"}; !reflect.DeepEqual(res.Kept, want) {
		t.Errorf("kept = %v, want %v", res.Kept, want)
	}
	if len(res.Deleted) != 4 {
		t.Errorf("deleted = %v, want 4", res.Deleted)
	}
	if got := st.names("postgres"); !reflect.DeepEqual(got, res.Kept) {
		t.Errorf("storage = %v", got)
	}
	if len(st.names("other")) != 1 {
		t.Error("other folder must be untouched")
	}

	// Missing folder: nothing to do.
	if res, err := r.Prune(context.Background(), annotations.Target{FileFolder: "nope", FileExtension: ".x", RetentionKeepLast: 1}); err != nil || len(res.Deleted) != 0 {
		t.Errorf("missing folder: res=%+v err=%v", res, err)
	}
}

func TestPruneContinuesOnDeleteError(t *testing.T) {
	st := newMem()
	st.files["postgres"] = map[string][]byte{"junk": nil, "other-junk": nil}
	st.failDel["junk"] = true
	res, err := newRunner(&fakeSidecars{}, st, now).Prune(context.Background(), target(".sql"))
	if err == nil {
		t.Fatal("want error")
	}
	if !reflect.DeepEqual(res.Deleted, []string{"other-junk"}) || !reflect.DeepEqual(st.names("postgres"), []string{"junk"}) {
		t.Errorf("deleted=%v remaining=%v", res.Deleted, st.names("postgres"))
	}
}
