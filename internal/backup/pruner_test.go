package backup

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"oap-backup/internal/annotations"
)

// withLog makes r log into the returned buffer.
func withLog(r *Runner) *bytes.Buffer {
	var buf bytes.Buffer
	r.Logger = slog.New(slog.NewTextHandler(&buf, nil))
	return &buf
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

	r := newRunner(&fakeSidecars{}, st, now)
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
	folders, err := newRunner(&fakeSidecars{}, st, now).Inspect(context.Background(), target(".sql"))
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

func TestPruneWarnsAboutTemporaryFiles(t *testing.T) {
	st := newMem()
	st.files["postgres"] = map[string][]byte{
		"backup-20261101000000.sql.gz":     nil,
		"backup-20261102000000.sql.gz.tmp": nil, // interrupted upload
		"backup-20261109000000.sql.gz.tmp": nil, // may still be uploading
		"backup-20261103000000.sql.gz.tmp": nil, // unknown age
		"notes.txt":                        nil,
	}
	st.modTimes = map[string]time.Time{
		"postgres/backup-20261102000000.sql.gz.tmp": now.Add(-49 * time.Hour),
		"postgres/backup-20261109000000.sql.gz.tmp": now.Add(-47 * time.Hour),
	}
	r := newRunner(&fakeSidecars{}, st, now)
	log := withLog(r)
	res, err := r.Prune(context.Background(), target(".sql"))
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	want := []string{"backup-20261101000000.sql.gz", "backup-20261103000000.sql.gz.tmp", "backup-20261109000000.sql.gz.tmp"}
	if got := st.names("postgres"); !reflect.DeepEqual(got, want) || len(res.Deleted) != 2 || len(res.Unfinished) != 2 {
		t.Errorf("files = %v, result = %+v", got, res)
	}
	out := log.String()
	// Warnings for the stale temporary file and the one of unknown age; the
	// foreign file is pruned as before.
	if !strings.Contains(out, `level=WARN msg="found a temporary file of an interrupted upload, deleting it" target=db/pg-0 folder=postgres file=backup-20261102000000.sql.gz.tmp`) {
		t.Errorf("no warning for the temporary file:\n%s", out)
	}
	if strings.Count(out, "level=WARN") != 2 || !strings.Contains(out, "temporary file of unknown age") {
		t.Errorf("want exactly two warnings:\n%s", out)
	}

	// A target whose own extension is .tmp: these are its backups.
	st.files["postgres"] = map[string][]byte{"backup-20261101000000.tmp": nil}
	log.Reset()
	tg := target(".tmp")
	tg.Compression = annotations.None
	if res, err := r.Prune(context.Background(), tg); err != nil || len(res.Deleted) != 0 || strings.Contains(log.String(), "level=WARN") {
		t.Errorf(".tmp extension: deleted = %v, err = %v, log:\n%s", res.Deleted, err, log.String())
	}
}
