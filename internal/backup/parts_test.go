package backup

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"oap-backup/internal/annotations"
	"oap-backup/internal/metrics"
	"oap-backup/internal/progress"
	"oap-backup/internal/sidecar"
)

func partsTarget() annotations.Target {
	tg := target(".sql")
	tg.Parts = true
	tg.PartsCommand = "list-parts"
	tg.Command = "pg_dump -t {PART_ID}"
	return tg
}

// lists has the parts command print output.
func lists(t *testing.T, output string) func([]sidecar.StoredPart) []annotations.Part {
	parts, err := annotations.ParsePartList(output)
	if err != nil {
		t.Fatal(err)
	}
	return func([]sidecar.StoredPart) []annotations.Part { return parts }
}

func TestRunParts(t *testing.T) {
	st := newMem()
	st.files["postgres/p1"] = map[string][]byte{"backup-20261101000000.sql.gz": nil}
	st.files["postgres/p2"] = map[string][]byte{
		"backup-20261101000000.sql.gz": nil,
		"backup-20261102000000.sql.gz": nil,
		"notes.txt":                    nil,
	}
	st.files["postgres/gone"] = map[string][]byte{"backup-20261001000000.sql.gz": nil}
	st.files["postgres/empty"] = map[string][]byte{}
	st.files["postgres/not a part"] = map[string][]byte{"x": nil}
	st.files["postgres"] = map[string][]byte{"root-file": nil}
	side := &fakeSidecars{dump: "x", list: lists(t, "p1=SKIP\np2=20261105101500\np3=20261106000000")}

	res, err := newRunner(side, st, now).Run(context.Background(), partsTarget(), nil)
	if err != nil || res != (Result{SizeBytes: 2, Files: 2}) {
		t.Fatalf("Run = %+v, %v", res, err)
	}
	// Sorted, with the newest backup of each; foreign folders are no parts.
	want := [][]sidecar.StoredPart{{{ID: "empty"}, {ID: "gone", MT: "20261001000000"}, {ID: "p1", MT: "20261101000000"}, {ID: "p2", MT: "20261102000000"}}}
	if !reflect.DeepEqual(side.stored, want) {
		t.Errorf("stored parts = %v\nwant %v", side.stored, want)
	}

	// p2: pruned to keep-last 2, stray file removed.
	if want := []string{"backup-20261102000000.sql.gz", "backup-20261105101500.sql.gz"}; !reflect.DeepEqual(st.names("postgres/p2"), want) {
		t.Errorf("p2 = %v, want %v", st.names("postgres/p2"), want)
	}
	// Unchanged and gone parts keep their backups.
	if len(st.names("postgres/p1")) != 1 || len(st.names("postgres/gone")) != 1 {
		t.Errorf("p1 = %v, gone = %v; want untouched", st.names("postgres/p1"), st.names("postgres/gone"))
	}
	// The empty part folder is removed; foreign folders and root files are not touched.
	if _, ok := st.files["postgres/empty"]; ok {
		t.Error("empty part folder must be removed")
	}
	if len(st.names("postgres/not a part")) != 1 || len(st.names("postgres")) != 1 {
		t.Error("non-part folder and root files must be untouched")
	}
}

// A retry reads the storage again, so it only has to back up what failed.
func TestRunPartsRetryAfterPartFailure(t *testing.T) {
	st := newMem()
	side := &fakeSidecars{dump: "x", failParts: map[string]bool{"a": true}}
	all := lists(t, "a=20261105000000\nb=20261105000000")(nil)
	side.list = func(stored []sidecar.StoredPart) []annotations.Part {
		out := append([]annotations.Part(nil), all...)
		for i := range out {
			for _, s := range stored {
				out[i].Skip = out[i].Skip || s.ID == out[i].ID
			}
		}
		return out
	}
	if _, err := newRunner(side, st, now).Run(context.Background(), partsTarget(), nil); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := []string{"a", "b", "a"}; !reflect.DeepEqual(side.backedUp, want) {
		t.Errorf("backed up %v, want %v", side.backedUp, want)
	}
	if want := [][]sidecar.StoredPart{nil, {{ID: "b", MT: "20261105000000"}}}; !reflect.DeepEqual(side.stored, want) {
		t.Errorf("stored parts = %v, want %v", side.stored, want)
	}
}

func TestInspect(t *testing.T) {
	st := newMem()
	st.files["postgres"] = map[string][]byte{
		"backup-20261101000000.sql.gz":  []byte("12345"),
		"backup-20261102000000.sql.zst": []byte("123"),
		"notes.txt":                     []byte("1"),
	}
	st.files["postgres/p1"] = map[string][]byte{"backup-20261103000000.sql.gz": []byte("12")}
	st.files["postgres/p2"] = map[string][]byte{}
	st.files["postgres/not a part"] = map[string][]byte{"x": nil}
	r := newRunner(&fakeSidecars{}, st, now)

	folders, err := r.Inspect(context.Background(), target(".sql"))
	if err != nil || len(folders) != 1 {
		t.Fatalf("Inspect = %+v, %v", folders, err)
	}
	f := folders[0]
	if f.Part != "" || f.Folder != "postgres" || len(f.Files) != 3 {
		t.Fatalf("folder = %+v", f)
	}
	// Newest backup first; the foreign file is flagged.
	if f.Files[0].Name != "notes.txt" || f.Files[0].Backup || f.Files[0].Timestamp != nil {
		t.Errorf("files[0] = %+v", f.Files[0])
	}
	if b := f.Files[1]; b.Name != "backup-20261102000000.sql.zst" || !b.Backup || b.SizeBytes != 3 ||
		b.Timestamp == nil || annotations.FormatTimestamp(*b.Timestamp) != "20261102000000" {
		t.Errorf("files[1] = %+v", b)
	}
	if b := f.Files[2]; b.Name != "backup-20261101000000.sql.gz" || b.SizeBytes != 5 {
		t.Errorf("files[2] = %+v", b)
	}

	folders, err = r.Inspect(context.Background(), partsTarget())
	if err != nil || len(folders) != 2 {
		t.Fatalf("Inspect(parts) = %+v, %v", folders, err)
	}
	if folders[0].Part != "p1" || folders[0].Folder != "postgres/p1" || len(folders[0].Files) != 1 ||
		folders[1].Part != "p2" || len(folders[1].Files) != 0 {
		t.Errorf("parts = %+v", folders)
	}

	// Nothing on the storage yet.
	empty := newRunner(&fakeSidecars{}, newMem(), now)
	if folders, err := empty.Inspect(context.Background(), partsTarget()); err != nil || folders == nil || len(folders) != 0 {
		t.Errorf("Inspect(empty parts) = %#v, %v", folders, err)
	}
}

func TestRunPartsMetrics(t *testing.T) {
	st := newMem()
	st.files["postgres/gone"] = map[string][]byte{"backup-20261001000000.sql.gz": nil}
	st.files["postgres/empty"] = map[string][]byte{}
	side := &fakeSidecars{dump: "x", list: lists(t, "a=20261105000000\nb=20261105000000\nc=SKIP"), failParts: map[string]bool{"b": true}}
	r := newRunner(side, st, now)
	r.Retries = 0
	r.Metrics = metrics.New()
	if _, err := r.Run(context.Background(), partsTarget(), nil); err == nil {
		t.Fatal("want error: part b fails")
	}

	m := r.Metrics
	check := func(name string, got, want float64) {
		t.Helper()
		if got != want {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	checkParts := func() {
		t.Helper()
		check("parts changed", testutil.ToFloat64(m.Parts.WithLabelValues("db", "postgres", metrics.PartChanged)), 2)
		check("parts unchanged", testutil.ToFloat64(m.Parts.WithLabelValues("db", "postgres", metrics.PartUnchanged)), 1)
		// "gone" and "empty" are stored but no longer listed.
		check("parts gone", testutil.ToFloat64(m.Parts.WithLabelValues("db", "postgres", metrics.PartGone)), 2)
	}
	checkParts()
	check("part backups ok", testutil.ToFloat64(m.PartBackups.WithLabelValues("db", "postgres", metrics.ResultSuccess)), 1)
	check("part backups failed", testutil.ToFloat64(m.PartBackups.WithLabelValues("db", "postgres", metrics.ResultFailure)), 1)
	// After pruning: a and gone remain, the empty folder was removed.
	check("parts stored", testutil.ToFloat64(m.PartsStored.WithLabelValues("db", "postgres")), 2)
	check("part folders pruned", testutil.ToFloat64(m.PartFoldersPruned.WithLabelValues("db", "postgres")), 1)
	check("runs failed", testutil.ToFloat64(m.Runs.WithLabelValues("db", "postgres", metrics.ResultFailure)), 1)

	// A run that did not get to the list says nothing about the parts.
	side.errs = []error{errors.New("no such image")}
	_, _ = r.Run(context.Background(), partsTarget(), nil)
	checkParts()
}

func TestRunPartsLogAndProgress(t *testing.T) {
	side := &fakeSidecars{dump: strings.Repeat("x", 2048), list: lists(t, "a=20261105000000\nb=20261105000000\nc=20261105000000"),
		failParts: map[string]bool{"b": true}}
	r := newRunner(side, newMem(), now)
	r.Retries = 0
	log := withLog(r)
	tracker := progress.New()
	tg := partsTarget()
	tg.Compression = annotations.None
	if _, err := r.Run(context.Background(), tg, tracker); err == nil || err.Error() != "part b: exit code 1" {
		t.Fatalf("err = %v", err)
	}
	// What b sent before it failed does not count.
	if got, _ := tracker.Snapshot(); got != (progress.Snapshot{UploadedBytes: 4096, FilesUploaded: 2}) {
		t.Errorf("progress = %+v", got)
	}
	for _, want := range []string{
		`msg="running parts command" target=db/pg-0 folder=postgres image=postgres:17 command=list-parts`,
		`msg="running backup command" target=db/pg-0 folder=postgres part=a command="pg_dump -t a" dir=postgres/a file=backup-20261105000000.sql`,
		`msg="part backup complete" target=db/pg-0 folder=postgres part=a file=backup-20261105000000.sql size="2.0 KiB"`,
		`level=ERROR msg="part backup failed" target=db/pg-0 folder=postgres part=b error="exit code 1"`,
	} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("log does not contain %q:\n%s", want, log)
		}
	}

	// A script only by reference.
	tg.Command, tg.CommandFrom = "", annotations.Ref{Kind: annotations.RefSecret, Name: "s", Field: "dump.sh"}
	log.Reset()
	_, _ = r.Run(context.Background(), tg, nil)
	if want := `part=a command="secret s/dump.sh"`; !strings.Contains(log.String(), want) {
		t.Errorf("log does not contain %q:\n%s", want, log)
	}
}
