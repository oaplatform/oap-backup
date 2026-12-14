package sidecar

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"oap-backup/internal/config"
)

var testConfig = config.Config{Storage: config.StorageFTP, FTP: config.FTP{Addr: "ftp:21", Timeout: time.Second}}

func testJob() PartsJob {
	return PartsJob{
		Dir: "db/ch", Suffix: ".tar", Timeout: time.Minute,
		PartsCommand: Script{Text: "list"}, Command: Script{Text: "dump {PART_ID}"},
		Stored: []StoredPart{{"a", "20261101000000"}, {"old", "20261001000000"}, {"empty", ""}},
	}
}

// ran is what a command leaves; no exit code means that it was killed.
type ran struct{ out, exit string }

// partsUploader runs no commands: the files of each are there from the start.
// scripts records them.
func partsUploader(t *testing.T, commands map[string]ran) (u uploader, st *memStore, log *bytes.Buffer, scripts *[]string) {
	st = &memStore{stored: map[string]string{}, fail: map[string]bool{}}
	log, scripts = &bytes.Buffer{}, &[]string{}
	dir := t.TempDir()
	u = uploader{dir: dir, stdout: log, store: st, poll: time.Millisecond, exitTimeout: 20 * time.Millisecond, report: time.Hour}
	u.start = func(script, what string) (*output, error) {
		*scripts = append(*scripts, script)
		c, ok := commands[script]
		if !ok {
			return nil, fmt.Errorf("unexpected command %q", script)
		}
		base := filepath.Join(dir, fmt.Sprint(len(*scripts)))
		if err := errors.Join(os.WriteFile(base+"out", []byte(c.out), 0o600), os.WriteFile(base+"exit", []byte(c.exit), 0o600)); err != nil {
			t.Fatal(err)
		}
		return u.output(what, base+"out", base+"exit"), nil
	}
	return u, st, log, scripts
}

func runJob(u uploader, j PartsJob) (PartsResult, error) {
	return u.runParts(context.Background(), PartsArgs(testConfig, j)[1:], func(string) string { return "" })
}

func events(t *testing.T, log *bytes.Buffer) []Event {
	t.Helper()
	var out []Event
	for _, line := range strings.Split(strings.TrimSpace(log.String()), "\n") {
		var e Event
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("%q: %v", line, err)
		}
		out = append(out, e)
	}
	return out
}

func TestRunParts(t *testing.T) {
	u, st, log, scripts := partsUploader(t, map[string]ran{
		"list":   {"# parts\na=SKIP\nb=20261105101500\nc=20261106000000\nd=20261107000000\n", "0\n"},
		"dump b": {"data-b", "0\n"},
		"dump c": {"half", "3\n"},
		"dump d": {"data-dd", "0\n"},
	})
	res, err := runJob(u, testJob())
	if err == nil || err.Error() != "part c: backup command exited with code 3" {
		t.Errorf("err = %v", err)
	}
	if want := (PartsResult{Listed: true, Changed: 3, Unchanged: 1, Gone: 2, Uploaded: 2, Failed: 1, SizeBytes: 13}); res != want {
		t.Errorf("result = %+v, want %+v", res, want)
	}
	// The part that failed does not stop the next one, and is not stored.
	if want := map[string]string{"db/ch/b/backup-20261105101500.tar": "data-b", "db/ch/d/backup-20261107000000.tar": "data-dd"}; !reflect.DeepEqual(st.stored, want) {
		t.Errorf("stored = %v", st.stored)
	}
	if want := []string{"list", "dump b", "dump c", "dump d"}; !reflect.DeepEqual(*scripts, want) {
		t.Errorf("commands = %q", *scripts)
	}
	want := []Event{
		{Event: EventGone, Part: "old", LastBackup: "20261001000000"},
		{Event: EventGone, Part: "empty"},
		{Event: EventListed, Changed: 3, Unchanged: 1, Gone: 2},
		{Event: EventPartStart, Part: "b", File: "backup-20261105101500.tar"},
		{Event: EventPartDone, Part: "b", File: "backup-20261105101500.tar", Location: "mem:backup-20261105101500.tar", SizeBytes: 6},
		{Event: EventPartStart, Part: "c", File: "backup-20261106000000.tar"},
		{Event: EventPartFailed, Part: "c", File: "backup-20261106000000.tar", Error: "backup command exited with code 3"},
		{Event: EventPartStart, Part: "d", File: "backup-20261107000000.tar"},
		{Event: EventPartDone, Part: "d", File: "backup-20261107000000.tar", Location: "mem:backup-20261107000000.tar", SizeBytes: 7},
	}
	if got := events(t, log); !reflect.DeepEqual(got, want) {
		t.Errorf("events = %+v\nwant %+v", got, want)
	}
}

// Without a complete list nothing may be backed up, and no part is "gone".
func TestRunPartsBadList(t *testing.T) {
	for name, tc := range map[string]struct {
		list ran
		want string
	}{
		"fails":         {ran{"b=20261105000000\n", "4\n"}, "parts command exited with code 4"},
		"killed":        {ran{"b=20261105000000\n", ""}, "parts command ended, but the command did not report its exit code"},
		"no value":      {ran{"p1\n", "0\n"}, "parts command output: line 1"},
		"bad timestamp": {ran{"p1=2026-11-05\n", "0\n"}, "parts command output: line 1"},
		"bad id":        {ran{"../p1=SKIP\n", "0\n"}, "parts command output: line 1"},
		"duplicate":     {ran{"p1=SKIP\np1=20261105000000\n", "0\n"}, "parts command output: line 2"},
		"too long":      {ran{strings.Repeat("#", maxPartsOutput+1), "0\n"}, "output is larger than"},
	} {
		t.Run(name, func(t *testing.T) {
			u, st, log, scripts := partsUploader(t, map[string]ran{"list": tc.list})
			res, err := runJob(u, testJob())
			if err == nil || !strings.Contains(err.Error(), tc.want) || res != (PartsResult{}) {
				t.Errorf("result = %+v, err = %v, want %q", res, err, tc.want)
			}
			if len(*scripts) != 1 || len(st.stored) != 0 || log.Len() != 0 {
				t.Errorf("commands = %q, stored = %v, log = %s", *scripts, st.stored, log)
			}
		})
	}
}

// Nothing to do is a success.
func TestRunPartsNoneChanged(t *testing.T) {
	u, _, _, _ := partsUploader(t, map[string]ran{"list": {"a=SKIP\n", "0\n"}})
	if res, err := runJob(u, testJob()); err != nil || res != (PartsResult{Listed: true, Unchanged: 1, Gone: 2}) {
		t.Errorf("result = %+v, err = %v", res, err)
	}
}

// Once the other container does not answer, the next part would wait in vain.
func TestRunPartsGivesUp(t *testing.T) {
	u, st, _, scripts := partsUploader(t, map[string]ran{
		"list":   {"a=20261105000000\nb=20261105000000\nc=20261105000000\n", "0\n"},
		"dump a": {"half", ""},
	})
	res, err := runJob(u, testJob())
	if err == nil || !strings.Contains(err.Error(), "part a: the output of the backup command ended") ||
		!strings.Contains(err.Error(), "2 more changed parts were not backed up") {
		t.Errorf("err = %v", err)
	}
	if res.Failed != 1 || res.Uploaded != 0 || len(st.stored) != 0 || len(*scripts) != 2 {
		t.Errorf("result = %+v, stored = %v, commands = %q", res, st.stored, *scripts)
	}
}

func TestRunPartsScripts(t *testing.T) {
	dir := t.TempDir()
	write := func(name, text string) Script {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return Script{File: path}
	}
	j := testJob()
	j.PartsCommand = write("list", "list")
	j.Command = write("dump", "# {PART_ID}\ndump {PART_ID}")
	u, st, _, _ := partsUploader(t, map[string]ran{
		"list": {"b=20261105000000\n", "0\n"}, "# b\ndump b": {"x", "0\n"},
	})
	if _, err := runJob(u, j); err != nil || len(st.stored) != 1 {
		t.Errorf("err = %v, stored = %v", err, st.stored)
	}

	// Found before any command runs. The text may be a secret.
	for name, tc := range map[string]struct {
		script Script
		want   string
	}{
		"no placeholder": {write("all", "s3cret dump-everything"), "must contain {PART_ID}"},
		"empty":          {write("empty", " \n"), "the script of the backup command is empty"},
		"missing":        {Script{File: filepath.Join(dir, "nope")}, "reading the script of the backup command"},
	} {
		j.Command = tc.script
		u, _, _, scripts := partsUploader(t, nil)
		_, err := runJob(u, j)
		if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "s3cret") || len(*scripts) != 0 {
			t.Errorf("%s: err = %v, want %q; commands = %q", name, err, tc.want, *scripts)
		}
	}
}

func TestPartsArgsRoundTrip(t *testing.T) {
	j := testJob()
	j.Codec, j.Level, j.Timeout = "zstd", 7, 90*time.Minute
	j.PartsCommand, j.Command = Script{File: "/s/list"}, Script{Text: "multi\nline --x=\"y\" {PART_ID}"}
	args := PartsArgs(testConfig, j)
	if !IsCommand(args[0]) || args[0] == Command {
		t.Errorf("subcommand = %q", args[0])
	}
	_, got, err := parsePartsArgs(args[1:], func(string) string { return "" })
	if err != nil || !reflect.DeepEqual(got, j) {
		t.Errorf("parsePartsArgs = %+v, %v; want %+v", got, err, j)
	}
}
