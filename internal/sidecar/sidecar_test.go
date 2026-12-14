package sidecar

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"oap-backup/internal/config"
	"oap-backup/internal/pipeline"
	"oap-backup/internal/storage"
)

type memStore struct {
	storage.Storage
	stored map[string]string
	// fail has uploads fail, by "<dir>/<name>", after the first bytes.
	fail map[string]bool
}

func (m *memStore) Upload(_ context.Context, dir, name string, body io.Reader, progress func(int64)) (string, int64, error) {
	if m.fail[dir+"/"+name] {
		_, _ = body.Read(make([]byte, 1))
		return "", 0, errors.New("disk full")
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return "", 0, err
	}
	progress(int64(len(data)))
	m.stored[dir+"/"+name] = string(data)
	return "mem:" + name, int64(len(data)), nil
}

// The pipe is an ordinary file here: what matters is the exit code.
func TestUpload(t *testing.T) {
	cfg := config.Config{Storage: config.StorageFTP, FTP: config.FTP{Addr: "ftp:21", Timeout: time.Second}}
	args := Args(cfg, pipeline.File{Dir: "db/mongo", Name: "backup-1.archive"})[1:]
	for name, tc := range map[string]struct{ exit, want string }{
		"success":       {"0\n", ""},
		"command fails": {"2\n", "backup command exited with code 2"},
		"killed":        {"", "did not report its exit code"},
		"half written":  {"0", "did not report its exit code"},
		"garbage":       {"x\n", "the exit code of the backup command is"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			write := func(file, data string) {
				if err := os.WriteFile(filepath.Join(dir, file), []byte(data), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			write(DumpPipe, "dump-data")
			write(ExitFile, tc.exit)
			st := &memStore{stored: map[string]string{}}
			u := uploader{dir: dir, stdout: io.Discard, store: st, poll: 20 * time.Millisecond, exitTimeout: 50 * time.Millisecond, report: time.Hour}
			res, err := u.run(context.Background(), args, func(string) string { return "" })
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) || len(st.stored) != 0 {
					t.Errorf("err = %v, stored = %v; want %q and nothing stored", err, st.stored, tc.want)
				}
				return
			}
			if err != nil || res.SizeBytes != 9 || st.stored["db/mongo/backup-1.archive"] != "dump-data" {
				t.Errorf("run = %+v, %v; stored = %v", res, err, st.stored)
			}
		})
	}
}

func TestArgsRoundTrip(t *testing.T) {
	cfg := config.Config{Storage: config.StorageS3, S3: config.S3{Endpoint: "e", Bucket: "b", AccessKey: "ak", SecretKey: "sk", PartSize: 16 << 20}}
	file := pipeline.File{Dir: "d", Name: "n", Codec: "zstd", Level: 7}
	args := Args(cfg, file)
	if strings.Contains(strings.Join(args, " "), "sk") || args[0] != Command {
		t.Errorf("args = %v", args)
	}
	secrets := cfg.StorageSecrets()
	gotCfg, gotFile, err := parseArgs(args[1:], func(k string) string { return secrets[k] })
	if err != nil || gotCfg.S3 != cfg.S3 || gotFile != file {
		t.Errorf("parseArgs = %+v, %+v, %v", gotCfg, gotFile, err)
	}
}

func TestReportProgress(t *testing.T) {
	var out bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	u := uploader{stdout: &out, report: time.Millisecond}
	var sent atomic.Int64
	sent.Store(5)
	u.reportProgress(ctx, &sent)
	if out.String() != "{\"uploaded_bytes\":5}\n" {
		t.Errorf("log = %q, want one line as long as nothing changes", out.String())
	}
}

// Kubernetes cuts a longer message, which then is no JSON any more.
func TestTerminationMessage(t *testing.T) {
	var res Result
	set := func(text string) any { res.Error = text; return res }
	for name, text := range map[string]string{"plain": strings.Repeat("x", 10_000), "escaped": strings.Repeat("<\x01", 5_000)} {
		message := terminationMessage(errors.New(text), set)
		var got Result
		if err := json.Unmarshal(message, &got); err != nil || len(message) > maxMessage || len(got.Error) < 100 || !strings.HasSuffix(got.Error, "...") {
			t.Errorf("%s: %d bytes, %v: %.80s", name, len(message), err, message)
		}
	}
	if got := string(terminationMessage(nil, func(text string) any { return Result{SizeBytes: 5, Error: text} })); got != `{"size_bytes":5}` {
		t.Errorf("message = %s", got)
	}
}
