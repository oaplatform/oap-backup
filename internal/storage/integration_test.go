//go:build integration

// Integration tests against real servers. See README "Development" for how
// to start them:
//
//	OAP_TEST_FTP_ADDR=localhost:21 OAP_TEST_FTP_USER=one OAP_TEST_FTP_PASSWORD=1234 \
//	OAP_TEST_S3_ENDPOINT=localhost:9000 \
//	go test -tags integration ./internal/storage/
package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"reflect"
	"sort"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"oap-backup/internal/config"
)

func exercise(t *testing.T, s Storage) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	dir := "it-" + time.Now().UTC().Format("20060102150405") + "/nested/pg"
	names, err := s.List(ctx, dir)
	if err != nil || len(names) != 0 {
		t.Fatalf("List(missing) = %v, %v; want empty, nil", names, err)
	}

	for _, n := range []string{"backup-1.sql.gz", "backup-2.sql.gz"} {
		var sent int64
		loc, size, err := s.Upload(ctx, dir, n, strings.NewReader("backup-bytes"), func(n int64) { sent += n })
		if err != nil {
			t.Fatalf("Upload %s: %v", n, err)
		}
		if size != int64(len("backup-bytes")) {
			t.Errorf("Upload %s = %d bytes, want %d", n, size, len("backup-bytes"))
		}
		if sent != int64(len("backup-bytes")) {
			t.Errorf("Upload %s reported %d bytes sent, want %d", n, sent, len("backup-bytes"))
		}
		t.Logf("uploaded %s", loc)
	}
	names, err = s.List(ctx, dir)
	sort.Strings(names)
	if err != nil || !reflect.DeepEqual(names, []string{"backup-1.sql.gz", "backup-2.sql.gz"}) {
		t.Fatalf("List = %v, %v", names, err)
	}
	if err := s.Delete(ctx, dir, "backup-1.sql.gz"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	names, err = s.List(ctx, dir)
	if err != nil || !reflect.DeepEqual(names, []string{"backup-2.sql.gz"}) {
		t.Fatalf("List after delete = %v, %v", names, err)
	}

	files, err := s.ListFiles(ctx, dir)
	if err != nil || len(files) != 1 || files[0].Name != "backup-2.sql.gz" || files[0].Size != int64(len("backup-bytes")) {
		t.Fatalf("ListFiles = %+v, %v", files, err)
	}
	if age := time.Since(files[0].ModTime); age < -time.Hour || age > 24*time.Hour {
		t.Errorf("ListFiles ModTime = %s, want about now", files[0].ModTime)
	}
	if files, err := s.ListFiles(ctx, dir+"/missing"); err != nil || len(files) != 0 {
		t.Fatalf("ListFiles(missing) = %v, %v; want empty, nil", files, err)
	}

	// A nil progress callback is allowed.
	if _, _, err := s.Upload(ctx, dir, "backup-2.sql.gz", strings.NewReader("backup-bytes"), nil); err != nil {
		t.Fatalf("Upload without progress: %v", err)
	}

	// Uploading the same name again replaces the file, and no temporary
	// file (FTP uploads as <name>.tmp and renames) is left behind.
	if _, _, err := s.Upload(ctx, dir, "backup-2.sql.gz", strings.NewReader("backup-bytes, second version"), nil); err != nil {
		t.Fatalf("Upload over an existing file: %v", err)
	}
	files, err = s.ListFiles(ctx, dir)
	if err != nil || len(files) != 1 || files[0].Name != "backup-2.sql.gz" || files[0].Size != int64(len("backup-bytes, second version")) {
		t.Fatalf("after re-upload ListFiles = %+v, %v; want only the new backup-2.sql.gz", files, err)
	}

	failedUploads(t, ctx, s, dir)

	// Folders: dir's parent holds exactly one folder; an emptied folder can
	// be removed and is then no longer listed.
	parent, base := path.Split(dir)
	parent = strings.TrimSuffix(parent, "/")
	dirs, err := s.ListDirs(ctx, parent)
	if err != nil || !reflect.DeepEqual(dirs, []string{base}) {
		t.Fatalf("ListDirs(%s) = %v, %v; want [%s]", parent, dirs, err, base)
	}
	if dirs, err := s.ListDirs(ctx, dir+"/missing"); err != nil || len(dirs) != 0 {
		t.Fatalf("ListDirs(missing) = %v, %v; want empty, nil", dirs, err)
	}
	if err := s.Delete(ctx, dir, "backup-2.sql.gz"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := s.RemoveDir(ctx, dir); err != nil {
		t.Fatalf("RemoveDir: %v", err)
	}
	if dirs, err := s.ListDirs(ctx, parent); err != nil || len(dirs) != 0 {
		t.Fatalf("ListDirs after RemoveDir = %v, %v; want empty, nil", dirs, err)
	}

	// A cancelled context aborts operations.
	cctx, ccancel := context.WithCancel(ctx)
	ccancel()
	if _, err := s.List(cctx, dir); err == nil {
		t.Error("List with cancelled context succeeded")
	}
}

// failedUploads checks that an upload whose data ends with an error, or that
// is cancelled, leaves nothing behind and keeps the existing file.
func failedUploads(t *testing.T, ctx context.Context, s Storage, dir string) {
	t.Helper()
	before, err := s.ListFiles(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	unchanged := func(what string) {
		t.Helper()
		after, err := s.ListFiles(ctx, dir)
		if err != nil || len(after) != len(before) || after[0].Name != before[0].Name || after[0].Size != before[0].Size {
			t.Errorf("%s: files = %+v, %v; want %+v", what, after, err, before)
		}
		left, err := s.AbortIncomplete(ctx, dir, time.Now().Add(time.Hour), func(string) bool { return true })
		if err != nil || len(left) != 0 {
			t.Errorf("%s: unfinished uploads %v, %v; want none", what, left, err)
		}
	}

	broken := errors.New("the command failed")
	for _, size := range []int{0, 1000, 12 << 20} { // the last one is more than two S3 parts
		body := io.MultiReader(bytes.NewReader(make([]byte, size)), iotest.ErrReader(broken))
		if _, _, err := s.Upload(ctx, dir, "backup-2.sql.gz", body, nil); !errors.Is(err, broken) {
			t.Errorf("Upload of a body that fails after %d bytes: err = %v", size, err)
		}
		unchanged(fmt.Sprintf("failure after %d bytes", size))
	}

	cctx, cancel := context.WithCancel(ctx)
	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write(make([]byte, 6<<20))
		cancel()
		_ = pw.CloseWithError(cctx.Err())
	}()
	if _, _, err := s.Upload(cctx, dir, "backup-3.sql.gz", pr, nil); err == nil {
		t.Error("cancelled Upload succeeded")
	}
	unchanged("cancelled")

	if _, size, err := s.Upload(ctx, dir, "empty", strings.NewReader(""), nil); err != nil || size != 0 {
		t.Errorf("empty Upload = %d, %v", size, err)
	}
	if err := s.Delete(ctx, dir, "empty"); err != nil {
		t.Errorf("the empty file was not stored: %v", err)
	}
}

func TestFTPIntegration(t *testing.T) {
	addr := os.Getenv("OAP_TEST_FTP_ADDR")
	if addr == "" {
		t.Skip("OAP_TEST_FTP_ADDR not set")
	}
	exercise(t, NewFTP(config.FTP{
		Addr:     addr,
		User:     os.Getenv("OAP_TEST_FTP_USER"),
		Password: os.Getenv("OAP_TEST_FTP_PASSWORD"),
		Folder:   os.Getenv("OAP_TEST_FTP_FOLDER"),
		Timeout:  10 * time.Second,
	}))
}

func TestS3Integration(t *testing.T) {
	endpoint := os.Getenv("OAP_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("OAP_TEST_S3_ENDPOINT not set")
	}
	ak, sk := os.Getenv("OAP_TEST_S3_ACCESS_KEY"), os.Getenv("OAP_TEST_S3_SECRET_KEY")
	if ak == "" {
		ak, sk = "minioadmin", "minioadmin"
	}
	bucket := "oap-backup-it"
	mc, err := minio.New(endpoint, &minio.Options{Creds: credentials.NewStaticV4(ak, sk, "")})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if ok, err := mc.BucketExists(ctx, bucket); err != nil {
		t.Fatal(err)
	} else if !ok {
		if err := mc.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	s, err := NewS3(config.S3{Endpoint: endpoint, Bucket: bucket, Prefix: "prod", Insecure: true, AccessKey: ak, SecretKey: sk, PartSize: 5 << 20})
	if err != nil {
		t.Fatal(err)
	}
	exercise(t, s)
	abortIncomplete(t, ctx, s)
}

// abortIncomplete leaves multipart uploads behind, as a killed oap-backup
// does, and cleans them up.
func abortIncomplete(t *testing.T, ctx context.Context, s *S3) {
	t.Helper()
	dir := "it-mp-" + time.Now().UTC().Format("20060102150405")
	for _, key := range []string{"a", "p1/b", "p1/deep/c"} {
		id, err := minio.Core{Client: s.client}.NewMultipartUpload(ctx, s.cfg.Bucket, s.key(dir, key), minio.PutObjectOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := (minio.Core{Client: s.client}).PutObjectPart(ctx, s.cfg.Bucket, s.key(dir, key), id, 1,
			strings.NewReader("part"), 4, minio.PutObjectPartOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	all := func(string) bool { return true }
	if len(uploads(ctx, s, s.key(dir, "")+"/")) == 0 && len(uploads(ctx, s, s.key(dir, "a"))) == 1 {
		// MinIO finds unfinished uploads by their exact key only, so there is
		// nothing for AbortIncomplete to see. It drops them itself after a day.
		for _, key := range []string{"a", "p1/b", "p1/deep/c"} {
			_ = s.client.RemoveIncompleteUpload(ctx, s.cfg.Bucket, s.key(dir, key))
		}
		t.Log("the server does not list unfinished uploads by prefix, AbortIncomplete not tested")
		return
	}
	check := func(what string, before time.Time, match func(string) bool, want ...string) {
		t.Helper()
		got, err := s.AbortIncomplete(ctx, dir, before, match)
		sort.Strings(got)
		if err != nil || strings.Join(got, " ") != strings.Join(want, " ") {
			t.Errorf("%s: aborted %v, %v; want %v", what, got, err, want)
		}
	}
	later := time.Now().Add(time.Hour)
	check("too young", time.Now().Add(-time.Hour), all)
	check("one selected", later, func(p string) bool { return p == "p1/b" }, "p1/b")
	check("the rest", later, all, "a", "p1/deep/c")
	check("none left", later, all)
}

func uploads(ctx context.Context, s *S3, prefix string) (keys []string) {
	for up := range s.client.ListIncompleteUploads(ctx, s.cfg.Bucket, prefix, true) {
		if up.Err == nil {
			keys = append(keys, up.Key)
		}
	}
	return keys
}
