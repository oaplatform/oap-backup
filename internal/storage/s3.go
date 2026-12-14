package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"oap-backup/internal/config"
)

// S3 stores backups in an S3-compatible bucket (AWS S3, MinIO, Ceph RGW,
// Hetzner/Wasabi/...). Objects are keyed <s3_prefix>/<dir>/<name>.
type S3 struct {
	client *minio.Client
	cfg    config.S3
}

// NewS3 returns an S3 storage for cfg. With no static keys configured,
// credentials come from the standard AWS environment variables or the
// instance/pod IAM role.
func NewS3(cfg config.S3) (*S3, error) {
	creds := credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, "")
	if cfg.AccessKey == "" && cfg.SecretKey == "" {
		creds = credentials.NewChainCredentials([]credentials.Provider{
			&credentials.EnvAWS{},
			&credentials.IAM{},
		})
	}
	client, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  creds,
		Secure: !cfg.Insecure,
		Region: cfg.Region,
	})
	if err != nil {
		return nil, fmt.Errorf("creating s3 client for %s: %w", cfg.Endpoint, err)
	}
	return &S3{client: client, cfg: cfg}, nil
}

func (s *S3) key(dir, name string) string {
	return strings.TrimPrefix(path.Join(s.cfg.Prefix, dir, name), "/")
}

// Upload implements Storage. The object is sent as a multipart upload, since
// its size is not known: each part is collected in memory and then sent, so
// an upload needs one part size of memory, and an object can have at most
// 10000 parts. An object exists only once its upload is completed; minio-go
// aborts a failed one, also when ctx was cancelled.
func (s *S3) Upload(ctx context.Context, dir, name string, body io.Reader, progress func(n int64)) (string, int64, error) {
	key := s.key(dir, name)
	location := fmt.Sprintf("s3://%s/%s", s.cfg.Bucket, key)
	body, err := awaitData(body)
	if err != nil {
		return location, 0, err
	}
	opts := minio.PutObjectOptions{ContentType: "application/octet-stream", PartSize: s.partSize()}
	if progress != nil {
		opts.Progress = &progressReader{fn: progress}
	}
	info, err := s.client.PutObject(ctx, s.cfg.Bucket, key, body, -1, opts)
	if err != nil {
		return location, 0, fmt.Errorf("s3 put %s: %w", location, err)
	}
	return location, info.Size, nil
}

// partSize never leaves the choice to minio-go: for an object of unknown
// size it would allocate about 537 MiB per upload.
func (s *S3) partSize() uint64 {
	if s.cfg.PartSize > 0 {
		return uint64(s.cfg.PartSize)
	}
	return config.DefaultS3PartSize
}

// AbortIncomplete implements Storage: it aborts multipart uploads, whose
// parts take space but are not listed as objects.
func (s *S3) AbortIncomplete(ctx context.Context, dir string, before time.Time, match func(path string) bool) ([]string, error) {
	// The listing goroutine ends only when it is drained or ctx is done.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	prefix := s.key(dir, "") + "/"
	var stale []minio.ObjectMultipartInfo
	for up := range s.client.ListIncompleteUploads(ctx, s.cfg.Bucket, prefix, true) {
		if up.Err != nil {
			return nil, fmt.Errorf("s3 list unfinished uploads s3://%s/%s: %w", s.cfg.Bucket, prefix, up.Err)
		}
		rel, ok := strings.CutPrefix(up.Key, prefix)
		if ok && up.UploadID != "" && !up.Initiated.IsZero() && up.Initiated.Before(before) && match(rel) {
			stale = append(stale, up)
		}
	}

	var aborted []string
	var errs []error
	for _, up := range stale {
		err := minio.Core{Client: s.client}.AbortMultipartUpload(ctx, s.cfg.Bucket, up.Key, up.UploadID)
		if err != nil && minio.ToErrorResponse(err).Code != minio.NoSuchUpload {
			errs = append(errs, fmt.Errorf("s3 abort upload of s3://%s/%s: %w", s.cfg.Bucket, up.Key, err))
			continue
		}
		aborted = append(aborted, strings.TrimPrefix(up.Key, prefix))
	}
	return aborted, errors.Join(errs...)
}

// List implements Storage.
func (s *S3) List(ctx context.Context, dir string) ([]string, error) {
	files, err := s.ListFiles(ctx, dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, f := range files {
		names = append(names, f.Name)
	}
	return names, nil
}

// ListFiles implements Storage.
func (s *S3) ListFiles(ctx context.Context, dir string) ([]File, error) {
	prefix := s.key(dir, "") + "/"
	var files []File
	for obj := range s.client.ListObjects(ctx, s.cfg.Bucket, minio.ListObjectsOptions{Prefix: prefix}) {
		if obj.Err != nil {
			return nil, fmt.Errorf("s3 list s3://%s/%s: %w", s.cfg.Bucket, prefix, obj.Err)
		}
		name := strings.TrimPrefix(obj.Key, prefix)
		// Non-recursive listing returns sub-"directories" as common prefixes.
		if name == "" || strings.Contains(name, "/") {
			continue
		}
		files = append(files, File{Name: name, Size: obj.Size, ModTime: obj.LastModified})
	}
	return files, nil
}

// Delete implements Storage.
func (s *S3) Delete(ctx context.Context, dir, name string) error {
	key := s.key(dir, name)
	if err := s.client.RemoveObject(ctx, s.cfg.Bucket, key, minio.RemoveObjectOptions{}); err != nil {
		return fmt.Errorf("s3 delete s3://%s/%s: %w", s.cfg.Bucket, key, err)
	}
	return nil
}

// ListDirs implements Storage. Folders are the common prefixes of a
// non-recursive listing.
func (s *S3) ListDirs(ctx context.Context, dir string) ([]string, error) {
	prefix := s.key(dir, "") + "/"
	var names []string
	for obj := range s.client.ListObjects(ctx, s.cfg.Bucket, minio.ListObjectsOptions{Prefix: prefix}) {
		if obj.Err != nil {
			return nil, fmt.Errorf("s3 list s3://%s/%s: %w", s.cfg.Bucket, prefix, obj.Err)
		}
		name, isDir := strings.CutSuffix(strings.TrimPrefix(obj.Key, prefix), "/")
		if !isDir || name == "" || strings.Contains(name, "/") {
			continue
		}
		names = append(names, name)
	}
	return names, nil
}

// RemoveDir implements Storage. Object storage has no folders: a prefix
// disappears with its last object. Only a "<dir>/" placeholder object, as
// created by some S3 consoles, needs removing; deleting a missing key is not
// an error.
func (s *S3) RemoveDir(ctx context.Context, dir string) error {
	key := s.key(dir, "") + "/"
	if err := s.client.RemoveObject(ctx, s.cfg.Bucket, key, minio.RemoveObjectOptions{}); err != nil {
		return fmt.Errorf("s3 delete s3://%s/%s: %w", s.cfg.Bucket, key, err)
	}
	return nil
}
