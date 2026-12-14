// Package storage implements the remote backup stores (FTP and
// S3-compatible object storage).
package storage

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"oap-backup/internal/config"
)

// File describes one stored file.
type File struct {
	Name string
	Size int64
	// ModTime is when the store last wrote the file; zero if unknown.
	ModTime time.Time
}

// Storage is a remote location that holds backup files, organised as
// <root>/<dir>/<name>. dir is a backup target's file folder (slash
// separated, without leading or trailing slashes).
type Storage interface {
	// Upload stores everything body yields until io.EOF as
	// <root>/<dir>/<name>, creating dir if needed, and returns a printable
	// remote location and the file's size. The size need not be known in
	// advance, and the store is contacted only once body has yielded its
	// first bytes (or io.EOF: an empty file is stored).
	//
	// The file appears under its name only when it is complete. If body
	// fails with any other error, or ctx is done, nothing is stored and what
	// was already sent is removed, best effort; see TempSuffix and
	// AbortIncomplete for what can be left behind.
	//
	// progress, if not nil, is called while the file is being sent, each
	// time with the number of bytes sent since the previous call. Data that
	// is sent again after an error is reported again.
	Upload(ctx context.Context, dir, name string, body io.Reader, progress func(n int64)) (location string, size int64, err error)
	// List returns the base names of the files directly inside <root>/<dir>.
	// A missing or unreadable dir yields an empty list and no error.
	List(ctx context.Context, dir string) ([]string, error)
	// ListFiles is List with the size and modification time of every file.
	ListFiles(ctx context.Context, dir string) ([]File, error)
	// Delete removes <root>/<dir>/<name>.
	Delete(ctx context.Context, dir, name string) error
	// ListDirs returns the base names of the folders directly inside
	// <root>/<dir>. A missing or unreadable dir yields an empty list and no
	// error.
	ListDirs(ctx context.Context, dir string) ([]string, error)
	// RemoveDir removes the empty folder <root>/<dir>. On stores without
	// real folders (S3) an empty folder does not exist and this is a no-op.
	RemoveDir(ctx context.Context, dir string) error
	// AbortIncomplete drops the uploads below <root>/<dir> that never
	// finished, do not show up as files, and were started before the given
	// time (S3 multipart uploads). match selects them by their path relative
	// to dir. It returns the paths of the dropped uploads, also together
	// with an error. FTP has none: its unfinished uploads are files with
	// TempSuffix.
	AbortIncomplete(ctx context.Context, dir string, before time.Time, match func(path string) bool) ([]string, error)
}

// New builds the Storage selected by cfg.Storage.
func New(cfg config.Config) (Storage, error) {
	switch cfg.Storage {
	case config.StorageFTP:
		return NewFTP(cfg.FTP), nil
	case config.StorageS3:
		return NewS3(cfg.S3)
	default:
		return nil, fmt.Errorf("unsupported storage %q", cfg.Storage)
	}
}

// cleanupTimeout bounds the removal of an unfinished upload. It is shorter
// than the 30 seconds a sidecar pod gets to terminate.
const cleanupTimeout = 20 * time.Second

// awaitData blocks until body has yielded its first bytes or io.EOF and
// returns a reader for all of it. Any other error is returned. A backup
// command that fails right away, or needs a long time before its first
// output, therefore never opens a connection that sits idle.
func awaitData(body io.Reader) (io.Reader, error) {
	br := bufio.NewReaderSize(body, 64<<10)
	if _, err := br.Peek(1); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return br, nil
}

// countingReader counts what is read through it.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(b []byte) (int, error) {
	n, err := c.r.Read(b)
	c.n += int64(n)
	return n, err
}

// progressReader reports what is read through it to fn. It serves both as a
// wrapper around the uploaded file (FTP) and as the bare progress hook of
// minio-go (S3), which calls Read with a buffer as long as the data it sent.
type progressReader struct {
	// r is the wrapped reader; nil for a bare hook.
	r  io.Reader
	fn func(n int64)
}

func (p *progressReader) Read(b []byte) (int, error) {
	n := len(b)
	var err error
	if p.r != nil {
		n, err = p.r.Read(b)
	}
	if n > 0 {
		p.fn(int64(n))
	}
	return n, err
}
