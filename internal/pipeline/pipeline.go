// Package pipeline streams the output of a backup command to the backup
// storage, compressed on the way and without staging it on disk. It is used
// by the service (the output comes from pods/exec) and by the upload
// container of a sidecar pod (the output comes from a named pipe).
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"

	"oap-backup/internal/storage"
)

// File describes the file to store.
type File struct {
	// Dir and Name place it on the storage; see storage.Storage.
	Dir, Name string
	// Codec compresses the output ("" stores it as is) at Level (0 = the
	// codec's default).
	Codec string
	Level int
}

// errStopped is what a producer gets for writing after the upload has ended.
var errStopped = errors.New("the upload has stopped")

// Store runs produce and stores everything it writes to out as file f. It
// returns the remote location and the size of the stored file.
//
// The file is completed only if produce returns nil, so produce must report
// any doubt that it wrote the whole output as an error; nothing is stored
// then. If the upload fails, the context of produce is cancelled and its
// writes fail. Either way Store returns the error that came first, after
// produce has returned. progress is passed to storage.Upload.
func Store(ctx context.Context, st storage.Storage, f File, progress func(n int64),
	produce func(ctx context.Context, out io.Writer) error) (location string, size int64, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	pr, pw := io.Pipe()
	var produceErr error
	done := make(chan struct{})
	go func() {
		produceErr = compress(ctx, pw, f, produce)
		// Before the pipe is closed: when the upload sees the end of the
		// data or the error, done tells that it came from produce.
		close(done)
		_ = pw.CloseWithError(produceErr) // nil means io.EOF
	}()

	location, size, err = st.Upload(ctx, f.Dir, f.Name, pr, progress)
	if err != nil {
		err = fmt.Errorf("upload: %w", err)
		select {
		case <-done:
			if produceErr != nil {
				err = produceErr
			}
		default:
		}
	}
	_ = pr.CloseWithError(errStopped)
	cancel()
	<-done
	if err == nil {
		err = produceErr
	}
	if err != nil {
		return "", 0, err
	}
	return location, size, nil
}

// compress runs produce with a writer that compresses into w.
func compress(ctx context.Context, w io.Writer, f File, produce func(context.Context, io.Writer) error) error {
	compressor, err := newCompressor(w, f.Codec, f.Level)
	if err != nil {
		return err
	}
	if compressor == nil {
		return produce(ctx, w)
	}
	if err := produce(ctx, compressor); err != nil {
		return err
	}
	if err := compressor.Close(); err != nil {
		return fmt.Errorf("finishing %s stream: %w", f.Codec, err)
	}
	return nil
}
