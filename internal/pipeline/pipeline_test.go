package pipeline

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"oap-backup/internal/annotations"
	"oap-backup/internal/storage"
)

// memStore keeps complete files; with fail set, uploads fail after their
// first bytes.
type memStore struct {
	storage.Storage
	files map[string][]byte
	fail  error
}

func (m *memStore) Upload(_ context.Context, dir, name string, body io.Reader, progress func(int64)) (string, int64, error) {
	if m.fail != nil {
		_, _ = io.ReadFull(body, make([]byte, 5000))
		return "", 0, m.fail
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return "", 0, errors.Join(errors.New("put "+name), err)
	}
	progress(int64(len(data)))
	m.files[dir+"/"+name] = data
	return "mem:" + name, int64(len(data)), nil
}

func store(ctx context.Context, m *memStore, codec string, level int, produce func(context.Context, io.Writer) error) (int64, error) {
	_, size, err := Store(ctx, m, File{Dir: "d", Name: "f", Codec: codec, Level: level}, func(int64) {}, produce)
	return size, err
}

var codecs = []string{"", annotations.Gzip, annotations.Zstd}

func TestStoreCodecs(t *testing.T) {
	dump := strings.Repeat("dump-data ", 10_000)
	sizes := map[string]int{}
	for _, tc := range []struct {
		name, codec string
		level       int
	}{{"none", "", 0}, {"gzip", annotations.Gzip, 0}, {"gzip1", annotations.Gzip, 1}, {"gzip9", annotations.Gzip, 9},
		{"zstd", annotations.Zstd, 0}, {"zstd19", annotations.Zstd, 19}} {
		m := &memStore{files: map[string][]byte{}}
		size, err := store(context.Background(), m, tc.codec, tc.level, func(_ context.Context, out io.Writer) error {
			_, err := io.WriteString(out, dump)
			return err
		})
		data := m.files["d/f"]
		if err != nil || size != int64(len(data)) {
			t.Fatalf("%s: size %d of %d, err %v", tc.name, size, len(data), err)
		}
		var r io.Reader = bytes.NewReader(data)
		switch tc.codec {
		case annotations.Gzip:
			if r, err = gzip.NewReader(r); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
		case annotations.Zstd:
			zr, err := zstd.NewReader(r)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			defer zr.Close()
			r = zr
		}
		if plain, err := io.ReadAll(r); err != nil || string(plain) != dump {
			t.Errorf("%s: %d bytes, %v; want the %d-byte dump", tc.name, len(plain), err, len(dump))
		}
		sizes[tc.name] = len(data)
	}
	if sizes["gzip9"] > sizes["gzip1"] || sizes["zstd"] >= sizes["none"] {
		t.Errorf("sizes = %v", sizes)
	}
}

// An empty output is a valid file, for every codec.
func TestStoreEmpty(t *testing.T) {
	for _, codec := range codecs {
		m := &memStore{files: map[string][]byte{}}
		if _, err := store(context.Background(), m, codec, 0, func(context.Context, io.Writer) error { return nil }); err != nil || len(m.files) != 1 {
			t.Errorf("codec %q: files = %v, err = %v", codec, m.files, err)
		}
	}
}

// Output that is cut off must never be stored, whatever the codec.
func TestStoreNothingIncomplete(t *testing.T) {
	cause := errors.New("command failed")
	for _, codec := range codecs {
		m := &memStore{files: map[string][]byte{}}
		_, err := store(context.Background(), m, codec, 0, func(_ context.Context, out io.Writer) error {
			_, _ = io.WriteString(out, strings.Repeat("x", 100_000))
			return cause
		})
		if err != cause || len(m.files) != 0 {
			t.Errorf("codec %q: err = %v, files = %v; want the cause only", codec, err, m.files)
		}
	}
}

// endless writes until its context ends.
func endless(ctx context.Context, out io.Writer) error {
	for ctx.Err() == nil {
		_, _ = out.Write(make([]byte, 1000))
	}
	return ctx.Err()
}

func TestStoreUploadFails(t *testing.T) {
	for _, codec := range codecs {
		_, err := store(context.Background(), &memStore{fail: errors.New("disk full")}, codec, 0, func(ctx context.Context, out io.Writer) error {
			if codec != "" {
				// The compressor holds data back; incompressible data gets through.
				return endless(ctx, incompressible{out})
			}
			return endless(ctx, out)
		})
		if err == nil || err.Error() != "upload: disk full" {
			t.Errorf("codec %q: err = %v, want the storage's error", codec, err)
		}
	}
}

type incompressible struct{ w io.Writer }

var noise = uint32(1)

func (i incompressible) Write(p []byte) (int, error) {
	for n := range p {
		noise ^= noise << 13
		noise ^= noise >> 17
		noise ^= noise << 5
		p[n] = byte(noise)
	}
	return i.w.Write(p)
}

func TestStoreCancelled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	m := &memStore{files: map[string][]byte{}}
	if _, err := store(ctx, m, "", 0, endless); !errors.Is(err, context.DeadlineExceeded) || len(m.files) != 0 {
		t.Errorf("err = %v, files = %v", err, m.files)
	}
}
