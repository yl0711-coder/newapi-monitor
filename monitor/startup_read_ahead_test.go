package monitor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type startupCancelingReader struct {
	reader io.Reader
	cancel context.CancelFunc
	bytes  int
}

func (r *startupCancelingReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.bytes += n
	if r.cancel != nil {
		r.cancel()
	}
	return n, err
}

func TestStartupReadAheadStopsBetweenBlocksAndAtByteBudget(t *testing.T) {
	data := strings.Repeat("x", 512<<10)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r := &startupCancelingReader{reader: strings.NewReader(data), cancel: cancel}
	if err := readAheadStartupStream(ctx, r, int64(len(data))); !errors.Is(err, context.Canceled) || r.bytes != 256<<10 {
		t.Fatalf("read-ahead failed cooperative cancellation: bytes=%d err=%v", r.bytes, err)
	}
	r = &startupCancelingReader{reader: strings.NewReader(data)}
	if err := readAheadStartupStream(t.Context(), r, 123); err != nil || r.bytes != 123 {
		t.Fatalf("read-ahead exceeded byte budget: bytes=%d err=%v", r.bytes, err)
	}
}

func TestStartupReadAheadIsBoundedReadOnlyAndRejectsUnsafeInput(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "input")
	want := []byte(strings.Repeat("synthetic retained bytes", 4096))
	if err := os.WriteFile(path, want, 0600); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := readAheadStartupFile(t.Context(), path, 100); err != nil {
		t.Fatal(err)
	}
	if err := readAheadStartupFile(t.Context(), path, startupReadAheadLimit); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil || !snapshotFileUnchanged(before, after) {
		t.Fatal("read-ahead mutated input metadata")
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != string(want) {
		t.Fatal("read-ahead changed input bytes")
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		path  string
		limit int64
	}{{path, 0}, {path, startupReadAheadLimit + 1}, {link, 100}, {dir, 100}, {path + ".missing", 100}} {
		if err := readAheadStartupFile(t.Context(), item.path, item.limit); err == nil {
			t.Fatalf("unsafe input accepted: %v", item)
		}
	}
}

func TestStartupReadAheadHintCannotAuthorizeIntegrityOrSwallowParentCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	path := filepath.Join(t.TempDir(), "absent")
	if err := readAheadStartupFile(ctx, path, 100); !errors.Is(err, context.Canceled) {
		t.Fatalf("read-ahead ignored parent cancellation: %v", err)
	}
	timer := &startupTimer{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	for _, parent := range []context.Context{t.Context(), ctx} {
		// A missing prefetch file is best-effort, never creates a replacement.
		warmStartupSQLite(parent, path, timer, "main")
		called := false
		err := timer.snapshotOperation(parent, "source_integrity", "main", func() error {
			called = true
			return errors.New("required integrity check failed")
		})
		if err == nil || (parent.Err() == nil && !called) || (parent.Err() != nil && !errors.Is(err, context.Canceled)) {
			t.Fatalf("hint changed mandatory check or cancellation behavior: called=%v err=%v", called, err)
		}
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("prefetch failure created a file")
	}
}
