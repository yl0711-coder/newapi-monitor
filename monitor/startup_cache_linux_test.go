//go:build linux

package monitor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

func TestStartupCacheHintPreservesDirtyBytesAndCommittedWAL(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dirty-file")
	want := []byte("synthetic bytes not explicitly fsynced by the test")
	if err := os.WriteFile(path, want, 0600); err != nil {
		t.Fatal(err)
	}
	if err := discardStartupFileCache(path); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != string(want) {
		t.Fatal("file-cache hint discarded file bytes")
	}
	dbPath := filepath.Join(dir, "wal.db")
	db := createLegacyWALStore(t, dbPath, legacyMainSchema, "INSERT INTO legacy_guard VALUES(1,'committed')")
	if err := discardStartupFileCache(dbPath); err != nil {
		t.Fatal(err)
	}
	var value string
	if err := db.QueryRow("SELECT value FROM legacy_guard WHERE id=1").Scan(&value); err != nil || value != "committed" {
		t.Fatalf("cache hint changed committed WAL view: %q %v", value, err)
	}
	if _, err := db.Exec("UPDATE legacy_guard SET value='still-writable' WHERE id=1"); err != nil {
		t.Fatal("cache hint changed SQLite lock/write behavior", err)
	}
}

func TestStartupCacheHintRejectsUnsafeFilesAndHonorsCanceledParent(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "target")
	if err := os.WriteFile(file, []byte("retained"), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "symlink")
	if err := os.Symlink(file, link); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{dir, link, file + ".missing"} {
		if err := discardStartupFileCache(path); err == nil {
			t.Fatal("unsafe cache target accepted", path)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	timer := &startupTimer{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	releaseStartupSQLiteCache(ctx, file, timer, "main")
	called := false
	err := timer.snapshotOperation(ctx, "source_integrity", "main", func() error { called = true; return nil })
	if called || !errors.Is(err, context.Canceled) {
		t.Fatal("optional cache hint swallowed startup cancellation")
	}
}
