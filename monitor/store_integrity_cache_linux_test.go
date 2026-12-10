package monitor

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestStartupIntegrityCacheChecksSQLiteAndRejectsCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE facts(id INTEGER PRIMARY KEY, evidence BLOB); INSERT INTO facts VALUES (1, zeroblob(524288))"); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkpointedSQLiteQuickCheck(t.Context(), db, path, info, 32<<20); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("cache modified source SQLite")
	}
	// Damage the actual table btree, keeping the schema readable. The full
	// SQLite check must still reject it through the compressed byte view.
	corrupt, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = corrupt.WriteAt([]byte{0}, 4096); err != nil {
		t.Fatal(err)
	}
	corrupt.Close()
	info, err = os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkpointedSQLiteQuickCheck(t.Context(), db, path, info, 32<<20); err == nil {
		t.Fatal("cached quick_check accepted damaged btree")
	}
}

func TestStartupIntegrityCacheWALUsesSQLiteSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("PRAGMA journal_mode=WAL;CREATE TABLE facts(id INTEGER PRIMARY KEY, evidence BLOB);INSERT INTO facts VALUES(1,zeroblob(16384));PRAGMA wal_checkpoint(TRUNCATE);INSERT INTO facts VALUES(2,zeroblob(16384))"); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := integrityCacheSidecarsClear(path); err == nil {
		t.Fatal("active WAL treated as checkpointed")
	}
	// A zero cache budget can only succeed by checking SQLite's native WAL view.
	if err := checkpointedSQLiteQuickCheck(t.Context(), db, path, info, 0); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := db.QueryRow("SELECT COUNT(*) FROM facts").Scan(&rows); err != nil || rows != 2 {
		t.Fatalf("WAL facts changed: rows=%d err=%v", rows, err)
	}
}

func TestStartupIntegrityCacheBoundsReadsAndReleasesMemory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "blocks.db")
	data := make([]byte, 3*integrityCacheBlock+37)
	for i := range data {
		data[i] = byte(i*17 + i/257)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	cache := &integrityCacheFS{ctx: t.Context(), info: info, budget: 1 << 20}
	defer cache.close()
	if err := cache.load(path); err != nil {
		t.Fatal(err)
	}
	if cache.allocated > cache.budget {
		t.Fatal("cache exceeded allocation budget")
	}
	if _, err := cache.Open("/other.db"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("VFS accepted unrelated filename: %v", err)
	}
	reader, err := cache.Open(integrityCacheFile)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	got, err := io.ReadAll(reader)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("lossless byte roundtrip failed: %v", err)
	}
	if _, err := reader.(io.Seeker).Seek(integrityCacheBlock-7, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	got = make([]byte, 23)
	if _, err := io.ReadFull(reader, got); err != nil || !bytes.Equal(got, data[integrityCacheBlock-7:integrityCacheBlock+16]) {
		t.Fatalf("cross-block read failed: %v", err)
	}
	// Close releases mappings immediately; no GC cycle is needed.
	reader.Close()
	cache.close()
	if len(cache.arenas) != 0 || len(cache.blocks) != 0 || cache.allocated != 0 {
		t.Fatal("cache mappings retained")
	}
	tiny := &integrityCacheFS{ctx: t.Context(), info: info, budget: 1}
	defer tiny.close()
	if err := tiny.load(path); err == nil {
		t.Fatal("cache ignored memory budget")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cancelled := &integrityCacheFS{ctx: ctx, info: info, budget: 1 << 20}
	defer cancelled.close()
	start := time.Now()
	if err := cancelled.load(path); !errors.Is(err, context.Canceled) {
		t.Fatalf("preload lost cancellation: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("cancelled preload producer kept running")
	}
}

func TestStartupIntegrityCacheRepeatedUseAndConnectionClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "repeat.db")
	for n := range 32 {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("CREATE TABLE IF NOT EXISTS facts(id INTEGER PRIMARY KEY, evidence BLOB); INSERT OR REPLACE INTO facts VALUES (?, zeroblob(524288))", n); err != nil {
			db.Close()
			t.Fatal(err)
		}
		info, err := os.Stat(path)
		if err == nil {
			err = checkpointedSQLiteQuickCheck(t.Context(), db, path, info, 32<<20)
		}
		closeErr := db.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("round %d: check=%v close=%v", n, err, closeErr)
		}
		if _, err := integrityCacheRouter.Open(integrityCacheFile); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("round %d retained its cache: %v", n, err)
		}
	}
}

func TestStartupIntegrityCacheConcurrentChecksKeepSourcesIsolated(t *testing.T) {
	var wg sync.WaitGroup
	for i := range 6 {
		path := filepath.Join(t.TempDir(), "isolated.db")
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("CREATE TABLE facts(id INTEGER PRIMARY KEY, evidence BLOB);INSERT INTO facts VALUES(1,zeroblob(524288))"); err != nil {
			db.Close()
			t.Fatal(err)
		}
		db.Close()
		corrupt := i%2 == 1
		if corrupt {
			f, err := os.OpenFile(path, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, err = f.WriteAt([]byte{0}, 4096)
			f.Close()
			if err != nil {
				t.Fatal(err)
			}
		}
		wg.Go(func() {
			for range 5 {
				_, err := preflightStoreIntegrityWithCheck(t.Context(), path, func(ctx context.Context, db *sql.DB, path string, info os.FileInfo) error {
					return checkpointedSQLiteQuickCheck(ctx, db, path, info, 32<<20)
				})
				if (err != nil) != corrupt {
					t.Errorf("source %d corrupt=%v: %v", i, corrupt, err)
				}
			}
		})
	}
	wg.Wait()
	if _, err := integrityCacheRouter.Open(integrityCacheFile); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("completed/error checks retained their cache: %v", err)
	}
}

func TestStartupIntegrityCacheQueuedCancellation(t *testing.T) {
	integrityCacheGate <- struct{}{}
	defer func() { <-integrityCacheGate }()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	started := time.Now()
	err := checkpointedSQLiteQuickCheck(ctx, nil, "must-not-open", nil, 32<<20)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) > time.Second {
		t.Fatalf("queued check ignored cancellation: %v, %s", err, time.Since(started))
	}
}

func TestStartupIntegrityCacheRejectsChangedSources(t *testing.T) {
	path := filepath.Join(t.TempDir(), "source.db")
	if err := os.WriteFile(path, []byte("source"), 0600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := integrityCacheSourceUnchanged(path, info); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+"-journal", []byte("active"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := integrityCacheSourceUnchanged(path, info); err == nil {
		t.Fatal("active journal accepted")
	}
	if err := os.Remove(path + "-journal"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("source changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := integrityCacheSourceUnchanged(path, info); err == nil {
		t.Fatal("source change accepted")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("source"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := integrityCacheSourceUnchanged(path, info); err == nil {
		t.Fatal("file replacement accepted")
	}
}
