package monitor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStartupIntegrityRestartConsumesProofBeforeSchemaProbe(t *testing.T) {
	dir := t.TempDir()
	mainPath, factsPath := filepath.Join(dir, "main.db"), filepath.Join(dir, "usage.db")
	for _, path := range []string{mainPath, factsPath} {
		db, err := sql.Open("sqlite", path+"?_pragma=journal_mode(WAL)")
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec("CREATE TABLE retained(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO retained VALUES(1,'unchanged')")
		closeErr := db.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("fixture: %v, close: %v", err, closeErr)
		}
	}
	m := &Monitor{cfg: Settings{StorePath: mainPath, UsageFactsStorePath: factsPath, StoreBackupDir: filepath.Join(dir, "backup")}}
	// The startup migration gate may only consume a proof produced by the
	// explicit offline maintenance command. It must never turn the first
	// startup into an implicit full quick_check.
	for _, path := range []string{mainPath, factsPath} {
		if err := VerifyStoreIntegrityForMaintenance(t.Context(), path); err != nil {
			t.Fatal(err)
		}
	}
	first, err := m.createPreMigrationSnapshot(t.Context(), mainPath, factsPath, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	// Closing the last writable connection checkpoints and removes WALs, as
	// Monitor.Close does. The next read-only schema probe may recreate them.
	for _, path := range []string{mainPath, factsPath} {
		db, err := sql.Open("sqlite", sqliteReadWriteDSN(path))
		if err != nil {
			t.Fatal(err)
		}
		if err := db.PingContext(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if err := writeStartupIntegrityCleanMarker(t.Context(), path); err != nil {
			t.Fatal(err)
		}
	}
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	restart, err := m.reusePreMigrationSnapshotAtStartup(t.Context(), mainPath, factsPath)
	if err != nil {
		t.Fatal(err)
	}
	if !restart.Reused || restart.SnapshotDir != first.SnapshotDir || !restart.checkedPath(mainPath) || !restart.checkedPath(factsPath) {
		t.Fatalf("restart lost its paired recovery snapshot: %+v", restart)
	}
	if strings.Count(logs.String(), "validation="+startupIntegrityMarkerClean) != 2 || strings.Contains(logs.String(), "stage=current_quick_check") || !strings.Contains(logs.String(), "stage=pinned_snapshot_control") {
		t.Fatalf("restart repeated full reads after a clean shutdown:\n%s", logs.String())
	}
	for _, path := range []string{mainPath, factsPath} {
		if _, err := os.Stat(startupIntegrityMarkerPath(path)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("proof not consumed: %v", err)
		}
	}
}

func TestStartupMigrationGateRejectsProofWithoutPinnedSnapshot(t *testing.T) {
	dir := t.TempDir()
	mainPath := filepath.Join(dir, "main.db")
	db, err := sql.Open("sqlite", mainPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE retained(id INTEGER PRIMARY KEY, value TEXT)"); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := VerifyStoreIntegrityForMaintenance(t.Context(), mainPath); err != nil {
		t.Fatal(err)
	}
	m := &Monitor{cfg: Settings{StorePath: mainPath, StoreBackupDir: filepath.Join(dir, "backup")}}
	if _, err := m.reusePreMigrationSnapshotAtStartup(t.Context(), mainPath, ""); err == nil || !strings.Contains(err.Error(), "固定迁移前快照") {
		t.Fatalf("startup gate accepted an unpinned store: %v", err)
	}
	if _, err := os.Stat(startupIntegrityMarkerPath(mainPath)); err != nil {
		t.Fatalf("startup proof was consumed before a pinned reference existed: %v", err)
	}
}

func TestStartupIntegrityMaintenanceRejectsCorruptStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "corrupt.db")
	if err := os.WriteFile(path, []byte("not SQLite"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyStoreIntegrityForMaintenance(t.Context(), path); err == nil {
		t.Fatal("maintenance certified corrupt bytes")
	}
	if _, err := os.Stat(startupIntegrityMarkerPath(path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupt store acquired a startup proof: %v", err)
	}
}

func TestStartupIntegrityRetainsReadOnlyValidationAndParentCancellation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "startup.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE evidence(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO evidence VALUES (1, 'retained')"); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := preflightStartupStoreIntegrity(t.Context(), path); err == nil || !strings.Contains(err.Error(), "完整性证明缺失") {
		t.Fatalf("startup without an offline proof was accepted: %v", err)
	}
	if err := writeStartupIntegrityMarker(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	checked, err := preflightStartupStoreIntegrity(t.Context(), path)
	if err != nil || !checked {
		t.Fatalf("valid startup proof rejected: checked=%v err=%v", checked, err)
	}
	after, err := os.ReadFile(path)
	if err != nil || sha256.Sum256(before) != sha256.Sum256(after) {
		t.Fatal("startup integrity probe modified its source")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := preflightStartupStoreIntegrity(canceled, path); !errors.Is(err, context.Canceled) {
		t.Fatalf("startup check lost parent cancellation: %v", err)
	}
	expired, cancelDeadline := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancelDeadline()
	if _, err := preflightStartupStoreIntegrity(expired, path); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("startup check extended parent deadline: %v", err)
	}
}

func TestStartupIntegrityCancellationInterruptsTheScan(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cancel-during-scan.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("CREATE TABLE evidence(id INTEGER PRIMARY KEY, value BLOB NOT NULL); WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<32768) INSERT INTO evidence SELECT x,zeroblob(1024) FROM n"); err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// Open the connection and build the fixture before starting the deadline.
	// The scan, rather than connection acquisition or fixture creation, is bounded.
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()
	start := time.Now()
	err = runStoreStage(ctx, "test_quick_check", path, func() error { return sqliteQuickCheckQuery(ctx, conn) })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost deadline during actual quick_check: %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("cancelled scan kept running")
	}
}

func TestPinnedSnapshotByteValidationAndHashCancellation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot.db")
	if err := os.WriteFile(path, []byte("verified bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	got, size, err := verifyPinnedSQLiteSnapshotBytes(t.Context(), path)
	want := sha256.Sum256([]byte("verified bytes"))
	if err != nil || size != 14 || got != fmt.Sprintf("%x", want) {
		t.Fatalf("file bytes were not checked: %s %d %v", got, size, err)
	}
	if err := os.WriteFile(path+"-wal", []byte("changed snapshot"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := verifyPinnedSQLiteSnapshotBytes(t.Context(), path); err == nil {
		t.Fatal("main-file hash concealed an active snapshot WAL")
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := fileSHA256Context(cancelled, path); !errors.Is(err, context.Canceled) {
		t.Fatalf("file hashing ignored cancellation: %v", err)
	}
}

func TestStartupIntegrityRejectsCorruptionAndKeepsFiniteBudget(t *testing.T) {
	if storeStartupIntegrityTimeout <= 0 || storeStartupIntegrityTimeout >= storeBackupTimeout {
		t.Fatal("startup control-plane gate needs a finite budget within the backup operation limit")
	}
	path := filepath.Join(t.TempDir(), "corrupt.db")
	if err := os.WriteFile(path, []byte("not SQLite"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := preflightStartupStoreIntegrity(t.Context(), path); err == nil {
		t.Fatal("startup accepted corrupt evidence")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("startup must retain the corrupt file for recovery")
	}
}

func TestStartupIntegrityReusesAndConsumesCleanShutdownMarker(t *testing.T) {
	path := filepath.Join(t.TempDir(), "clean-shutdown.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE evidence(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO evidence VALUES (1, 'retained')"); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	markerPath := startupIntegrityMarkerPath(path)
	markerCtx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if err := writeStartupIntegrityMarker(markerCtx, path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(markerPath); err != nil {
		t.Fatalf("clean shutdown marker was not written: %v", err)
	}
	checked, err := preflightStartupStoreIntegrity(t.Context(), path)
	if err != nil || !checked {
		t.Fatalf("valid clean shutdown marker rejected: checked=%v err=%v", checked, err)
	}
	if _, err := os.Stat(markerPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("clean shutdown marker was not consumed: %v", err)
	}
}

func TestStartupIntegrityMarkerMismatchFailsClosedWithoutQuickCheck(t *testing.T) {
	path := filepath.Join(t.TempDir(), "marker-mismatch.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE evidence(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO evidence VALUES (1, 'retained')"); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writeStartupIntegrityMarker(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	// A byte change must consume the stale proof and refuse startup. The altered
	// file is intentionally corrupt; startup must not launch another full scan.
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(original) == 0 {
		t.Fatal("empty SQLite fixture")
	}
	// Corrupt the SQLite header so the fallback gate cannot mistake an
	// unrelated tail-byte change for a damaged database.
	original[0] ^= 1
	if err := os.WriteFile(path, original, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := preflightStartupStoreIntegrity(t.Context(), path); err == nil || !strings.Contains(err.Error(), "完整性证明缺失") {
		t.Fatalf("stale proof did not fail closed: %v", err)
	}
	if _, err := os.Stat(startupIntegrityMarkerPath(path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale marker was not removed after mismatch: %v", err)
	}
}

func TestStartupIntegrityMarkerKeepsActiveWALInTheValidationPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "marker-wal.db")
	db, err := sql.Open("sqlite", path+"?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE evidence(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO evidence VALUES (1, 'retained')"); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+"-wal", []byte("active WAL"), 0600); err != nil {
		t.Fatal(err)
	}
	// WAL is part of the marker's identity. It may be present after a graceful
	// close, but changing it must invalidate the proof and fail closed rather
	// than silently dropping it or starting a full scan.
	if err := writeStartupIntegrityMarker(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+"-wal", []byte("changed WAL"), 0600); err != nil {
		t.Fatal(err)
	}
	checked, err := preflightStartupStoreIntegrity(t.Context(), path)
	if err == nil || !strings.Contains(err.Error(), "完整性证明缺失") {
		t.Fatalf("active WAL stale proof did not fail closed: checked=%v err=%v", checked, err)
	}
	if _, err := os.Stat(startupIntegrityMarkerPath(path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("WAL marker was not consumed after validation failure: %v", err)
	}
}

func TestStartupIntegrityCleanShutdownMarkerAvoidsByteScan(t *testing.T) {
	path := filepath.Join(t.TempDir(), "clean-marker.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE evidence(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO evidence VALUES (1, 'retained')"); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writeStartupIntegrityCleanMarker(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(startupIntegrityMarkerPath(path))
	if err != nil || !strings.Contains(string(data), startupIntegrityMarkerClean) || strings.Contains(string(data), "sha256") {
		t.Fatalf("clean marker unexpectedly contains a full hash: %s %v", data, err)
	}
	checked, err := preflightStartupStoreIntegrity(t.Context(), path)
	if err != nil || !checked {
		t.Fatalf("clean marker rejected: checked=%v err=%v", checked, err)
	}
}
