package monitor

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

func startupTestSQLDB(t *testing.T, db *gorm.DB) *sql.DB {
	t.Helper()
	if db == nil {
		t.Fatal("store missing")
	}
	conn, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

func TestNewStartupCanceledBeforeAnyFilesystemMutation(t *testing.T) {
	for _, kind := range []string{"nil", "canceled", "deadline"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			var ctx context.Context
			want := context.Canceled
			if kind == "canceled" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(t.Context())
				cancel()
			} else if kind == "deadline" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
				defer cancel()
				want = context.DeadlineExceeded
			}
			m, err := NewWithContext(ctx, Settings{StorePath: filepath.Join(dir, "main.db"), LocalSnapshotOnly: true})
			if m != nil || err == nil || (kind != "nil" && !errors.Is(err, want)) {
				t.Fatalf("canceled construction returned instance or wrong error: %v, %v", m, err)
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 0 {
				t.Fatalf("canceled construction touched storage: %v, %v", entries, err)
			}
		})
	}
}

func TestNewStartupContextIsNotRetainedByRuntimeStores(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	m, err := NewWithContext(ctx, Settings{StorePath: filepath.Join(dir, "main.db"), LocalSnapshotOnly: true,
		StoreBackupEnabled: false, SessionSecret: "synthetic-local-startup-test"})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	cancel()
	for _, db := range []*sql.DB{startupTestSQLDB(t, m.storeDB), startupTestSQLDB(t, m.usageFactsDB)} {
		if err := db.PingContext(t.Context()); err != nil {
			t.Fatalf("runtime retained canceled startup context: %v", err)
		}
	}
	for _, db := range []*gorm.DB{m.storeDB, m.usageFactsDB} {
		if err := db.Exec("SELECT 1").Error; err != nil {
			t.Fatalf("GORM runtime inherited canceled startup context: %v", err)
		}
	}
	if err := m.storeDB.Exec("CREATE TABLE startup_context_sentinel(id INTEGER PRIMARY KEY)").Error; err != nil {
		t.Fatalf("runtime query inherited startup cancellation: %v", err)
	}
	if m.currentSourceState() != sourceStateDisabled {
		t.Fatal("offline source state changed")
	}
}

func TestNewStartupCancellationIsNotSourceDegradation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var opened *sql.DB
	cfg := lifecycleTestSettings(t, func(context.Context, *sql.DB) error {
		cancel()
		return context.Canceled
	})
	cfg.sourceOpen = func(string) (*sql.DB, error) {
		var err error
		opened, err = sql.Open("sqlite", ":memory:")
		return opened, err
	}
	m, err := NewWithContext(ctx, cfg)
	if m != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled caller received a degraded success: %v, %v", m, err)
	}
	if opened == nil || opened.PingContext(t.Context()) == nil {
		t.Fatal("failed initialization leaked its source pool")
	}
}

func TestNewStartupCorruptStoreCleanupDoesNotEraseEvidence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "main.db")
	raw := []byte("invalid SQLite: retain this evidence")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	m, err := NewWithContext(t.Context(), Settings{StorePath: path, LocalSnapshotOnly: true, StoreBackupEnabled: false})
	if m != nil || err == nil {
		t.Fatalf("corrupt startup should fail: %v, %v", m, err)
	}
	after, readErr := os.ReadFile(path)
	if readErr != nil || string(after) != string(raw) {
		t.Fatalf("failure cleanup erased source evidence: %v", readErr)
	}
	if !strings.Contains(err.Error(), "快照") {
		t.Fatalf("lost original failure context: %v", err)
	}
}
