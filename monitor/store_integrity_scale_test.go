package monitor

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

// Opt in with a stopped, real-size store mounted read-only. This deliberately
// bypasses clean-shutdown proofs, never the integrity scan, and writes no proof.
func TestStartupIntegrityRealStore(t *testing.T) {
	path := os.Getenv("MONITOR_TEST_INTEGRITY_STORE")
	if path == "" {
		t.Skip("requires an explicitly supplied stopped SQLite store")
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("cancel_during_read", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		timer := time.AfterFunc(2*time.Second, cancel)
		defer timer.Stop()
		defer cancel()
		started := time.Now()
		_, err := preflightStoreIntegrityWithCheck(ctx, path, startupSQLiteQuickCheck)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled real scan: %v", err)
		}
		if time.Since(started) > 10*time.Second {
			t.Fatal("real scan failed to stop within cancellation budget")
		}
		t.Logf("cancelled bytes=%d elapsed=%s", before.Size(), time.Since(started))
	})
	t.Run("deadline_then_full_check", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		_, err := preflightStoreIntegrityWithCheck(ctx, path, startupSQLiteQuickCheck)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expired real scan: %v", err)
		}
		ctx, cancel = context.WithTimeout(t.Context(), storeStartupIntegrityTimeout)
		defer cancel()
		started := time.Now()
		checked, err := preflightStoreIntegrityWithCheck(ctx, path, startupSQLiteQuickCheck)
		if err != nil || !checked {
			t.Fatalf("real store bytes=%d elapsed=%s checked=%v: %v", before.Size(), time.Since(started), checked, err)
		}
		t.Logf("full integrity passed bytes=%d elapsed=%s", before.Size(), time.Since(started))
	})
	after, err := os.Stat(path)
	if err != nil || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		t.Fatalf("real input changed during read-only validation: %v", err)
	}
}

func TestNewWithContextRejectsCancelledStartup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := NewWithContext(ctx, Settings{StorePath: t.TempDir() + "/never-created.db"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("startup ignored cancellation: %v", err)
	}
}
