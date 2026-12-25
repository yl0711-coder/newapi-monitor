package monitor

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRuntimeBackupBudgetBounds(t *testing.T) {
	for _, tc := range []struct {
		size int64
		want time.Duration
	}{
		{1, 10 * time.Minute}, {2 << 30, 10 * time.Minute}, {(2 << 30) + 1, time.Hour},
		{10 << 30, time.Hour}, {11 << 30, 64 * time.Minute},
		{9498000000, time.Hour}, // The set that no longer fit in 20 minutes.
		{64 << 30, StoreBackupMaxDuration}, {1 << 62, StoreBackupMaxDuration},
	} {
		if got := runtimeBackupBudget(tc.size); got != tc.want {
			t.Errorf("size %d: got %s want %s", tc.size, got, tc.want)
		}
	}
}

// A backup that can be made but not restored in time is not a recovery point.
func TestStoreBackupRestoreBudgetFollowsDeclaredSize(t *testing.T) {
	dir := t.TempDir()
	file := func(n int64) *storeBackupFileManifest { return &storeBackupFileManifest{File: "x.db", Bytes: n} }
	set := storeBackupSetManifest{SetID: "big", Main: file(3 << 30), Facts: file(1 << 30), Meter: file(5 << 30)}
	path, err := writeStoreBackupSetManifest(dir, set)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := storeBackupRestoreBudget(path), 2*runtimeBackupBudget(9<<30); got != want || got <= 2*storeBackupTimeout {
		t.Fatalf("restore budget %s, want %s", got, want)
	}
	if got := storeBackupRestoreBudget(filepath.Join(dir, "missing.json")); got != storeBackupTimeout {
		t.Fatalf("missing manifest budget %s", got)
	}
	set.Meter.Bytes, set.Main.Bytes, set.Facts.Bytes = 1<<62, 1<<62, 1<<62
	if got := runtimeBackupBudget(set.totalBytes()); got != StoreBackupMaxDuration {
		t.Fatalf("oversized declaration escaped the bound: %s", got)
	}
}

func TestRuntimeBackupFreshVerification(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	dir := t.TempDir()
	m.cfg.StoreBackupDir = dir
	var log bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	defer slog.SetDefault(previous)
	now := time.Now().Add(-time.Minute)
	path, err := m.createStoreBackupSet(t.Context(), now, true, true)
	if err != nil {
		t.Fatal(err)
	}
	// Both start and completion are logged once per member.
	if strings.Count(log.String(), "stage=backup_snapshot_quick_check") != 6 ||
		strings.Count(log.String(), "stage=backup_member_digest") != 6 ||
		strings.Contains(log.String(), "stage=backup_member_quick_check") {
		t.Fatalf("unexpected verification work: %s", log.String())
	}
	log.Reset()
	checked, err := verifyStoreBackupSetManifest(t.Context(), path)
	if err != nil || strings.Count(log.String(), "stage=backup_member_quick_check") != 6 {
		t.Fatalf("restore did not independently verify all files: %v %s", err, log.String())
	}
	if _, err = m.createStoreBackupSet(t.Context(), now, true, true); err == nil {
		t.Fatal("overwrote existing recovery point")
	}
	if _, err = verifyStoreBackupManifest(t.Context(), path, &checked); err != nil {
		t.Fatal(err)
	}
	// Same length, different bytes: digest must fail even without a second scan.
	member := filepath.Join(dir, checked.Meter.File)
	f, err := os.OpenFile(member, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt([]byte("bad!"), 0); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = verifyStoreBackupManifest(t.Context(), path, &checked); err == nil {
		t.Fatal("accepted changed bytes")
	}
	swapped := checked
	swapped.Meter, err = storeBackupFile(t.Context(), member)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = writeStoreBackupSetManifest(dir, swapped); err != nil {
		t.Fatal(err)
	}
	if _, err = verifyStoreBackupManifest(t.Context(), path, &checked); err == nil || !strings.Contains(err.Error(), "清单") {
		t.Fatalf("replacement manifest accepted: %v", err)
	}
	if _, err = verifyStoreBackupSetManifest(t.Context(), path); err == nil {
		t.Fatal("corrupt meter passed recovery")
	}
}

func TestFreshBackupRejectsSidecarsAndHonorsCancellation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "standalone.db")
	smallIntegritySnapshot(t, path)
	file, err := storeBackupFile(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := verifyFreshBackupFile(ctx, dir, file); !errors.Is(err, context.Canceled) {
		t.Fatalf("digest ignored cancellation: %v", err)
	}
	for _, suffix := range []string{"-journal", "-wal"} {
		if err := os.WriteFile(path+suffix, []byte("unexpected"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := verifyFreshBackupFile(t.Context(), dir, file); err == nil {
			t.Fatalf("accepted sidecar %s", suffix)
		}
		if err := os.Remove(path + suffix); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRuntimeBackupSnapshotUnlockAndCancellation(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	dir := t.TempDir()
	set := storeBackupSetManifest{SetID: "test"}
	members := m.runtimeBackupMembers(dir, &set, true, true)
	defer removeRuntimeTemps(members)
	if err := m.snapshotRuntimeMembers(t.Context(), members); err != nil {
		t.Fatal(err)
	}
	if !usageMemberMutationMu.TryLock() {
		t.Fatal("member mutation barrier held during verification")
	}
	usageMemberMutationMu.Unlock()
	if !m.usageFactsSyncMu.TryLock() {
		t.Fatal("facts sync barrier held during verification")
	}
	m.usageFactsSyncMu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := members[0].seal(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled verification: %v", err)
	}
	if set.Main != nil {
		t.Fatal("cancelled member published")
	}
	removeRuntimeTemps(members)
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("orphaned snapshots: %v %v", entries, err)
	}
}
