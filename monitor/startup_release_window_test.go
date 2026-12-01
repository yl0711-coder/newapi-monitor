package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type releaseWindowFixture struct {
	mainPath, factsPath, backupDir string
	main, facts                    *sql.DB
}

func newReleaseWindowFixture(t *testing.T) releaseWindowFixture {
	t.Helper()
	dir := t.TempDir()
	f := releaseWindowFixture{mainPath: filepath.Join(dir, "monitor.db"), factsPath: filepath.Join(dir, "usage-facts.db"),
		backupDir: filepath.Join(dir, "backups")}
	f.main = createLegacyWALStore(t, f.mainPath, legacyMainSchema, "INSERT INTO legacy_guard(id,value) VALUES(1,'safe')")
	f.facts = createLegacyWALStore(t, f.factsPath, legacyFactsSchema, "INSERT INTO legacy_facts_guard(id,value) VALUES(1,'safe')")
	return f
}

func (f releaseWindowFixture) monitor(h slog.Handler) *Monitor {
	m := &Monitor{cfg: Settings{StorePath: f.mainPath, UsageFactsStorePath: f.factsPath, StoreBackupDir: f.backupDir}}
	if h != nil {
		m.startupTimer = &startupTimer{start: time.Now(), last: time.Now(), logger: slog.New(h)}
	}
	return m
}

func testInode(t *testing.T, path string) uint64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	inode, ok := fileInode(info)
	if !ok {
		t.Skip("platform has no inode identity")
	}
	return inode
}

func writeTestReleaseMarker(t *testing.T, dir string, marker releaseWindowMarker) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(marker)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, releaseWindowMarkerName), raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (f releaseWindowFixture) marker(t *testing.T, force bool, checkedAt time.Time, mainInode uint64) releaseWindowMarker {
	return releaseWindowMarker{FormatVersion: 1, CreatedAtUnix: checkedAt.Unix(), ForceFreshSnapshot: force,
		PreflightIntegrity: []releaseWindowIntegrity{
			{Role: "main", SourceFile: "monitor.db", Inode: mainInode, CheckedAtUnix: checkedAt.Unix(), QuickCheck: "ok"},
			{Role: "facts", SourceFile: "usage-facts.db", Inode: testInode(t, f.factsPath), CheckedAtUnix: checkedAt.Unix(), QuickCheck: "ok"},
		}}
}

func phaseSeen(h *startupPhaseHandler, phase, role string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.records {
		if startupRecordString(r, "phase") == phase && (role == "" || startupRecordString(r, "role") == role) {
			return true
		}
	}
	return false
}

func TestReleaseWindowForcesFreshSequentialSnapshotForSamePlan(t *testing.T) {
	f := newReleaseWindowFixture(t)
	first, err := f.monitor(nil).createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now())
	if err != nil || first.SnapshotDir == "" {
		t.Fatalf("baseline snapshot: %+v %v", first, err)
	}
	// Without a marker the same plan reuses the pinned snapshot (unchanged behaviour).
	reused, err := f.monitor(nil).createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now().Add(time.Second))
	if err != nil || !reused.Reused || reused.SnapshotDir != first.SnapshotDir {
		t.Fatalf("expected reuse without release marker: %+v %v", reused, err)
	}
	if _, err := f.main.Exec("INSERT INTO legacy_guard(id,value) VALUES(2,'after-first')"); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	writeTestReleaseMarker(t, f.backupDir, f.marker(t, true, now, testInode(t, f.mainPath)))
	m := f.monitor(nil)
	fresh, err := m.createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, now.Add(2*time.Second))
	if err != nil || fresh.Reused || fresh.SnapshotDir == first.SnapshotDir {
		t.Fatalf("release marker must force a fresh snapshot: %+v %v", fresh, err)
	}
	if _, err := os.Stat(filepath.Join(f.backupDir, releaseWindowMarkerName)); !os.IsNotExist(err) {
		t.Fatalf("marker must be consumed after durable publish: %v", err)
	}
	manifest, _, err := loadPreMigrationSnapshot(t.Context(), fresh.SnapshotDir, "")
	if err != nil {
		t.Fatalf("fresh snapshot must pass full verification: %v", err)
	}
	if manifest.IntegrityVerification != snapshotIntegrityDeferred {
		t.Fatalf("manifest must record deferred verification, got %q", manifest.IntegrityVerification)
	}
	if got := m.takePendingSnapshotVerification(); got != fresh.SnapshotDir {
		t.Fatalf("pending verification = %q, want %q", got, fresh.SnapshotDir)
	}
	snap := openReadOnlyTestStore(t, filepath.Join(fresh.SnapshotDir, preMigrationMainSnapshotName))
	var n int
	if err := snap.QueryRow("SELECT COUNT(*) FROM legacy_guard").Scan(&n); err != nil || n != 2 {
		t.Fatalf("fresh snapshot must contain WAL-committed rows: n=%d err=%v", n, err)
	}
}

func TestReleaseWindowPreflightIntegritySkipsOnlyMatchingFreshInode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		age      time.Duration
		badInode bool
		trusted  bool
	}{
		{name: "fresh-match", age: time.Minute, trusted: true},
		{name: "stale", age: releaseWindowMarkerMaxAge + time.Minute},
		{name: "inode-mismatch", age: time.Minute, badInode: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newReleaseWindowFixture(t)
			inode := testInode(t, f.mainPath)
			if tc.badInode {
				inode++
			}
			checked := time.Now().Add(-tc.age)
			writeTestReleaseMarker(t, f.backupDir, f.marker(t, true, checked, inode))
			h := &startupPhaseHandler{}
			if _, err := f.monitor(h).createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now()); err != nil {
				t.Fatal(err)
			}
			mainChecked := phaseSeen(h, "source_integrity", "main")
			if mainChecked == tc.trusted {
				t.Fatalf("main in-window quick_check ran=%v, trusted=%v", mainChecked, tc.trusted)
			}
			// Each store is trusted independently: a bad main inode must not
			// force facts back to an in-window scan, but a stale marker must.
			factsChecked := phaseSeen(h, "source_integrity", "facts")
			if wantFactsChecked := tc.name == "stale"; factsChecked != wantFactsChecked {
				t.Fatalf("facts in-window quick_check ran=%v, want %v", factsChecked, wantFactsChecked)
			}
		})
	}
}

func TestReleaseWindowMalformedMarkerFallsBackToOriginalFlow(t *testing.T) {
	f := newReleaseWindowFixture(t)
	if _, err := f.monitor(nil).createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.backupDir, releaseWindowMarkerName), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	h := &startupPhaseHandler{}
	result, err := f.monitor(h).createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now().Add(time.Second))
	if err != nil || !result.Reused {
		t.Fatalf("malformed marker must not force or fail startup: %+v %v", result, err)
	}
	if !phaseSeen(h, "live_main_integrity", "main") {
		t.Fatal("malformed marker must not skip the in-window live integrity check")
	}
}

func TestRequireEmptySidecarsRejectsPendingWALFrames(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	if err := os.WriteFile(path+"-wal", []byte("frame"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := requireEmptySidecars(path); err == nil || !strings.Contains(err.Error(), "-wal") {
		t.Fatalf("non-empty WAL under the write gate must be rejected, got %v", err)
	}
	if err := os.WriteFile(path+"-wal", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := requireEmptySidecars(path); err != nil {
		t.Fatalf("empty WAL is the expected post-checkpoint state: %v", err)
	}
}

func TestSequentialCopyHashMatchesDurableBytes(t *testing.T) {
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "src.db"), filepath.Join(dir, "dst.db")
	payload := []byte(strings.Repeat("monitor-snapshot-", 400000))
	if err := os.WriteFile(src, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	hash, size, err := copySQLiteFileSequential(t.Context(), src, dst)
	if err != nil || size != int64(len(payload)) {
		t.Fatalf("copy: size=%d err=%v", size, err)
	}
	if err := requireSnapshotDigest(t.Context(), dst, hash, size); err != nil {
		t.Fatalf("read-back must match: %v", err)
	}
	if _, _, err := copySQLiteFileSequential(t.Context(), src, dst); err == nil {
		t.Fatal("copy must never overwrite an existing snapshot member")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := copySQLiteFileSequential(ctx, src, filepath.Join(dir, "canceled.db")); err == nil {
		t.Fatal("canceled copy must fail")
	}
	if err := os.WriteFile(dst, append([]byte("x"), payload[1:]...), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := requireSnapshotDigest(t.Context(), dst, hash, size); err == nil {
		t.Fatal("corrupted durable bytes must fail read-back")
	}
}

func TestDeferredSnapshotVerificationRecordsPassAndFailure(t *testing.T) {
	f := newReleaseWindowFixture(t)
	writeTestReleaseMarker(t, f.backupDir, f.marker(t, true, time.Now(), testInode(t, f.mainPath)))
	m := f.monitor(nil)
	m.cfg.AlertsDisabled = true
	result, err := m.createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Base(result.SnapshotDir)
	m.verifyDeferredSnapshot(t.Context(), result.SnapshotDir)
	if !snapshotVerificationPassed(f.backupDir, name) {
		t.Fatal("healthy deferred snapshot must record passed")
	}
	// Corrupt one byte of the facts copy: the background check must record failure.
	member := filepath.Join(result.SnapshotDir, preMigrationFactsSnapshotName)
	raw, err := os.ReadFile(member)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(member, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	m.verifyDeferredSnapshot(t.Context(), result.SnapshotDir)
	if snapshotVerificationPassed(f.backupDir, name) {
		t.Fatal("corrupted deferred snapshot must not stay passed")
	}
	data, err := os.ReadFile(snapshotVerificationPath(f.backupDir, name))
	if err != nil || !strings.Contains(string(data), `"failed"`) {
		t.Fatalf("failure record missing: %s %v", data, err)
	}
}

func TestPinnedDeferredSnapshotIsRequeuedUntilVerified(t *testing.T) {
	f := newReleaseWindowFixture(t)
	writeTestReleaseMarker(t, f.backupDir, f.marker(t, true, time.Now(), testInode(t, f.mainPath)))
	first, err := f.monitor(nil).createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	m := f.monitor(nil)
	reused, err := m.createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now().Add(time.Second))
	if err != nil || !reused.Reused {
		t.Fatalf("restart without marker must reuse: %+v %v", reused, err)
	}
	if got := m.takePendingSnapshotVerification(); got != first.SnapshotDir {
		t.Fatalf("unverified deferred snapshot must be re-queued, got %q", got)
	}
	m.cfg.AlertsDisabled = true
	m.verifyDeferredSnapshot(t.Context(), first.SnapshotDir)
	m2 := f.monitor(nil)
	if _, err := m2.createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now().Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := m2.takePendingSnapshotVerification(); got != "" {
		t.Fatalf("verified snapshot must not be re-queued, got %q", got)
	}
}

func TestPruneRemovesCrashLeftoversAndOrphanVerificationRecords(t *testing.T) {
	f := newReleaseWindowFixture(t)
	if err := os.MkdirAll(filepath.Join(f.backupDir, ".pre-migrate-20261201-053512.1.tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.backupDir, ".pre-migrate-20261201-053512.1.tmp", "monitor.db"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	orphan := snapshotVerificationPath(f.backupDir, "pre-migrate-gone")
	if err := os.WriteFile(orphan, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	writeTestReleaseMarker(t, f.backupDir, f.marker(t, true, time.Now(), testInode(t, f.mainPath)))
	if _, err := f.monitor(nil).createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now()); err != nil {
		t.Fatal(err)
	}
	if left, _ := filepath.Glob(filepath.Join(f.backupDir, ".pre-migrate-*.tmp")); len(left) != 0 {
		t.Fatalf("crash leftovers must be removed: %v", left)
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("orphan verification record must be removed: %v", err)
	}
}

func TestRestoreFromSequentialSnapshotRoundTrips(t *testing.T) {
	f := newReleaseWindowFixture(t)
	writeTestReleaseMarker(t, f.backupDir, f.marker(t, true, time.Now(), testInode(t, f.mainPath)))
	result, err := f.monitor(nil).createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "restore")
	if err := os.MkdirAll(target, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := RestorePreMigrationSnapshot(t.Context(), result.SnapshotDir, target); err != nil {
		t.Fatalf("restore of sequential snapshot failed: %v", err)
	}
	restored := openReadOnlyTestStore(t, filepath.Join(target, "monitor.db"))
	var value string
	if err := restored.QueryRow("SELECT value FROM legacy_guard WHERE id=1").Scan(&value); err != nil || value != "safe" {
		t.Fatalf("restored content: %q %v", value, err)
	}
}
