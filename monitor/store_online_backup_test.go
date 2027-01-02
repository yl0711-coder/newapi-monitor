package monitor

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// Exercise committed WAL, a concurrent writer, cancellation and a full
// manifest-verified restore. The opt-in profile uses a large synthetic table.
func checkStoreOnlineBackupPair(t *testing.T) {
	dir := t.TempDir()
	m := &Monitor{cfg: Settings{StorePath: filepath.Join(dir, "main.db"), UsageFactsStorePath: filepath.Join(dir, "facts.db"), StoreBackupDir: filepath.Join(dir, "backups"), StoreBackupRetention: 2}}
	profile := os.Getenv("MONITOR_TEST_SNAPSHOT")
	full := profile == "staged-4k" || profile == "direct-4k"
	if full {
		root := os.Getenv("WB_BACKUP_DISK")
		if !filepath.IsAbs(root) || weekLimit() != "536870912" {
			t.Fatal("requires a separate offline scratch mount and 512 MiB")
		}
		scratch, err := os.MkdirTemp(root, "paired-")
		rvCheck(t, err)
		t.Cleanup(func() { rvCheck(t, os.RemoveAll(scratch)) })
		m.cfg.StoreBackupDir = scratch
	}
	if os.Getenv("MONITOR_TEST_SNAPSHOT") == "large" {
		// Larger SQLite pages keep the opt-in two-way shared-mount replay
		// bounded. The default case always exercises the actual 4 KiB format.
		seed, err := sql.Open("sqlite", m.cfg.StorePath)
		rvCheck(t, err)
		_, err = seed.Exec("PRAGMA page_size=65536; CREATE TABLE snapshot_data(id INTEGER PRIMARY KEY,payload BLOB)")
		rvCheck(t, err)
		rvCheck(t, seed.Close())
	}
	if os.Getenv("MONITOR_TEST_SNAPSHOT") == "shared" {
		scratch, err := os.MkdirTemp("/work", "snapshot-mount-")
		rvCheck(t, err)
		t.Cleanup(func() { rvCheck(t, os.RemoveAll(scratch)) })
		m.cfg.StoreBackupDir = scratch
	}
	rvCheck(t, m.openStore(m.cfg.StorePath))
	t.Cleanup(m.Close)
	db, err := m.storeDB.DB()
	rvCheck(t, err)
	_, err = db.Exec("CREATE TABLE IF NOT EXISTS snapshot_data(id INTEGER PRIMARY KEY,payload BLOB);CREATE TABLE snapshot_check(id INTEGER PRIMARY KEY, revision INTEGER); INSERT INTO snapshot_check VALUES(1,0),(2,0)")
	rvCheck(t, err)
	blocks := 9
	if profile == "large" || full {
		blocks = 1187
	}
	for n := 0; n < blocks; n += 8 {
		_, err = db.Exec("WITH RECURSIVE rows(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM rows WHERE n<?) INSERT INTO snapshot_data(payload) SELECT zeroblob(4194304) FROM rows", min(8, blocks-n))
		rvCheck(t, err)
	}
	_, err = db.Exec("PRAGMA wal_checkpoint(TRUNCATE); UPDATE snapshot_check SET revision=1")
	rvCheck(t, err)
	if full {
		checkStoreBackupDiskPlan(t, m, db, profile)
		m.cfg.SessionSecret = randomSecret()
		m.cfg.AlertsDisabled = true
		defer tokenMeterChannelProbe(t, m)()
	}
	if m.tokenWALSize() == 0 {
		t.Fatal("missing WAL fixture")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = storeOnlineSnapshot(ctx, m.cfg.StorePath, filepath.Join(dir, "canceled.db")); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	if os.Getenv("MONITOR_TEST_SNAPSHOT") == "shared" {
		target := filepath.Join(m.cfg.StoreBackupDir, "control.db")
		p, e := m.snapshotLocation(m.cfg.StorePath, target, int64(blocks)<<22)
		rvCheck(t, e)
		if p == target {
			t.Fatal("expected local staging")
		}
		start := time.Now()
		_, e = db.ExecContext(t.Context(), "VACUUM INTO ?", target)
		rvCheck(t, e)
		t.Logf("same data direct vacuum=%s", time.Since(start))
		rvCheck(t, os.Remove(target))
	}
	ready := make(chan struct{})
	done := make(chan error, 1)
	stop := make(chan struct{})
	go func() {
		var writeErr error
		var n int
		defer func() { done <- writeErr }()
		for {
			_, writeErr = db.Exec("UPDATE snapshot_check SET revision=revision+1")
			if full && writeErr == nil && n < 80 {
				_, writeErr = db.Exec("UPDATE snapshot_data SET payload=zeroblob(4194302) WHERE id=?", n+1)
			}
			if n == 0 {
				close(ready)
			}
			n++
			if writeErr != nil {
				return
			}
			delay := 50 * time.Millisecond
			if full {
				delay = 250 * time.Millisecond
			}
			select {
			case <-stop:
				return
			case <-time.After(delay):
			}
		}
	}()
	<-ready
	start := time.Now()
	file, err := m.createStoreBackupSet(t.Context(), start, true, true)
	close(stop)
	rvCheck(t, <-done)
	rvCheck(t, err)
	t.Logf("blocks=%d backup=%s wal=%d", blocks, time.Since(start), m.tokenWALSize())
	out := filepath.Join(dir, "restored")
	start = time.Now()
	rvCheck(t, RestoreStoreBackupSet(t.Context(), file, out, "main.db", "facts.db"))
	restored, err := sql.Open("sqlite", sqliteBackupReadOnlyDSN(filepath.Join(out, "main.db")))
	rvCheck(t, err)
	defer restored.Close()
	var lo, hi, n int
	rvCheck(t, restored.QueryRow("SELECT min(revision),max(revision),(SELECT count(*) FROM snapshot_data) FROM snapshot_check").Scan(&lo, &hi, &n))
	var latest int
	rvCheck(t, db.QueryRow("SELECT min(revision) FROM snapshot_check").Scan(&latest))
	if lo != hi || lo < 2 || hi > latest || n != blocks {
		t.Fatalf("inconsistent restored snapshot: %d %d %d", lo, hi, n)
	}
	t.Logf("restored=%s rows=%d revision=%d", time.Since(start), n, hi)
}

func checkStoreBackupDiskPlan(t *testing.T, m *Monitor, db *sql.DB, profile string) {
	t.Helper()
	var page int
	rvCheck(t, db.QueryRow("PRAGMA page_size").Scan(&page))
	var src, dst syscall.Stat_t
	rvCheck(t, syscall.Stat(m.cfg.StorePath, &src))
	rvCheck(t, syscall.Stat(m.cfg.StoreBackupDir, &dst))
	if page != 4096 || src.Size < 4900000000 || src.Dev == dst.Dev {
		t.Fatal("wrong page, size or mount", page, src.Size, src.Dev, dst.Dev)
	}
	// Keep a reader while 75 previously committed blocks enter the WAL.
	conn, err := db.Conn(t.Context())
	rvCheck(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(t.Context(), "BEGIN; SELECT * FROM snapshot_check")
	rvCheck(t, err)
	_, err = db.Exec("UPDATE snapshot_data SET payload=zeroblob(4194303) WHERE id BETWEEN 1 AND 75")
	rvCheck(t, err)
	_, err = conn.ExecContext(t.Context(), "ROLLBACK")
	rvCheck(t, err)
	size, err := storeBackupSourceBytes(m.cfg.StorePath)
	rvCheck(t, err)
	path := filepath.Join(m.cfg.StoreBackupDir, "plan")
	local, err := m.snapshotLocation(m.cfg.StorePath, path, size)
	rvCheck(t, err)
	if local == path || m.tokenWALSize() < 300000000 {
		t.Fatal("missing headroom or WAL", local, m.tokenWALSize())
	}
	var fs syscall.Statfs_t
	rvCheck(t, syscall.Statfs(filepath.Dir(m.cfg.StorePath), &fs))
	free := int64(fs.Bavail * uint64(fs.Bsize))
	if profile == "direct-4k" {
		// Tighten only this test's reserve. Do not consume host space to
		// trigger pressure, or change runtime safety thresholds.
		m.cfg.UsageFactsHistoryMinFreeBytes = free - size/2
	}
	got, err := m.snapshotLocation(m.cfg.StorePath, path, size)
	rvCheck(t, err)
	if (got == path) != (profile == "direct-4k") {
		t.Fatal("wrong snapshot strategy", got)
	}
	t.Logf("profile=%s page=%d source=%d wal=%d src_dev=%d dst_dev=%d reserve=%d staged=%v", profile, page, src.Size, m.tokenWALSize(), src.Dev, dst.Dev, m.cfg.UsageFactsHistoryMinFreeBytes, got != path)
}

func checkStoreSnapshotStream(t *testing.T) {
	dir := t.TempDir()
	snap := storeBackupCapture{path: filepath.Join(dir, "sealed.db"), target: filepath.Join(dir, ".backup.tmp"), final: filepath.Join(dir, "backup.db")}
	defer snap.cleanup()
	db, err := sql.Open("sqlite", snap.path)
	rvCheck(t, err)
	_, err = db.Exec("CREATE TABLE evidence (id INTEGER PRIMARY KEY,value BLOB); INSERT INTO evidence VALUES(1,zeroblob(3145728))")
	rvCheck(t, err)
	rvCheck(t, db.Close())
	digest, n, err := fileSHA256(snap.path)
	rvCheck(t, err)
	m := &Monitor{}
	rvCheck(t, m.publishSQLiteBackup(t.Context(), &snap))
	got, size, err := fileSHA256(snap.final)
	rvCheck(t, err)
	if digest != got || n != size {
		t.Fatal("changed stream")
	}
	t.Run("PublishedMirror", func(t *testing.T) { checkPublishedMirror(t, snap) })
	snap.cleanup()
	if _, err = os.Stat(snap.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("scratch survived")
	}
	if _, err = os.Stat(snap.final); err != nil {
		t.Fatal("published copy missing", err)
	}
}

func checkStoreSnapshotOwnership(t *testing.T) {
	dir := t.TempDir()
	s := storeBackupCapture{path: filepath.Join(dir, "scratch"), target: filepath.Join(dir, "occupied")}
	rvCheck(t, os.WriteFile(s.target, []byte("prior"), 0600))
	rvCheck(t, os.WriteFile(s.path, []byte("owned"), 0600))
	if err := s.transfer(t.Context()); !errors.Is(err, os.ErrExist) {
		t.Fatal(err)
	}
	s.cleanup()
	prior, err := os.ReadFile(s.target)
	if err != nil || string(prior) != "prior" {
		t.Fatal(err, "foreign file removed")
	}
}

func checkStoreDirectPages(t *testing.T) {
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "live.db"), filepath.Join(dir, "direct.db")
	db, err := sql.Open("sqlite", src)
	rvCheck(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.Exec("PRAGMA page_size=4096;PRAGMA journal_mode=WAL;PRAGMA wal_autocheckpoint=0;CREATE TABLE record(id INTEGER PRIMARY KEY,v BLOB); INSERT INTO record VALUES(1,zeroblob(2097300)); PRAGMA wal_checkpoint(TRUNCATE);INSERT INTO record VALUES(2,'wal-value')")
	rvCheck(t, err)
	wal, err := os.Stat(src + "-wal")
	rvCheck(t, err)
	if wal.Size() <= 32 {
		t.Fatal("fixture has no WAL frame")
	}
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		name := dst + suffix
		rvCheck(t, os.WriteFile(name, []byte("untouched"), 0600))
		if err := storeSnapshotImage(t.Context(), src, dst, true); err == nil {
			t.Fatal("accepted foreign file", suffix)
		}
		b, err := os.ReadFile(name)
		rvCheck(t, err)
		if string(b) != "untouched" {
			t.Fatal("altered foreign file", name)
		}
		rvCheck(t, os.Remove(name))
	}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if err := storeSnapshotImage(ctx, src, dst, true); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation", err)
	}
	rvCheck(t, storeSnapshotImage(t.Context(), src, dst, true))
	_, err = db.Exec("UPDATE record SET v='later' WHERE id=2")
	rvCheck(t, err)
	restored, err := sql.Open("sqlite", dst+"?mode=ro&immutable=1")
	rvCheck(t, err)
	defer restored.Close()
	var check, value string
	var blob, page int
	rvCheck(t, restored.QueryRow("PRAGMA integrity_check").Scan(&check))
	rvCheck(t, restored.QueryRow("PRAGMA page_size").Scan(&page))
	rvCheck(t, restored.QueryRow("SELECT length(a.v),b.v FROM record a,record b WHERE a.id=1 AND b.id=2").Scan(&blob, &value))
	if page != 4096 || check != "ok" || blob != 2097300 || value != "wal-value" {
		t.Fatal(page, check, blob, value)
	}
}

func checkPublishedMirror(t *testing.T, s storeBackupCapture) {
	if s.transferred == nil || s.transferred.File != filepath.Base(s.final) {
		t.Fatal("missing transfer digest")
	}
	check := func(valid bool) {
		t.Helper()
		path, err := verifyBackupWithMirrors(t.Context(), filepath.Dir(s.final), s.transferred, map[string]string{s.final: s.path})
		if (err == nil) != valid || valid && path != s.final {
			t.Fatalf("expected valid=%t, got %q %v", valid, path, err)
		}
	}
	check(true)
	for _, path := range []string{s.final, s.path} {
		for _, suffix := range []string{"-wal", "-journal"} {
			rvCheck(t, os.WriteFile(path+suffix, []byte("unverified"), 0600))
			check(false)
			rvCheck(t, os.Remove(path+suffix))
		}
		original, err := os.ReadFile(path)
		rvCheck(t, err)
		body := append([]byte(nil), original...)
		body[len(body)-1] ^= 1
		rvCheck(t, os.WriteFile(path, body, 0600))
		check(false)
		rvCheck(t, os.WriteFile(path, original, 0600))
		check(true)
	}
	// Matching hashes cannot turn a corrupt database into a recovery point.
	for _, path := range []string{s.final, s.path} {
		rvCheck(t, os.WriteFile(path, []byte("invalid database"), 0600))
	}
	var err error
	s.transferred, err = storeBackupFile(t.Context(), s.final)
	rvCheck(t, err)
	check(false)
}
