package monitor

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"modernc.org/libc"
	sqlite "modernc.org/sqlite/lib"
)

// VACUUM reconstructs all tables and secondary indexes. On large, busy
// stores copy SQLite's committed page image instead, including WAL frames.
// Keep VACUUM for small stores and databases without a filesystem path.
const onlineBackupThreshold = 32 << 20

// Keep transient page writes off a shared backup mount. An expendable
// snapshot may use the source filesystem only while its full size, WAL
// allowance and storage reserve fit. Never stage on a memory filesystem.
func (m *Monitor) snapshotLocation(source, target string, size int64) (string, error) {
	src, err := os.Stat(source)
	if err != nil {
		return "", err
	}
	dst, err := os.Stat(filepath.Dir(target))
	if err != nil {
		return "", err
	}
	if src.Sys().(*syscall.Stat_t).Dev == dst.Sys().(*syscall.Stat_t).Dev {
		return target, nil
	}
	var fs syscall.Statfs_t
	if err = syscall.Statfs(filepath.Dir(source), &fs); err != nil {
		return "", err
	}
	free := int64(fs.Bavail * uint64(fs.Bsize))
	total := int64(fs.Blocks * uint64(fs.Bsize))
	if fs.Type == 0x01021994 || free-size < (8<<30)+(256<<20) ||
		usageFactDiskPressure(total, free-size, m.cfg.UsageFactsHistoryMaxDiskUsedPercent, m.cfg.UsageFactsHistoryMinFreeBytes) >= usageFactDiskColdBlocked {
		slog.Warn("SQLite local scratch unavailable, copying directly", "source_bytes", size, "free_bytes", free)
		return target, nil
	}
	return filepath.Join(filepath.Dir(source), filepath.Base(target)), nil
}

type storeBackupCapture struct {
	path, target, final string
	targetOwned         bool
	transferred         *storeBackupFileManifest
}

func (s *storeBackupCapture) cleanup() {
	if s.path != "" && s.path != s.target {
		_ = os.Remove(s.path)
	}
	if s.targetOwned && s.target != "" {
		_ = os.Remove(s.target)
	}
}

func (m *Monitor) snapshotStore(ctx context.Context, db *sql.DB, s *storeBackupCapture) error {
	var source string
	if err := db.QueryRowContext(ctx, "SELECT file FROM pragma_database_list WHERE name='main'").Scan(&source); err != nil {
		return err
	}
	s.path = s.target
	if source != "" {
		size, err := storeBackupSourceBytes(source)
		if err != nil {
			return err
		}
		if size >= onlineBackupThreshold {
			path, err := m.snapshotLocation(source, s.target, size)
			if err != nil {
				return err
			}
			before := storeSnapshotWAL(source)
			defer func() {
				slog.Info("SQLite snapshot WAL", "before_bytes", before, "after_bytes", storeSnapshotWAL(source), "source_bytes", size, "staged", path != s.target)
			}()
			return runStoreStage(ctx, "backup_online_copy", path, func() error {
				if err := storeOnlineSnapshot(ctx, source, path); err != nil {
					return err
				}
				s.path = path
				s.targetOwned = path == s.target
				return nil
			})
		}
	}
	return runStoreStage(ctx, "backup_vacuum_into", s.path, func() error {
		f, err := os.OpenFile(s.target, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		s.targetOwned = true
		if err = f.Close(); err != nil {
			return err
		}
		_, err = db.ExecContext(ctx, "VACUUM INTO '"+strings.ReplaceAll(s.path, "'", "''")+"'")
		return err
	})
}

func storeSnapshotWAL(source string) int64 {
	if f, err := os.Stat(source + "-wal"); err == nil {
		return f.Size()
	}
	return 0
}

// The first quick_check runs on this immutable copy. Compare its digest with
// the synced destination before rename. Published-set verification reads that
// destination again, including another independent SQLite quick_check.
func (s *storeBackupCapture) transfer(ctx context.Context) error {
	if s.path == s.target {
		return nil
	}
	return runStoreStage(ctx, "backup_stream_copy", s.target, func() error {
		src, err := os.Open(s.path)
		if err != nil {
			return err
		}
		defer src.Close()
		dst, err := os.OpenFile(s.target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		s.targetOwned = true
		h := sha256.New()
		n, err := io.CopyBuffer(io.MultiWriter(dst, h), snapshotDigestReader{ctx: ctx, Reader: src}, make([]byte, 1<<20))
		if err == nil {
			err = dst.Sync()
		}
		if err = errors.Join(err, dst.Close()); err != nil {
			return err
		}
		actual, err := storeBackupFile(ctx, s.target)
		if err != nil {
			return err
		}
		if n != actual.Bytes || actual.SHA256 != hex.EncodeToString(h.Sum(nil)) {
			return errors.New("snapshot transfer verification failed")
		}
		actual.File = filepath.Base(s.final)
		s.transferred = actual
		return nil
	})
}

func checkPublishedFileUnchanged(path string, before os.FileInfo) error {
	after, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return errors.New("备份校验期间发布文件发生变化")
	}
	return verifyPinnedSnapshotSidecars(path)
}

func localBackupPageReads(path string) bool {
	info, err := os.Stat(path)
	if err != nil || info.Size() < 256<<20 {
		return false
	}
	var fs syscall.Statfs_t
	if syscall.Statfs(path, &fs) != nil {
		return false
	}
	switch fs.Type {
	case 0xef53, 0x58465342, 0x794c7630: // ext4, XFS, overlayfs
		return true
	}
	return false
}

// Only an owned, closed snapshot from this publish operation may be a
// mirror. After independently hashing the published file, rehash the
// local file against the same manifest before the second full quick_check.
// A journal on either file would invalidate this equivalence.
func verifyBackupMirror(ctx context.Context, published, mirror string, expected *storeBackupFileManifest) error {
	for _, path := range []string{published, mirror} {
		if err := verifyPinnedSnapshotSidecars(path); err != nil {
			return err
		}
	}
	info, err := os.Lstat(mirror)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != expected.Bytes {
		return errors.New("备份暂存文件类型或大小异常")
	}
	actual, err := storeBackupFile(ctx, mirror)
	if err != nil {
		return err
	}
	if actual.Bytes != expected.Bytes || actual.SHA256 != expected.SHA256 {
		return errors.New("备份暂存文件摘要不匹配")
	}
	return nil
}

// Both handles belong exclusively to this invocation. Use the same SQLite
// engine as the SQL driver, without depending on its private connection layout.
func storeSnapshotOpen(tls *libc.TLS, path string, flags int32) (uintptr, error) {
	name, err := libc.CString(path)
	if err != nil {
		return 0, err
	}
	defer libc.Xfree(tls, name)
	slot := tls.Alloc(8)
	defer tls.Free(8)
	libc.AtomicStoreNUintptr(slot, 0, 0)
	rc := sqlite.Xsqlite3_open_v2(tls, name, slot, flags|sqlite.SQLITE_OPEN_NOFOLLOW, 0)
	db := libc.AtomicLoadNUintptr(slot, 0)
	if rc != sqlite.SQLITE_OK {
		if db != 0 {
			sqlite.Xsqlite3_close(tls, db)
		}
		return 0, fmt.Errorf("snapshot open: sqlite %d", rc)
	}
	return db, nil
}

func storeSnapshotExec(tls *libc.TLS, db uintptr, stmt string) error {
	sqlText, err := libc.CString(stmt)
	if err != nil {
		return err
	}
	defer libc.Xfree(tls, sqlText)
	if rc := sqlite.Xsqlite3_exec(tls, db, sqlText, 0, 0, 0); rc != sqlite.SQLITE_OK {
		return fmt.Errorf("snapshot pragma/transaction: sqlite %d", rc)
	}
	return nil
}

func storeOnlineSnapshot(ctx context.Context, source, target string) (err error) {
	srcInfo, err := os.Stat(source)
	if err != nil {
		return err
	}
	dstInfo, err := os.Stat(filepath.Dir(target))
	if err != nil {
		return err
	}
	direct := srcInfo.Sys().(*syscall.Stat_t).Dev != dstInfo.Sys().(*syscall.Stat_t).Dev
	return storeSnapshotImage(ctx, source, target, direct)
}

func storeSnapshotImage(ctx context.Context, source, target string, direct bool) (err error) {
	if err = ctx.Err(); err != nil {
		return err
	}
	// Never reuse a partially written snapshot or an unexpected side file.
	for _, suffix := range []string{"-shm", "-wal", "-journal"} {
		if _, statErr := os.Lstat(target + suffix); !errors.Is(statErr, os.ErrNotExist) {
			return errors.New("unexpected snapshot side file")
		}
	}
	f, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = os.Remove(target)
		}
	}()
	if err = f.Close(); err != nil {
		return err
	}
	tls := libc.NewTLS()
	defer tls.Close()
	closeDB := func(db uintptr) {
		if rc := sqlite.Xsqlite3_close(tls, db); rc != sqlite.SQLITE_OK {
			err = errors.Join(err, fmt.Errorf("snapshot close: sqlite %d", rc))
		}
	}
	src, err := storeSnapshotOpen(tls, source, sqlite.SQLITE_OPEN_READONLY)
	if err != nil {
		return err
	}
	defer closeDB(src)
	// Pin ONE read transaction. Otherwise a commit by a different connection
	// can restart backup_step indefinitely. This lock never blocks WAL writers.
	if err = storeSnapshotExec(tls, src, "PRAGMA busy_timeout=1000; PRAGMA mmap_size=2147418112; BEGIN; SELECT count(*) FROM sqlite_schema"); err != nil {
		return err
	}
	// Only when the space guard prevented local staging, avoid issuing one
	// write per SQLite page through the shared filesystem. Do not hold the
	// source transaction during destination sync, digest or verification.
	if direct {
		if err = streamStoreSnapshot(ctx, tls, src, target); err != nil {
			return err
		}
	}
	dst, err := storeSnapshotOpen(tls, target, sqlite.SQLITE_OPEN_READWRITE)
	if err != nil {
		return err
	}
	defer closeDB(dst)
	if !direct {
		if err = storeCopySnapshotPages(ctx, tls, src, dst); err != nil {
			return err
		}
		if err = storeSnapshotExec(tls, src, "ROLLBACK"); err != nil {
			return err
		}
	}
	return storeSnapshotExec(tls, dst, "PRAGMA journal_mode=DELETE")
}

// Use the pinned engine's page reader as in sqlite3_serialize. A byte copy
// of the main file would miss committed WAL frames, and sqlite3_serialize
// itself allocates the entire database. A page error aborts the whole set.
func streamStoreSnapshot(ctx context.Context, tls *libc.TLS, src uintptr, path string) error {
	out, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	h := sha256.New()
	buf := bufio.NewWriterSize(io.MultiWriter(out, h), 1<<20)
	n, err := writeStorePages(ctx, tls, src, buf)
	err = errors.Join(err, storeSnapshotExec(tls, src, "ROLLBACK"))
	if err == nil {
		err = buf.Flush()
	}
	if err == nil {
		err = out.Sync()
	}
	if err = errors.Join(err, out.Close()); err != nil {
		return err
	}
	return runStoreStage(ctx, "backup_direct_digest", path, func() error {
		digest, size, err := fileSHA256Context(ctx, path)
		if err != nil {
			return err
		}
		if size != n || digest != hex.EncodeToString(h.Sum(nil)) {
			return errors.New("snapshot page stream verification failed")
		}
		return nil
	})
}

func writeStorePages(ctx context.Context, tls *libc.TLS, src uintptr, dst io.Writer) (int64, error) {
	main, err := libc.CString("main")
	if err != nil {
		return 0, err
	}
	defer libc.Xfree(tls, main)
	tree := sqlite.Xsqlite3DbNameToBtree(tls, src, main)
	if tree == 0 || sqlite.Xsqlite3_txn_state(tls, src, main) != sqlite.SQLITE_TXN_READ {
		return 0, errors.New("no pinned SQLite snapshot")
	}
	pager := sqlite.Xsqlite3BtreePager(tls, tree)
	size, pages := int(sqlite.Xsqlite3BtreeGetPageSize(tls, tree)), int64(sqlite.Xsqlite3BtreeLastPage(tls, tree))
	if pager == 0 || size < 512 || size > 65536 || size&(size-1) != 0 || pages == 0 {
		return 0, errors.New("invalid snapshot geometry")
	}
	slot := tls.Alloc(8)
	defer tls.Free(8)
	last := time.Now()
	for i := int64(1); i <= pages; i++ {
		if err = ctx.Err(); err != nil {
			return 0, err
		}
		// The locking-byte page is reserved and is never a database page.
		if i == int64(sqlite.Xsqlite3PendingByte)/int64(size)+1 {
			_, err = dst.Write(make([]byte, size))
		} else {
			libc.AtomicStoreNUintptr(slot, 0, 0)
			if rc := sqlite.Xsqlite3PagerGet(tls, pager, uint32(i), slot, 0); rc != sqlite.SQLITE_OK {
				return 0, fmt.Errorf("snapshot page %d: sqlite %d", i, rc)
			}
			page := libc.AtomicLoadNUintptr(slot, 0)
			// The pager owns this buffer only until Unref. Writer.Write
			// consumes or copies the bytes synchronously.
			_, err = dst.Write(libc.GoBytes(sqlite.Xsqlite3PagerGetData(tls, page), size))
			sqlite.Xsqlite3PagerUnref(tls, page)
		}
		if err != nil {
			return 0, err
		}
		if i%256 == 0 && time.Since(last) >= 30*time.Second {
			slog.Info("SQLite direct snapshot", "pages", pages, "remaining", pages-i)
			last = time.Now()
		}
	}
	return pages * int64(size), ctx.Err()
}

func storeCopySnapshotPages(ctx context.Context, tls *libc.TLS, src, dst uintptr) (err error) {
	main, err := libc.CString("main")
	if err != nil {
		return err
	}
	defer libc.Xfree(tls, main)
	b := sqlite.Xsqlite3_backup_init(tls, dst, main, src, main)
	if b == 0 {
		return fmt.Errorf("snapshot init: sqlite %d", sqlite.Xsqlite3_errcode(tls, dst))
	}
	defer func() {
		if rc := sqlite.Xsqlite3_backup_finish(tls, b); rc != sqlite.SQLITE_OK {
			err = errors.Join(err, fmt.Errorf("snapshot finish: sqlite %d", rc))
		}
	}()
	last := time.Now()
	for ctx.Err() == nil {
		rc := sqlite.Xsqlite3_backup_step(tls, b, 256)
		if rc == sqlite.SQLITE_DONE {
			return ctx.Err()
		}
		if rc != sqlite.SQLITE_OK {
			return fmt.Errorf("snapshot step: sqlite %d", rc)
		}
		if time.Since(last) >= 30*time.Second {
			slog.Info("SQLite online snapshot", "pages", sqlite.Xsqlite3_backup_pagecount(tls, b), "remaining", sqlite.Xsqlite3_backup_remaining(tls, b))
			last = time.Now()
		}
	}
	return ctx.Err()
}
