package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gorm.io/gorm"
)

// StoreBackupMaxDuration bounds one backup or verification pass at any size.
const StoreBackupMaxDuration = 2 * time.Hour

// runtimeBackupBudget scales whole-file work on runtime backup sets: creation,
// adoption, retention checks and restore. Migrations and the live snapshot
// barrier keep storeBackupTimeout. Once a store outgrows the page cache,
// quick_check reads it from disk more than once: a 5 GiB meter store needed
// over eight minutes for that step alone.
func runtimeBackupBudget(n int64) time.Duration {
	if n <= 2<<30 {
		return storeBackupTimeout
	}
	// At least an hour, then six minutes per started GiB above 2 GiB once that
	// is longer (from 11 GiB). An earlier parent deadline still wins.
	extra := min(int64(StoreBackupMaxDuration/time.Minute), 1+((n-(2<<30)-1)>>30))
	return min(StoreBackupMaxDuration, max(time.Hour, storeBackupTimeout+time.Duration(extra)*6*time.Minute))
}

func (set storeBackupSetManifest) totalBytes() int64 {
	return storeBackupMemberBytes(set.Main, set.Facts, set.Meter)
}

func storeBackupMemberBytes(members ...*storeBackupFileManifest) int64 {
	var total int64
	for _, member := range members {
		if member != nil && member.Bytes > 0 {
			total += min(member.Bytes, 1<<40) // An untrusted size must not overflow.
		}
	}
	return total
}

// storeBackupRestoreBudget reads only the declared sizes; every byte is still
// verified later. Restore checks the set, copies it and checks the copy.
func storeBackupRestoreBudget(manifestPath string) time.Duration {
	var set storeBackupSetManifest
	info, err := os.Lstat(manifestPath)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 1<<20 {
		return storeBackupTimeout // Verification reports the actual problem.
	}
	data, err := os.ReadFile(manifestPath)
	if err != nil || json.Unmarshal(data, &set) != nil {
		return storeBackupTimeout
	}
	return 2 * runtimeBackupBudget(set.totalBytes())
}

type runtimeBackupMember struct {
	db      *gorm.DB
	final   string
	capture storeBackupCapture
	owner   *Monitor
	prefix  string
	stamp   string
	dest    **storeBackupFileManifest
}

func (m *Monitor) runtimeBackupMembers(dir string, set *storeBackupSetManifest, main, facts bool) []runtimeBackupMember {
	var members []runtimeBackupMember
	add := func(db *gorm.DB, prefix string, dest **storeBackupFileManifest) {
		members = append(members, runtimeBackupMember{
			db: db, owner: m, prefix: prefix, stamp: set.SetID, final: filepath.Join(dir, prefix+set.SetID+storeBackupSuffix), dest: dest,
		})
	}
	if main {
		add(m.storeDB, storeBackupPrefix, &set.Main)
	}
	if facts {
		add(m.usageFactsDB, usageFactsBackupPrefix, &set.Facts)
	}
	if main && m.separateMeterBackup() {
		set.Version = storeMeterBackupVersion
		add(m.tokenMeterDB, tokenMeterBackupPrefix, &set.Meter)
	}
	return members
}

func removeRuntimeTemps(members []runtimeBackupMember) {
	for _, member := range members {
		member.capture.cleanup()
	}
}

func (m *Monitor) snapshotRuntimeMembers(ctx context.Context, members []runtimeBackupMember) error {
	end := len(members)
	if members[end-1].db == m.tokenMeterDB && m.separateMeterBackup() {
		end--
	}
	if err := m.snapshotRuntimePair(ctx, members[:end]); err != nil {
		return err
	}
	if end < len(members) {
		return m.snapshotRuntimeMember(ctx, &members[end])
	}
	return nil
}

// Only the two live captures must observe the same authorization epoch.
// No hash, integrity scan or token-meter work holds either barrier.
func (m *Monitor) snapshotRuntimePair(parent context.Context, members []runtimeBackupMember) error {
	ctx, cancel := context.WithTimeout(parent, storeBackupTimeout)
	defer cancel()
	usageMemberMutationMu.Lock()
	defer usageMemberMutationMu.Unlock()
	m.usageFactsSyncMu.Lock()
	defer m.usageFactsSyncMu.Unlock()
	for i := range members {
		if err := m.snapshotRuntimeMember(ctx, &members[i]); err != nil {
			return err
		}
	}
	return nil
}

func (m *Monitor) snapshotRuntimeMember(ctx context.Context, member *runtimeBackupMember) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.usageFactsFullHistoryMode() {
		if ok, err := m.usageFactHistoryCapacityOK(); !ok {
			return fmt.Errorf("磁盘水位禁止创建全量 SQLite 备份: %w", err)
		}
	}
	if _, err := os.Lstat(member.final); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("备份目标已存在或不可用: %s", filepath.Base(member.final))
	}
	if member.db == nil {
		return errors.New("SQLite 未初始化")
	}
	member.capture.final = member.final
	member.capture.target = filepath.Join(filepath.Dir(member.final), "."+member.prefix+member.stamp+".tmp")
	db, err := member.db.DB()
	if err != nil {
		return err
	}
	m.tokenMeterLifecycle.backupPhase.Store(backupSnapshot)
	if err := m.snapshotStore(ctx, db, &member.capture); err != nil {
		return err
	}
	if member.db == m.tokenMeterStore() && m.tokenWALSize() >= 16<<20 {
		m.tokenMeterLifecycle.backupPhase.Store(backupCheckpoint)
		// A passive checkpoint is advisory and never waits for readers.
		var busy, frames, copied int
		_ = db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)").Scan(&busy, &frames, &copied)
	}
	return nil
}

func checkBackupSnapshot(ctx context.Context, tmpPath string) error {
	backupDB, err := sql.Open("sqlite", sqliteBackupReadOnlyDSN(tmpPath))
	if err != nil {
		return err
	}
	verifyErr := runStoreStage(ctx, "backup_snapshot_quick_check", tmpPath, func() error { return sqliteQuickCheck(ctx, backupDB) })
	closeErr := backupDB.Close()
	if verifyErr != nil {
		return fmt.Errorf("备份完整性校验失败: %w", verifyErr)
	}
	if closeErr != nil {
		return fmt.Errorf("关闭备份校验连接失败: %w", closeErr)
	}
	return nil
}

// Bind the first digest to the scan of the private snapshot. Publication
// verifies the same bytes again against this in-memory value, never against
// a possibly replaced manifest alone.
func (member *runtimeBackupMember) seal(ctx context.Context) error {
	before, err := retentionRegularFile(member.capture.path)
	if err != nil {
		return err
	}
	if err := verifyPinnedSnapshotSidecars(member.capture.path); err != nil {
		return err
	}
	file, err := storeBackupFile(ctx, member.capture.path)
	if err != nil {
		return err
	}
	member.owner.tokenMeterLifecycle.backupPhase.Store(backupIntegrity)
	if err := checkBackupSnapshot(ctx, member.capture.path); err != nil {
		return err
	}
	after, err := retentionRegularFile(member.capture.path)
	if err != nil || !snapshotFileUnchanged(before, after) || file.Bytes != after.Size() {
		return errors.New("备份快照在校验期间发生变化")
	}
	if err := verifyPinnedSnapshotSidecars(member.capture.path); err != nil {
		return err
	}
	member.owner.tokenMeterLifecycle.backupPhase.Store(backupDigest)
	if err := member.capture.transfer(ctx); err != nil {
		return err
	}
	if other := member.capture.transferred; other != nil && (other.Bytes != file.Bytes || other.SHA256 != file.SHA256) {
		return errors.New("备份跨盘传输与原快照不匹配")
	}
	if err := verifyPinnedSnapshotSidecars(member.capture.target); err != nil {
		return err
	}
	if err := os.Chmod(member.capture.target, 0600); err != nil {
		return err
	}
	if _, err := os.Lstat(member.final); !errors.Is(err, os.ErrNotExist) {
		return errors.New("备份目标已存在或不可用")
	}
	if err := os.Rename(member.capture.target, member.final); err != nil {
		return err
	}
	if member.capture.path == member.capture.target {
		member.capture.path = ""
	}
	member.capture.target = ""
	member.capture.targetOwned = false
	file.File = filepath.Base(member.final)
	*member.dest = file
	return nil
}

func verifyFreshBackupFile(ctx context.Context, dir string, file *storeBackupFileManifest) (string, error) {
	if file == nil || file.File == "" || filepath.Base(file.File) != file.File || file.Bytes <= 0 {
		return "", errors.New("本轮备份成员无效")
	}
	path := filepath.Join(dir, file.File)
	var verified bool
	err := runStoreStage(ctx, "backup_member_digest", path, func() error {
		var err error
		verified, err = verifyPinnedSQLiteDigest(ctx, path, preMigrationSnapshotStore{
			SizeBytes: file.Bytes, FileSHA256: file.SHA256,
		})
		return err
	})
	if err != nil {
		return "", err
	}
	if !verified {
		return verifyStoreBackupSetFile(ctx, dir, file)
	}
	return path, nil
}
