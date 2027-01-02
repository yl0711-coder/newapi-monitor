package monitor

// store_reliability.go 只保护 Monitor 自己的 SQLite：启动前已验证状态闸门、
// 离线完整性维护、在线一致性备份、备份校验和保留策略。它不连接、更不会写
// NewAPI 数据库。

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"gorm.io/gorm"
)

const (
	storeIntegrityTimeout = 60 * time.Second
	// Keep the v1.20.0 integrity budget floor and separate large-store cap.
	// Full quick_check belongs to the explicit offline maintenance command.
	storeStartupIntegrityTimeout  = 3 * time.Minute
	storeStartupIntegrityMax      = 10 * time.Minute
	storeShutdownIntegrityTimeout = 5 * time.Second
	// Offline maintenance is an explicit operator action. It has a separate
	// budget from startup so a multi-GiB SQLite check cannot make ordinary
	// restarts wait indefinitely or be mistaken for readiness.
	storeOfflineIntegrityTimeout  = 30 * time.Minute
	storeBackupTimeout            = 10 * time.Minute
	storeBackupPrefix             = "monitor-"
	usageFactsBackupPrefix        = "usage-facts-"
	tokenMeterBackupPrefix        = "token-meter-"
	storeMeterBackupVersion       = 2
	storeBackupSetPrefix          = "backup-set-"
	storeBackupSuffix             = ".db"
	storeBackupSetSuffix          = ".json"
	storeBackupSetVersion         = 1
	storeBackupRestoreVersion     = 1
	storeBackupRestoreActiveName  = "STORE_BACKUP_RESTORE_ACTIVATED"
	storeBackupRestoreBusyName    = "STORE_BACKUP_RESTORE_IN_PROGRESS"
	storeBackupRestoreReadyName   = "STORE_BACKUP_RESTORE_READY"
	startupIntegrityMarkerSuffix  = ".monitor-clean-shutdown.json"
	startupIntegrityMarkerVersion = 1
	startupIntegrityMarkerFull    = "full_quick_check"
	startupIntegrityMarkerClean   = "clean_shutdown"
)

// A release without a matching stopped-write proof may still need one
// bounded quick_check while preparing the migration snapshot. The production floor
// also applies to smaller stores.
// Scale the budget from the file size and keep a hard upper bound so a corrupt
// file cannot hold startup forever.
func storeStartupIntegrityBudget(path string) time.Duration {
	budget := storeStartupIntegrityTimeout
	if info, err := os.Stat(path); err == nil && info.Size() > 0 {
		const perChunk = 128 << 20
		chunks := (info.Size() + perChunk - 1) / perChunk
		budget += time.Duration(chunks) * 15 * time.Second
	}
	if budget > storeStartupIntegrityMax {
		return storeStartupIntegrityMax
	}
	return budget
}

// startupIntegrityMarker is a proof produced only after all Monitor writers
// have stopped and their SQLite handles have been closed. Offline maintenance
// markers include full-file hashes; ordinary clean-shutdown markers retain the
// current file identity after a verified run. A normal restart only compares
// inexpensive metadata and never hashes a multi-GiB store before opening it.
// The marker is consumed before the next writable handle is opened, so an
// interrupted startup cannot accidentally reuse a proof from a previous run.
type startupIntegrityMarker struct {
	Version    int                        `json:"version"`
	Path       string                     `json:"path"`
	CreatedAt  string                     `json:"created_at"`
	Validation string                     `json:"validation"`
	Main       startupIntegrityMarkerFile `json:"main"`
	WAL        startupIntegrityMarkerFile `json:"wal"`
}

type startupIntegrityMarkerFile struct {
	Present   bool   `json:"present"`
	SizeBytes int64  `json:"size_bytes"`
	ModTimeNS int64  `json:"mod_time_ns"`
	SHA256    string `json:"sha256,omitempty"`
}

type storeBackupFileManifest struct {
	File   string `json:"file"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// storeBackupSetManifest is published last. Restore tooling must ignore loose
// .db files and select only a set whose manifest, hashes, quick_checks and
// cross-store member/publication signature all verify.
type storeBackupSetManifest struct {
	Version                 int                      `json:"version"`
	MigrationPlan           string                   `json:"migration_plan"`
	SetID                   string                   `json:"set_id"`
	CreatedAt               int64                    `json:"created_at"`
	SourceIdentity          string                   `json:"source_identity,omitempty"`
	Main                    *storeBackupFileManifest `json:"main,omitempty"`
	Facts                   *storeBackupFileManifest `json:"facts,omitempty"`
	Meter                   *storeBackupFileManifest `json:"token_meter,omitempty"`
	ActiveMemberManifestSHA string                   `json:"active_member_manifest_sha256,omitempty"`
	PublishedSignatureSHA   string                   `json:"published_signature_sha256,omitempty"`
	PublishedFingerprint    string                   `json:"published_fingerprint,omitempty"`
	PublishedRangeStart     int64                    `json:"published_range_start,omitempty"`
	PublishedThrough        int64                    `json:"published_through,omitempty"`
	ServingGeneration       int64                    `json:"serving_generation,omitempty"`
}

// storeBackupRestoreReady is the durable activation record written after both
// restored databases and their cross-store authorization signature verify.
// Normal startup validates this record before any backup/migration/open.  The
// preceding IN_PROGRESS marker makes a crash between the two file publications
// fail closed instead of treating the missing facts database as a clean install.
type storeBackupRestoreReady struct {
	Version                 int                      `json:"version"`
	MigrationPlan           string                   `json:"migration_plan"`
	SetID                   string                   `json:"set_id"`
	ManifestSHA256          string                   `json:"manifest_sha256"`
	Main                    storeBackupFileManifest  `json:"main"`
	Facts                   storeBackupFileManifest  `json:"facts"`
	Meter                   *storeBackupFileManifest `json:"token_meter,omitempty"`
	ActiveMemberManifestSHA string                   `json:"active_member_manifest_sha256"`
	PublishedSignatureSHA   string                   `json:"published_signature_sha256"`
	PublishedFingerprint    string                   `json:"published_fingerprint"`
	PublishedRangeStart     int64                    `json:"published_range_start"`
	PublishedThrough        int64                    `json:"published_through"`
	ServingGeneration       int64                    `json:"serving_generation"`
}

// StoreReliabilityStatus 是 Monitor 自有 SQLite 的只读运维状态。它不返回
// 数据库或备份文件路径，避免管理接口泄露宿主机目录；所有字段均来自配置或
// 内存中的原子状态，读取它不会执行 quick_check、创建备份或争用 SQLite。
type StoreReliabilityStatus struct {
	IntegrityCheckedAt  int64 `json:"integrity_checked_at"`
	IntegrityOK         bool  `json:"integrity_ok"`
	BackupEnabled       bool  `json:"backup_enabled"`
	BackupIntervalHours int   `json:"backup_interval_hours"`
	BackupRetention     int   `json:"backup_retention"`
	BackupRetentionDays int   `json:"backup_retention_days"`
	LastBackupSuccessAt int64 `json:"last_backup_success_at"`
	LastBackupFailureAt int64 `json:"last_backup_failure_at"`
	LastBackupBytes     int64 `json:"last_backup_bytes"`
	BackupRunning       bool  `json:"backup_running"`
	BackupSetVerified   bool  `json:"backup_set_verified"`
	BackupSetSuccessAt  int64 `json:"backup_set_success_at"`
	BackupSetFailureAt  int64 `json:"backup_set_failure_at"`
}

func (m *Monitor) storeReliabilityStatus() StoreReliabilityStatus {
	return StoreReliabilityStatus{
		IntegrityCheckedAt:  m.storeIntegrityCheckedAt.Load(),
		IntegrityOK:         m.storeIntegrityOK.Load(),
		BackupEnabled:       m.cfg.StoreBackupEnabled && m.storeDB != nil && storeUsesFile(m.cfg.StorePath),
		BackupIntervalHours: int(m.storeBackupInterval() / time.Hour),
		BackupRetention:     m.storeBackupRetention(),
		BackupRetentionDays: m.storeBackupRetentionDays(),
		LastBackupSuccessAt: m.storeBackupLastSuccess.Load(),
		LastBackupFailureAt: m.storeBackupLastFailure.Load(),
		LastBackupBytes:     m.storeBackupBytes.Load(),
		BackupRunning:       m.storeManualBackupRunning.Load(),
		BackupSetVerified:   m.storeBackupSetVerified.Load(),
		BackupSetSuccessAt:  m.storeBackupSetLastSuccess.Load(),
		BackupSetFailureAt:  m.storeBackupSetLastFailure.Load(),
	}
}

func (m *Monitor) usageFactsStoreReliabilityStatus() StoreReliabilityStatus {
	if m.usageFactsDB == m.storeDB || (m.usageFactsDB == nil && strings.TrimSpace(m.cfg.UsageFactsStorePath) == "") {
		return m.storeReliabilityStatus()
	}
	return StoreReliabilityStatus{
		IntegrityCheckedAt:  m.usageFactsIntegrityCheckedAt.Load(),
		IntegrityOK:         m.usageFactsIntegrityOK.Load(),
		BackupEnabled:       m.cfg.StoreBackupEnabled && m.usageFactsDB != nil && storeUsesFile(m.cfg.UsageFactsStorePath),
		BackupIntervalHours: int(m.storeBackupInterval() / time.Hour),
		BackupRetention:     m.storeBackupRetention(),
		BackupRetentionDays: m.storeBackupRetentionDays(),
		LastBackupSuccessAt: m.usageFactsBackupLastSuccess.Load(),
		LastBackupFailureAt: m.usageFactsBackupLastFailure.Load(),
		LastBackupBytes:     m.usageFactsBackupBytes.Load(),
		BackupRunning:       m.storeManualBackupRunning.Load(),
		BackupSetVerified:   m.storeBackupSetVerified.Load(),
		BackupSetSuccessAt:  m.storeBackupSetLastSuccess.Load(),
		BackupSetFailureAt:  m.storeBackupSetLastFailure.Load(),
	}
}

// triggerManualStoreBackup 为受鉴权的本地运维/验收提供一次异步一致性备份。
// 它复用自动维护的同一把锁、VACUUM INTO、quick_check 和原子改名；
// 重复点击不会排队堆积，也不会读取或写入 NewAPI 数据库。
func (m *Monitor) triggerManualStoreBackup() bool {
	mainEnabled := m.cfg.StoreBackupEnabled && m.storeDB != nil && storeUsesFile(m.cfg.StorePath)
	factsEnabled := m.cfg.StoreBackupEnabled && m.usageFactsDB != nil && m.usageFactsDB != m.storeDB && storeUsesFile(m.cfg.UsageFactsStorePath)
	if (!mainEnabled && !factsEnabled) || !m.storeManualBackupRunning.CompareAndSwap(false, true) {
		return false
	}
	m.goGuarded("manual_backup", func() {
		defer m.storeManualBackupRunning.Store(false)
		ctx := m.taskContext()
		now := time.Now()
		if _, err := m.createStoreBackupSet(ctx, now, mainEnabled, factsEnabled); err != nil && !errors.Is(err, context.Canceled) {
			if storeBackupWasCommitted(err) {
				slog.Warn("手动备份已完成，旧恢复点清理待重试", "err", err)
				return
			}
			slog.Error("手动 Monitor 双库成套备份失败", "err", err)
		}
	})
	return true
}

func storeUsesFile(path string) bool {
	path = strings.TrimSpace(path)
	return path != "" && path != ":memory:" && !strings.Contains(path, "mode=memory") && path != "file::memory:"
}

func sqliteReadOnlyDSN(path string) string {
	u := &url.URL{Scheme: "file", Path: path}
	q := u.Query()
	q.Set("mode", "ro")
	q.Set("_pragma", "busy_timeout(5000)")
	u.RawQuery = q.Encode()
	return u.String()
}

// Large local snapshots under a constrained page cache suffer repeated
// major faults with a multi-GiB mapping. Use bounded SQLite page reads.
// Small files and direct shared mounts still benefit from mapped reads.
func sqliteBackupReadOnlyDSN(path string) string {
	if localBackupPageReads(path) {
		return sqliteReadOnlyDSN(path) + "&_pragma=mmap_size(0)"
	}
	return sqliteReadOnlyDSN(path) + "&_pragma=mmap_size(2147418112)"
}

// sqliteQuickCheck 必须读完 PRAGMA 返回的所有行；只有唯一的 ok 才算通过。
func sqliteQuickCheck(ctx context.Context, db *sql.DB) error {
	return sqliteQuickCheckQuery(ctx, db)
}

// preflightStoreIntegrity 对已存在文件使用只读连接，确保任何迁移前先挡住损坏库。
// 返回 false 表示文件尚不存在，由 openStore 在创建连接后再检查。
func preflightStoreIntegrity(path string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), storeIntegrityTimeout)
	defer cancel()
	return preflightStoreIntegrityContext(ctx, path)
}

func preflightStartupStoreIntegrity(parent context.Context, path string) (bool, error) {
	checked, _, err := preflightStartupStoreIntegrityMode(parent, path)
	return checked, err
}

// preflightStartupStoreIntegrityMode is the startup gate plus the reason for
// the result.  The marker-used bit is intentionally kept internal: callers
// that decide whether an immutable migration snapshot may use its control
// plane must know that the marker was actually validated, rather than merely
// observing that a stale marker file existed before the gate ran.
func preflightStartupStoreIntegrityMode(parent context.Context, path string) (checked bool, markerUsed bool, err error) {
	ctx, cancel := context.WithTimeout(parent, storeStartupIntegrityTimeout)
	defer cancel()
	if reused, err := consumeStartupIntegrityMarker(ctx, path); err != nil {
		return false, false, err
	} else if reused {
		return true, true, nil
	}
	if !storeUsesFile(path) {
		return false, false, nil
	}
	if _, statErr := os.Stat(path); errors.Is(statErr, os.ErrNotExist) {
		return false, false, nil
	} else if statErr != nil {
		return false, false, statErr
	}
	return false, false, fmt.Errorf("SQLite 启动完整性证明缺失；请先停止所有写入并执行离线 verify-store-integrity/候选库发布: %s", filepath.Base(path))
}

// Consume before any SQLite connection, including a read-only schema probe:
// SQLite can create an empty WAL while reading a clean WAL-mode database.
func consumeStartupIntegrityMarker(ctx context.Context, path string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	reused, err := reuseStartupIntegrityMarker(path)
	if err != nil {
		// A marker is the only startup proof. If it is malformed or its bytes no
		// longer match, remove it and fail closed; never turn a stale marker into
		// a multi-GiB startup scan or readiness.
		if removeErr := removeStartupIntegrityMarker(path); removeErr != nil {
			return false, fmt.Errorf("startup integrity marker invalid (%w), cleanup failed: %w", err, removeErr)
		}
		slog.Warn("SQLite 启动完整性证明失配，拒绝在启动阶段执行完整扫描", "store", filepath.Base(path), "err", err)
	}
	return reused, nil
}

func startupIntegrityMarkerPath(path string) string {
	return filepath.Clean(path) + startupIntegrityMarkerSuffix
}

func markerFileForStartupIntegrity(ctx context.Context, path string) (startupIntegrityMarkerFile, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return startupIntegrityMarkerFile{}, nil
	}
	if err != nil {
		return startupIntegrityMarkerFile{}, err
	}
	if !info.Mode().IsRegular() {
		return startupIntegrityMarkerFile{}, fmt.Errorf("startup integrity marker target is not a regular file: %s", path)
	}
	digest, size, err := fileSHA256Context(ctx, path)
	if err != nil {
		return startupIntegrityMarkerFile{}, err
	}
	if size != info.Size() {
		return startupIntegrityMarkerFile{}, errors.New("startup integrity marker target changed while hashing")
	}
	return startupIntegrityMarkerFile{
		Present:   true,
		SizeBytes: size,
		ModTimeNS: info.ModTime().UnixNano(),
		SHA256:    digest,
	}, nil
}

// reuseStartupIntegrityMarker verifies the file identity captured after a
// clean shutdown. The full SHA-256 values remain part of the durable proof and
// are logged for recovery/audit, but are deliberately not recomputed here:
// recomputing them would re-read every byte of a multi-GiB database during an
// ordinary restart and recreate the failure this proof is intended to avoid.
// A changed size or mtime invalidates the proof and fails the startup gate.
// It returns (false, nil) when no marker is present; the caller then requires
// an explicit offline validation instead of scanning the store on startup.
func reuseStartupIntegrityMarker(path string) (bool, error) {
	if !storeUsesFile(path) {
		return false, nil
	}
	markerPath := startupIntegrityMarkerPath(path)
	data, err := readSnapshotControlFile(markerPath)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var marker startupIntegrityMarker
	if err := json.Unmarshal(data, &marker); err != nil {
		return false, fmt.Errorf("parse startup integrity marker: %w", err)
	}
	if marker.Version != startupIntegrityMarkerVersion || marker.Path != normalizedStorePath(path) || strings.TrimSpace(marker.CreatedAt) == "" || !marker.Main.Present {
		return false, errors.New("startup integrity marker version/path is invalid")
	}
	if marker.Validation != startupIntegrityMarkerFull && marker.Validation != startupIntegrityMarkerClean {
		return false, errors.New("startup integrity marker validation mode is invalid")
	}
	if journal, err := os.Lstat(path + "-journal"); err == nil {
		if !journal.Mode().IsRegular() || journal.Size() != 0 {
			return false, errors.New("active SQLite journal invalidates startup integrity marker")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	allowMissingHash := marker.Validation == startupIntegrityMarkerClean
	if err := validateStartupIntegrityMarkerMetadata(path, marker.Main, allowMissingHash); err != nil {
		return false, fmt.Errorf("main %w", err)
	}
	if err := validateStartupIntegrityMarkerMetadata(path+"-wal", marker.WAL, allowMissingHash); err != nil {
		return false, fmt.Errorf("wal %w", err)
	}
	if err := removeStartupIntegrityMarker(path); err != nil {
		return false, fmt.Errorf("consume startup integrity marker: %w", err)
	}
	slog.Info("SQLite 复用已验证启动完整性证明", "store", filepath.Base(path), "validation", marker.Validation, "main_sha256", marker.Main.SHA256, "wal_present", marker.WAL.Present)
	return true, nil
}

// validateStartupIntegrityMarkerMetadata is the fast half of marker
// validation used only by ordinary startup. The hash is intentionally not
// recomputed here. Full markers retain the hash produced by offline
// quick_check; clean-shutdown markers rely on SQLite's closed-handle atomicity
// and retain only the file identity metadata. Any replacement or active
// journal still invalidates the proof and fails startup closed.
func validateStartupIntegrityMarkerMetadata(path string, want startupIntegrityMarkerFile, allowMissingHash bool) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		if want.Present {
			return fmt.Errorf("startup integrity marker target disappeared: %s", filepath.Base(path))
		}
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("startup integrity marker target is not a regular file: %s", path)
	}
	if !want.Present {
		return fmt.Errorf("startup integrity marker target appeared: %s", filepath.Base(path))
	}
	if want.SizeBytes < 0 || (!allowMissingHash && len(want.SHA256) != sha256.Size*2) || (allowMissingHash && want.SHA256 != "" && len(want.SHA256) != sha256.Size*2) || want.ModTimeNS == 0 {
		return fmt.Errorf("startup integrity marker entry invalid: %s", filepath.Base(path))
	}
	if info.Size() != want.SizeBytes || info.ModTime().UnixNano() != want.ModTimeNS {
		return fmt.Errorf("startup integrity marker file identity changed: %s", filepath.Base(path))
	}
	return nil
}

func removeStartupIntegrityMarker(path string) error {
	markerPath := startupIntegrityMarkerPath(path)
	if err := os.Remove(markerPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncDirectory(filepath.Dir(markerPath))
}

func markerMetadataForStartupIntegrity(path string) (startupIntegrityMarkerFile, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return startupIntegrityMarkerFile{}, nil
	}
	if err != nil {
		return startupIntegrityMarkerFile{}, err
	}
	if !info.Mode().IsRegular() {
		return startupIntegrityMarkerFile{}, fmt.Errorf("startup integrity marker target is not a regular file: %s", path)
	}
	return startupIntegrityMarkerFile{Present: true, SizeBytes: info.Size(), ModTimeNS: info.ModTime().UnixNano()}, nil
}

func persistStartupIntegrityMarker(marker startupIntegrityMarker) error {
	data, err := json.MarshalIndent(marker, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	markerPath := startupIntegrityMarkerPath(marker.Path)
	tmpPath := markerPath + fmt.Sprintf(".tmp-%d", time.Now().UnixNano())
	file, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, markerPath); err != nil {
		return err
	}
	cleanup = false
	return syncDirectory(filepath.Dir(markerPath))
}

func writeStartupIntegrityMarker(ctx context.Context, path string) error {
	if !storeUsesFile(path) {
		return nil
	}
	path = filepath.Clean(path)
	for _, suffix := range []string{"-journal"} {
		info, err := os.Lstat(path + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() != 0 {
			return fmt.Errorf("active SQLite %s prevents clean-shutdown marker", suffix)
		}
	}
	markerCtx := storeOperationContext(ctx, "shutdown")
	mainFile, err := markerFileForStartupIntegrity(markerCtx, path)
	if err != nil {
		return err
	}
	if !mainFile.Present {
		return nil
	}
	walFile, err := markerFileForStartupIntegrity(markerCtx, path+"-wal")
	if err != nil {
		return err
	}
	marker := startupIntegrityMarker{
		Version:    startupIntegrityMarkerVersion,
		Path:       normalizedStorePath(path),
		CreatedAt:  time.Now().UTC().Format(time.RFC3339Nano),
		Validation: startupIntegrityMarkerFull,
		Main:       mainFile,
		WAL:        walFile,
	}
	if err := persistStartupIntegrityMarker(marker); err != nil {
		return err
	}
	slog.Info("SQLite 写入优雅关停完整性证明", "store", filepath.Base(path), "main_sha256", mainFile.SHA256, "wal_present", walFile.Present)
	return nil
}

// writeStartupIntegrityCleanMarker records only the current file identity after
// all writers have closed. It never reads the database bytes and is therefore
// safe for the normal stop path. The database must have entered this stop from
// a verified startup or offline maintenance state; full quick_check remains an
// explicit offline command.
func writeStartupIntegrityCleanMarker(ctx context.Context, path string) error {
	if !storeUsesFile(path) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	path = filepath.Clean(path)
	if journal, err := os.Lstat(path + "-journal"); err == nil {
		if !journal.Mode().IsRegular() || journal.Size() != 0 {
			return fmt.Errorf("active SQLite journal prevents clean-shutdown marker")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	mainFile, err := markerMetadataForStartupIntegrity(path)
	if err != nil {
		return err
	}
	if !mainFile.Present {
		return nil
	}
	walFile, err := markerMetadataForStartupIntegrity(path + "-wal")
	if err != nil {
		return err
	}
	marker := startupIntegrityMarker{
		Version:    startupIntegrityMarkerVersion,
		Path:       normalizedStorePath(path),
		CreatedAt:  time.Now().UTC().Format(time.RFC3339Nano),
		Validation: startupIntegrityMarkerClean,
		Main:       mainFile,
		WAL:        walFile,
	}
	if err := persistStartupIntegrityMarker(marker); err != nil {
		return err
	}
	slog.Info("SQLite 写入无扫描优雅关停证明", "store", filepath.Base(path), "wal_present", walFile.Present)
	return nil
}

func preflightStoreIntegrityContext(ctx context.Context, path string) (bool, error) {
	return preflightStoreIntegrityWithCheck(ctx, path, func(ctx context.Context, db *sql.DB, _ string, _ os.FileInfo) error {
		return sqliteQuickCheck(ctx, db)
	})
}

func preflightStoreIntegrityWithCheck(ctx context.Context, path string, check func(context.Context, *sql.DB, string, os.FileInfo) error) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !storeUsesFile(path) {
		return false, nil
	}
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("SQLite 路径不是普通文件: %s", path)
	}
	db, err := sql.Open("sqlite", sqliteReadOnlyDSN(path))
	if err != nil {
		return false, err
	}
	defer db.Close()
	return true, runStoreStage(ctx, "current_quick_check", path, func() error { return check(ctx, db, path, info) })
}

func checkGORMStoreIntegrity(db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), storeIntegrityTimeout)
	defer cancel()
	return sqliteQuickCheck(ctx, sqlDB)
}

// VerifyStoreIntegrityForMaintenance performs the full current-store
// quick_check with the offline-maintenance budget and, only after the read-only
// check completes, writes the clean-shutdown proof consumed by the next normal
// startup. The caller must stop all writers before invoking it. This is kept
// separate from startup so a cold restart never silently turns into an
// unbounded maintenance job.
func VerifyStoreIntegrityForMaintenance(parent context.Context, path string) error {
	ctx, cancel := context.WithTimeout(storeOperationContext(parent, "offline_maintenance"), storeOfflineIntegrityTimeout)
	defer cancel()
	checked, err := preflightStoreIntegrityWithCheck(ctx, path, startupSQLiteQuickCheck)
	if err != nil {
		return err
	}
	if !checked {
		return fmt.Errorf("SQLite 文件不存在，未生成完整性证明: %s", path)
	}
	markerCtx, markerCancel := context.WithTimeout(ctx, storeOfflineIntegrityTimeout)
	defer markerCancel()
	return writeStartupIntegrityMarker(markerCtx, path)
}

func (m *Monitor) storeBackupInterval() time.Duration {
	hours := m.cfg.StoreBackupIntervalHours
	if hours <= 0 {
		hours = 24
	}
	if hours > 24*31 {
		hours = 24 * 31
	}
	return time.Duration(hours) * time.Hour
}

// storeBackupStaleAfter is the age at which the newest backup is reported
// stale. A fixed daily time backs up every 24 hours (failures are retried), so
// a day plus an hour of slack is already late; interval mode keeps two
// intervals.
func (m *Monitor) storeBackupStaleAfter() time.Duration {
	if _, ok := storeBackupDailyAt(m.cfg.StoreBackupDailyAt); ok {
		return 25 * time.Hour
	}
	return 2*m.storeBackupInterval() + 10*time.Minute
}

func (m *Monitor) storeBackupRetention() int {
	retention := m.cfg.StoreBackupRetention
	if retention <= 0 {
		retention = 7
	}
	if retention > 365 {
		retention = 365
	}
	return retention
}

func (m *Monitor) storeBackupDir() string {
	if dir := strings.TrimSpace(m.cfg.StoreBackupDir); dir != "" {
		return dir
	}
	return filepath.Join(filepath.Dir(m.cfg.StorePath), "backups")
}

func (m *Monitor) storeBackupRetentionDays() int {
	days := m.cfg.StoreBackupRetentionDays
	if days < 0 {
		return 0
	}
	if days > 365 {
		return 365
	}
	return days
}

// startStoreMaintenance 延迟首次备份，避开启动迁移和第一轮同步；之后每次只在
// 上一次任务结束后计时，不会因慢盘产生重叠备份。
func (m *Monitor) startStoreMaintenance(ctx context.Context) {
	mainEnabled := m.storeDB != nil && storeUsesFile(m.cfg.StorePath)
	factsEnabled := m.usageFactsDB != nil && m.usageFactsDB != m.storeDB && storeUsesFile(m.cfg.UsageFactsStorePath)
	if !m.cfg.StoreBackupEnabled || (!mainEnabled && !factsEnabled) {
		return
	}
	if at, ok := storeBackupDailyAt(m.cfg.StoreBackupDailyAt); ok {
		m.storeMaintenanceOnce.Do(func() {
			m.goSupervised(ctx, "daily_store_backup", func(ctx context.Context) { m.runDailyStoreBackups(ctx, at, mainEnabled, factsEnabled) })
		})
		return
	} else if m.cfg.StoreBackupDailyAt != "" {
		slog.Warn("MONITOR_STORE_BACKUP_DAILY_AT 格式无效（应为 HH:MM，UTC），改用按间隔备份", "value", m.cfg.StoreBackupDailyAt)
	}
	m.storeMaintenanceOnce.Do(func() {
		m.goSupervised(ctx, "store_maintenance", func(ctx context.Context) {
			initial := time.NewTimer(5 * time.Minute)
			defer initial.Stop()
			select {
			case <-ctx.Done():
				return
			case <-initial.C:
			}
			retentionPending := false
			var nextBackupAt time.Time
			for {
				now := time.Now()
				if retentionPending {
					retentionPending = m.retryStoreBackupRetention(ctx, now, mainEnabled, factsEnabled) != nil
				}
				// A cleanup failure (including an unreadable old manifest) must
				// not make adoption failure manufacture another full snapshot.
				if now.Before(nextBackupAt) {
					delay := time.Until(nextBackupAt)
					if retentionPending && delay > storeBackupDailyRetryDelay {
						delay = storeBackupDailyRetryDelay
					}
					timer := time.NewTimer(delay)
					select {
					case <-ctx.Done():
						timer.Stop()
						return
					case <-timer.C:
						continue
					}
				}
				if delay, err := m.storeBackupResumeDelay(ctx, now, mainEnabled, factsEnabled); err != nil {
					slog.Warn("无法复用现有在线备份，尝试生成新备份", "err", err)
				} else if delay > 0 {
					if retentionPending && delay > storeBackupDailyRetryDelay {
						delay = storeBackupDailyRetryDelay
					}
					slog.Info("现有成套备份已验证，延续原备份周期", "next_in", delay)
					timer := time.NewTimer(delay)
					select {
					case <-ctx.Done():
						timer.Stop()
						return
					case <-timer.C:
						continue
					}
				}
				_, backupErr := m.createStoreBackupSet(ctx, now, mainEnabled, factsEnabled)
				if err := backupErr; err != nil {
					if storeBackupWasCommitted(err) {
						nextBackupAt = now.Add(m.storeBackupInterval())
						retentionPending = true
						slog.Warn("Monitor 双库备份已完成，旧恢复点清理待重试", "err", err)
					} else if !errors.Is(err, context.Canceled) {
						slog.Error("Monitor 双库成套在线备份失败", "err", err)
					}
				} else {
					nextBackupAt = now.Add(m.storeBackupInterval())
					slog.Info("Monitor 双库成套在线备份完成")
				}
				delay := m.storeBackupInterval()
				if (retentionPending || errors.Is(backupErr, errMeterBackupWaiting)) && delay > storeBackupDailyRetryDelay {
					delay = storeBackupDailyRetryDelay
				}
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
		})
	})
}

func storeBackupFile(ctx context.Context, path string) (*storeBackupFileManifest, error) {
	var digest string
	var bytes int64
	if err := runStoreStage(ctx, "backup_file_digest", path, func() error {
		var err error
		digest, bytes, err = fileSHA256Context(ctx, path)
		return err
	}); err != nil {
		return nil, err
	}
	return &storeBackupFileManifest{File: filepath.Base(path), Bytes: bytes, SHA256: digest}, nil
}

func storeBackupSourceBytes(paths ...string) (int64, error) {
	var total int64
	seen := make(map[string]bool)
	for _, raw := range paths {
		path := normalizedStorePath(raw)
		if path == "" || seen[path] || !storeUsesFile(path) {
			continue
		}
		seen[path] = true
		for _, candidate := range []string{path, path + "-wal"} {
			info, err := os.Stat(candidate)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return 0, err
			}
			if !info.Mode().IsRegular() {
				return 0, fmt.Errorf("备份源不是普通文件: %s", candidate)
			}
			total += info.Size()
		}
	}
	return total, nil
}

func preflightStoreBackupSpace(dir string, paths ...string) error {
	_, err := preflightBackupSources(dir, paths...)
	return err
}

func preflightBackupSources(dir string, paths ...string) (int64, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return 0, err
	}
	sourceBytes, err := storeBackupSourceBytes(paths...)
	if err != nil {
		return 0, err
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(dir, &fs); err != nil {
		return 0, err
	}
	free := int64(fs.Bavail * uint64(fs.Bsize))
	reserve := int64(2 * 1024 * 1024 * 1024)
	if proportional := sourceBytes / 5; proportional > reserve {
		reserve = proportional
	}
	required := sourceBytes + reserve
	if sourceBytes <= 0 || free < required {
		return 0, fmt.Errorf("备份目标空间不足: source_and_wal=%d free=%d required=%d", sourceBytes, free, required)
	}
	return sourceBytes, nil
}

func hashStoreMemberManifest(ctx context.Context, path string) (string, map[int64]int64, error) {
	db, err := sql.Open("sqlite", sqliteReadOnlyDSN(path))
	if err != nil {
		return "", nil, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT user_id,active,tracked_revision,current_group_id
 FROM usage_member_controls ORDER BY user_id`)
	if err != nil {
		return "", nil, err
	}
	defer rows.Close()
	h := sha256.New()
	active := make(map[int64]int64)
	for rows.Next() {
		var id, revision, groupID int64
		var enabled bool
		if err := rows.Scan(&id, &enabled, &revision, &groupID); err != nil {
			return "", nil, err
		}
		_, _ = fmt.Fprintf(h, "%d|%t|%d|%d\n", id, enabled, revision, groupID)
		if enabled {
			active[id] = revision
		}
	}
	if err := rows.Err(); err != nil {
		return "", nil, err
	}
	return hex.EncodeToString(h.Sum(nil)), active, nil
}

func verifyStoreBackupPublication(
	ctx context.Context,
	path string,
	active map[int64]int64,
	manifest *storeBackupSetManifest,
) error {
	db, err := sql.Open("sqlite", sqliteReadOnlyDSN(path))
	if err != nil {
		return err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT user_id,tracked_revision,source_epoch,classification_version,
 query_semantics_version,source_floor_hour,verified_through_hour
 FROM usage_fact_published_members ORDER BY user_id`)
	if err != nil {
		return err
	}
	h := sha256.New()
	ids := make([]int64, 0)
	for rows.Next() {
		var id, revision, classification, semantics, floor, verified int64
		var epoch string
		if err := rows.Scan(&id, &revision, &epoch, &classification, &semantics, &floor, &verified); err != nil {
			_ = rows.Close()
			return err
		}
		mainRevision, activeMember := active[id]
		if !activeMember || !storeBackupPublicationRevisionCompatible(mainRevision, revision) {
			_ = rows.Close()
			return fmt.Errorf("备份发布成员与主库权限版本不一致: user_id=%d facts_revision=%d main_revision=%d",
				id, revision, mainRevision)
		}
		ids = append(ids, id)
		_, _ = fmt.Fprintf(h, "%d|%d|%s|%d|%d|%d|%d\n", id, revision, epoch, classification, semantics, floor, verified)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	manifest.PublishedSignatureSHA = hex.EncodeToString(h.Sum(nil))
	var stateFingerprint string
	if err := db.QueryRowContext(ctx, `SELECT COALESCE(published_fingerprint,''),published_range_start,
 published_through,serving_generation FROM usage_fact_sync_states WHERE id=1`).Scan(
		&stateFingerprint, &manifest.PublishedRangeStart, &manifest.PublishedThrough, &manifest.ServingGeneration,
	); err != nil {
		return err
	}
	wantFingerprint := ""
	if len(ids) > 0 {
		wantFingerprint = portalMemberFingerprintFromIDs(ids)
	}
	if stateFingerprint != wantFingerprint {
		return fmt.Errorf("备份 facts 发布指纹不一致: state=%q rows=%q", stateFingerprint, wantFingerprint)
	}
	manifest.PublishedFingerprint = stateFingerprint
	return nil
}

// storeBackupPublicationRevisionCompatible mirrors the serving layer's one
// explicit legacy transition. Before tracked revisions were persisted in the
// facts store, an active member was published as revision 0; the main-store
// migration initializes that same member at revision 1. That pair represents
// the same first lifecycle and is safe to back up together. Every later
// revision mismatch still means a remove/rejoin hand-off is incomplete and
// must fail closed.
func storeBackupPublicationRevisionCompatible(mainRevision, factsRevision int64) bool {
	return mainRevision == factsRevision || (mainRevision == 1 && factsRevision == 0)
}

func publishBackupManifest(ctx context.Context, dir string, manifest storeBackupSetManifest) (string, error) {
	var path string
	err := runStoreStage(ctx, "backup_manifest_publish", dir, func() error {
		var writeErr error
		path, writeErr = writeStoreBackupSetManifest(dir, manifest)
		return writeErr
	})
	// Return the owned path even if the budget expired during the rename.
	return path, err
}

func writeStoreBackupSetManifest(dir string, manifest storeBackupSetManifest) (string, error) {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return "", err
	}
	data = append(data, '\n')
	finalPath := filepath.Join(dir, storeBackupSetPrefix+manifest.SetID+storeBackupSetSuffix)
	tmpPath := finalPath + fmt.Sprintf(".tmp-%d", time.Now().UnixNano())
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	_, writeErr := f.Write(data)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil {
		return "", writeErr
	}
	if syncErr != nil {
		return "", syncErr
	}
	if closeErr != nil {
		return "", closeErr
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return "", err
	}
	cleanup = false
	if err := syncDirectory(dir); err != nil {
		return finalPath, err
	}
	return finalPath, nil
}

func verifyStoreBackupSetFile(ctx context.Context, dir string, expected *storeBackupFileManifest) (string, error) {
	return verifyBackupWithMirrors(ctx, dir, expected, nil)
}

func verifyBackupWithMirrors(ctx context.Context, dir string, expected *storeBackupFileManifest, mirrors map[string]string) (string, error) {
	if expected == nil || expected.File == "" || filepath.Base(expected.File) != expected.File {
		return "", errors.New("备份集文件名无效")
	}
	path := filepath.Join(dir, expected.File)
	return checkBackupMember(ctx, path, expected, mirrors[path])
}

func checkBackupMember(ctx context.Context, path string, expected *storeBackupFileManifest, mirror string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() != expected.Bytes || expected.Bytes <= 0 {
		return "", fmt.Errorf("备份集文件类型/大小不一致: %s", expected.File)
	}
	actual, err := storeBackupFile(ctx, path)
	if err != nil {
		return "", err
	}
	if actual.Bytes != expected.Bytes || actual.SHA256 != expected.SHA256 {
		return "", fmt.Errorf("备份集文件 hash 不一致: %s", expected.File)
	}
	checkPath := path
	if mirror != "" {
		if err := verifyBackupMirror(ctx, path, mirror, expected); err != nil {
			return "", err
		}
		checkPath = mirror
	}
	db, err := sql.Open("sqlite", sqliteBackupReadOnlyDSN(checkPath))
	if err != nil {
		return "", err
	}
	checkErr := runStoreStage(ctx, "backup_member_quick_check", path, func() error { return sqliteQuickCheck(ctx, db) })
	closeErr := db.Close()
	if checkErr != nil {
		return "", checkErr
	}
	if closeErr != nil {
		return "", closeErr
	}
	if mirror != "" {
		if err := checkPublishedFileUnchanged(path, info); err != nil {
			return "", err
		}
		if err := verifyPinnedSnapshotSidecars(mirror); err != nil {
			return "", err
		}
	}
	return path, nil
}

// verifyStoreBackupSetManifest is the restore-side gate. It performs no
// writes: a new-volume restore may call it before copying either database.
func verifyStoreBackupSetManifest(ctx context.Context, manifestPath string) (storeBackupSetManifest, error) {
	return verifyStoreBackupManifest(ctx, manifestPath, nil)
}

// checked is never loaded from disk. Only the creator can supply the exact
// in-memory set whose snapshots just passed quick_check in this operation.
func verifyStoreBackupManifest(ctx context.Context, manifestPath string, checked *storeBackupSetManifest) (storeBackupSetManifest, error) {
	var manifest storeBackupSetManifest
	info, err := os.Lstat(manifestPath)
	if err != nil {
		return manifest, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > 1<<20 {
		return manifest, errors.New("备份集 manifest 不是可接受的普通文件")
	}
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		return manifest, err
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		return manifest, err
	}
	// Version is the restore-format compatibility contract. MigrationPlan is
	// provenance: a newer image must be able to restore a verified backup from
	// the immediately preceding schema plan and then run its normal adjacent
	// pre-migration snapshot/AutoMigrate gate. Treating the current plan ID as
	// the format version would make all existing disaster-recovery sets unusable
	// at the exact moment an upgrade is deployed.
	if !manifest.validMembers() || strings.TrimSpace(manifest.MigrationPlan) == "" || manifest.SetID == "" ||
		filepath.Base(manifestPath) != storeBackupSetPrefix+manifest.SetID+storeBackupSetSuffix ||
		(manifest.Main == nil && manifest.Facts == nil) {
		return manifest, errors.New("备份集 manifest 版本/标识无效")
	}
	verify := verifyStoreBackupSetFile
	if checked != nil {
		if !reflect.DeepEqual(manifest, *checked) {
			return manifest, errors.New("发布的备份清单与本轮已校验的快照不一致")
		}
		verify = verifyFreshBackupFile
	}
	dir := filepath.Dir(manifestPath)
	var mainPath, factsPath string
	if manifest.Meter != nil {
		if _, err = verify(ctx, dir, manifest.Meter); err != nil {
			return manifest, fmt.Errorf("Token 计量库备份校验失败: %w", err)
		}
	}
	if manifest.Main != nil {
		mainPath, err = verify(ctx, dir, manifest.Main)
		if err != nil {
			return manifest, err
		}
	}
	if manifest.Facts != nil {
		factsPath, err = verify(ctx, dir, manifest.Facts)
		if err != nil {
			return manifest, err
		}
	}
	if mainPath != "" && factsPath != "" {
		memberHash, active, err := hashStoreMemberManifest(ctx, mainPath)
		if err != nil {
			return manifest, err
		}
		observed := storeBackupSetManifest{}
		if err := verifyStoreBackupPublication(ctx, factsPath, active, &observed); err != nil {
			return manifest, err
		}
		if memberHash != manifest.ActiveMemberManifestSHA || observed.PublishedSignatureSHA != manifest.PublishedSignatureSHA ||
			observed.PublishedFingerprint != manifest.PublishedFingerprint ||
			observed.PublishedRangeStart != manifest.PublishedRangeStart || observed.PublishedThrough != manifest.PublishedThrough ||
			observed.ServingGeneration != manifest.ServingGeneration {
			return manifest, errors.New("备份集权限/发布签名与 manifest 不一致")
		}
	}
	return manifest, nil
}

func validateStoreRestoreLeafName(name, field string) error {
	if name == "" || name == "." || name == ".." || filepath.IsAbs(name) || filepath.Base(name) != name ||
		strings.ContainsAny(name, `/\\`) {
		return fmt.Errorf("%s 必须是安全的单层文件名", field)
	}
	for _, reserved := range []string{storeBackupRestoreBusyName, storeBackupRestoreReadyName, storeBackupRestoreActiveName} {
		if name == reserved || "."+name+".restore-tmp" == reserved {
			return fmt.Errorf("%s 不得使用恢复协议保留名", field)
		}
	}
	return nil
}

func loadStoreRestoreReadyRecord(readyPath string) (storeBackupRestoreReady, error) {
	var ready storeBackupRestoreReady
	info, err := os.Lstat(readyPath)
	if err != nil {
		return ready, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > 1<<20 {
		return ready, errors.New("恢复 READY 不是可接受的普通文件")
	}
	data, err := os.ReadFile(readyPath)
	if err != nil {
		return ready, err
	}
	if err := json.Unmarshal(data, &ready); err != nil {
		return ready, err
	}
	if !ready.validMembers() || ready.MigrationPlan == "" || ready.SetID == "" || ready.ManifestSHA256 == "" {
		return ready, errors.New("恢复 READY 版本/计划/标识无效")
	}
	return ready, nil
}

func loadAndVerifyStoreRestoreReady(ctx context.Context, readyPath, mainPath, factsPath string) error {
	ready, err := loadStoreRestoreReadyRecord(readyPath)
	if err != nil {
		return err
	}
	if ready.Main.File != filepath.Base(mainPath) || ready.Facts.File != filepath.Base(factsPath) {
		return errors.New("恢复 READY 文件名与启动配置不匹配")
	}
	dir := filepath.Dir(mainPath)
	if ready.Meter != nil {
		if _, err := verifyStoreBackupSetFile(ctx, dir, ready.Meter); err != nil {
			return fmt.Errorf("恢复 Token 计量库启动校验失败: %w", err)
		}
	}
	verifiedMain, err := verifyStoreBackupSetFile(ctx, dir, &ready.Main)
	if err != nil {
		return fmt.Errorf("恢复主库启动校验失败: %w", err)
	}
	verifiedFacts, err := verifyStoreBackupSetFile(ctx, dir, &ready.Facts)
	if err != nil {
		return fmt.Errorf("恢复 facts 启动校验失败: %w", err)
	}
	memberHash, active, err := hashStoreMemberManifest(ctx, verifiedMain)
	if err != nil {
		return err
	}
	observed := storeBackupSetManifest{}
	if err := verifyStoreBackupPublication(ctx, verifiedFacts, active, &observed); err != nil {
		return err
	}
	if memberHash != ready.ActiveMemberManifestSHA || observed.PublishedSignatureSHA != ready.PublishedSignatureSHA ||
		observed.PublishedFingerprint != ready.PublishedFingerprint || observed.PublishedRangeStart != ready.PublishedRangeStart ||
		observed.PublishedThrough != ready.PublishedThrough || observed.ServingGeneration != ready.ServingGeneration {
		return errors.New("恢复后权限/发布签名与 READY 不一致")
	}
	return nil
}

// preflightStoreRestoreActivation runs before createPreMigrationSnapshot and
// every AutoMigrate. A complete restore is re-verified, then READY is atomically
// renamed to the permanent ACTIVATED audit record before ordinary DB writes.
func (m *Monitor) preflightStoreRestoreActivation(parent context.Context, mainPath, factsPath string) error {
	mainFile, factsFile := storeUsesFile(mainPath), storeUsesFile(factsPath)
	dirs := make([]string, 0, 2)
	if mainFile {
		dirs = append(dirs, filepath.Clean(filepath.Dir(mainPath)))
	}
	if factsFile {
		factsDir := filepath.Clean(filepath.Dir(factsPath))
		if len(dirs) == 0 || factsDir != dirs[0] {
			dirs = append(dirs, factsDir)
		}
	}
	markerDir := ""
	for _, dir := range dirs {
		for _, name := range []string{storeBackupRestoreBusyName, storeBackupRestoreReadyName, storeBackupRestoreActiveName} {
			if _, err := os.Lstat(filepath.Join(dir, name)); err == nil {
				if markerDir != "" && markerDir != dir {
					return errors.New("多个目录同时存在恢复协议标记，拒绝选择数据库")
				}
				markerDir = dir
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	if markerDir == "" {
		return nil
	}
	if !mainFile || !factsFile || sameStorePath(mainPath, factsPath) ||
		filepath.Clean(filepath.Dir(mainPath)) != filepath.Clean(filepath.Dir(factsPath)) ||
		markerDir != filepath.Clean(filepath.Dir(mainPath)) {
		return errors.New("检测到恢复协议标记，但 main/facts 启动路径不是同目录的两个独立文件")
	}
	mainDir := markerDir
	busyPath := filepath.Join(mainDir, storeBackupRestoreBusyName)
	readyPath := filepath.Join(mainDir, storeBackupRestoreReadyName)
	activePath := filepath.Join(mainDir, storeBackupRestoreActiveName)
	if activeInfo, activeErr := os.Lstat(activePath); activeErr == nil {
		if !activeInfo.Mode().IsRegular() {
			return errors.New("恢复 ACTIVATED 不是普通文件")
		}
		// ACTIVATED is a permanent origin audit record, not a schema-version
		// lock. Future images legitimately advance preMigrationPlanID and run
		// their own adjacent snapshot/migration gate after this preflight.
		activeRecord, err := loadStoreRestoreReadyRecord(activePath)
		if err != nil {
			return fmt.Errorf("恢复 ACTIVATED 审计记录无效: %w", err)
		}
		if activeRecord.Main.File != filepath.Base(mainPath) || activeRecord.Facts.File != filepath.Base(factsPath) {
			return errors.New("恢复 ACTIVATED 记录与 main/facts 启动文件名不匹配")
		}
		if err := m.checkMeterActivation(mainDir, activeRecord); err != nil {
			return err
		}
		for _, path := range []string{mainPath, factsPath} {
			info, err := os.Lstat(path)
			if err != nil {
				return fmt.Errorf("已激活恢复卷缺少成套数据库 %s: %w", filepath.Base(path), err)
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("已激活恢复卷数据库 %s 不是普通文件", filepath.Base(path))
			}
		}
		// ACTIVATED is the atomic hand-off point. A crash after that rename may
		// leave the older markers, but must not turn an already verified pair
		// back into an incomplete restore. Writable startup removes only those
		// stale markers; ACTIVATED remains as the durable audit trail.
		for _, stale := range []string{readyPath, busyPath} {
			if err := os.Remove(stale); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		return syncDirectory(mainDir)
	} else if !errors.Is(activeErr, os.ErrNotExist) {
		return activeErr
	}
	_, busyErr := os.Lstat(busyPath)
	_, readyErr := os.Lstat(readyPath)
	busyExists := busyErr == nil
	readyExists := readyErr == nil
	if busyErr != nil && !errors.Is(busyErr, os.ErrNotExist) {
		return busyErr
	}
	if readyErr != nil && !errors.Is(readyErr, os.ErrNotExist) {
		return readyErr
	}
	if !busyExists && !readyExists {
		return nil
	}
	if !readyExists {
		return errors.New("检测到未完成的 main/facts 新卷恢复；缺少 READY，拒绝启动或创建空 facts 库")
	}
	// First activation hashes and quick-checks both complete databases. A
	// multi-GiB facts store cannot safely share the ordinary 60-second probe;
	// use the same size-based maintenance budget as backup/restore.
	ready, err := loadStoreRestoreReadyRecord(readyPath)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, runtimeBackupBudget(storeBackupMemberBytes(&ready.Main, &ready.Facts, ready.Meter)))
	defer cancel()
	if err = m.checkMeterActivation(mainDir, ready); err != nil {
		return err
	}
	if err := loadAndVerifyStoreRestoreReady(ctx, readyPath, mainPath, factsPath); err != nil {
		return fmt.Errorf("恢复卷启动门禁失败: %w", err)
	}
	// Rename is the single atomic activation point. The JSON content is kept as
	// an audit record, while later legitimate application writes no longer need
	// to match the immutable restore hashes on every restart.
	if err := os.Rename(readyPath, activePath); err != nil {
		return fmt.Errorf("激活恢复 READY 失败: %w", err)
	}
	if busyExists {
		if err := os.Remove(busyPath); err != nil {
			return fmt.Errorf("消费恢复 IN_PROGRESS 失败: %w", err)
		}
	}
	return syncDirectory(mainDir)
}

// Flush large restores in bounded runs. Accumulating dirty pages for an
// entire member can block unrelated SQLite commits during final writeback.
// The caller still syncs and verifies the completed file before publication.
func copyStoreRestoreMember(ctx context.Context, dst *os.File, src io.Reader, expected int64) error {
	const chunk = 16 << 20
	buf := make([]byte, 1<<20)
	input := snapshotDigestReader{ctx: ctx, Reader: src}
	output := struct{ io.Writer }{dst}
	started := time.Now()
	var syncs int
	for expected > chunk {
		n, err := io.CopyBuffer(output, io.LimitReader(input, chunk), buf)
		if err != nil {
			return err
		}
		if n != chunk {
			return io.ErrUnexpectedEOF
		}
		if err := dst.Sync(); err != nil {
			return err
		}
		syncs++
		expected -= n
	}
	n, err := io.CopyBuffer(output, io.LimitReader(input, expected+1), buf)
	if err != nil {
		return err
	}
	if n != expected {
		return errors.New("恢复文件大小与清单不一致")
	}
	if syncs > 0 {
		slog.Info("SQLite restore copy", "segments_synced", syncs, "elapsed_ms", time.Since(started).Milliseconds())
	}
	return ctx.Err()
}

func (m *Monitor) markBackupSetFailed(mainEnabled, factsEnabled bool) {
	failedAt := time.Now().Unix()
	m.storeBackupSetLastFailure.Store(failedAt)
	m.storeBackupSetVerified.Store(false)
	if mainEnabled {
		m.storeBackupLastFailure.Store(failedAt)
	}
	if factsEnabled {
		m.usageFactsBackupLastFailure.Store(failedAt)
	}
}

func prepareStoreRestoreDirectory(targetDir string) error {
	info, err := os.Lstat(targetDir)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.Mkdir(targetDir, 0o700); err != nil {
			return fmt.Errorf("创建恢复目录失败: %w", err)
		}
	} else if err != nil {
		return err
	} else if info.Mode()&os.ModeSymlink != 0 {
		return errors.New("恢复目标不得是符号链接")
	} else if !info.IsDir() {
		return errors.New("恢复目标不是目录")
	}
	entries, err := os.ReadDir(targetDir)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return errors.New("恢复目标必须是全新的空目录/空数据卷；拒绝覆盖现有文件")
	}
	return nil
}

// RestoreStoreBackupSet restores one verified runtime main+facts [+meter] backup set
// into a brand-new empty directory/volume.  It never opens a production DSN,
// never overwrites an existing file, stages both databases under hidden names,
// re-runs hash/quick_check and the cross-store member/publication signature,
// then writes READY last.  A crash before READY is therefore not startable.
func RestoreStoreBackupSet(parent context.Context, manifestPath, targetDir, mainName, factsName string) error {
	ctx, cancel := context.WithTimeout(parent, storeBackupRestoreBudget(manifestPath))
	defer cancel()
	if err := validateStoreRestoreLeafName(mainName, "main-name"); err != nil {
		return err
	}
	if err := validateStoreRestoreLeafName(factsName, "facts-name"); err != nil {
		return err
	}
	if mainName == factsName {
		return errors.New("main-name 与 facts-name 不得相同")
	}
	manifest, err := verifyStoreBackupSetManifest(ctx, manifestPath)
	if err != nil {
		return fmt.Errorf("备份集校验失败: %w", err)
	}
	if manifest.Main == nil || manifest.Facts == nil {
		return errors.New("运行期灾备恢复要求 main+facts 成套 manifest")
	}
	manifestData, err := os.ReadFile(manifestPath)
	if err != nil {
		return err
	}
	manifestDigest := sha256.Sum256(manifestData)
	manifestHash := hex.EncodeToString(manifestDigest[:])

	if err := prepareStoreRestoreDirectory(targetDir); err != nil {
		return err
	}
	type restoreStore struct {
		role       string
		expected   *storeBackupFileManifest
		tmp        string
		final      string
		tmpOwned   bool
		finalOwned bool
		tmpInfo    os.FileInfo
		finalInfo  os.FileInfo
	}
	stores := []restoreStore{
		{role: "main", expected: manifest.Main, tmp: filepath.Join(targetDir, "."+mainName+".restore-tmp"), final: filepath.Join(targetDir, mainName)},
		{role: "facts", expected: manifest.Facts, tmp: filepath.Join(targetDir, "."+factsName+".restore-tmp"), final: filepath.Join(targetDir, factsName)},
	}
	if manifest.Meter != nil {
		if mainName == tokenMeterStoreFile || factsName == tokenMeterStoreFile {
			return errors.New("恢复目标与 Token 计量库重名")
		}
		stores = append(stores, restoreStore{role: "token_meter", expected: manifest.Meter, tmp: filepath.Join(targetDir, "."+tokenMeterStoreFile+".restore-tmp"), final: filepath.Join(targetDir, tokenMeterStoreFile)})
	}
	busyPath := filepath.Join(targetDir, storeBackupRestoreBusyName)
	readyPath := filepath.Join(targetDir, storeBackupRestoreReadyName)
	cleanup := true
	busy, err := os.OpenFile(busyPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	readyOwned := false
	var readyInfo os.FileInfo
	removeOwned := func(path string, owned bool, expected os.FileInfo) bool {
		if !owned {
			return true
		}
		actual, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			return true
		}
		if err != nil || expected == nil || !os.SameFile(actual, expected) {
			return false
		}
		return os.Remove(path) == nil
	}
	// Cleanup is registered only after this call owns the O_EXCL marker. A
	// losing concurrent restore must never remove the winner's safety fence.
	defer func() {
		if !cleanup {
			return
		}
		artifactsGone := true
		for i := range stores {
			store := &stores[i]
			if !removeOwned(store.tmp, store.tmpOwned, store.tmpInfo) {
				artifactsGone = false
			}
			if !removeOwned(store.final, store.finalOwned, store.finalInfo) {
				artifactsGone = false
			}
		}
		if !removeOwned(readyPath, readyOwned, readyInfo) {
			artifactsGone = false
		}
		// A failed restore deliberately keeps its owned IN_PROGRESS fence even
		// after best-effort artifact cleanup. This is stricter than trying to
		// infer that a sequence of removes and directory fsyncs was fully durable:
		// the operator must discard/recreate the failed target volume, and normal
		// startup can never mistake it for an empty store that is safe to migrate.
		_ = artifactsGone
		_ = syncDirectory(targetDir)
	}()
	_, writeErr := fmt.Fprintf(busy, "set_id:%s\nmanifest_sha256:%s\n", manifest.SetID, manifestHash)
	syncErr := busy.Sync()
	closeErr := busy.Close()
	if writeErr != nil {
		return writeErr
	}
	if syncErr != nil {
		return syncErr
	}
	if closeErr != nil {
		return closeErr
	}
	if err := syncDirectory(targetDir); err != nil {
		return err
	}
	lockedEntries, err := os.ReadDir(targetDir)
	if err != nil {
		return err
	}
	if len(lockedEntries) != 1 || lockedEntries[0].Name() != filepath.Base(busyPath) {
		return errors.New("恢复目标在取得 IN_PROGRESS 锁时已被其他进程修改")
	}

	sourceDir := filepath.Dir(manifestPath)
	for i := range stores {
		store := &stores[i]
		src, err := os.Open(filepath.Join(sourceDir, store.expected.File))
		if err != nil {
			return err
		}
		dst, err := os.OpenFile(store.tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			_ = src.Close()
			return err
		}
		store.tmpOwned = true
		store.tmpInfo, err = dst.Stat()
		if err != nil {
			_ = dst.Close()
			_ = src.Close()
			return err
		}
		copyErr := copyStoreRestoreMember(ctx, dst, src, store.expected.Bytes)
		syncErr := dst.Sync()
		dstCloseErr := dst.Close()
		srcCloseErr := src.Close()
		if copyErr != nil {
			return fmt.Errorf("复制 %s 备份失败: %w", store.role, copyErr)
		}
		if syncErr != nil {
			return fmt.Errorf("恢复 %s 备份落盘失败: %w", store.role, syncErr)
		}
		if dstCloseErr != nil {
			return dstCloseErr
		}
		if srcCloseErr != nil {
			return srcCloseErr
		}
		tmpExpected := *store.expected
		tmpExpected.File = filepath.Base(store.tmp)
		if _, err := verifyStoreBackupSetFile(ctx, targetDir, &tmpExpected); err != nil {
			return fmt.Errorf("恢复后 %s 校验失败: %w", store.role, err)
		}
	}
	if err := syncDirectory(targetDir); err != nil {
		return err
	}
	for i := range stores {
		store := &stores[i]
		if err := os.Link(store.tmp, store.final); err != nil {
			return fmt.Errorf("发布恢复文件 %s 失败: %w", filepath.Base(store.final), err)
		}
		store.finalOwned = true
		store.finalInfo = store.tmpInfo // hard link: identical inode
		if err := os.Remove(store.tmp); err != nil {
			return err
		}
		store.tmpOwned = false
	}

	memberHash, active, err := hashStoreMemberManifest(ctx, stores[0].final)
	if err != nil {
		return err
	}
	observed := storeBackupSetManifest{}
	if err := verifyStoreBackupPublication(ctx, stores[1].final, active, &observed); err != nil {
		return err
	}
	if memberHash != manifest.ActiveMemberManifestSHA || observed.PublishedSignatureSHA != manifest.PublishedSignatureSHA ||
		observed.PublishedFingerprint != manifest.PublishedFingerprint || observed.PublishedRangeStart != manifest.PublishedRangeStart ||
		observed.PublishedThrough != manifest.PublishedThrough || observed.ServingGeneration != manifest.ServingGeneration {
		return errors.New("恢复后权限/发布签名与备份集 manifest 不一致")
	}

	restoredMain := storeBackupFileManifest{File: filepath.Base(stores[0].final), Bytes: manifest.Main.Bytes, SHA256: manifest.Main.SHA256}
	restoredFacts := storeBackupFileManifest{File: filepath.Base(stores[1].final), Bytes: manifest.Facts.Bytes, SHA256: manifest.Facts.SHA256}
	readyRecord := storeBackupRestoreReady{
		Version: storeBackupRestoreVersion, MigrationPlan: manifest.MigrationPlan, SetID: manifest.SetID,
		ManifestSHA256: manifestHash, Main: restoredMain, Facts: restoredFacts,
		ActiveMemberManifestSHA: manifest.ActiveMemberManifestSHA, PublishedSignatureSHA: manifest.PublishedSignatureSHA,
		PublishedFingerprint: manifest.PublishedFingerprint, PublishedRangeStart: manifest.PublishedRangeStart,
		PublishedThrough: manifest.PublishedThrough, ServingGeneration: manifest.ServingGeneration,
	}
	if manifest.Meter != nil {
		restored := *manifest.Meter
		restored.File = tokenMeterStoreFile
		readyRecord.Meter = &restored
		readyRecord.Version = storeMeterBackupVersion
	}
	readyData, err := json.MarshalIndent(readyRecord, "", "  ")
	if err != nil {
		return err
	}
	readyData = append(readyData, '\n')
	ready, err := os.OpenFile(readyPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	readyOwned = true
	readyInfo, err = ready.Stat()
	if err != nil {
		_ = ready.Close()
		return err
	}
	_, writeErr = ready.Write(readyData)
	syncErr = ready.Sync()
	closeErr = ready.Close()
	if writeErr != nil {
		return writeErr
	}
	if syncErr != nil {
		return syncErr
	}
	if closeErr != nil {
		return closeErr
	}
	if err := syncDirectory(targetDir); err != nil {
		return err
	}
	// READY plus both verified databases is the durable commit point. From here
	// onward a cleanup error must leave that complete set intact for startup
	// preflight to verify/activate; never roll it back to a marker-less half set.
	cleanup = false
	if err := os.Remove(busyPath); err != nil {
		return err
	}
	if err := syncDirectory(targetDir); err != nil {
		return err
	}
	return nil
}

const (
	backupSnapshot int32 = iota + 1
	backupIntegrity
	backupDigest
	backupPublish
	backupCheckpoint
)

func (m *Monitor) tokenBackupPhase() string {
	switch m.tokenMeterLifecycle.backupPhase.Load() {
	case backupCheckpoint:
		return "checkpoint"
	case backupSnapshot:
		return "snapshot"
	case backupIntegrity:
		return "integrity"
	case backupDigest:
		return "digest"
	case backupPublish:
		return "publish_check"
	}
	return "idle"
}

func (m *Monitor) createStoreBackupSet(parent context.Context, now time.Time, mainEnabled, factsEnabled bool) (string, error) {
	if !mainEnabled && !factsEnabled {
		return "", errors.New("没有可备份的 SQLite 文件")
	}
	m.storeBackupMu.Lock()
	defer m.storeBackupMu.Unlock()
	defer m.tokenMeterLifecycle.backupPhase.Store(0)
	dir := m.storeBackupDir()
	paths := m.backupSourcePaths(mainEnabled, factsEnabled)
	if mainEnabled && m.tokenMeterMigrating.Load() {
		return "", errMeterBackupWaiting
	}
	sourceBytes, err := preflightBackupSources(dir, paths...)
	if err == nil {
		err = m.storageAdmitsBackup(dir, sourceBytes)
	}
	if err != nil {
		failedAt := time.Now().Unix()
		m.storeBackupSetLastFailure.Store(failedAt)
		m.storeBackupSetVerified.Store(false)
		return "", err
	}
	ctx, cancel := context.WithTimeout(storeOperationContext(parent, "backup_set"), runtimeBackupBudget(sourceBytes))
	defer cancel()
	setID := now.UTC().Format("20060102-150405.000000000")
	manifest := storeBackupSetManifest{
		Version: storeBackupSetVersion, MigrationPlan: m.currentMigrationPlanID(), SetID: setID, CreatedAt: now.Unix(),
	}
	identity, identityErr := runtimeBackupSourceIdentity(paths)
	if identityErr != nil {
		m.storeBackupSetLastFailure.Store(time.Now().Unix())
		m.storeBackupSetVerified.Store(false)
		return "", identityErr
	}
	manifest.SourceIdentity = identity
	var created []string
	fail := func(err error) (string, error) {
		for _, path := range created {
			_ = os.Remove(path)
		}
		m.markBackupSetFailed(mainEnabled, factsEnabled)
		return "", err
	}
	members := m.runtimeBackupMembers(dir, &manifest, mainEnabled, factsEnabled)
	defer removeRuntimeTemps(members)
	if err := m.snapshotRuntimeMembers(ctx, members); err != nil {
		return fail(err)
	}
	for i := range members {
		member := &members[i]
		m.tokenMeterLifecycle.backupPhase.Store(backupDigest)
		if err := member.seal(ctx); err != nil {
			return fail(err)
		}
		created = append(created, member.final)
	}
	if mainEnabled && factsEnabled {
		var active map[int64]int64
		manifest.ActiveMemberManifestSHA, active, err = hashStoreMemberManifest(ctx, filepath.Join(dir, manifest.Main.File))
		if err != nil {
			return fail(err)
		}
		if err := verifyStoreBackupPublication(ctx, filepath.Join(dir, manifest.Facts.File), active, &manifest); err != nil {
			return fail(err)
		}
	}
	m.tokenMeterLifecycle.backupPhase.Store(backupPublish)
	manifestPath, err := publishBackupManifest(ctx, dir, manifest)
	if manifestPath != "" {
		created = append(created, manifestPath)
	}
	if err != nil {
		return fail(err)
	}
	if err := runStoreStage(ctx, "backup_verify_published_set", manifestPath, func() error {
		_, err := verifyStoreBackupManifest(ctx, manifestPath, &manifest)
		return err
	}); err != nil {
		return fail(fmt.Errorf("备份集发布后校验失败: %w", err))
	}
	successAt := time.Now().Unix()
	if mainEnabled {
		m.storeBackupLastSuccess.Store(successAt)
		m.storeBackupBytes.Store(manifest.Main.Bytes)
	}
	if factsEnabled {
		m.usageFactsBackupLastSuccess.Store(successAt)
		m.usageFactsBackupBytes.Store(manifest.Facts.Bytes)
	}
	m.storeBackupSetLastSuccess.Store(successAt)
	m.storeBackupSetVerified.Store(true)
	if err := writeBackupCompletion(dir, manifest); err != nil {
		slog.Warn("记录备份完成状态失败，重启后可能重复备份", "err", err)
	}
	// Retention re-reads older sets, so it gets its own budget instead of
	// whatever this backup left over.
	if err := pruneStoreBackupSetsWithPolicy(storeOperationContext(parent, "backup_set"), dir, m.storeBackupRetention(), m.storeBackupRetentionDays(), now, paths); err != nil {
		return manifestPath, &storeBackupRetentionPendingError{cause: err}
	}
	return manifestPath, nil
}

// createStoreBackup 使用 VACUUM INTO 生成 SQLite 自洽快照。临时文件通过
// quick_check 后才原子改名为正式备份；任一步失败都不会触碰运行库或旧备份。
func (m *Monitor) createStoreBackup(parent context.Context, now time.Time) (string, error) {
	m.storeBackupMu.Lock()
	defer m.storeBackupMu.Unlock()
	return m.createSQLiteBackup(parent, now, m.storeDB, storeBackupPrefix,
		&m.storeBackupLastSuccess, &m.storeBackupLastFailure, &m.storeBackupBytes, true)
}

func (m *Monitor) createUsageFactsBackup(parent context.Context, now time.Time) (string, error) {
	if m.usageFactsDB == nil || m.usageFactsDB == m.storeDB {
		return m.createStoreBackup(parent, now)
	}
	m.storeBackupMu.Lock()
	defer m.storeBackupMu.Unlock()
	return m.createSQLiteBackup(parent, now, m.usageFactsDB, usageFactsBackupPrefix,
		&m.usageFactsBackupLastSuccess, &m.usageFactsBackupLastFailure, &m.usageFactsBackupBytes, true)
}

func (m *Monitor) createSQLiteBackup(
	parent context.Context,
	now time.Time,
	db *gorm.DB,
	prefix string,
	lastSuccess, lastFailure, lastBytes *atomic.Int64,
	prune bool,
) (string, error) {
	ctx, cancel := context.WithTimeout(parent, storeBackupTimeout)
	defer cancel()
	var snap storeBackupCapture
	defer snap.cleanup()
	if err := m.captureSQLiteBackup(ctx, now, db, prefix, &snap); err != nil {
		lastFailure.Store(time.Now().Unix())
		return "", err
	}
	if err := m.publishSQLiteBackup(ctx, &snap); err != nil {
		lastFailure.Store(time.Now().Unix())
		return "", err
	}
	dir, finalPath := m.storeBackupDir(), snap.final
	info, err := os.Stat(finalPath)
	if err != nil {
		lastFailure.Store(time.Now().Unix())
		return "", err
	}
	// 快照已经原子发布且通过完整性校验，即使后续清理旧文件失败，本次
	// 备份仍然有效。先记录成功，再把清理失败单独标为运维异常。
	lastBytes.Store(info.Size())
	lastSuccess.Store(time.Now().Unix())
	if prune {
		if err := pruneSQLiteBackups(dir, prefix, m.storeBackupRetention()); err != nil {
			lastFailure.Store(time.Now().Unix())
			return finalPath, err
		}
	}
	return finalPath, nil
}

func (m *Monitor) captureSQLiteBackup(ctx context.Context, now time.Time, db *gorm.DB, prefix string, s *storeBackupCapture) error {
	if db == nil {
		return errors.New("SQLite 未初始化")
	}
	if m.usageFactsFullHistoryMode() {
		if ok, err := m.usageFactHistoryCapacityOK(); !ok {
			return fmt.Errorf("磁盘水位禁止创建全量 SQLite 备份: %w", err)
		}
	}
	dir := m.storeBackupDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("创建备份目录失败: %w", err)
	}
	stamp := now.UTC().Format("20060102-150405.000000000")
	s.final = filepath.Join(dir, prefix+stamp+storeBackupSuffix)
	s.target = filepath.Join(dir, "."+prefix+stamp+".tmp")
	if _, err := os.Lstat(s.target); !errors.Is(err, os.ErrNotExist) {
		s.target = ""
		return errors.New("备份临时文件已存在")
	}
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	inSet := ctx.Value(storeOperationKey{}) == "backup_set"
	if inSet {
		m.tokenMeterLifecycle.backupPhase.Store(backupSnapshot)
	}
	if err := m.snapshotStore(ctx, sqlDB, s); err != nil {
		return fmt.Errorf("创建 SQLite 一致性快照失败: %w", err)
	}
	if inSet && db == m.tokenMeterStore() && m.tokenWALSize() >= 16<<20 {
		// The backup held a read snapshot. Offer the accumulated WAL to a
		// passive checkpoint on this pool, outside the shared writer.
		// Readers keep their snapshots. A busy checkpoint is advisory.
		m.tokenMeterLifecycle.backupPhase.Store(backupCheckpoint)
		start := time.Now()
		var busy, frames, copied int
		e := sqlDB.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)").Scan(&busy, &frames, &copied)
		slog.Info("SQLite post-snapshot checkpoint", "busy", busy, "frames", frames, "copied", copied, "elapsed_ms", time.Since(start).Milliseconds(), "completed", e == nil)
	}
	return nil
}

func (m *Monitor) publishSQLiteBackup(ctx context.Context, s *storeBackupCapture) error {
	backupDB, err := sql.Open("sqlite", sqliteBackupReadOnlyDSN(s.path))
	if err != nil {
		return err
	}
	if ctx.Value(storeOperationKey{}) == "backup_set" {
		m.tokenMeterLifecycle.backupPhase.Store(backupIntegrity)
	}
	verifyErr := runStoreStage(ctx, "backup_snapshot_quick_check", s.path, func() error { return sqliteQuickCheck(ctx, backupDB) })
	closeErr := backupDB.Close()
	if verifyErr != nil {
		return fmt.Errorf("备份完整性校验失败: %w", verifyErr)
	}
	if closeErr != nil {
		return fmt.Errorf("关闭备份校验连接失败: %w", closeErr)
	}
	if err := s.transfer(ctx); err != nil {
		return err
	}
	start := time.Now()
	if err := os.Chmod(s.target, 0o600); err != nil {
		return err
	}
	if err := os.Rename(s.target, s.final); err != nil {
		return fmt.Errorf("发布备份失败: %w", err)
	}
	slog.Info("SQLite 发布备份成员", "stage", "backup_member_publish", "store", filepath.Base(s.final), "elapsed_us", time.Since(start).Microseconds())
	if s.path == s.target {
		s.path = ""
	}
	s.target = ""
	return nil
}

func pruneStoreBackups(dir string, retention int) error {
	return pruneSQLiteBackups(dir, storeBackupPrefix, retention)
}

func pruneSQLiteBackups(dir, prefix string, retention int) error {
	if retention < 1 {
		return errors.New("备份保留数量必须大于零")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		// Once paired backups exist, only their owner may delete members.
		// Legacy single-store cleanup must never tear a published pair apart.
		if strings.HasPrefix(name, storeBackupSetPrefix) && strings.HasSuffix(name, storeBackupSetSuffix) {
			return nil
		}
		if entry.Type().IsRegular() && strings.HasPrefix(name, prefix) && strings.HasSuffix(name, storeBackupSuffix) {
			paths = append(paths, filepath.Join(dir, name))
		}
	}
	sort.Strings(paths)
	for len(paths) > retention {
		if err := os.Remove(paths[0]); err != nil {
			return fmt.Errorf("清理旧备份 %s 失败: %w", filepath.Base(paths[0]), err)
		}
		paths = paths[1:]
	}
	return nil
}

// storeBackupDailyAt parses "HH:MM" (UTC) into minutes after midnight.
func storeBackupDailyAt(v string) (int, bool) {
	t, err := time.Parse("15:04", strings.TrimSpace(v))
	if err != nil {
		return 0, false
	}
	return t.Hour()*60 + t.Minute(), true
}

// storeBackupLastSlot returns the most recent daily slot at or before now.
func storeBackupLastSlot(now time.Time, minute int) time.Time {
	u := now.UTC()
	slot := time.Date(u.Year(), u.Month(), u.Day(), 0, minute, 0, 0, time.UTC)
	if slot.After(u) {
		slot = slot.AddDate(0, 0, -1)
	}
	return slot
}

// storeBackupDailyRetryDelay is how long a failed fixed-time backup waits
// before trying again, instead of waiting for the next day's slot.
var storeBackupDailyRetryDelay = 30 * time.Minute

// storeBackupDailyStartDelay keeps the first backup check clear of startup.
var storeBackupDailyStartDelay = 5 * time.Minute

// runDailyStoreBackups backs up at a fixed UTC time every day, so restarts do
// not move the schedule (an off-host copy can then be timed after it). After a
// restart, a verified backup taken since the latest slot is adopted so backup
// health survives the restart; otherwise one catch-up backup runs once startup
// settles. A failed backup is retried every storeBackupDailyRetryDelay until it
// succeeds or the next slot arrives.
func (m *Monitor) runDailyStoreBackups(ctx context.Context, minute int, mainEnabled, factsEnabled bool) {
	initial := time.NewTimer(storeBackupDailyStartDelay)
	defer initial.Stop()
	select {
	case <-ctx.Done():
		return
	case <-initial.C:
	}
	var lastGood time.Time
	if createdAt, err := m.adoptStoreBackupSet(ctx, time.Now(), mainEnabled, factsEnabled, func(createdAt time.Time) bool {
		return !createdAt.Before(storeBackupLastSlot(time.Now(), minute))
	}); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		slog.Warn("无法复用现有在线备份，尝试生成新备份", "err", err)
	} else if !createdAt.IsZero() {
		lastGood = createdAt
		slog.Info("现有成套备份已验证，沿用定时备份", "created_at_utc", createdAt.UTC().Format("2006-01-02 15:04"))
	}
	// A restarted scheduler may have committed its last backup before a
	// retention failure. Recheck maintenance without manufacturing a new set.
	retentionPending := !lastGood.IsZero()
	for {
		now := time.Now()
		slot := storeBackupLastSlot(now, minute)
		next := slot.AddDate(0, 0, 1)
		wait := time.Until(next) + time.Second
		if retentionPending {
			retentionPending = m.retryStoreBackupRetention(ctx, now, mainEnabled, factsEnabled) != nil
		}
		if lastGood.Before(slot) {
			if _, err := m.createStoreBackupSet(ctx, now, mainEnabled, factsEnabled); err != nil {
				if storeBackupWasCommitted(err) {
					lastGood = now
					retentionPending = true
					slog.Warn("Monitor 双库备份已完成，旧恢复点清理待重试", "err", err)
				} else if errors.Is(err, context.Canceled) {
					return
				} else {
					slog.Error("Monitor 双库成套在线备份失败", "err", err, "retry_in", storeBackupDailyRetryDelay)
					if storeBackupDailyRetryDelay < wait {
						wait = storeBackupDailyRetryDelay
					}
				}
			} else {
				lastGood = now
				slog.Info("Monitor 双库成套在线备份完成")
			}
		}
		if retentionPending && storeBackupDailyRetryDelay < wait {
			wait = storeBackupDailyRetryDelay
		}
		if !lastGood.Before(slot) {
			slog.Info("下一次 Monitor 定时备份", "at_utc", next.Format("2006-01-02 15:04"))
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
