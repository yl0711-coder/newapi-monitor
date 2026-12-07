package monitor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// A release window marker is written by the release controller into the
// migration backup directory after the old Monitor has stopped and before the
// candidate starts. It carries two facts the candidate cannot cheaply learn by
// itself inside the outage window:
//
//  1. force_fresh_snapshot: this start is a release, so the main/facts pair must
//     get a fresh rollback point even when the migration plan is unchanged.
//     The controller no longer cold-copies these two stores itself.
//  2. preflight_integrity: the controller ran PRAGMA quick_check on the live
//     stores (read-only, while the old Monitor still served) shortly before the
//     stop. A matching inode within the age bound lets the candidate skip a
//     second full-store scan inside the outage window.
//
// Absent, stale, malformed or mismatching markers fall back to the original
// behaviour (reuse when the plan is unchanged, in-window quick_check).
const (
	releaseWindowMarkerName      = ".release-window.json"
	releaseWindowMarkerMaxBytes  = 64 << 10
	releaseWindowMarkerMaxAge    = 20 * time.Minute
	releaseWindowMarkerClockSkew = time.Minute
	snapshotIntegrityDeferred    = "deferred"
	snapshotVerificationPrefix   = ".pre-migrate-verification-"
	// Drill (Ubuntu-Test, 1.6GB pair): verification took ~3.6 min at up to
	// ~0.7 core and doubled IO pressure. Start after the release observation
	// and source catch-up window rather than overlapping it.
	deferredSnapshotVerifyDelay   = 15 * time.Minute
	deferredSnapshotVerifyTimeout = 30 * time.Minute
	snapshotVerifyAlertKind       = "infra_store_snapshot_verify"
	sequentialCopyBufferBytes     = 4 << 20
)

type releaseWindowIntegrity struct {
	Role          string `json:"role"`
	SourceFile    string `json:"source_file"`
	Inode         uint64 `json:"inode"`
	CheckedAtUnix int64  `json:"checked_at_unix"`
	QuickCheck    string `json:"quick_check"`
}

type releaseWindowMarker struct {
	FormatVersion      int                      `json:"format_version"`
	CreatedAtUnix      int64                    `json:"created_at_unix"`
	ForceFreshSnapshot bool                     `json:"force_fresh_snapshot"`
	PreflightIntegrity []releaseWindowIntegrity `json:"preflight_integrity"`
}

// releaseWindowPlan is the validated, startup-local interpretation of a marker.
type releaseWindowPlan struct {
	present      bool
	forceFresh   bool
	trustedPaths map[string]bool
}

func (p releaseWindowPlan) integrityTrusted(path string) bool {
	return p.trustedPaths[normalizedStorePath(path)]
}

func fileInode(info os.FileInfo) (uint64, bool) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat == nil {
		return 0, false
	}
	return uint64(stat.Ino), true //nolint:unconvert // Ino width differs by platform.
}

func readReleaseWindowMarker(dir string) (releaseWindowMarker, bool, error) {
	path := filepath.Join(dir, releaseWindowMarkerName)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return releaseWindowMarker{}, false, nil
	}
	if err != nil {
		return releaseWindowMarker{}, false, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > releaseWindowMarkerMaxBytes {
		return releaseWindowMarker{}, false, errors.New("发布窗口标记不是有效的普通文件")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return releaseWindowMarker{}, false, err
	}
	var marker releaseWindowMarker
	if err := json.Unmarshal(raw, &marker); err != nil {
		return releaseWindowMarker{}, false, fmt.Errorf("解析发布窗口标记失败: %w", err)
	}
	if marker.FormatVersion != 1 {
		return releaseWindowMarker{}, false, fmt.Errorf("不支持的发布窗口标记版本 %d", marker.FormatVersion)
	}
	return marker, true, nil
}

func withinReleaseWindow(unix int64, now time.Time) bool {
	at := time.Unix(unix, 0)
	return unix > 0 && !at.After(now.Add(releaseWindowMarkerClockSkew)) && now.Sub(at) <= releaseWindowMarkerMaxAge
}

// loadReleaseWindowPlan never fails startup: an unusable marker only disables
// the fast path and is logged, preserving the original safety behaviour.
func loadReleaseWindowPlan(dir string, sources []*preMigrationSource, now time.Time) releaseWindowPlan {
	plan := releaseWindowPlan{trustedPaths: make(map[string]bool)}
	marker, found, err := readReleaseWindowMarker(dir)
	if err != nil {
		slog.Warn("发布窗口标记不可用，按原流程启动", "err", err)
		return plan
	}
	if !found {
		return plan
	}
	if !withinReleaseWindow(marker.CreatedAtUnix, now) {
		slog.Warn("发布窗口标记已过期，按原流程启动", "created_at", marker.CreatedAtUnix)
		return plan
	}
	plan.present = true
	plan.forceFresh = marker.ForceFreshSnapshot
	for _, source := range sources {
		if trustPreflightIntegrity(marker, source, now) {
			plan.trustedPaths[normalizedStorePath(source.path)] = true
		}
	}
	return plan
}

func trustPreflightIntegrity(marker releaseWindowMarker, source *preMigrationSource, now time.Time) bool {
	info, err := os.Stat(source.path)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	inode, ok := fileInode(info)
	if !ok {
		return false
	}
	for _, entry := range marker.PreflightIntegrity {
		if entry.Role != source.role || entry.SourceFile != source.sourceFile {
			continue
		}
		return entry.QuickCheck == "ok" && entry.Inode == inode && withinReleaseWindow(entry.CheckedAtUnix, now)
	}
	return false
}

// applyReleaseWindowOrReuse marks which sources the release preflight already
// proved, then reuses the pinned snapshot for an unchanged plan unless the
// release marker demands a fresh rollback point. found=true means done.
func (m *Monitor) applyReleaseWindowOrReuse(ctx context.Context, dir, mainPath, factsPath, planID string,
	sources []*preMigrationSource, now time.Time) (releaseWindowPlan, preMigrationSnapshotResult, bool, error) {
	window := loadReleaseWindowPlan(dir, sources, now)
	for _, source := range sources {
		source.integrityTrusted = window.integrityTrusted(source.path)
	}
	if window.forceFresh {
		return window, preMigrationSnapshotResult{checked: make(map[string]bool)}, false, nil
	}
	reused, found, err := reusePreMigrationPlanSnapshotWithWindow(ctx, dir, mainPath, factsPath, planID, m.startupTimer, window)
	if err != nil {
		return window, reused, false, fmt.Errorf("复核已固定迁移前快照失败: %w", err)
	}
	if found {
		m.setPendingSnapshotVerification(reused.pendingVerify)
		if window.present {
			consumeReleaseWindowMarker(dir)
		}
	}
	return window, reused, found, nil
}

// afterPreMigrationSnapshotPublished runs once the new rollback point and its
// plan reference are durable: queue the deferred logical check, then let the
// release marker go so a later restart does not force another copy.
func (m *Monitor) afterPreMigrationSnapshotPublished(dir, snapshotDir string, window releaseWindowPlan) {
	m.setPendingSnapshotVerification(snapshotDir)
	if window.present {
		consumeReleaseWindowMarker(dir)
	}
}

// consumeReleaseWindowMarker removes the marker only after the paired rollback
// point is durable, so a crash before that point repeats the fresh snapshot.
func consumeReleaseWindowMarker(dir string) {
	if err := os.Remove(filepath.Join(dir, releaseWindowMarkerName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("清除发布窗口标记失败", "err", err)
		return
	}
	_ = syncDirectory(dir)
}

// checkpointSourceWAL folds the WAL into the main file before the write gate
// is taken (a checkpoint cannot run inside the gate's own transaction). The
// caller must re-check with requireEmptySidecars after BEGIN IMMEDIATE: any
// frame then means another writer is active and a byte copy would be partial.
func checkpointSourceWAL(ctx context.Context, conn sqliteQueryer) error {
	var busy, logFrames, checkpointed int
	if err := conn.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &logFrames, &checkpointed); err != nil {
		return fmt.Errorf("合并 WAL 失败: %w", err)
	}
	if busy != 0 {
		return errors.New("合并 WAL 时库仍被占用，疑似旧进程未停止")
	}
	return nil
}

func requireEmptySidecars(path string) error {
	for _, suffix := range [...]string{"-wal", "-journal"} {
		info, err := os.Lstat(path + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() != 0 {
			return fmt.Errorf("持有写入闸门后 %s 仍非空，可能存在其他写入者", suffix)
		}
	}
	return nil
}

type contextReader struct {
	ctx context.Context
	io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

// copySQLiteFileSequential copies a write-gated, checkpointed SQLite file with
// one sequential read and one sequential write, hashing the source bytes as
// they pass. The source identity must be unchanged across the copy.
func copySQLiteFileSequential(ctx context.Context, sourcePath, targetPath string) (string, int64, error) {
	before, err := os.Lstat(sourcePath)
	if err != nil {
		return "", 0, err
	}
	if !before.Mode().IsRegular() {
		return "", 0, errors.New("快照源不是普通文件")
	}
	src, err := os.Open(sourcePath)
	if err != nil {
		return "", 0, err
	}
	defer src.Close()
	opened, err := src.Stat()
	if err != nil {
		return "", 0, err
	}
	if !snapshotFileUnchanged(before, opened) {
		return "", 0, errors.New("快照源在打开时已变化")
	}
	dst, err := os.OpenFile(targetPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", 0, err
	}
	h := sha256.New()
	buf := make([]byte, sequentialCopyBufferBytes)
	n, copyErr := io.CopyBuffer(io.MultiWriter(dst, h), contextReader{ctx: ctx, Reader: src}, buf)
	closeErr := dst.Close()
	if copyErr != nil {
		return "", 0, copyErr
	}
	if closeErr != nil {
		return "", 0, closeErr
	}
	after, err := os.Lstat(sourcePath)
	if err != nil {
		return "", 0, err
	}
	if !snapshotFileUnchanged(before, after) || n != before.Size() {
		return "", 0, errors.New("快照源在复制期间发生变化")
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// requireSnapshotDigest re-reads the durable copy once, sequentially. Logical
// SQLite verification of the copy is deferred until after the service is up.
func requireSnapshotDigest(ctx context.Context, path, wantHash string, wantSize int64) error {
	gotHash, gotSize, err := fileSHA256Context(ctx, path)
	if err != nil {
		return err
	}
	if gotHash != wantHash || gotSize != wantSize {
		return errors.New("快照落盘后回读哈希与源字节不一致")
	}
	return nil
}

type snapshotVerificationRecord struct {
	FormatVersion int    `json:"format_version"`
	SnapshotDir   string `json:"snapshot_dir"`
	Status        string `json:"status"`
	CheckedAtUnix int64  `json:"checked_at_unix"`
	Error         string `json:"error,omitempty"`
}

func snapshotVerificationPath(backupDir, snapshotName string) string {
	return filepath.Join(backupDir, snapshotVerificationPrefix+snapshotName+".json")
}

func snapshotVerificationPassed(backupDir, snapshotName string) bool {
	raw, err := readSnapshotControlFile(snapshotVerificationPath(backupDir, snapshotName))
	if err != nil {
		return false
	}
	var record snapshotVerificationRecord
	if json.Unmarshal(raw, &record) != nil {
		return false
	}
	return record.FormatVersion == 1 && record.SnapshotDir == snapshotName && record.Status == "passed"
}

func writeSnapshotVerificationRecord(backupDir string, record snapshotVerificationRecord) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	final := snapshotVerificationPath(backupDir, record.SnapshotDir)
	tmp := final + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o600); err != nil {
		return err
	}
	if err := syncFile(tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, final); err != nil {
		return err
	}
	return syncDirectory(backupDir)
}

func (m *Monitor) setPendingSnapshotVerification(snapshotDir string) {
	m.pendingSnapshotVerifyMu.Lock()
	m.pendingSnapshotVerify = snapshotDir
	m.pendingSnapshotVerifyMu.Unlock()
}

func (m *Monitor) takePendingSnapshotVerification() string {
	m.pendingSnapshotVerifyMu.Lock()
	defer m.pendingSnapshotVerifyMu.Unlock()
	dir := m.pendingSnapshotVerify
	m.pendingSnapshotVerify = ""
	return dir
}

// startDeferredSnapshotVerification runs the full quick_check, schema/row
// inventory and digest of a rollback point published with deferred
// verification. It starts after a delay so it does not compete with release
// acceptance, and never touches the live stores.
func (m *Monitor) startDeferredSnapshotVerification(ctx context.Context) {
	dir := m.takePendingSnapshotVerification()
	if dir == "" {
		return
	}
	m.goGuarded("snapshot_verify", func() {
		select {
		case <-ctx.Done():
			m.setPendingSnapshotVerification(dir)
			return
		case <-time.After(deferredSnapshotVerifyDelay):
		}
		m.verifyDeferredSnapshot(ctx, dir)
	})
}

func (m *Monitor) verifyDeferredSnapshot(parent context.Context, snapshotDir string) {
	ctx, cancel := context.WithTimeout(parent, deferredSnapshotVerifyTimeout)
	defer cancel()
	started := time.Now()
	manifest, _, err := loadPreMigrationSnapshot(ctx, snapshotDir, "")
	m.releaseVerifiedSnapshotCache(snapshotDir, manifest)
	if err != nil && ctx.Err() != nil {
		slog.Warn("迁移前快照后台校验被中止，下次启动将重新校验", "snapshot", filepath.Base(snapshotDir), "err", err)
		return
	}
	record := snapshotVerificationRecord{FormatVersion: 1, SnapshotDir: filepath.Base(snapshotDir),
		Status: "passed", CheckedAtUnix: time.Now().Unix()}
	if err != nil {
		record.Status, record.Error = "failed", truncateForLog(err.Error(), 300)
	}
	if writeErr := writeSnapshotVerificationRecord(filepath.Dir(snapshotDir), record); writeErr != nil {
		slog.Warn("写入迁移前快照校验结果失败", "err", writeErr)
	}
	if err == nil {
		slog.Info("迁移前快照后台校验通过", "snapshot", record.SnapshotDir, "elapsed", time.Since(started).Round(time.Second))
		return
	}
	slog.Error("迁移前快照后台校验失败：线上库不受影响，但该回滚点不可用", "snapshot", record.SnapshotDir, "err", err)
	m.alertSnapshotVerificationFailed(record)
}

// releaseVerifiedSnapshotCache drops the snapshot files' page cache after the
// one-off read so it does not keep competing with the service's working set
// inside the container memory limit. Advisory only; never affects results.
func (m *Monitor) releaseVerifiedSnapshotCache(snapshotDir string, manifest preMigrationSnapshotManifest) {
	names := []string{preMigrationMainSnapshotName, preMigrationFactsSnapshotName}
	for _, store := range manifest.Stores {
		if store.SnapshotFile != "" {
			names = append(names, store.SnapshotFile)
		}
	}
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if seen[name] || !startupCacheReleaseAvailable {
			continue
		}
		seen[name] = true
		_ = discardStartupFileCache(filepath.Join(snapshotDir, name))
	}
}

func (m *Monitor) alertSnapshotVerificationFailed(record snapshotVerificationRecord) {
	if m.cfg.AlertsDisabled {
		return
	}
	subject := "Monitor 迁移前回滚快照后台校验失败（线上数据不受影响）"
	body := subject + "\n\n快照：" + record.SnapshotDir + "\n原因：" + record.Error +
		"\n\n本次上线的迁移前回滚点未通过完整性校验。线上库正常运行，但如果需要回滚到上线前数据，" +
		"该快照不可用。请尽快人工检查，并按运维手册在线重做一份备份。"
	m.fire(m.loadAlertConfig(), snapshotVerifyAlertKind, "store_snapshot", subject, body, time.Now().Unix())
}

func truncateForLog(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	return s[:limit]
}
