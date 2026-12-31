package monitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"time"
)

func storeStartupParent(parents []context.Context) (context.Context, error) {
	if len(parents) == 0 {
		return context.Background(), nil
	}
	if len(parents) != 1 || parents[0] == nil {
		return nil, errors.New("启动阶段需要一个非空上下文")
	}
	return parents[0], parents[0].Err()
}

// prepareStartupStore preserves restore -> paired snapshot -> migration order.
// Cancellation before this gate succeeds cannot enter AutoMigrate.
func (m *Monitor) prepareStartupStore(ctx context.Context, path string) (preMigrationSnapshotResult, error) {
	var result preMigrationSnapshotResult
	if err := ctx.Err(); err != nil {
		return result, err
	}
	m.cfg.StorePath = path
	if m.startupTimer == nil {
		m.startupTimer = newStartupTimer()
	}
	if err := m.preflightStoreRestoreActivation(ctx, path, m.cfg.UsageFactsStorePath); err != nil {
		return result, fmt.Errorf("运行期备份集恢复门禁拒绝启动: %w", err)
	}
	m.startupTimer.mark("restore_preflight")
	result, err := m.createPreMigrationSnapshot(ctx, path, m.cfg.UsageFactsStorePath, time.Now())
	m.startupTimer.mark("pre_migration_snapshot")
	checked := result.checkedPath(path)
	m.storeIntegrityCheckedAt.Store(time.Now().Unix())
	m.storeIntegrityOK.Store(err == nil && checked)
	factsPath := strings.TrimSpace(m.cfg.UsageFactsStorePath)
	if factsPath != "" && !sameStorePath(path, factsPath) {
		m.usageFactsIntegrityCheckedAt.Store(time.Now().Unix())
		m.usageFactsIntegrityOK.Store(err == nil && result.checkedPath(factsPath))
	}
	if err != nil {
		return result, fmt.Errorf("迁移前双库快照失败，已保留原文件且拒绝执行任何 AutoMigrate: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if result.SnapshotDir != "" {
		if result.Reused {
			slog.Info("已复核并复用当前 migration plan 的固定迁移前快照", "snapshot", filepath.Base(result.SnapshotDir))
		} else {
			slog.Info("迁移前双库快照已校验并原子发布", "snapshot", filepath.Base(result.SnapshotDir))
		}
	}
	// A file appearing after the gate may belong to another writer, not a new DB.
	if !checked && storeUsesFile(path) {
		// A file that appeared after the first gate still needs a bounded
		// integrity read, but the budget must scale with a multi-GiB store.
		checkCtx, cancel := context.WithTimeout(ctx, storeStartupIntegrityBudget(path))
		appeared, err := preflightStoreIntegrityContext(checkCtx, path)
		cancel()
		if err != nil {
			return result, fmt.Errorf("迁移闸门后本地采样库检查失败，拒绝迁移: %w", err)
		}
		if appeared {
			return result, errors.New("迁移闸门后本地采样库才出现，疑似仍有旧进程运行；拒绝未备份迁移")
		}
	}
	return result, nil
}
