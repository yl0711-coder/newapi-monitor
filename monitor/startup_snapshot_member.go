package monitor

import (
	"context"
	"fmt"
	"path/filepath"
)

// preparePreMigrationMember copies one write-gated, checkpointed store into the
// unpublished snapshot directory.
//
// Inside the outage window this is deliberately sequential I/O only: one read
// of the source while hashing, one write, fsync, and one sequential read-back
// of the durable copy against that hash. The source schema hash and per-table
// row counts were already taken under the same write gate and are recorded in
// the manifest. Logical SQLite verification of the copy (quick_check plus
// schema/row inventory comparison) runs after the service is up; see
// startDeferredSnapshotVerification. Restores still verify fully before use.
func (m *Monitor) preparePreMigrationMember(ctx context.Context, dir string, source *preMigrationSource) (preMigrationSnapshotStore, error) {
	store := preMigrationSnapshotStore{Role: source.role, SourceFile: source.sourceFile, Present: source.present}
	if !source.present {
		return store, ctx.Err()
	}
	target := filepath.Join(dir, source.snapshotFile)
	var hash string
	var size int64
	if err := m.startupTimer.snapshotOperation(ctx, "snapshot_copy", source.role, func() error {
		var err error
		hash, size, err = copySQLiteFileSequential(ctx, source.path, target)
		return err
	}); err != nil {
		return store, fmt.Errorf("%s SQLite 顺序快照失败: %w", source.role, err)
	}
	if err := m.startupTimer.snapshotOperation(ctx, "snapshot_fsync", source.role, func() error {
		return syncFile(target)
	}); err != nil {
		return store, fmt.Errorf("%s SQLite 快照落盘失败: %w", source.role, err)
	}
	// Drop both files' pages so the read-back below proves durable bytes and
	// the next member does not compete with this one for the cgroup cache.
	releaseStartupSQLiteCache(ctx, source.path, m.startupTimer, source.role)
	releaseStartupSQLiteCache(ctx, target, m.startupTimer, source.role)
	if err := m.startupTimer.snapshotOperation(ctx, "snapshot_digest", source.role, func() error {
		return requireSnapshotDigest(ctx, target, hash, size)
	}); err != nil {
		return store, fmt.Errorf("%s SQLite 快照回读校验失败: %w", source.role, err)
	}
	if _, err := checkSealedSnapshotSidecars(target); err != nil {
		return store, err
	}
	releaseStartupSQLiteCache(ctx, target, m.startupTimer, source.role)
	store.SnapshotFile, store.SizeBytes, store.FileSHA256 = source.snapshotFile, size, hash
	store.SchemaSHA256, store.TableRows = source.inventory.SchemaSHA256, source.inventory.TableRows
	return store, nil
}
