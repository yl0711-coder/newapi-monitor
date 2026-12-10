package monitor

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// VacuumSharedStore writes a new sibling; it never replaces the live store.
// Verify the stopped store against its pinned recovery, then check schema,
// row counts and full SQLite integrity on the compacted copy.
func VacuumSharedStore(parent context.Context, source, output, recovery, manifestSHA string) (StoreVacuumSpacePlan, error) {
	var space StoreVacuumSpacePlan
	if !filepath.IsAbs(source) || !filepath.IsAbs(output) || !filepath.IsAbs(recovery) || source == output || filepath.Dir(source) != filepath.Dir(output) {
		return space, errors.New("shared vacuum requires absolute source/recovery and a new sibling output")
	}
	info, err := os.Lstat(source)
	if err != nil {
		return space, err
	}
	if !info.Mode().IsRegular() {
		return space, errors.New("shared vacuum source is not a regular file")
	}
	if _, err := os.Lstat(output); !errors.Is(err, os.ErrNotExist) {
		return space, errors.New("shared vacuum output already exists")
	}
	ctx, cancel := context.WithTimeout(parent, 2*time.Hour)
	defer cancel()
	manifest, _, err := loadAndVerifyPinnedPreMigrationSnapshot(ctx, recovery, manifestSHA)
	if err != nil {
		return space, err
	}
	var backedUp *preMigrationSnapshotStore
	for _, s := range manifest.Stores {
		if s.Role == "main" && s.Present && s.SourceFile == filepath.Base(source) {
			backedUp = &s
		}
	}
	if backedUp == nil {
		return space, errors.New("recovery manifest does not protect this shared store")
	}
	db, err := gorm.Open(sqlite.Open(source+"?mode=rw&_txlock=immediate&_pragma=busy_timeout(1000)&_pragma=temp_store(2)"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		return space, err
	}
	pool, _ := db.DB()
	defer pool.Close()
	pool.SetMaxOpenConns(1)
	if !db.Migrator().HasTable("metric_samples") {
		return space, errors.New("shared vacuum requires the Monitor shared schema")
	}
	var checkpoint struct{ Busy, Log, Checkpointed int64 }
	if err := db.Raw("PRAGMA wal_checkpoint(TRUNCATE)").Scan(&checkpoint).Error; err != nil {
		return space, err
	}
	if checkpoint.Busy != 0 {
		return space, errors.New("shared vacuum requires all writers and readers stopped")
	}
	space, err = storeVacuumSpacePlan(db, source)
	if err != nil {
		return space, err
	}
	if !space.Fits {
		return space, errors.New("shared vacuum peak space insufficient")
	}
	// Hold the SQLite writer lock for the entire snapshot/verification operation.
	conn, err := pool.Conn(ctx)
	if err != nil {
		return space, err
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return space, err
	}
	// Best-effort release of the writer lock; the connection closes right after,
	// which rolls back anyway.
	defer func() { _, _ = conn.ExecContext(context.Background(), "ROLLBACK") }()
	// A valid old backup of a same-named database is not a recovery point for
	// today's data. Check the exact checkpointed source while the writer lock
	// excludes new commits; otherwise a stale backup could bless compaction.
	if err = verifyPinnedSnapshotSidecars(source); err != nil {
		return space, err
	}
	digest, size, err := fileSHA256Context(ctx, source)
	if err != nil {
		return space, err
	}
	if size != backedUp.SizeBytes || digest != backedUp.FileSHA256 {
		return space, errors.New("shared vacuum recovery is stale: prepare and verify a recovery point for the current stopped store")
	}
	if _, err = preflightStoreIntegrityWithCheck(ctx, source, startupSQLiteQuickCheck); err != nil {
		return space, err
	}
	inventory, err := inspectSQLiteLogicalInventory(ctx, conn)
	if err != nil {
		return space, err
	}
	if err = vacuumSourceInto(ctx, source, output); err != nil {
		return space, err
	}
	_, _, err = verifySQLiteSnapshotFile(ctx, output, inventory)
	if err != nil {
		return space, err
	}
	if err = syncFile(output); err != nil {
		return space, err
	}
	return space, syncDirectory(filepath.Dir(output))
}

func vacuumSourceInto(ctx context.Context, sourcePath, targetPath string) error {
	sourceDB, err := sql.Open("sqlite", sqliteReadOnlyDSN(sourcePath))
	if err != nil {
		return err
	}
	sourceDB.SetMaxOpenConns(1)
	escaped := strings.ReplaceAll(targetPath, "'", "''")
	_, vacuumErr := sourceDB.ExecContext(ctx, "VACUUM INTO '"+escaped+"'")
	closeErr := sourceDB.Close()
	if vacuumErr != nil {
		return vacuumErr
	}
	return closeErr
}
