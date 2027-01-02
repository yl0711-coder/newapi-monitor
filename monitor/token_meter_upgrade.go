package monitor

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"gorm.io/gorm"
)

// Each of these reads every observation, wide evidence JSON included, when it
// is first built. Keep that JSON off the health reads and watermark lookups.
var tokenMeterScanIndexes = []struct{ name, sql string }{
	{"idx_tm_recheck_due", "CREATE INDEX IF NOT EXISTS idx_tm_recheck_due ON token_meter_observations(source_epoch,next_check_at,created_at,log_id) WHERE NOT (COALESCE(first_checked_at,0)=0 AND COALESCE(checked_at,0)=0 AND COALESCE(check_hash,'')='')"},
	{"idx_tm_wake_through", "CREATE INDEX IF NOT EXISTS idx_tm_wake_through ON token_meter_observations(source_epoch,created_at,log_id) WHERE " + tokenPendingWakeSQL},
	{"idx_tm_health", "CREATE INDEX IF NOT EXISTS idx_tm_health ON token_meter_observations(source_epoch,link_status,next_check_at,checked_at)"},
	{"idx_tm_pending_through", "CREATE INDEX IF NOT EXISTS idx_tm_pending_through ON token_meter_observations(source_epoch,created_at,log_id) WHERE " + tokenPendingReviewSQL},
}

// tokenMeterNeedsScan reports whether migrateTokenMeterMain would read all
// retained observations of an existing store.
func tokenMeterNeedsScan(db *gorm.DB) (bool, error) {
	var has int64
	if err := db.Raw("SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='token_meter_observations'").Scan(&has).Error; err != nil || has == 0 {
		return false, err
	}
	if err := db.Raw("SELECT EXISTS(SELECT 1 FROM token_meter_observations)").Scan(&has).Error; err != nil || has == 0 {
		return false, err
	}
	names := []string{"token_meter_health_counts", "tm_health_insert", "tm_health_delete", "tm_health_update"}
	for _, index := range tokenMeterScanIndexes {
		names = append(names, index.name)
	}
	var found int64
	if err := db.Raw("SELECT count(*) FROM sqlite_schema WHERE name IN ?", names).Scan(&found).Error; err != nil {
		return false, err
	}
	return found != int64(len(names)), nil
}

// upgradeTokenMeterStore keeps the web service independent of the size of the
// metering file: a store that needs full scans is upgraded after startup,
// with metering paused. The phase only describes main-store leftovers.
func (m *Monitor) upgradeTokenMeterStore(db *gorm.DB, phase string) error {
	scan, err := tokenMeterNeedsScan(db)
	if err != nil {
		return fmt.Errorf("检查 Token 计量库结构失败: %w", err)
	}
	if scan {
		m.tokenMeterUpgrading.Store(true)
		m.tokenMeterMigrating.Store(true)
		slog.Info("Token 计量库将在后台升级，期间暂停采集")
	} else if err := migrateTokenMeterMain(db); err != nil {
		return fmt.Errorf("Token 计量库迁移失败: %w", err)
	}
	return setTokenMeterStorePhase(db, phase)
}

// runTokenMeterUpgrade commits each index by itself, so a restart continues
// after the last finished one. Counters and triggers still change together
// in migrateTokenMeterMain.
func (m *Monitor) runTokenMeterUpgrade(ctx context.Context) error {
	started := time.Now()
	if err := m.tokenMeterDiskRoom(); err != nil {
		return err
	}
	db := m.tokenMeterDB.WithContext(ctx)
	step := func(name string, run func() error) error {
		at := time.Now()
		if err := run(); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		slog.Info("Token 计量库升级步骤完成", "step", name, "elapsed_ms", time.Since(at).Milliseconds())
		return nil
	}
	if err := step("columns", func() error { return db.AutoMigrate(&TokenMeterObservation{}) }); err != nil {
		return err
	}
	for _, index := range tokenMeterScanIndexes {
		if err := step(index.name, func() error { return db.Exec(index.sql).Error }); err != nil {
			return err
		}
	}
	if err := step("counters", func() error { return migrateTokenMeterMain(db) }); err != nil {
		return err
	}
	if err := acInstallJournal(m.storeDB.WithContext(ctx), db, true); err != nil {
		return fmt.Errorf("migrate Token publication cursor: %w", err)
	}
	slog.Info("Token 计量库升级完成", "seconds", int(time.Since(started).Seconds()))
	return nil
}
