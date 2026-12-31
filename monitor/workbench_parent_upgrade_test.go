package monitor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

// Both parents called their plan v76. Their distinct migrations must survive
// the union. The optional pair comes from running the v1.20.0 migrator with
// synthetic facts only. Never open its files directly or reuse an old proof.
func TestWorkbenchDualV76Upgrade(t *testing.T) {
	for _, parent := range []string{"20261211-v76-stability-migration-resolution", "20261215-v76-token-health"} {
		t.Run(parent, func(t *testing.T) {
			dir := t.TempDir()
			a, b := filepath.Join(dir, "main.db"), filepath.Join(dir, "facts.db")
			cfg := Settings{StorePath: a, UsageFactsStorePath: b, StoreBackupDir: filepath.Join(dir, "backup"), StoreMigrationBackupRetention: 3, LocalSnapshotOnly: true}
			stability := strings.Contains(parent, "stability")
			if seed := os.Getenv("WB_V1200_SYNTHETIC_PAIR"); stability && seed != "" {
				tokenMeterFixtureFile(t, filepath.Join(seed, "main.db"), a)
				tokenMeterFixtureFile(t, filepath.Join(seed, "facts.db"), b)
				t.Log("using old binary synthetic pair")
			} else {
				wbV76Fixture(t, a, stability)
			}
			const ddl = "CREATE TABLE wb_sentinel(id INTEGER PRIMARY KEY, value INTEGER NOT NULL)"
			const insert = "INSERT INTO wb_sentinel VALUES(1,1)"
			mainWriter, factsWriter := createLegacyWALStore(t, a, ddl, insert), createLegacyWALStore(t, b, ddl, insert)
			if sqliteHasColumn(t, mainWriter, "stability_backfill_jobs", "resolution") != stability {
				t.Fatal("wrong parent")
			}
			var health int
			rvCheck(t, mainWriter.QueryRow("SELECT count(*) FROM sqlite_schema WHERE name='token_meter_health_counts'").Scan(&health))
			if (health == 1) == stability {
				t.Fatal("wrong health parent")
			}
			m := &Monitor{cfg: cfg}
			prior, err := m.createPreMigrationSnapshot(t.Context(), a, b, time.Now().Add(-time.Minute))
			rvCheck(t, err)
			_, suffix, ok := strings.Cut(preMigrationPlanID, "-from-20261208-v75-")
			if !ok {
				t.Fatal("missing common ancestor")
			}
			rewritePreMigrationSnapshotPlanForTest(t, cfg.StoreBackupDir, a, b, prior.SnapshotDir, "main-facts-schema-"+parent+"-from-20261208-v75-"+suffix)
			_, err = mainWriter.Exec("UPDATE token_meter_states SET cursor_id=42 WHERE source_epoch='upgrade' AND task='ingest'")
			rvCheck(t, err)
			_, err = factsWriter.Exec("UPDATE wb_sentinel SET value=2")
			rvCheck(t, err)
			rvCheck(t, m.openStore(a))
			defer m.Close()
			rvCheck(t, mainWriter.Close())
			rvCheck(t, factsWriter.Close())
			var fresh bool
			for _, snap := range preMigrationSnapshotDirs(t, cfg.StoreBackupDir) {
				manifest, _, err := loadAndVerifyPreMigrationSnapshot(t.Context(), snap)
				rvCheck(t, err)
				if manifest.MigrationPlan != preMigrationPlanID {
					continue
				}
				fresh = true
				wbCheckUpgradeWAL(t, filepath.Join(snap, preMigrationMainSnapshotName), filepath.Join(snap, preMigrationFactsSnapshotName))
			}
			if !fresh {
				t.Fatal("reused parent snapshot")
			}
			if !m.storeDB.Migrator().HasColumn(&CustomerHealthGroup{}, "monthly_card") || !m.storeDB.Migrator().HasColumn(&CustomerHealthGroup{}, "balance_revision") || !m.storeDB.Migrator().HasColumn(&StabilityBackfillJob{}, "resolution") || !m.storeDB.Migrator().HasColumn("ac_delivery", "not_before") {
				t.Fatal("union missing columns")
			}
			for _, table := range []string{"token_meter_health_counts", "sd_run", "sd_evidence_run", "ac_token_clock", "ac_source_cursor", "sd_egress_revision", "sd_network_evidence", "sd_probe_lookup", "sd_ip_policy", "sd_ip_address"} {
				if !m.storeDB.Migrator().HasTable(table) || m.usageFactsDB.Migrator().HasTable(table) {
					t.Fatal("wrong store", table)
				}
			}
			var count int64
			rvCheck(t, m.storeDB.Raw("SELECT sum(n) FROM token_meter_health_counts").Scan(&count).Error)
			if count != 1 {
				t.Fatal("missing projected row", count)
			}
			backup, err := m.createStoreBackupSet(t.Context(), time.Now(), true, true)
			rvCheck(t, err)
			target := filepath.Join(dir, "restored")
			rvCheck(t, RestoreStoreBackupSet(t.Context(), backup, target, "main.db", "facts.db"))
			wbCheckUpgradeWAL(t, filepath.Join(target, "main.db"), filepath.Join(target, "facts.db"))
			m.Close()
			reopened := &Monitor{cfg: cfg}
			rvCheck(t, reopened.openStore(a))
			defer reopened.Close()
			rvCheck(t, reopened.tokenMeterDeliver(t.Context(), time.Now(), func(context.Context, AlertConfig, string, string, string) error {
				t.Fatal("old notice redelivered")
				return nil
			}))
			var state TokenMeterState
			rvCheck(t, reopened.storeDB.Where("source_epoch='upgrade' AND task='ingest'").Take(&state).Error)
			var receipt TokenMeterNotice
			rvCheck(t, reopened.storeDB.Where("id='once'").Take(&receipt).Error)
			if receipt.Status != "sent" || receipt.Attempts != 1 || state.CursorID != 42 || state.Through != 100 {
				t.Fatal("restart lost checkpoint or receipt")
			}
			t.Log("verified new snapshot and restored pair, cursor=42 sent=1")
		})
	}
}
func wbCheckUpgradeWAL(t *testing.T, a, b string) {
	t.Helper()
	var id, value int
	rvCheck(t, openReadOnlyTestStore(t, a).QueryRow("SELECT cursor_id FROM token_meter_states WHERE source_epoch='upgrade' AND task='ingest'").Scan(&id))
	rvCheck(t, openReadOnlyTestStore(t, b).QueryRow("SELECT value FROM wb_sentinel").Scan(&value))
	if id != 42 || value != 2 {
		t.Fatal("missing WAL", id, value)
	}
}
func wbV76Fixture(t *testing.T, path string, stability bool) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
	rvCheck(t, err)
	raw, err := db.DB()
	rvCheck(t, err)
	defer raw.Close()
	rvCheck(t, db.AutoMigrate(&StabilityBackfillJob{}))
	rvCheck(t, migrateTokenMeterMain(db))
	rvCheck(t, db.Exec("DROP INDEX idx_tm_recheck_due").Error)
	if stability {
		for _, sql := range []string{"DROP TRIGGER tm_health_insert", "DROP TRIGGER tm_health_delete", "DROP TRIGGER tm_health_update", "DROP TABLE token_meter_health_counts", "DROP INDEX idx_tm_health", "DROP INDEX idx_tm_pending_through"} {
			rvCheck(t, db.Exec(sql).Error)
		}
	} else {
		rvCheck(t, db.Exec("ALTER TABLE stability_backfill_jobs DROP COLUMN resolution").Error)
	}
	rvCheck(t, db.Create(&TokenMeterState{SourceEpoch: "upgrade", Task: "ingest", CursorID: 41, Through: 100}).Error)
	rvCheck(t, db.Create(&TokenMeterNotice{ID: "once", Status: "sent", Attempts: 1, SentAt: time.Now().Unix(), ExpiresAt: time.Now().Unix() + 3600}).Error)
	rvCheck(t, db.Create(&TokenMeterObservation{SourceEpoch: "upgrade", LogID: 9, CreatedAt: 100, NextCheckAt: 1}).Error)
}

func TestWorkbenchV79DeliveryUpgrade(t *testing.T) {
	m, _ := wbFixture(t)
	db := m.storeDB
	rvCheck(t, db.Exec("ALTER TABLE ac_delivery DROP COLUMN not_before").Error)
	for _, state := range []string{"accepted", "unknown", "pending", "leased"} {
		rvCheck(t, db.Exec("INSERT INTO ac_delivery VALUES(?,'test',?,'r','remind',1,'global',1,?,1,900,'lease','')", state, state, state).Error)
	}
	for range 2 {
		rvCheck(t, migrateWorkbenches(db))
	}
	var n int64
	rvCheck(t, db.Table("ac_delivery").Where("id=state AND ((state IN ('pending','leased') AND not_before=900) OR (state IN ('accepted','unknown') AND not_before=0))").Count(&n).Error)
	if n != 4 {
		t.Fatal("delivery migration changed status or retry floor", n)
	}
}
