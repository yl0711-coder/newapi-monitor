package monitor

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

// Rebuild the four pre-upgrade trigger definitions on a populated database.
// Reject any attempt to rebuild the rollup while replacing their predicates.
func checkTokenCountTriggerUpgrade(t *testing.T) {
	t.Run("PairedRollbackV83", checkTokenCountRollbackV83)
	m := tokenMeterTestMonitor(t)
	db := m.storeDB
	const table = tokenMeterCountTable
	const from = "(" + tokenMeterCountKeys + ")=(SELECT "
	const old = "(" + tokenMeterCountKeys + ") IN (SELECT "
	const insert = `INSERT INTO token_meter_observations(source_epoch,log_id,created_at,user_id,checked_at,first_checked_at,next_check_at)
 SELECT 'source-test',i,1900000000,i,1,1,9223372036854775807 FROM x`
	rvCheck(t, db.Exec("WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM x WHERE i<2048) "+insert).Error)
	installV83TokenCountTriggers(t, db, from, old)
	validate := func(match string) {
		t.Helper()
		var count, rows int
		rvCheck(t, db.Raw("SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND name GLOB 'tm_report_count_*' AND instr(sql,?)>0", match).Scan(&count).Error)
		rvCheck(t, db.Raw("SELECT sum(n) FROM "+table).Scan(&rows).Error)
		if count != 4 || rows != 2048 {
			t.Fatal("trigger or count loss", count, rows)
		}
	}
	validate(old)
	rvCheck(t, db.Exec("CREATE TRIGGER no_rebuild BEFORE DELETE ON "+table+" BEGIN SELECT RAISE(ABORT,'recreated buckets'); END").Error)
	abort := errors.New("interrupted startup")
	err := db.Transaction(func(tx *gorm.DB) error {
		if err := migrateTokenMeterCounts(tx); err != nil {
			return err
		}
		return abort
	})
	if !errors.Is(err, abort) {
		t.Fatal(err)
	}
	validate(old)
	rvCheck(t, migrateTokenMeterMain(db))
	validate(from)
	rvCheck(t, migrateTokenMeterMain(db))
	validate(from)
	rvCheck(t, db.Exec("DROP TRIGGER no_rebuild").Error)
	m = restartTailMonitor(t, m)
	db = m.storeDB
	validate(from)
	// Updating the key moves a contribution. A finding without a matching
	// observation has no key and must never remove another contribution.
	rvCheck(t, db.Exec("UPDATE token_meter_observations SET user_id=2 WHERE log_id=1").Error)
	rvCheck(t, db.Exec("INSERT INTO token_meter_findings(source_epoch,log_id,revision,current,risk,occurred_at,rules_json) VALUES('source-test',2,1,1,1,1900000000,'[]'),('source-test',9000,1,1,1,1900000000,'[]')").Error)
	rvCheck(t, db.Exec("DELETE FROM token_meter_observations WHERE log_id<=50").Error)
	var remaining int
	rvCheck(t, db.Raw("SELECT sum(n) FROM "+table).Scan(&remaining).Error)
	if remaining != 1998 {
		t.Fatal("wrong bucket count", remaining)
	}
}

func installV83TokenCountTriggers(t *testing.T, db *gorm.DB, from, old string) {
	t.Helper()
	var triggers []struct{ Name, SQL string }
	rvCheck(t, db.Raw("SELECT name,sql FROM sqlite_schema WHERE type='trigger' AND name GLOB 'tm_report_count_*' AND instr(sql,?)>0", from).Scan(&triggers).Error)
	if len(triggers) != 4 {
		t.Fatal("missing key lookups", len(triggers))
	}
	for _, tr := range triggers {
		rvCheck(t, db.Exec("DROP TRIGGER "+tr.Name).Error)
		rvCheck(t, db.Exec(strings.Replace(tr.SQL, from, old, 1)).Error)
	}
}

func checkTokenCountRollbackV83(t *testing.T) {
	dir := t.TempDir()
	a, b := filepath.Join(dir, "main.db"), filepath.Join(dir, "facts.db")
	cfg := Settings{StorePath: a, UsageFactsStorePath: b, StoreBackupDir: filepath.Join(dir, "backup"), StoreMigrationBackupRetention: 3, LocalSnapshotOnly: true}
	db, err := gorm.Open(sqlite.Open(a), &gorm.Config{})
	rvCheck(t, err)
	raw, err := db.DB()
	rvCheck(t, err)
	defer raw.Close()
	rvCheck(t, migrateTokenMeterMain(db))
	const current = "(" + tokenMeterCountKeys + ")=(SELECT "
	const old = "(" + tokenMeterCountKeys + ") IN (SELECT "
	installV83TokenCountTriggers(t, db, current, old)
	rvCheck(t, raw.Close())
	const ddl = "CREATE TABLE wb_sentinel(value INTEGER NOT NULL)"
	const insert = "INSERT INTO wb_sentinel VALUES(1)"
	main, facts := createLegacyWALStore(t, a, ddl, insert), createLegacyWALStore(t, b, ddl, insert)
	m := &Monitor{cfg: cfg}
	prior, err := m.createPreMigrationSnapshot(t.Context(), a, b, time.Now().Add(-time.Minute))
	rvCheck(t, err)
	v83 := strings.Replace(preMigrationPlanID, "20261229-v87-alert-review-from-20261228-v86-alert-zones-from-20261222-v85-split-meter-billing-union-v80-from-20261221-v84-report-count-lookup-from-", "", 1)
	if v83 == preMigrationPlanID || !strings.Contains(v83, "20261218-v83-token-work") {
		t.Fatal("missing v83 predecessor")
	}
	rewritePreMigrationSnapshotPlanForTest(t, cfg.StoreBackupDir, a, b, prior.SnapshotDir, v83)
	_, err = main.Exec("INSERT INTO token_meter_observations(source_epoch,log_id,created_at,user_id,checked_at,first_checked_at,next_check_at) VALUES('old',33,1900000000,8,1,1,9223372036854775807)")
	rvCheck(t, err)
	_, err = facts.Exec("UPDATE wb_sentinel SET value=2")
	rvCheck(t, err)
	const verify = "SELECT (SELECT COUNT(*) FROM sqlite_schema WHERE type='trigger' AND name GLOB 'tm_report_count_*' AND instr(sql,?)>0), (SELECT SUM(n) FROM " + tokenMeterCountTable + ")"
	for i := range 3 {
		n := &Monitor{cfg: cfg}
		rvCheck(t, n.openStore(a))
		var triggers, rows int
		err = n.storeDB.Raw(verify, current).Row().Scan(&triggers, &rows)
		n.Close()
		rvCheck(t, err)
		if triggers != 4 || rows != 1 {
			t.Fatal("upgrade lost counts", i, triggers, rows)
		}
		if i == 0 {
			rvCheck(t, main.Close())
			rvCheck(t, facts.Close())
		}
	}
	var fresh string
	for _, snap := range preMigrationSnapshotDirs(t, cfg.StoreBackupDir) {
		manifest, _, err := loadAndVerifyPreMigrationSnapshot(t.Context(), snap)
		rvCheck(t, err)
		if manifest.MigrationPlan == preMigrationPlanID {
			if fresh != "" {
				t.Fatal("unexpected repeated snapshot")
			}
			fresh = snap
		}
	}
	if fresh == "" || fresh == prior.SnapshotDir {
		t.Fatal("reused pre-v84 rollback point")
	}
	rollback := filepath.Join(dir, "rollback")
	rvCheck(t, RestorePreMigrationSnapshot(t.Context(), fresh, rollback))
	var triggers, rows, value int
	rvCheck(t, openReadOnlyTestStore(t, filepath.Join(rollback, "main.db")).QueryRow(verify, old).Scan(&triggers, &rows))
	rvCheck(t, openReadOnlyTestStore(t, filepath.Join(rollback, "facts.db")).QueryRow("SELECT value FROM wb_sentinel").Scan(&value))
	if triggers != 4 || rows != 1 || value != 2 {
		t.Fatal("missing pre-upgrade WAL or predicates", triggers, rows, value)
	}
	t.Logf("v83 → v85, two restarts, rollback triggers=%d totals=%d facts=%d", triggers, rows, value)
}
