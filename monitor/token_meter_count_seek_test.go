package monitor

import (
	"strings"
	"testing"
)

func TestTokenMeterDecrementUpgrade(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	db := m.tokenMeterDB
	exec := func(sql string) {
		t.Helper()
		if err := db.Exec(sql).Error; err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO token_meter_observations(source_epoch,log_id,created_at) VALUES ('e',1,600),('e',2,601),('e',3,900),('other',1,600)")
	names := []string{"obs_delete", "obs_update", "hide", "enter"}
	for _, suffix := range names {
		name := "tm_report_count_" + suffix
		var ddl string
		if err := db.Raw("SELECT sql FROM sqlite_schema WHERE name=?", name).Scan(&ddl).Error; err != nil {
			t.Fatal(err)
		}
		key := "(" + tokenMeterCountKeys + ")"
		old := strings.Replace(ddl, key+"=(SELECT ", key+" IN (SELECT ", 1)
		if old == ddl {
			t.Fatalf("missing decrement in %s", name)
		}
		exec("DROP TRIGGER " + name)
		exec(old)
	}
	// Rebuilding the already-populated rollup must not be necessary.
	exec("CREATE TRIGGER reject_rebuild BEFORE DELETE ON token_meter_observation_counts BEGIN SELECT RAISE(ABORT,'rebuild'); END")
	for range 2 {
		if err := migrateTokenMeterMain(db); err != nil {
			t.Fatal(err)
		}
	}
	exec("DROP TRIGGER reject_rebuild")
	var count int
	if err := db.Raw("SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND name GLOB 'tm_report_count_*' AND instr(sql,?)>0", "("+tokenMeterCountKeys+")=(SELECT ").Scan(&count).Error; err != nil || count != 4 {
		t.Fatalf("exact triggers %d: %v", count, err)
	}

	exec("UPDATE token_meter_observations SET checked_at=12,next_check_at=123 WHERE source_epoch='e' AND log_id=1")
	exec("INSERT INTO token_meter_findings(source_epoch,log_id,current,revision) VALUES ('e',2,1,1),('e',77,1,1)")
	exec("DELETE FROM token_meter_observations WHERE source_epoch='e' AND log_id=2")
	exec("DELETE FROM token_meter_observations WHERE source_epoch='e' AND log_id=3")
	var good int
	if err := db.Raw("SELECT count(*) FROM token_meter_observation_counts WHERE n=1 AND bucket=600 AND ((source_epoch='e' AND checked=1) OR (source_epoch='other' AND checked=0))").Scan(&good).Error; err != nil || good != 2 || tokenMeterTableCount(t, db, tokenMeterCountTable) != 2 {
		t.Fatalf("unexpected groups %d: %v", good, err)
	}
}
