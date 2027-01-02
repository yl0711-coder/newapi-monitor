package monitor

import (
	"strings"

	"gorm.io/gorm"
)

func migrateAlertCenter(db *gorm.DB, split ...bool) error {
	stmts := []string{
		"CREATE TABLE IF NOT EXISTS ac_token_scan(rule TEXT PRIMARY KEY,condition INTEGER,epoch TEXT,position INTEGER)",
		"CREATE TABLE IF NOT EXISTS ac_token_wait(rule TEXT,condition INTEGER,epoch TEXT,log_id INTEGER,seq INTEGER,revision INTEGER,occurred INTEGER,checked INTEGER,PRIMARY KEY(rule,condition,epoch,log_id))",
		"CREATE INDEX IF NOT EXISTS ac_wait_turn ON ac_token_wait(rule,condition,epoch,checked,seq)",
		"CREATE INDEX IF NOT EXISTS ac_wait_floor ON ac_token_wait(rule,condition,epoch,seq)",
		"CREATE TABLE IF NOT EXISTS ac_token_due(event TEXT PRIMARY KEY,rule TEXT,ack INTEGER,checked INTEGER)",
		"CREATE INDEX IF NOT EXISTS ac_token_due_turn ON ac_token_due(rule,checked,ack,event)",
		"CREATE TABLE IF NOT EXISTS ac_dispatch_turn(env TEXT,receiver TEXT,turn INTEGER,PRIMARY KEY(env,receiver))",

		"CREATE TABLE IF NOT EXISTS ac_test_binding(env TEXT,zone TEXT,version INTEGER,binding TEXT,PRIMARY KEY(env,zone))",
		"CREATE TABLE IF NOT EXISTS ac_zone(env TEXT,zone TEXT,version INTEGER,body TEXT,updated INTEGER,PRIMARY KEY(env,zone))",
		"CREATE TABLE IF NOT EXISTS ac_zone_test(env TEXT,zone TEXT,version INTEGER,at INTEGER,state TEXT,PRIMARY KEY(env,zone))",
		"CREATE TABLE IF NOT EXISTS ac_problem_minute(env TEXT,epoch TEXT,bucket INTEGER,body TEXT,PRIMARY KEY(env,epoch,bucket))",
		"CREATE INDEX IF NOT EXISTS ac_problem_age ON ac_problem_minute(env,bucket)",
		"CREATE TABLE IF NOT EXISTS ac_problem_scan(env TEXT,epoch TEXT,body TEXT,updated INTEGER,PRIMARY KEY(env,epoch))",
		"CREATE TABLE IF NOT EXISTS ac_token_owner(epoch TEXT,log_id INTEGER,cluster TEXT,occurred INTEGER,event TEXT,PRIMARY KEY(epoch,log_id))",
		"CREATE INDEX IF NOT EXISTS ac_token_owner_window ON ac_token_owner(cluster,occurred)",
		"CREATE TABLE IF NOT EXISTS ac_rule(id TEXT PRIMARY KEY,env TEXT,kind TEXT,version INTEGER,condition INTEGER,enabled INTEGER,body TEXT,updated INTEGER,effective INTEGER)",
		"CREATE INDEX IF NOT EXISTS ac_rule_kind ON ac_rule(kind,enabled)",
		"CREATE TABLE IF NOT EXISTS ac_source_cursor(rule TEXT PRIMARY KEY,condition INTEGER,epoch TEXT,position INTEGER,through INTEGER,attempt INTEGER,status TEXT)",
		"CREATE INDEX IF NOT EXISTS ac_rule_active ON ac_rule(env,enabled,id)",
		"CREATE TABLE IF NOT EXISTS ac_rule_revision(rule TEXT,version INTEGER,body TEXT,actor TEXT,at INTEGER,PRIMARY KEY(rule,version))",
		"CREATE TABLE IF NOT EXISTS ac_receiver_group(env TEXT,id TEXT,name TEXT,version INTEGER,recipients TEXT,active INTEGER,PRIMARY KEY(env,id))",
		"CREATE TABLE IF NOT EXISTS ac_audit(id TEXT PRIMARY KEY,env TEXT,actor TEXT,action TEXT,object TEXT,version INTEGER,at INTEGER)",
		"CREATE TABLE IF NOT EXISTS ac_error_minute(env TEXT,epoch TEXT,bucket INTEGER,customer TEXT,model TEXT,channel TEXT,category TEXT,n INTEGER,PRIMARY KEY(env,epoch,bucket,customer,model,channel,category))",
		"CREATE TABLE IF NOT EXISTS ac_coverage(env TEXT,epoch TEXT,bucket INTEGER,PRIMARY KEY(env,epoch,bucket))",
		"CREATE TABLE IF NOT EXISTS ac_subject_sample(rule TEXT,condition INTEGER,subject TEXT,stamp INTEGER,digest TEXT,hits INTEGER,misses INTEGER,complete INTEGER,at INTEGER,PRIMARY KEY(rule,condition,subject))",
		"CREATE INDEX IF NOT EXISTS ac_sample_age ON ac_subject_sample(at)",
		"CREATE INDEX IF NOT EXISTS ac_minute_age ON ac_error_minute(env,bucket)",
		"CREATE INDEX IF NOT EXISTS ac_coverage_age ON ac_coverage(env,bucket)",
		"CREATE TABLE IF NOT EXISTS ac_subject_state(rule TEXT,condition INTEGER,subject TEXT,stamp INTEGER,hits INTEGER,misses INTEGER,active TEXT,last_sent INTEGER,cycle INTEGER,PRIMARY KEY(rule,condition,subject))",
		"CREATE TABLE IF NOT EXISTS ac_event(id TEXT PRIMARY KEY,env TEXT,rule TEXT,condition INTEGER,kind TEXT,subject TEXT,cycle INTEGER,version INTEGER,status TEXT,first INTEGER,latest INTEGER,through INTEGER,hits INTEGER,evidence TEXT,delivery TEXT,UNIQUE(rule,condition,subject,cycle))",
		"CREATE INDEX IF NOT EXISTS ac_event_page ON ac_event(env,latest,id)",
		"CREATE INDEX IF NOT EXISTS ac_event_status ON ac_event(env,status,kind,latest,id)",
		"CREATE TABLE IF NOT EXISTS ac_event_change(id TEXT PRIMARY KEY,event TEXT,at INTEGER,through INTEGER,status TEXT,evidence TEXT)",
		"CREATE INDEX IF NOT EXISTS ac_change_age ON ac_event_change(at)",
		"CREATE INDEX IF NOT EXISTS ac_change_event ON ac_event_change(event,at,id)",
		"CREATE TABLE IF NOT EXISTS ac_delivery(id TEXT PRIMARY KEY,env TEXT,event TEXT,rule TEXT,kind TEXT,sequence INTEGER,receiver TEXT,revision INTEGER,state TEXT,attempts INTEGER,next_at INTEGER,lease TEXT,result TEXT,not_before INTEGER NOT NULL DEFAULT 0,UNIQUE(event,kind,sequence,receiver))",
		"CREATE INDEX IF NOT EXISTS ac_delivery_rule ON ac_delivery(rule,state,event)",
		"CREATE INDEX IF NOT EXISTS ac_event_rule ON ac_event(rule,status,latest)",
		"CREATE INDEX IF NOT EXISTS ac_delivery_queue ON ac_delivery(env,state,next_at,id)",
		"CREATE INDEX IF NOT EXISTS ac_delivery_zones ON ac_delivery(env,receiver,state,next_at,id)",
	}
	// Two SMTP saves can share the same Unix second. Invalidate receipts
	// on credential changes without persisting any credential-derived value.
	if db.Migrator().HasTable(&AlertConfig{}) {
		stmts = append(stmts, "CREATE TRIGGER IF NOT EXISTS ac_test_credential_change AFTER UPDATE OF smtp_password ON alert_configs WHEN OLD.smtp_password IS NOT NEW.smtp_password BEGIN DELETE FROM ac_test_binding; END")
	}
	if !db.Migrator().HasTable("ac_token_due") && db.Migrator().HasTable("ac_event") {
		stmts = append(stmts, "INSERT OR IGNORE INTO ac_token_due SELECT s.active,s.rule,s.last_sent,s.last_sent FROM ac_subject_state s JOIN ac_event e ON e.id=s.active WHERE e.status='active' AND e.kind='token' AND s.last_sent>0")
	}
	// The non-policy floor survives leasing and policy changes. Existing pending
	// rows retain their last scheduled retry as a conservative upgrade floor.
	if db.Migrator().HasTable("ac_delivery") && !db.Migrator().HasColumn("ac_delivery", "not_before") {
		stmts = append(stmts, "ALTER TABLE ac_delivery ADD COLUMN not_before INTEGER NOT NULL DEFAULT 0",
			"UPDATE ac_delivery SET not_before=next_at WHERE state IN ('pending','leased') AND kind='remind'")
	}
	if err := wbMigrate(db, stmts); err != nil {
		return err
	}
	if len(split) > 0 && split[0] {
		return nil
	}
	return acInstallJournal(db, db, false)
}

// The publication sequence and its trigger must live beside findings.
// Rule configuration, delivery and cursors remain in the main store.
func acInstallJournal(main, meter *gorm.DB, separate bool) error {
	stmts := []string{
		"CREATE TABLE IF NOT EXISTS ac_token_clock(id INTEGER PRIMARY KEY CHECK(id=1), legacy_end INTEGER NOT NULL, seq INTEGER NOT NULL CHECK(seq>=legacy_end))",
		"CREATE TABLE IF NOT EXISTS ac_token_publication(seq INTEGER PRIMARY KEY, epoch TEXT NOT NULL, log_id INTEGER NOT NULL, revision INTEGER NOT NULL, UNIQUE(epoch,log_id,revision))",
		"CREATE INDEX IF NOT EXISTS ac_token_preview ON token_meter_findings(source_epoch,published_at,log_id) WHERE current=1 AND risk=1",
		"CREATE INDEX IF NOT EXISTS ac_token_page ON ac_token_publication(epoch,seq)",
	}
	publish := `CREATE TRIGGER IF NOT EXISTS ac_token_publish AFTER INSERT ON token_meter_findings
			WHEN (NEW.risk=1 OR NEW.revision>1) AND EXISTS(SELECT 1 FROM ac_rule WHERE kind='token' AND enabled=1)
			BEGIN
				UPDATE ac_token_clock SET seq=seq+1 WHERE id=1;
				INSERT INTO ac_token_publication VALUES((SELECT seq FROM ac_token_clock WHERE id=1),NEW.source_epoch,NEW.log_id,NEW.revision);
			END`
	prune := `CREATE TRIGGER IF NOT EXISTS ac_token_prune AFTER DELETE ON token_meter_findings WHEN OLD.risk=1 OR OLD.revision>1
			BEGIN DELETE FROM ac_token_publication WHERE epoch=OLD.source_epoch AND log_id=OLD.log_id AND revision=OLD.revision; END`
	if !separate {
		return wbMigrate(meter, append(stmts,
			// Freeze the old rowid domain exactly once. Existing cursors can exceed
			// MAX(rowid) after retention, so start above every outstanding baseline.
			`INSERT INTO ac_token_clock SELECT 1,hi,hi FROM (
			SELECT max(coalesce((SELECT max(rowid) FROM token_meter_findings),0),
				coalesce((SELECT max(max(coalesce(json_extract(r.body,'$.Baseline'),0),coalesce(c.position,0)))
					FROM ac_rule r LEFT JOIN ac_source_cursor c ON c.rule=r.id WHERE r.kind='token' AND r.enabled=1),0)) hi
		) WHERE NOT EXISTS(SELECT 1 FROM ac_token_clock WHERE id=1)`,
			publish, prune))
	}
	var floor int64
	if err := main.Raw("SELECT coalesce(max(max(coalesce(json_extract(r.body,'$.Baseline'),0),coalesce(c.position,0))),0) FROM ac_rule r LEFT JOIN ac_source_cursor c ON c.rule=r.id WHERE r.kind='token' AND r.enabled=1").Scan(&floor).Error; err != nil {
		return err
	}
	// Never reference a table in a different SQLite file from a trigger.
	publish = strings.Replace(publish, "EXISTS(SELECT 1 FROM ac_rule WHERE kind='token' AND enabled=1)", "EXISTS(SELECT 1 FROM ac_token_watch WHERE id=1)", 1)
	return meter.Transaction(func(tx *gorm.DB) error {
		if err := wbMigrate(tx, append(stmts, "CREATE TABLE IF NOT EXISTS ac_token_watch(id INTEGER PRIMARY KEY CHECK(id=1))")); err != nil {
			return err
		}
		if err := tx.Exec("INSERT INTO ac_token_clock SELECT 1,hi,hi FROM (SELECT max(coalesce((SELECT max(rowid) FROM token_meter_findings),0),?) hi) WHERE NOT EXISTS(SELECT 1 FROM ac_token_clock WHERE id=1)", floor).Error; err != nil {
			return err
		}
		var seq int64
		if err := tx.Raw("SELECT seq FROM ac_token_clock WHERE id=1").Scan(&seq).Error; err != nil {
			return err
		}
		if seq < floor {
			return errWBConflict
		}
		if err := acSyncWatch(main, tx); err != nil {
			return err
		}
		return wbMigrate(tx, []string{publish, prune})
	})
}

func acSyncWatch(main, meter *gorm.DB) error {
	var enabled int
	if err := main.Raw("SELECT EXISTS(SELECT 1 FROM ac_rule WHERE kind='token' AND enabled=1)").Scan(&enabled).Error; err != nil {
		return err
	}
	if enabled != 0 {
		return meter.Exec("INSERT OR IGNORE INTO ac_token_watch VALUES(1)").Error
	}
	return meter.Exec("DELETE FROM ac_token_watch WHERE id=1").Error
}
