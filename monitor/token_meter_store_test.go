package monitor

import (
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

var tokenMeterTestTables = []string{
	"token_meter_audits",
	"token_meter_eval_cases",
	"token_meter_events",
	"token_meter_exports",
	"token_meter_findings",
	"token_meter_health_counts",
	"token_meter_notices",
	"token_meter_observation_counts",
	"token_meter_observations",
	"token_meter_references",
	"token_meter_report_clock",
	"token_meter_states",
}

func TestTokenMeterMainMigrationAtomic(t *testing.T) {
	m := newTestMonitor(t)
	db := m.storeDB
	for _, model := range []any{&TokenMeterObservation{}, &TokenMeterFinding{}, &TokenMeterReference{}, &TokenMeterState{},
		&TokenMeterEvent{}, &TokenMeterNotice{}, &TokenMeterExport{}, &TokenMeterAudit{}} {
		if err := db.Migrator().DropTable(model); err != nil {
			t.Fatal(err)
		}
	}
	// Fail halfway through creating a new schema. SQLite permits a view to
	// occupy a table name. The preceding DDL must roll back with this error.
	if err := db.Exec("CREATE VIEW token_meter_states AS SELECT 1 AS bad_schema").Error; err != nil {
		t.Fatal(err)
	}
	if err := migrateTokenMeterMain(db); err == nil || db.Migrator().HasTable(&TokenMeterObservation{}) {
		t.Fatal("late DDL failure must roll back preceding tables")
	}
	if err := db.Exec("DROP VIEW token_meter_states").Error; err != nil {
		t.Fatal(err)
	}
	if err := migrateTokenMeterMain(db); err != nil {
		t.Fatal(err)
	}
	if !db.Migrator().HasTable(&TokenMeterAudit{}) || !db.Migrator().HasTable(&MetricSample{}) {
		t.Fatal("retry failed to recover the current main schema")
	}
}

func tokenMeterFixtureFile(t *testing.T, src, dest string) {
	t.Helper()
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(out, in)
	if err = errors.Join(err, out.Close()); err != nil {
		t.Fatal(err)
	}
}

func tokenMeterFixtureSchemaVersion(t *testing.T, path string) int {
	t.Helper()
	db, err := sql.Open("sqlite", sqliteReadOnlyDSN(path))
	if err != nil {
		t.Fatal(err)
	}
	var version int
	err = db.QueryRow("PRAGMA schema_version").Scan(&version)
	if err = errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
	return version
}

func TestTokenMeterMainStoreRestart(t *testing.T) {
	dir := t.TempDir()
	main := filepath.Join(dir, "nexus_monitor.db")
	facts := filepath.Join(dir, "usage-facts.db")
	backup := filepath.Join(dir, "recovery")
	if err := os.Mkdir(backup, 0700); err != nil {
		t.Fatal(err)
	}
	fixture := os.Getenv("TOKEN_METER_OFFLINE_FIXTURE_DIR")
	// An optional offline current-store set is always copied; neither the
	// migration gate nor Monitor ever receives a path into the source fixture.
	if fixture != "" {
		for _, name := range []string{"nexus_monitor.db", "usage-facts.db", "nginx-evidence.db"} {
			tokenMeterFixtureFile(t, filepath.Join(fixture, name), filepath.Join(dir, name))
		}
	} else {
		for _, path := range []string{main, facts} {
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			_, err = db.Exec("CREATE TABLE token_monitor_fixture (id INTEGER PRIMARY KEY); INSERT INTO token_monitor_fixture VALUES (19)")
			if err = errors.Join(err, db.Close()); err != nil {
				t.Fatal(err)
			}
		}
	}
	cfg := Settings{StorePath: main, UsageFactsStorePath: facts, StoreBackupDir: backup, LocalSnapshotOnly: true, AlertsDisabled: true}
	// Startup can prepare its own recovery pair. Make publication impossible
	// for this attempt, then exercise the offline-prepared pair below.
	blocked := cfg
	blocked.StoreBackupDir = filepath.Join(dir, "blocked-recovery")
	if err := os.WriteFile(blocked.StoreBackupDir, []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	mainVersion, factsVersion := tokenMeterFixtureSchemaVersion(t, main), tokenMeterFixtureSchemaVersion(t, facts)
	if m, err := New(blocked); err == nil {
		m.Close()
		t.Fatal("startup migrated with an unusable recovery destination")
	} else if !strings.Contains(err.Error(), "迁移前双库快照") {
		t.Fatalf("startup failed outside the paired snapshot gate: %v", err)
	}
	if tokenMeterFixtureSchemaVersion(t, main) != mainVersion || tokenMeterFixtureSchemaVersion(t, facts) != factsVersion {
		t.Fatal("a database schema changed before its recovery pair was available")
	}
	snapshot, err := PrepareCompressedMigrationSnapshot(t.Context(), main, facts, backup, main, facts)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{main, facts} {
		if err := VerifyStoreIntegrityForMaintenance(t.Context(), path); err != nil {
			t.Fatal(err)
		}
	}
	manifest, anchor, err := loadAndVerifyPreMigrationSnapshot(t.Context(), snapshot)
	if err != nil {
		t.Fatal(err)
	}
	for _, store := range manifest.Stores {
		for _, key := range tokenMeterTestTables {
			if _, ok := store.TableRows[key]; ok {
				t.Fatalf("input %s already had %s", store.Role, key)
			}
		}
	}
	m, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	epoch, id := "test-offline-epoch", int64(9007199254740993)
	obs := TokenMeterObservation{SourceEpoch: epoch, LogID: id, InputHash: "fixture", LinkStatus: "pending"}
	result := TokenMeterFinding{SourceEpoch: epoch, LogID: id, Revision: 2, Current: true, EvidenceJSON: `{"fixture":true}`}
	state := TokenMeterState{SourceEpoch: epoch, Task: "scan", CursorAt: 123, CursorID: id, Through: 120, LeaseGeneration: 3}
	notice := TokenMeterNotice{ID: "test-notice", EventKey: "test-event", Status: "failed", Attempts: 2, NextRetryAt: 300}
	for _, row := range []any{&obs, &result, &state, &notice} {
		if err := m.storeDB.Create(row).Error; err != nil {
			t.Fatal(err)
		}
	}
	quota := int64(0)
	balance := CustomerHealthBalance{UserID: id, Quota: &quota, State: "current", CapturedAt: 123, ActiveChecked: true}
	bucket := CustomerHealthMoneyBucket{UserID: id, BucketTs: 86400, SpendQuota: 100, RefundQuota: 10}
	day := CustomerHealthMoneyDay{UserID: id, DayTs: 86400, ThroughTs: 87300, Version: customerMoneyVersion}
	for _, row := range []any{&balance, &bucket, &day} {
		if err := m.storeDB.Create(row).Error; err != nil {
			t.Fatal(err)
		}
	}
	duplicate := result
	duplicate.Revision++
	if err := m.storeDB.Create(&duplicate).Error; err == nil {
		t.Fatal("two current revisions were accepted")
	}
	// SQLite assigns these after INSERT. Compare the committed generations
	// across the restart along with every caller-supplied field.
	if err := m.storeDB.Model(&obs).Where("source_epoch=? AND log_id=?", epoch, id).Pluck("report_generation", &obs.ReportGeneration).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Model(&result).Where("source_epoch=? AND log_id=? AND current=1", epoch, id).Pluck("report_generation", &result.ReportGeneration).Error; err != nil {
		t.Fatal(err)
	}
	if obs.ReportGeneration <= 0 || result.ReportGeneration <= obs.ReportGeneration {
		t.Fatal("report generations did not advance with the observations and findings")
	}
	m.Close()
	m2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	for _, row := range []any{balance, bucket, day} {
		got := reflect.New(reflect.TypeOf(row))
		if err := m2.storeDB.Where("user_id=?", id).Take(got.Interface()).Error; err != nil || !reflect.DeepEqual(got.Elem().Interface(), row) {
			t.Fatalf("customer money restart read %T mismatch: %v", row, err)
		}
	}
	for _, sample := range []any{obs, result, state, notice} {
		got := reflect.New(reflect.TypeOf(sample))
		// Isolate the fixture's table keys from any surrounding business data.
		q := m2.storeDB
		switch sample.(type) {
		case TokenMeterState:
			q = q.Where("source_epoch = ? AND task = ?", epoch, state.Task)
		case TokenMeterNotice:
			q = q.Where("id = ?", notice.ID)
		default:
			q = q.Where("source_epoch = ? AND log_id = ?", epoch, id)
		}
		if err := q.Take(got.Interface()).Error; err != nil || !reflect.DeepEqual(sample, got.Elem().Interface()) {
			t.Fatalf("restart read %T mismatch: %v", sample, err)
		}
	}
	for _, store := range manifest.Stores {
		db := m2.storeDB
		if store.Role == "facts" {
			db = m2.usageFactsDB
		}
		var actual []string
		if err := db.Raw("SELECT name FROM main.sqlite_schema WHERE type='table' AND name GLOB 'token_meter_*' ORDER BY name").Scan(&actual).Error; err != nil {
			t.Fatal(err)
		}
		if store.Role == "main" && !reflect.DeepEqual(actual, tokenMeterTestTables) || store.Role == "facts" && len(actual) != 0 {
			t.Fatalf("wrong table ownership %s: %v", store.Role, actual)
		}
		var moneyTables []string
		const moneyInventory = "SELECT name FROM main.sqlite_schema WHERE type='table' AND name IN ('customer_health_balances','customer_health_money_buckets','customer_health_money_days','customer_health_money_minute_coverages') ORDER BY name"
		if err := db.Raw(moneyInventory).Scan(&moneyTables).Error; err != nil || store.Role == "main" && len(moneyTables) != 4 || store.Role == "facts" && len(moneyTables) != 0 {
			t.Fatal("customer money table ownership", store.Role, moneyTables, err)
		}
		t.Logf("database=%s customer_money_tables=%v", store.Role, moneyTables)
		var names []struct{ Name, File string }
		if err := db.Raw("pragma database_list").Scan(&names).Error; err != nil {
			t.Fatal(err)
		}
		for _, n := range names {
			if n.Name != "temp" {
				t.Logf("database=%s file=%s token_tables=%v", store.Role, filepath.Base(n.File), actual)
			}
		}
		if fixture != "" {
			// Compare every preexisting business table to its separately verified
			// offline snapshot. Identifiers come only from the SQLite inventory.
			for table, want := range store.TableRows {
				if table == "sqlite_sequence" {
					continue
				}
				var got int64
				if err := db.Raw(`SELECT COUNT(*) FROM "` + strings.ReplaceAll(table, `"`, `""`) + `"`).Scan(&got).Error; err != nil || got != want {
					t.Fatalf("existing %s/%s row count changed: got=%d want=%d err=%v", store.Role, table, got, want, err)
				}
			}
		}
	}
	if fixture != "" {
		edge, err := sql.Open("sqlite", sqliteReadOnlyDSN(filepath.Join(dir, "nginx-evidence.db"))+"&immutable=1")
		if err != nil {
			t.Fatal(err)
		}
		var n int
		err = edge.QueryRow("SELECT COUNT(*) FROM main.sqlite_schema WHERE type='table' AND (name GLOB 'token_meter_*' OR name IN ('customer_health_balances','customer_health_money_buckets','customer_health_money_days','customer_health_money_minute_coverages'))").Scan(&n)
		if err = errors.Join(err, edge.Close()); err != nil || n != 0 {
			t.Fatal("Token tables found in Nginx evidence DB", err)
		}
	}
	m2.Close()
	dbFiles, err := filepath.Glob(filepath.Join(dir, "*.db"))
	if err != nil {
		t.Fatal(err)
	}
	wantFiles := 2
	if fixture != "" {
		wantFiles = 3
	}
	if len(dbFiles) != wantFiles {
		t.Fatalf("unexpected sqlite files: %v", dbFiles)
	}
	for _, path := range dbFiles {
		st, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("sqlite_file=%s bytes_after=%d", filepath.Base(path), st.Size())
	}
	_, second, err := loadAndVerifyPreMigrationSnapshot(t.Context(), snapshot)
	if err != nil || second != anchor {
		t.Fatal("previous recovery point changed", err)
	}
	t.Logf("rollback_manifest_sha256=%s existing_table_counts_checked=%d restart_reads=4 unique_current=true", anchor, len(manifest.Stores[0].TableRows)+len(manifest.Stores[1].TableRows))
}
