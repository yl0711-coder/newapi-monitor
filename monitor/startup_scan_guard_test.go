package monitor

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Tables that hold at least 100k rows in production. The web service starts
// only after openStore returns, so openStore must never read one in full:
// on the production disk a single pass over a multi-GiB table takes minutes.
// Move such work behind startup, as upgradeTokenMeterStore does.
var startupLargeTables = []string{
	"infra_samples", "metric_samples", "capacity_user_minute_samples", "group_governance_error_minutes",
	"channel_upstream_usage_hours", "token_samples", "stability_hour_samples", "stability_problem_samples",
	"rejection_samples", "customer_health_money_buckets", "customer_health_money_minute_coverages",
	"finance_gift_boundary_events", "usage_user_quota_watermarks", "usage_fact_page_ingest_states",
	"usage_daily_facts", "usage_hour_facts", "usage_fact_member_hour_states",
	"token_meter_observations", "token_meter_observation_counts",
}

// Known full reads, each with its measured cost on the production disk. Add an
// entry only with a measurement from a production-sized store.
var startupMeasuredReads = map[string]string{
	"UPDATE channel_upstream_usage_hours SET unit_per_usd = quota / cost_usd": "2.8M rowids; the whole main_data_migrations phase around it took 3.9s on 2027-01-02",
}

type startupSQLRecorder struct {
	mu  sync.Mutex
	sql []string
}

func (r *startupSQLRecorder) LogMode(logger.LogLevel) logger.Interface { return r }
func (r *startupSQLRecorder) Info(context.Context, string, ...any)     {}
func (r *startupSQLRecorder) Warn(context.Context, string, ...any)     {}
func (r *startupSQLRecorder) Error(context.Context, string, ...any)    {}
func (r *startupSQLRecorder) Trace(_ context.Context, _ time.Time, f func() (string, int64), _ error) {
	sql, _ := f()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sql = append(r.sql, sql)
}

func openReleaseFixture(t *testing.T, path string) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(path), &gorm.Config{Logger: logger.Discard})
	rvCheck(t, err)
	return db
}

func closeReleaseFixture(t *testing.T, db *gorm.DB) {
	t.Helper()
	raw, err := db.DB()
	rvCheck(t, err)
	rvCheck(t, raw.Close())
}

func seedReleaseRow(t *testing.T, db *gorm.DB, table string) {
	t.Helper()
	var columns []struct{ Name, Type string }
	rvCheck(t, db.Raw("SELECT name,type FROM pragma_table_info(?)", table).Scan(&columns).Error)
	var names, values []string
	for _, c := range columns {
		names = append(names, quoteTokenMeterIdent(c.Name))
		value := "1"
		if kind := strings.ToLower(c.Type); strings.Contains(kind, "text") || strings.Contains(kind, "char") || strings.Contains(kind, "blob") {
			value = "'x'"
		}
		values = append(values, value)
	}
	rvCheck(t, db.Exec("INSERT INTO "+quoteTokenMeterIdent(table)+"("+strings.Join(names, ",")+") VALUES("+strings.Join(values, ",")+")").Error)
}

var (
	startupIndexSQL = regexp.MustCompile("(?is)^\\s*CREATE\\s+(?:UNIQUE\\s+)?INDEX\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?[`\"]?(\\w+)[`\"]?\\s+ON\\s+[`\"]?(\\w+)")
	startupPlanSQL  = regexp.MustCompile(`(?is)^\s*(?:SELECT|WITH|INSERT|UPDATE|DELETE|REPLACE)\b`)
	startupScanStep = regexp.MustCompile(`^SCAN (\w+)`)
	// One row answers these, whatever the plan calls it.
	startupProbeSQL = regexp.MustCompile("(?is)^\\s*SELECT\\s+(?:EXISTS\\s*\\(\\s*SELECT 1 FROM \\w+\\s*\\)|\\* FROM [`\"]\\w+[`\"] LIMIT 1)\\s*$")
)

func startupReadIsMeasured(sql string) bool {
	sql = strings.Join(strings.Fields(sql), " ")
	for prefix := range startupMeasuredReads {
		if strings.HasPrefix(sql, prefix) {
			return true
		}
	}
	return false
}

// startupFullReads lists statements that read a whole large table.
func startupFullReads(t *testing.T, statements []string, indexes map[string]bool, stores ...*gorm.DB) []string {
	t.Helper()
	large := map[string]bool{}
	for _, name := range startupLargeTables {
		large[name] = true
	}
	var found []string
	seen := map[string]bool{}
	for _, sql := range statements {
		if seen[sql] {
			continue
		}
		seen[sql] = true
		if m := startupIndexSQL.FindStringSubmatch(sql); m != nil {
			if large[m[2]] && !indexes[m[1]] {
				found = append(found, "index "+m[1]+" on "+m[2])
			}
			continue
		}
		if !startupPlanSQL.MatchString(sql) || startupProbeSQL.MatchString(sql) {
			continue
		}
		if startupReadIsMeasured(sql) {
			continue
		}
		mentions := false
		for name := range large {
			mentions = mentions || strings.Contains(sql, name)
		}
		if !mentions {
			continue
		}
		planned := false
		for _, db := range stores {
			var steps []struct{ Detail string }
			if db.Raw("EXPLAIN QUERY PLAN "+sql).Scan(&steps).Error != nil {
				continue // the statement belongs to another store
			}
			planned = true
			for _, step := range steps {
				m := startupScanStep.FindStringSubmatch(step.Detail)
				if m == nil {
					continue
				}
				name := m[1]
				if alias := regexp.MustCompile("(?i)[`\"]?(\\w+)[`\"]?\\s+(?:AS\\s+)?" + regexp.QuoteMeta(name) + `\b`).FindStringSubmatch(sql); !large[name] && alias != nil {
					name = alias[1]
				}
				if large[name] {
					found = append(found, step.Detail+": "+sql)
				}
			}
			break
		}
		if !planned {
			found = append(found, "cannot plan: "+sql)
		}
	}
	return found
}

// TestStartupNeverReadsLargeTables upgrades the schema now in production and
// inspects every statement that runs before the web service can answer.
func TestStartupNeverReadsLargeTables(t *testing.T) {
	blob, err := os.ReadFile("testdata/release_schema.sql")
	rvCheck(t, err)
	dir := t.TempDir()
	paths := map[string]string{"main": filepath.Join(dir, "main.db"), "facts": filepath.Join(dir, "usage-facts.db"), "token-meter": filepath.Join(dir, tokenMeterStoreFile)}
	indexes, seeded := map[string]bool{}, map[string]bool{}
	for _, part := range strings.Split(string(blob), "-- store ")[1:] {
		name, body, _ := strings.Cut(part, "\n")
		db := openReleaseFixture(t, paths[name])
		for _, sql := range strings.Split(body, ";;\n") {
			if strings.TrimSpace(sql) == "" {
				continue
			}
			if strings.HasPrefix(sql, "CREATE TRIGGER") {
				continue
			}
			rvCheck(t, db.Exec(sql).Error)
			if m := startupIndexSQL.FindStringSubmatch(sql); m != nil {
				indexes[m[1]] = true
			}
		}
		for _, table := range startupLargeTables {
			if db.Migrator().HasTable(table) && !seeded[table] {
				seedReleaseRow(t, db, table)
				seeded[table] = true
			}
		}
		// Triggers go last, so the seeded rows do not need valid evidence.
		for _, sql := range strings.Split(body, ";;\n") {
			if strings.HasPrefix(sql, "CREATE TRIGGER") {
				rvCheck(t, db.Exec(sql).Error)
			}
		}
		closeReleaseFixture(t, db)
	}
	for _, table := range startupLargeTables {
		if !seeded[table] {
			t.Errorf("large table %s is missing from the release schema", table)
		}
	}

	recorder := &startupSQLRecorder{}
	previous := logger.Default
	logger.Default = recorder
	defer func() { logger.Default = previous }()
	m := &Monitor{cfg: Settings{StorePath: paths["main"], UsageFactsStorePath: paths["facts"], TokenMeterStorePath: paths["token-meter"], AlertsDisabled: true}}
	rvCheck(t, m.openStore(paths["main"]))
	logger.Default = previous
	defer closeTokenMeterTestStore(t, m)
	recorder.mu.Lock()
	statements := append([]string(nil), recorder.sql...)
	recorder.mu.Unlock()
	for prefix := range startupMeasuredReads {
		used := false
		for _, sql := range statements {
			used = used || strings.HasPrefix(strings.Join(strings.Fields(sql), " "), prefix)
		}
		if !used {
			t.Errorf("remove the unused exception: %s", prefix)
		}
	}
	if !m.tokenMeterUpgrading.Load() {
		t.Error("the release schema no longer exercises the background upgrade; update this test")
	}
	if len(statements) < 500 {
		t.Fatalf("recorded only %d startup statements", len(statements))
	}
	quiet := func(db *gorm.DB) *gorm.DB { return db.Session(&gorm.Session{NewDB: true, Logger: logger.Discard}) }
	stores := []*gorm.DB{quiet(m.storeDB), quiet(m.usageFactsDB), quiet(m.tokenMeterDB)}
	for _, read := range startupFullReads(t, statements, indexes, stores...) {
		t.Errorf("startup reads a whole large table; move it behind startup: %s", read)
	}

	// The detector itself must see both kinds of work that stopped a release.
	bad := []string{
		"CREATE INDEX IF NOT EXISTS idx_guard_probe ON token_meter_observations(user_id)",
		"INSERT INTO token_meter_observation_counts SELECT source_epoch,0,'','',0,0,count(*),0 FROM token_meter_observations o GROUP BY 1",
	}
	if got := startupFullReads(t, bad, indexes, stores...); len(got) != len(bad) {
		t.Fatalf("detector missed known full reads: %q", got)
	}
}

// TestWriteReleaseSchema records the schema this source creates. Run it from
// the tag in production, so the guard above upgrades what production has.
func TestWriteReleaseSchema(t *testing.T) {
	out := os.Getenv("RELEASE_SCHEMA_OUT")
	if out == "" {
		t.Skip("set RELEASE_SCHEMA_OUT to write the fixture")
	}
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	closeTokenMeterTestStore(t, m)
	var text strings.Builder
	text.WriteString("-- Schema of the release now in production. Regenerate after each production release: RELEASE_SCHEMA_OUT=testdata/release_schema.sql go test ./monitor -run TestWriteReleaseSchema, from that release tag.\n")
	for _, store := range []struct{ name, path string }{{"main", p.main}, {"facts", p.facts}, {"token-meter", p.meter}} {
		db := openReleaseFixture(t, store.path)
		var objects []string
		rvCheck(t, db.Raw("SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL AND name NOT GLOB 'sqlite_*' ORDER BY CASE type WHEN 'table' THEN 0 WHEN 'index' THEN 1 WHEN 'view' THEN 2 ELSE 3 END,rowid").Scan(&objects).Error)
		closeReleaseFixture(t, db)
		text.WriteString("-- store " + store.name + "\n")
		for _, sql := range objects {
			text.WriteString(strings.Join(strings.Fields(sql), " ") + ";;\n")
		}
	}
	rvCheck(t, os.WriteFile(out, []byte(text.String()), 0o600))
}
