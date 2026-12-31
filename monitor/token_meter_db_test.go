package monitor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type tokenMeterStorePaths struct{ main, facts, meter string }

func newTokenMeterStorePaths(t *testing.T) tokenMeterStorePaths {
	dir := t.TempDir()
	return tokenMeterStorePaths{filepath.Join(dir, "main.db"), filepath.Join(dir, "usage-facts.db"), filepath.Join(dir, tokenMeterStoreFile)}
}

// openTokenMeterTestStore opens the stores as a release would. An empty
// meter path keeps metering in the main store, as older releases did.
func openTokenMeterTestStore(t *testing.T, p tokenMeterStorePaths, meter string) *Monitor {
	t.Helper()
	m := &Monitor{cfg: Settings{StorePath: p.main, UsageFactsStorePath: p.facts, TokenMeterStorePath: meter, AlertsDisabled: true}}
	if err := m.openStore(p.main); err != nil {
		t.Fatal(err)
	}
	return m
}

func closeTokenMeterTestStore(t *testing.T, m *Monitor) {
	t.Helper()
	m.closeLocalWriteScheduler()
	m.closeQueuedWriteStore()
	for _, db := range []*gorm.DB{m.tokenMeterDB, m.usageFactsDB, m.storeDB} {
		if db == nil {
			continue
		}
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}
}

func tokenMeterTableCount(t *testing.T, db *gorm.DB, table string) int64 {
	t.Helper()
	var n int64
	if err := db.Raw("SELECT count(*) FROM " + quoteTokenMeterIdent(table)).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	return n
}

func tokenMeterSchemaCount(t *testing.T, db *gorm.DB) int64 {
	t.Helper()
	var n int64
	if err := db.Raw("SELECT count(*) FROM sqlite_master WHERE name GLOB 'token_meter_*' OR tbl_name GLOB 'token_meter_*'").Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	return n
}

// seedLegacyTokenMeter writes fictional rows the way an older release left
// them in the main store, triggers included.
func seedLegacyTokenMeter(t *testing.T, db *gorm.DB, observations int) {
	t.Helper()
	const epoch = "fixture-epoch"
	rows := make([]TokenMeterObservation, 0, 500)
	for i := 1; i <= observations; i++ {
		rows = append(rows, TokenMeterObservation{SourceEpoch: epoch, LogID: int64(i), CreatedAt: 1_700_000_000 + int64(i), UserID: int64(i % 7),
			ChannelID: int64(i % 3), Model: "fixture-model", GroupName: "default", InputHash: fmt.Sprintf("h%d", i), AssessmentJSON: `{"fixture":true}`,
			CheckedAt: 1_700_000_100, NextCheckAt: 1_700_000_300 + int64(i)})
		if len(rows) == cap(rows) || i == observations {
			if err := db.Create(&rows).Error; err != nil {
				t.Fatal(err)
			}
			rows = rows[:0]
		}
	}
	for i := 1; i <= 3; i++ {
		f := TokenMeterFinding{SourceEpoch: epoch, LogID: int64(i), Revision: 1, Current: true, Risk: true, OccurredAt: 1_700_000_000 + int64(i), ChannelID: int64(i % 3)}
		if err := db.Create(&f).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Create(&TokenMeterState{SourceEpoch: epoch, Task: "ingest", CursorAt: 1_700_000_500, Through: 1_700_000_400}).Error; err != nil {
		t.Fatal(err)
	}
}

type tokenMeterCountRow struct {
	SourceEpoch string
	Bucket      int64
	Scope       string
	N           int64
}

func tokenMeterCounts(t *testing.T, db *gorm.DB) []tokenMeterCountRow {
	t.Helper()
	var rows []tokenMeterCountRow
	if err := db.Raw("SELECT source_epoch,bucket,scope,n FROM " + tokenMeterCountTable + " ORDER BY 1,2,3").Scan(&rows).Error; err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestTokenMeterStoreFreshStartKeepsMainStoreFree(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	if m.tokenMeterDB == nil || m.tokenMeterMigrating.Load() || m.tokenMeterLegacyCleanupPending() {
		t.Fatal("a fresh install must open the metering store ready to use")
	}
	if n := tokenMeterSchemaCount(t, m.storeDB); n != 0 {
		t.Fatalf("main store has %d metering schema objects", n)
	}
	var triggers int64
	if err := m.tokenMeterDB.Raw("SELECT count(*) FROM sqlite_master WHERE type='trigger' AND name GLOB 'tm_report_*'").Scan(&triggers).Error; err != nil || triggers == 0 {
		t.Fatalf("metering store lacks report triggers: n=%d err=%v", triggers, err)
	}
	var mode string
	if err := m.tokenMeterDB.Raw("PRAGMA journal_mode").Scan(&mode).Error; err != nil || mode != "wal" {
		t.Fatalf("journal_mode=%q err=%v", mode, err)
	}
}

func TestTokenMeterStoreMovesLegacyRowsAndResumesPartialCopy(t *testing.T) {
	t.Run("AlertJournal", checkSplitMeterAlertJournal)
	p := newTokenMeterStorePaths(t)
	const observations = 2*tokenMeterLegacyCopyBatch + 123
	legacy := openTokenMeterTestStore(t, p, "")
	seedLegacyTokenMeter(t, legacy.storeDB, observations)
	wantCounts := tokenMeterCounts(t, legacy.storeDB)
	var wantSeed string
	if err := legacy.storeDB.Raw("SELECT hex(seed) FROM token_meter_report_clock WHERE id=1").Scan(&wantSeed).Error; err != nil || wantSeed == "" {
		t.Fatal(err)
	}
	closeTokenMeterTestStore(t, legacy)

	m := openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	if !m.tokenMeterMigrating.Load() {
		t.Fatal("legacy rows must pause metering until they are copied")
	}
	// A crash after one committed batch leaves a prefix of the rows. The
	// copy resumes after the highest copied rowid without duplicates.
	err := m.tokenMeterDB.Connection(func(pinned *gorm.DB) error {
		conn := pinned.Session(&gorm.Session{NewDB: true})
		if err := conn.Exec("ATTACH DATABASE ? AS legacy", p.main).Error; err != nil {
			return err
		}
		defer conn.Exec("DETACH DATABASE legacy")
		plan, err := tokenMeterLegacyCopyPlan(conn, "token_meter_observations")
		if err != nil {
			return err
		}
		return conn.Exec("INSERT INTO main.token_meter_observations(rowid," + plan.columns + ") SELECT rowid," + plan.columns + " FROM legacy.token_meter_observations ORDER BY rowid LIMIT 777").Error
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	m.runTokenMeterStoreMigration(ctx)
	if m.tokenMeterMigrating.Load() {
		t.Fatal("migration did not finish")
	}
	for table, want := range map[string]int64{"token_meter_observations": observations, "token_meter_findings": 3, "token_meter_states": 1} {
		if got := tokenMeterTableCount(t, m.tokenMeterDB, table); got != want {
			t.Fatalf("%s: got %d rows, want %d", table, got, want)
		}
	}
	if got := tokenMeterCounts(t, m.tokenMeterDB); fmt.Sprint(got) != fmt.Sprint(wantCounts) {
		t.Fatalf("rebuilt report counts differ:\n got %v\nwant %v", got, wantCounts)
	}
	var seed string
	if err := m.tokenMeterDB.Raw("SELECT hex(seed) FROM token_meter_report_clock WHERE id=1").Scan(&seed).Error; err != nil || seed != wantSeed {
		t.Fatalf("report clock was not carried over: err=%v", err)
	}
	var disorder int64
	if err := m.tokenMeterDB.Raw("SELECT count(*) FROM token_meter_observations WHERE rowid<>log_id").Scan(&disorder).Error; err != nil || disorder != 0 {
		t.Fatalf("rowids changed during the copy: %d err=%v", disorder, err)
	}
	if n := tokenMeterSchemaCount(t, m.storeDB); n != 0 {
		t.Fatalf("main store still has %d metering schema objects", n)
	}
	fresh := openTokenMeterTestStore(t, newTokenMeterStorePaths(t), "")
	defer closeTokenMeterTestStore(t, fresh)
	objects := func(db *gorm.DB) string {
		var names []string
		if err := db.Raw("SELECT type||':'||name FROM sqlite_master WHERE (name GLOB 'token_meter_*' OR tbl_name GLOB 'token_meter_*') AND tbl_name NOT IN ('token_meter_legacy_copies','token_meter_store_migrations') ORDER BY 1").Scan(&names).Error; err != nil {
			t.Fatal(err)
		}
		return fmt.Sprint(names)
	}
	if got, want := objects(m.tokenMeterDB), objects(fresh.storeDB); got != want {
		t.Fatalf("migrated schema differs from a fresh install:\n got %s\nwant %s", got, want)
	}
	// Triggers are live after the move: a new row is counted.
	before := tokenMeterCounts(t, m.tokenMeterDB)
	if err := m.tokenMeterDB.Create(&TokenMeterObservation{SourceEpoch: "fixture-epoch", LogID: observations + 1, CreatedAt: 1_700_000_000 + observations + 1, InputHash: "late"}).Error; err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(tokenMeterCounts(t, m.tokenMeterDB)) == fmt.Sprint(before) {
		t.Fatal("report counter triggers were not installed in the metering store")
	}
	if err := m.tokenMeterDB.Where("log_id=?", observations+1).Delete(&TokenMeterObservation{}).Error; err != nil {
		t.Fatal(err)
	}
	var state TokenMeterStoreMigration
	if err := m.tokenMeterDB.Take(&state, "id=1").Error; err != nil || state.Phase != tokenMeterPhaseDropped {
		t.Fatalf("phase=%q err=%v", state.Phase, err)
	}
	closeTokenMeterTestStore(t, m)

	again := openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, again)
	if again.tokenMeterMigrating.Load() || again.tokenMeterLegacyCleanupPending() {
		t.Fatal("a completed move must not run again")
	}
	if got := tokenMeterTableCount(t, again.tokenMeterDB, "token_meter_observations"); got != observations {
		t.Fatalf("restart changed the copied rows: %d", got)
	}
}

// An older binary started after the move recreates metering tables in the
// main store. Upgrading again archives those tables, keeps the metering file
// and lets its cursors re-read the interval.
func TestTokenMeterStoreDropsTablesRecreatedByRollback(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	seedLegacyTokenMeter(t, m.tokenMeterDB, 10)
	closeTokenMeterTestStore(t, m)

	old := openTokenMeterTestStore(t, p, "")
	seedLegacyTokenMeter(t, old.storeDB, 4)
	if err := old.storeDB.Create(&TokenMeterObservation{SourceEpoch: "fixture-epoch", LogID: 123456, InputHash: "rollback-only"}).Error; err != nil {
		t.Fatal(err)
	}
	closeTokenMeterTestStore(t, old)

	m = openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	if m.tokenMeterMigrating.Load() || !m.tokenMeterLegacyCleanupPending() {
		t.Fatal("rollback tables must be cleaned without another copy")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	m.runTokenMeterLegacyCleanup(ctx)
	if n := tokenMeterSchemaCount(t, m.storeDB); n != 0 {
		t.Fatalf("main store still has %d metering schema objects", n)
	}
	if got := tokenMeterTableCount(t, m.tokenMeterDB, "token_meter_observations"); got != 10 {
		t.Fatalf("metering store rows changed: %d", got)
	}
	var archive string
	if err := m.storeDB.Raw("SELECT name FROM sqlite_master WHERE type='table' AND name GLOB 'rollback_*_token_meter_observations'").Scan(&archive).Error; err != nil || archive == "" {
		t.Fatalf("missing archive: %v", err)
	}
	var n int
	if err := m.storeDB.Raw("SELECT count(*) FROM " + quoteTokenMeterIdent(archive) + " WHERE log_id=123456 AND input_hash='rollback-only'").Scan(&n).Error; err != nil || n != 1 {
		t.Fatalf("missing rollback row: %d %v", n, err)
	}
}

func TestTokenMeterStoreRefusesSharedPath(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := &Monitor{cfg: Settings{StorePath: p.main, UsageFactsStorePath: p.facts, TokenMeterStorePath: p.facts, AlertsDisabled: true}}
	if err := m.openStore(p.main); err == nil {
		closeTokenMeterTestStore(t, m)
		t.Fatal("the metering store must not share the usage facts file")
	}
}

func TestTokenMeterMainTxSeparatesAlertLogAndOwnership(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	if err := m.storeDB.Create(&FinanceChannelDomainPeriod{ChannelID: 5, FromHourTs: 3600, Domain: "owner.example"}).Error; err != nil {
		t.Fatal(err)
	}
	err := m.tokenMeterDB.Transaction(func(tx *gorm.DB) error {
		main := m.tokenMeterMainTx(tx)
		got, err := tokenMeterRecordedDomains(main, [][2]int64{{5, 7200}, {5, 100}, {6, 7200}})
		if err != nil {
			return err
		}
		if got[0] == nil || *got[0] != "owner.example" || got[1] != nil || got[2] != nil {
			return fmt.Errorf("ownership lookup: %v %v %v", got[0], got[1], got[2])
		}
		owner, err := tokenMeterSupplierAt(main, 5, 7200)
		if err != nil || owner != "owner.example" {
			return fmt.Errorf("supplier lookup: %q %w", owner, err)
		}
		return main.Create(&AlertLog{Ts: 1, Kind: "token_meter_attempt", Target: "fixture"}).Error
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := tokenMeterTableCount(t, m.storeDB, "alert_logs"); n != 1 {
		t.Fatalf("alert log rows on main store: %d", n)
	}
}

func TestTokenMeterPaceBacksOffWhenIdleOrFailing(t *testing.T) {
	p := tokenMeterAssessmentPace
	if got := p.next(p.base, 3, nil); got != p.base {
		t.Fatalf("productive round: %v", got)
	}
	delay := p.base
	for range 10 {
		delay = p.next(delay, 0, nil)
	}
	if delay != p.idle {
		t.Fatalf("idle limit: %v", delay)
	}
	delay = p.base
	for range 10 {
		delay = p.next(delay, 0, errors.New("busy"))
	}
	if delay != p.failure {
		t.Fatalf("failure limit: %v", delay)
	}
	if got := p.next(p.failure, 1, nil); got != p.base {
		t.Fatalf("recovery: %v", got)
	}
	if f := fixedTokenMeterPace(15 * time.Minute); f.next(f.base, 0, errors.New("x")) != f.base {
		t.Fatal("fixed pace changed")
	}
}

func TestRetryUpstreamAccountWriteRestoresRowAfterBusy(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	row := &ChannelUpstreamAccount{Domain: "retry.example", BalanceUSD: 1}
	attempts := 0
	err := m.retryUpstreamAccountWrite(t.Context(), row, func(tx *gorm.DB) error {
		attempts++
		if row.BalanceUSD != 1 {
			return fmt.Errorf("attempt %d saw a modified row", attempts)
		}
		row.BalanceUSD = 2
		if attempts == 1 {
			return errors.New("database is locked (5) (SQLITE_BUSY)")
		}
		return tx.Create(row).Error
	})
	if err != nil || attempts != 2 {
		t.Fatalf("attempts=%d err=%v", attempts, err)
	}
	attempts = 0
	err = m.retryUpstreamAccountWrite(t.Context(), &ChannelUpstreamAccount{Domain: "other.example"}, func(*gorm.DB) error {
		attempts++
		return errors.New("constraint failed")
	})
	if err == nil || attempts != 1 {
		t.Fatalf("non-busy errors must not retry: attempts=%d err=%v", attempts, err)
	}
}

// separateTokenMeterTestStore moves an in-test Monitor to a metering file and
// removes the metering tables from its main store, so any query that still
// used the main store would fail.
func separateTokenMeterTestStore(t *testing.T, m *Monitor) {
	t.Helper()
	path := filepath.Join(t.TempDir(), tokenMeterStoreFile)
	m.cfg.StorePath = filepath.Join(filepath.Dir(path), "main-placeholder.db")
	m.cfg.TokenMeterStorePath = path
	db, err := gorm.Open(sqlite.Open(path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	if err := db.AutoMigrate(&TokenMeterStoreMigration{}, &TokenMeterLegacyCopy{}); err != nil {
		t.Fatal(err)
	}
	if err := migrateTokenMeterMain(db); err != nil {
		t.Fatal(err)
	}
	m.tokenMeterDB = db
	// This synthetic fixture has no source observations. Mark the empty
	// copy complete before exercising the guarded legacy cleanup.
	if err := setTokenMeterStorePhase(db, tokenMeterPhaseCopied); err != nil {
		t.Fatal(err)
	}
	if err := m.dropTokenMeterLegacy(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := tokenMeterSchemaCount(t, m.storeDB); n != 0 {
		t.Fatalf("main store kept %d metering objects", n)
	}
}

// The unattended pipeline (source page, assessment, ownership lookup, notice
// staging) runs with metering tables only in their own file.
func TestTokenMeterPipelineWithSeparateStore(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	separateTokenMeterTestStore(t, m)
	now := time.Now()
	at := now.Unix()/60*60 - 120
	for _, id := range []int64{80001, 80002} {
		tokenMeterAddTestLog(t, m, id, at, 7, 100, 600000, fmt.Sprint("synthetic-request-", id))
	}
	if err := m.storeDB.Create(&FinanceChannelDomainPeriod{ChannelID: 7, FromHourTs: at/3600*3600 - 3600, Domain: "provider.example"}).Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	m.cfg.LogChainOnlySource = false
	m.cfg.sourceWorkerStart = func(context.Context, *Monitor) {}
	epoch, stop, workers := newSourceEpoch(ctx)
	m.startSourceEpoch(epoch, workers)
	m.startTokenMeterLocal(ctx)
	defer func() { cancel(); stop(); workers.SealAndWait(5 * time.Second); m.stopTokenMeterLocal() }()
	deadline := time.Now().Add(25 * time.Second)
	var findings []TokenMeterFinding
	var notices int64
	for time.Now().Before(deadline) {
		findings = nil
		if err := m.tokenMeterDB.Where("current=1 AND risk=1").Order("log_id").Find(&findings).Error; err != nil {
			t.Fatal(err)
		}
		if err := m.tokenMeterDB.Model(&TokenMeterNotice{}).Count(&notices).Error; err != nil {
			t.Fatal(err)
		}
		if len(findings) == 2 && notices > 0 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if len(findings) != 2 || notices == 0 {
		t.Fatalf("separate-store pipeline findings=%d notices=%d", len(findings), notices)
	}
	for _, f := range findings {
		if f.Supplier != "provider.example" || f.FormulaDelta == nil || *f.FormulaDelta != 599880 {
			t.Fatalf("finding %d: supplier=%q", f.LogID, f.Supplier)
		}
	}
	if n := tokenMeterSchemaCount(t, m.storeDB); n != 0 {
		t.Fatalf("metering wrote %d objects into the main store", n)
	}
}

// TestTokenMeterStoreMigrationSizing measures the one-time move on a large
// synthetic main store. Opt in with TOKEN_METER_MIGRATION_SIZING=<rows> and
// TOKEN_METER_MIGRATION_DIR=<scratch dir>; every row is about 4.4 KB.
func TestTokenMeterStoreMigrationSizing(t *testing.T) {
	rows, _ := strconv.Atoi(os.Getenv("TOKEN_METER_MIGRATION_SIZING"))
	dir := os.Getenv("TOKEN_METER_MIGRATION_DIR")
	if rows <= 0 || dir == "" {
		t.Skip("opt in to the synthetic migration measurement")
	}
	dir, err := os.MkdirTemp(dir, "token-meter-migration-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	p := tokenMeterStorePaths{filepath.Join(dir, "main.db"), filepath.Join(dir, "usage-facts.db"), filepath.Join(dir, tokenMeterStoreFile)}
	legacy := openTokenMeterTestStore(t, p, "")
	seedStarted := time.Now()
	// Distinct documents per row: the worst case for the grouped counter.
	const payload = "printf('%.4300c', 'x')||i"
	for done := 0; done < rows; done += 20000 {
		n := min(20000, rows-done)
		err := legacy.storeDB.Exec(`WITH RECURSIVE seq(i) AS (SELECT ? UNION ALL SELECT i+1 FROM seq WHERE i<?)
INSERT INTO token_meter_observations(source_epoch,log_id,created_at,user_id,channel_id,model,group_name,input_hash,assessment_json,checked_at,next_check_at)
SELECT 'sizing',i,1700000000+i,i%97,i%13,'fixture-model','default','h'||i,`+payload+`,1700000100,1700000300+i FROM seq`, done+1, done+n).Error
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := legacy.storeDB.Exec("PRAGMA wal_checkpoint(TRUNCATE)").Error; err != nil {
		t.Fatal(err)
	}
	closeTokenMeterTestStore(t, legacy)
	mainSize := func() int64 { st, _ := os.Stat(p.main); return st.Size() }
	t.Logf("seeded rows=%d main_bytes=%d seconds=%.1f", rows, mainSize(), time.Since(seedStarted).Seconds())

	openStarted := time.Now()
	m := openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	t.Logf("startup_open_seconds=%.2f migrating=%v peak_rss_mib_before_move=%d", time.Since(openStarted).Seconds(), m.tokenMeterMigrating.Load(), tokenMeterPeakRSS()>>20)

	// A main-store writer keeps committing while the move runs. Its slowest
	// commit shows whether the copy or the cleanup blocks other writers.
	ctx, cancel := context.WithCancel(t.Context())
	var maxWrite time.Duration
	var writes int
	var peakSys uint64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			started := time.Now()
			if err := m.storeDB.Create(&AlertLog{Ts: started.Unix(), Kind: "sizing_probe"}).Error; err != nil {
				t.Error(err)
				return
			}
			maxWrite = max(maxWrite, time.Since(started))
			writes++
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			peakSys = max(peakSys, ms.Sys)
			time.Sleep(20 * time.Millisecond)
		}
	}()
	started := time.Now()
	m.runTokenMeterStoreMigration(ctx)
	cancel()
	<-done
	st, _ := os.Stat(p.meter)
	t.Logf("migration_seconds=%.1f meter_bytes=%d main_bytes_after=%d main_probe_writes=%d max_main_write_ms=%d peak_go_sys_mib=%d peak_rss_mib=%d",
		time.Since(started).Seconds(), st.Size(), mainSize(), writes, maxWrite.Milliseconds(), peakSys>>20, tokenMeterPeakRSS()>>20)
	if got := tokenMeterTableCount(t, m.tokenMeterDB, "token_meter_observations"); got != int64(rows) {
		t.Fatalf("copied %d of %d rows", got, rows)
	}
}

func tokenMeterPeakRSS() int64 {
	var ru syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &ru) != nil {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return ru.Maxrss
	}
	return ru.Maxrss << 10
}
