package monitor

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

// WB_HISTORY is the synthetic database from TestTokenMeterMixedLoadSeed.
// Each invocation works on a new disposable copy and restores a separate pair.
func TestWorkbenchSharedLoad(t *testing.T) {
	seed := os.Getenv("WB_HISTORY")
	if seed == "" {
		t.Skip("requires synthetic history")
	}
	enabled := os.Getenv("WB_COMPARE") == "on"
	dir, err := os.MkdirTemp(filepath.Dir(seed), "wb-load-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	raw, err := m.storeDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	if err = raw.Close(); err != nil {
		t.Fatal(err)
	}
	c := &m.cfg
	c.StorePath = filepath.Join(dir, "monitor.db")
	c.UsageFactsStorePath = filepath.Join(dir, "facts.db")
	c.StoreBackupDir = filepath.Join(dir, "backups")
	c.StoreBackupEnabled = true
	tokenMeterFixtureFile(t, seed, c.StorePath)
	m.storeDB, err = gorm.Open(sqlite.Open(c.StorePath+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=temp_store(2)"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err = migrateTokenMeterMain(m.storeDB); err != nil {
		t.Fatal(err)
	}
	if err = migrateWorkbenches(m.storeDB); err != nil {
		t.Fatal(err)
	}
	if err = m.openUsageFactsStore(c.UsageFactsStorePath, false); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("WB_SPLIT_METER") == "yes" {
		openSplitLoadMeter(t, m, filepath.Join(dir, tokenMeterStoreFile))
		verifySplitLoadStores(t, m)
	}
	c.CapacityEnabled, c.GroupGovernanceEnabled, c.AlertsDisabled = true, true, true
	c.NginxEvidenceMode = "off"
	sustained := os.Getenv("WB_PILOT_STREAM") == "yes"
	if sustained {
		rvCheck(t, m.storeDB.AutoMigrate(&CustomerHealthGroup{}))
		enableTestNginxEvidence(t, m)
	}
	c.SessionSecret = randomSecret()
	c.AlertCenter = AlertCenterSettings{Environment: "test", Enabled: true, Evaluate: enabled, RetentionDays: 30}
	router := gin.New()
	m.registerWorkbenches(router)
	info, err := os.Stat(seed)
	rvCheck(t, err)
	base := info.ModTime().Truncate(time.Minute)
	t.Logf("same seed bytes=%d base=%d", info.Size(), base.Unix())
	var tokenRule string
	for _, kind := range acKinds() {
		rule := acTestRule()
		rule.Kind, rule.Name = kind, kind
		effective := base.Unix() - 120
		if kind == "spend" {
			effective -= customerMoneyStep
		}
		saved := saveLoadRule(t, m, rule, effective)
		if kind == "token" {
			tokenRule = saved.ID
		}
	}
	backlog := os.Getenv("WB_PROFILE") == "backlog"
	count := int64(1599980)
	if backlog {
		count = 1599173
	}
	var facts int64
	if err = m.tokenMeterStore().Table("token_meter_observations").Count(&facts).Error; err != nil || facts != count {
		t.Fatal(facts, err)
	}
	cursor := CloudWatchPreRouteCursor{ID: cloudWatchPreRouteCursorID, CoverageFromTs: base.Unix() - 60, ThroughTs: base.Unix() - 60, NextTs: base.Unix() - 60, SemanticsVersion: cloudWatchPreRouteVersion}
	if backlog && sustained && os.Getenv("WB_SAVED_BACKLOG") == "yes" {
		savedBacklogRecovery(t, m, base, &cursor)
		return
	}
	// Exercise the normal retention boundary on the first repair page.
	for i := range 32 {
		tokenMeterAddTestLog(t, m, int64(i+1000), base.Unix()-tokenMeterRepairLookback+int64(i+1), 7, 100, 120, "")
	}
	var prior acLoadQueue
	covered := backlog && os.Getenv("WB_COVERED_BACKLOG") == "yes"
	var previousThrough int64
	if covered {
		// Start the ordinary ingest scanner in the oldest unassessed minute.
		// The worker alone owns all subsequent cursor and coverage commits.
		var first int64
		rvCheck(t, m.tokenMeterStore().Raw("SELECT created_at FROM token_meter_observations AS o INDEXED BY idx_tm_first_due WHERE source_epoch=? AND "+tokenMeterUnassessedObservationSQL+" ORDER BY created_at,log_id LIMIT 1", "source-test").Scan(&first).Error)
		if first <= 0 {
			t.Fatal("missing backlog")
		}
		previousThrough = acMinute(first)
		_, err = m.scanTokenMeterPage(t.Context(), "ingest", time.Unix(previousThrough+300+tokenMeterSealDelay, 0), 500)
		rvCheck(t, err)
	}
	if backlog {
		prior = acLoadHealth(t, m, base)
		if prior.First != 1088862 || prior.Repeat != 388589 || prior.Facts != 1599173 {
			t.Fatal(prior)
		}
		stamp := base.Unix()
		for _, q := range []string{tokenHealthLinksSQL, tokenHealthQueueSQL} {
			args := []any{"source-test"}
			if q == tokenHealthQueueSQL {
				args = []any{stamp, "source-test", "source-test"}
			}
			var rows []struct{ Detail string }
			rvCheck(t, m.tokenMeterStore().Raw("EXPLAIN QUERY PLAN "+q, args...).Scan(&rows).Error)
			t.Logf("health plan=%v", rows)
		}
	}
	if sustained {
		stopChannels := tokenMeterChannelProbe(t, m)
		defer stopChannels()
	}
	started := time.Now()
	var manifest string
	var backupErr error
	done := make(chan struct{})
	go func() { defer close(done); manifest, backupErr = m.createStoreBackupSet(t.Context(), base, true, true) }()
	defer func() { <-done }()
	if sustained {
		if !covered {
			t.Fatal("requires covered backlog")
		}
		wbStream(t, m, base, &cursor, router, prior)
		<-done
		rvCheck(t, backupErr)
		t.Logf("backup and workers=%s", time.Since(started))
		at := time.Now()
		rvCheck(t, RestoreStoreBackupSet(t.Context(), manifest, filepath.Join(dir, "restore"), "monitor.db", "facts.db"))
		t.Logf("restore=%s split=%t", time.Since(at), m.tokenMeterDB != nil)
		if m.tokenMeterDB != nil {
			restored, err := gorm.Open(sqlite.Open(filepath.Join(dir, "restore", tokenMeterStoreFile)+"?mode=ro&immutable=1"), &gorm.Config{})
			rvCheck(t, err)
			raw, err := restored.DB()
			rvCheck(t, err)
			defer raw.Close()
			var n, health, report int64
			rvCheck(t, restored.Raw("SELECT COUNT(*),(SELECT SUM(n) FROM token_meter_health_counts),(SELECT SUM(n) FROM token_meter_observation_counts) FROM token_meter_observations").Row().Scan(&n, &health, &report))
			t.Logf("restored observations=%d health=%d reports=%d", n, health, report)
			if n != health || n != report || n < count-2000 || n > tokenMeterDefaultObservationLimit {
				t.Fatal("split restore inventory")
			}
		}
		acLogMemory(t, 13, m)
		return
	}
	for i := range 6 {
		now := base.Add(time.Duration(i) * time.Minute)
		for j := range 4 {
			tokenMeterAddTestLog(t, m, int64(i*4+j+1), now.Unix()-60+int64(j), 7, 100, 120, "")
		}
		// The same published samples exist in both arms, independent of evaluation.
		in := acLoadSamples(now.Unix())
		rvCheck(t, m.tokenMeterStore().Create(&TokenMeterFinding{SourceEpoch: "source-test", UserID: 7, LogID: 9000000 + int64(i), Revision: 1, Current: true, Risk: true, Severity: "high", PublishedAt: now.Unix(), OccurredAt: now.Unix() - 20, RulesJSON: "[]"}).Error)
		evaluated := make(chan struct{})
		go func() {
			defer close(evaluated)
			var observers []func(LogChainRow, logChainFault)
			p := m.acObserve(true, &observers)
			for _, observe := range observers {
				for j := range 8 {
					observe(LogChainRow{ID: int64(i*8 + j + 1), UserID: 7, CreatedAt: now.Unix() - 20, ModelName: "model"}, logChainFault{})
				}
			}
			m.acPublishErrors(t.Context(), p, sampleMinuteWindow{from: now.Unix() - 600, to: now.Unix()}, true)
			m.acEvaluateInputs(t.Context(), now, in)
		}()
		if backlog && i == 1 {
			rvCheck(t, m.cleanupTokenMeter(t.Context(), now))
		}
		mixedWorkerTurn(t, m, now, &cursor)
		<-evaluated
		if err = m.runTokenMeterAssessmentRound(t.Context(), now); err != nil {
			t.Fatal(err)
		}
		if backlog {
			current := acLoadHealth(t, m, now)
			t.Logf("round=%d first=%d recheck=%d facts=%d assessTiming=%+v repairTiming=%+v", i, current.First, current.Repeat, current.Facts, m.tokenMeterLastTiming("assess"), m.tokenMeterLastTiming("repair"))
			if current.First >= prior.First || current.Repeat >= prior.Repeat {
				t.Fatalf("queue stalled prior=%+v after=%+v", prior, current)
			}
			t.Logf("flow=%+v due_net=%d", m.tokenFlow(), current.First+current.Repeat-prior.First-prior.Repeat)
			prior = current
		}
		// The concurrent evaluation may run before the seal is committed.
		// Re-read that same minute; no synthetic cursor or skipped gap.
		m.acEvaluateInputs(t.Context(), now, in)
		start := time.Now()
		wbCall(t, m, router, "/alert-center/overview", nil, nil, 200)
		page := time.Since(start)
		states, err := tokenMeterStates(m.tokenMeterStore(), "source-test")
		if covered {
			front := states["assess"].Through
			var oldest int64
			rvCheck(t, m.tokenMeterStore().Raw("SELECT created_at FROM token_meter_observations AS o INDEXED BY idx_tm_first_due WHERE source_epoch=? AND "+tokenMeterUnassessedObservationSQL+" ORDER BY created_at,log_id LIMIT 1", "source-test").Scan(&oldest).Error)
			t.Logf("continuous ingest=%d assess=%d oldest=%d", states["ingest"].Through, front, oldest)
			if front != oldest || front <= previousThrough || front >= states["ingest"].Through {
				t.Fatal("did not stop at first missing decision")
			}
			previousThrough = front
		} else if states["assess"].Through != now.Unix()-tokenMeterSealDelay {
			t.Fatal("detection did not reach seal")
		}
		if err != nil || states["live"].Through != now.Unix() || cursor.ThroughTs != now.Unix() {
			t.Fatal(err, "shared worker stalled")
		}
		acLogMemory(t, i, m)
		t.Logf("enabled=%t round=%d overview=%s live=%d model_rejections=%d assess=%d timing=%+v", enabled, i, page, states["live"].Through, cursor.ThroughTs, states["assess"].Through, m.tokenMeterLastTiming("live"))
	}
	if err = m.tokenMeterStore().Table("token_meter_observations").Where("source_epoch=? AND log_id<10000000 AND first_checked_at>0", "source-test").Count(&facts).Error; err != nil || facts != 56 {
		t.Fatal("incomplete live or repair rows", facts, err)
	}
	if backlog {
		var n int64
		rvCheck(t, m.tokenMeterStore().Raw("SELECT count(*) FROM token_meter_observations WHERE log_id BETWEEN 10000001 AND 10002000").Scan(&n).Error)
		if n != 0 || prior.Facts != 1599173-2000+56 {
			t.Fatal("retention", n, prior)
		}
		var pub GroupGovernanceRealtimePublication
		var minute GroupGovernanceMinuteCoverage
		end := base.Unix() + 300
		money, err := customerMoneyMinutesCovered(m.storeDB, base.Unix()-60, end)
		rvCheck(t, err)
		rvCheck(t, m.storeDB.First(&minute, 1).Error)
		rvCheck(t, m.storeDB.First(&pub, 1).Error)
		var total int64
		rvCheck(t, m.storeDB.Raw("SELECT sum(count) FROM stability_reject_hours WHERE node=?", cloudWatchPreRouteNode).Scan(&total).Error)
		t.Logf("shared customer=%v model=%d governance=%d stability=%d", money, minute.ThroughTs, pub.Through, total)
		if !money || minute.ThroughTs != end || pub.Through < end-60 || total != 6 {
			t.Fatal("shared stores stalled")
		}
	}
	var cursors []acCursor
	if err = m.storeDB.Table("ac_source_cursor").Find(&cursors).Error; err != nil || enabled && len(cursors) != 5 || !enabled && len(cursors) != 0 {
		t.Fatal(err, len(cursors))
	}
	var events int64
	if err = m.storeDB.Table("ac_event").Where("kind='errors' AND status='active'").Count(&events).Error; err != nil || enabled && events != 1 || !enabled && events != 0 {
		t.Fatal("event mismatch", events, err)
	}
	if m.acFailures.Load() != 0 {
		t.Fatal("write failure", m.acFailures.Load())
	}
	for _, kind := range acKinds() {
		var n int64
		rvCheck(t, m.storeDB.Table("ac_event").Where("kind=? AND status='active'", kind).Count(&n).Error)
		t.Logf("business kind=%s active=%d", kind, n)
		if enabled && n == 0 || !enabled && n > 0 {
			t.Fatal("missing business evaluation", kind)
		}
	}
	for _, c := range cursors {
		want := "ok"
		if covered && c.Rule == tokenRule {
			want = "partial"
		}
		if c.Status != want {
			t.Fatal("inaccurate coverage", c, want)
		}
	}
	t.Logf("evaluators=%+v active_errors=%d", cursors, events)
	<-done
	if backupErr != nil {
		t.Fatal(backupErr)
	}
	t.Logf("backup and workers=%s", time.Since(started))
	start := time.Now()
	target := filepath.Join(dir, "restore")
	if err = RestoreStoreBackupSet(t.Context(), manifest, target, "monitor.db", "facts.db"); err != nil {
		t.Fatal(err)
	}
	t.Logf("paired restore=%s", time.Since(start))
	acLogMemory(t, 6, m)
}

func acLogMemory(t *testing.T, i int, m *Monitor) {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	current, _ := os.ReadFile(weekMemoryFile("memory.current"))
	mem, _ := os.ReadFile(weekMemoryFile("memory.stat"))
	for _, line := range strings.Split(string(mem), "\n") {
		if strings.HasPrefix(line, "anon ") || strings.HasPrefix(line, "file ") || strings.HasPrefix(line, "shmem ") {
			t.Logf("memory %s", line)
		}
	}
	var pending int64
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("state IN ('pending','sending','leased')").Count(&pending).Error)
	t.Logf("round=%d heap=%d heap_idle=%d sys=%d goroutines=%d gc=%d pending=%d cgroup=%s", i, stats.HeapAlloc, stats.HeapIdle, stats.Sys, runtime.NumGoroutine(), stats.NumGC, pending, current)
}
func acLoadSamples(ts int64) *acInputs {
	row := rvCustomer(ts)
	a, b, c := 10., 50., 100.
	row.SpendPattern.CutoffTs = ts - ts%customerMoneyStep
	row.SpendPattern.TodayUSD = &a
	row.SpendPattern.LowerUSD = &b
	row.SpendPattern.TypicalUSD = &c
	row.SpendPattern.Decision = "hit"
	row.SpendPattern.Low = true
	action := ggAction{Kind: "pause", Subtype: "channel", Scope: []string{"A"}, ChannelID: 1, Triggers: []ggActionTrigger{{Group: "A", MetricKey: "mk", ChannelID: 1, Model: "demo", From: ts - 60, To: ts, Rule: ggRuleResult{Active: true, Eligible: true}}}}
	report := ggRealtimeReport{Through: ts, RequestsComplete: true, ConfigReady: true, AdviceReady: true, Actions: []ggAction{action}, Channels: []ggChannelMetrics{{Evidence: []ggChannelEvidence{{Key: "mk", Alternatives: []ggAlternative{{ChannelID: 2, Success: 4, Headroom: 1}}}}}}}
	return &acInputs{MoneyRead: true, Money: []CustomerHealthRow{row}, Target: ts, GroupRead: true, Report: &report}
}

type acLoadQueue struct{ First, Repeat, Facts int64 }

func acLoadHealth(t *testing.T, m *Monitor, now time.Time) acLoadQueue {
	t.Helper()
	start := time.Now()
	states, err := tokenMeterStates(m.tokenMeterStore(), "source-test")
	rvCheck(t, err)
	h := gin.H{}
	rvCheck(t, m.tokenMeterIngestHealth(m.tokenMeterStore(), h, states, "source-test", now.Unix()))
	ingest := time.Since(start)
	rvCheck(t, m.tokenMeterDetectionHealth(m.tokenMeterStore(), h, states, "source-test", now.Unix()))
	a := acLoadQueue{h["awaiting_first_assessment"].(int64), h["awaiting_reassessment"].(int64), h["facts"].(int64)}
	t.Logf("health ingest=%s detection=%s counts=%+v", ingest, time.Since(start)-ingest, a)
	if ingest > 4*time.Second || time.Since(start)-ingest > 4*time.Second {
		t.Fatal("health exceeded its budget")
	}
	return a
}

// Migrate the real disposable legacy fixture. A fresh handle without
// copied facts, counts or the alert publication journal is not a split run.
func openSplitLoadMeter(t *testing.T, m *Monitor, path string) {
	t.Helper()
	m.cfg.TokenMeterStorePath = path
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	rvCheck(t, m.openTokenMeterStore(ctx, m.storeDB))
	if !m.tokenMeterMigrating.Load() {
		t.Fatal("expected legacy fixture")
	}
	m.runTokenMeterStoreMigration(ctx)
	rvCheck(t, ctx.Err())
	if m.tokenMeterMigrating.Load() || tokenMeterSchemaCount(t, m.storeDB) != 0 {
		t.Fatal("legacy copy incomplete")
	}
	t.Logf("split migration=%v tables=%d", time.Since(start), m.tokenMeterMigrationDone.Load())
}

func verifySplitLoadStores(t *testing.T, m *Monitor) {
	t.Helper()
	if m.usageFactsDB == nil || m.usageFactsDB == m.storeDB || m.tokenMeterDB == nil || m.tokenMeterDB == m.storeDB || m.tokenMeterDB == m.usageFactsDB || tokenMeterSchemaCount(t, m.storeDB) != 0 {
		t.Fatal("three independent stores required")
	}
	for _, path := range []string{m.cfg.StorePath, m.cfg.UsageFactsStorePath, m.cfg.TokenMeterStorePath} {
		info, err := os.Stat(path)
		rvCheck(t, err)
		t.Logf("split member=%s bytes=%d", filepath.Base(path), info.Size())
	}
}

func saveLoadRule(t *testing.T, m *Monitor, d acRule, at int64) acRule {
	t.Helper()
	if m.tokenMeterDB == nil {
		return rvSave(t, m, d, at)
	}
	r, err := m.acSaveRule(m.storeDB, m.cfg.AlertCenter.Environment, "review", d, at, m.cfg.UsageFactsHistorySourceEpoch)
	rvCheck(t, err)
	return r
}
