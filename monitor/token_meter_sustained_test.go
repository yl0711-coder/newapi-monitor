package monitor

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

// Export an offline prototype with a real normalized, fully assessed fact.
// The seed generator only replicates historical input. Cursor commits always
// belong to the ordinary workers. Neither step reads a deployment database.
func TestTokenMeterWeekPrototype(t *testing.T) {
	dir := os.Getenv("WB_WEEK_PROTOTYPE")
	if dir == "" {
		t.Skip("isolated week fixture only")
	}
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	if os.Getenv("WB_SPLIT_METER") == "yes" {
		openSplitLoadMeter(t, m, filepath.Join(t.TempDir(), tokenMeterStoreFile))
	}
	enableTestNginxEvidence(t, m)
	now := time.Now().Truncate(time.Minute)
	at := now.Add(-48 * time.Hour)
	tokenMeterAddTestLog(t, m, 10000000, at.Unix()-60, 7, 100, 120, "prototype")
	_, err := m.scanTokenMeterPage(t.Context(), "live", at, 500)
	rvCheck(t, err)
	for _, current := range []time.Time{at, at.Add(5 * time.Minute), at.Add(10 * time.Minute), at.Add(time.Hour), now} {
		rvCheck(t, m.runTokenMeterAssessmentRound(t.Context(), current))
	}
	var sample TokenMeterObservation
	rvCheck(t, m.tokenMeterStore().Where("log_id=10000000").Take(&sample).Error)
	if sample.NextCheckAt != 1<<63-1 || sample.NextPhase != 4 || sample.UsageJSON == "" || sample.CheckHash == "" {
		t.Fatalf("prototype not settled next=%d phase=%d", sample.NextCheckAt, sample.NextPhase)
	}
	t.Logf("usage=%d assessment=%d state=%s", len(sample.UsageJSON), len(sample.AssessmentJSON), sample.LinkStatus)
	var path string
	rvCheck(t, m.tokenMeterStore().Raw("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path).Error)
	m.Close()
	tokenMeterFixtureFile(t, path, filepath.Join(dir, "prototype.db"))
}

// The only writable input is a disposable expansion of the checked fixture.
// Normal CI never starts this resource-intensive acceptance run.
func TestTokenMeterWeekCapacity(t *testing.T) {
	if dir := os.Getenv("WB_RECOVERY_DIR"); dir != "" {
		t.Run("rolling-outage", func(t *testing.T) { weekRecovery(t, dir) })
		return
	}
	dir := os.Getenv("WB_WEEK_DIR")
	if dir == "" {
		t.Skip("requires isolated week fixture")
	}
	m, base := weekOpenFixture(t, dir)
	c := &m.cfg
	enabled := c.AlertCenter.Evaluate
	backlog := os.Getenv("WB_WEEK_BACKLOG") == "yes"
	if backlog {
		weekSeedDebt(t, m, base)
	}
	t.Logf("enabled=%v limit=%d rows=%d base=%d cgroup=%s", enabled, c.TokenMeterMaxObservations, weekHistory, base.Unix(), weekLimit())
	for _, kind := range acKinds() {
		r := acTestRule()
		r.Kind, r.Name = kind, kind
		saveLoadRule(t, m, r, base.Unix()-1800)
	}
	for i := range 32 {
		tokenMeterAddTestLog(t, m, 1000+int64(i), base.Unix()-tokenMeterRepairLookback+int64(i+1), 7, 100, 120, "")
	}
	tokenMeterPutEdge(t, m, "stream-1", "edge-1", base.Unix()-60, 8000, c.NginxEvidenceHMACKeyID, c.NginxEvidenceHMACKey, "identity")
	router := gin.New()
	m.registerWorkbenches(router)
	f := tokenMeterWebFixture{m: m, r: gin.New(), root: m.signSession("local-review", roleRoot, time.Now().Unix())}
	m.RegisterRoutes(f.r)
	cur := CloudWatchPreRouteCursor{ID: cloudWatchPreRouteCursorID, CoverageFromTs: base.Unix() - 60, ThroughTs: base.Unix() - 60, NextTs: base.Unix() - 60, SemanticsVersion: cloudWatchPreRouteVersion}
	_, err := m.prodDB.Exec("PRAGMA journal_mode=WAL")
	rvCheck(t, err)
	rvCheck(t, wbInsertRange(t.Context(), m, base.Unix()-60, 0, 60))
	rvCheck(t, m.tokenMeterDiskRoom())
	start := time.Now()
	streamCtx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- weekProducer(streamCtx, m, base, start, weekMinutes) }()
	defer func() { cancel(); rvCheck(t, <-done) }()
	var data weekCounters
	for i := range weekMinutes {
		now := base.Add(time.Duration(i) * time.Minute)
		weekTurn(t, m, router, &f, &cur, &data, base, now, start, i)
		if backlog {
			weekCheckDebt(t, m, i, base)
		}
	}
	weekCoverage(t, m, &f, cur, base, data)
	t.Logf("wall=%v", time.Since(start))
}

const (
	weekMinutes = 17
	weekHistory = 4820894
	weekSurge   = 480
)

type weekCounters struct {
	queue, wal, peak, prior, late int64
}

func weekLimit() string {
	b, _ := os.ReadFile(weekMemoryFile("memory.max"))
	return strings.TrimSpace(string(b))
}

// Keep producing through a peak, a slow read or an assessment backlog.
// The last (open) minute must never contribute to an earlier sealed count.
func weekProducer(ctx context.Context, m *Monitor, base, start time.Time, minutes int) error {
	for i := range minutes * 60 {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Until(start.Add(time.Duration(i)*time.Second + 500*time.Millisecond))):
		}
		if e := wbInsertRange(ctx, m, base.Unix()-60, int64(60+i), 1); e != nil {
			if ctx.Err() != nil {
				return nil
			}
			return e
		}
		if i >= 120 && i < 180 {
			for k := range weekSurge / 60 {
				id := int64(400000 + i*8 + k)
				if _, e := m.prodDB.ExecContext(ctx, "INSERT INTO logs VALUES(?,?,2,42,7,'model-a','group-a',100,10,120,0,?,?)", id, base.Unix()+int64(i), fmt.Sprint("peak-", id), tokenMeterPriceFixture); e != nil {
					if ctx.Err() != nil {
						return nil
					}
					return e
				}
			}
		}
	}
	return nil
}

func weekTurn(t *testing.T, m *Monitor, router *gin.Engine, f *tokenMeterWebFixture, cur *CloudWatchPreRouteCursor, data *weekCounters, base, now, start time.Time, i int) {
	t.Helper()
	before := m.tokenFlow()
	rvCheck(t, m.tokenMeterStore().Create(&TokenMeterFinding{SourceEpoch: "source-test", UserID: 7, LogID: 9000000 + int64(i), Revision: 1, Current: true, Risk: true, Severity: "high", PublishedAt: now.Unix(), OccurredAt: now.Unix() - 20, RulesJSON: "[]"}).Error)
	eval := make(chan struct{})
	go func() { defer close(eval); wbStreamEvaluate(t.Context(), m, now) }()
	t.Run(fmt.Sprintf("workers-%02d", i), func(t *testing.T) { mixedWorkerTurn(t, m, now, cur) })
	<-eval
	m.acEvaluateInputs(t.Context(), now, acLoadSamples(now.Unix()))
	t.Run(fmt.Sprintf("api-%02d", i), func(t *testing.T) { wbStreamHTTP(t, m, router, f, base, now) })
	var clean chan error
	if i%15 == 0 {
		clean = make(chan error, 1)
		go func() {
			work, stop := context.WithTimeout(t.Context(), 25*time.Second)
			defer stop()
			t0 := time.Now()
			err := m.cleanupTokenMeter(work, now)
			elapsed := time.Since(t0)
			t.Logf("expiry minute=%d committed=%d elapsed=%s per_second=%.2f err=%v", i, m.tokenFlow().Retired-before.Retired, elapsed, float64(m.tokenFlow().Retired-before.Retired)/elapsed.Seconds(), err)
			clean <- err
		}()
		defer func() {
			if e := <-clean; e != nil {
				t.Errorf("expiry: %v", e)
			}
		}()
	}
	for tick := range 12 {
		at := now.Add(time.Duration(tick) * 5 * time.Second)
		if tick != 0 {
			if tick == 6 {
				m.runTokenMeterSourceRound(t.Context(), at)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			err := m.runTokenMeterAssessmentRound(ctx, at)
			cancel()
			if err != nil {
				t.Errorf("assessment: %v", err)
			}
		}
		for _, task := range []string{"live", "ingest", "repair", "assess"} {
			if x := m.tokenMeterLastTiming(task); x != nil {
				data.queue = max(data.queue, x.QueueUS)
				if tick == 0 {
					t.Logf("start task=%s timing=%+v", task, x)
				}
				if x.Failure != "" {
					t.Errorf("worker %s failed: %+v", task, x)
				}
			}
		}
		data.wal = max(data.wal, m.tokenWALSize())
		deadline := start.Add(time.Duration(i*60+5*(tick+1)) * time.Second)
		if delay := time.Until(deadline); delay > 0 {
			time.Sleep(delay)
		}
	}
	q := acLoadHealth(t, m, now.Add(55*time.Second))
	states, err := tokenMeterStates(m.tokenMeterStore(), "source-test")
	rvCheck(t, err)
	flow := m.tokenFlow()
	var src, local, expired int64
	rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs WHERE created_at<?", now.Unix()).Scan(&src))
	expected := int64(i+1)*60*796/100 + 32
	if i >= 3 {
		expected += weekSurge
	}
	rvCheck(t, m.tokenMeterStore().Raw("SELECT count(*) FROM token_meter_observations INDEXED BY sqlite_autoindex_token_meter_observations_1 WHERE source_epoch='source-test' AND log_id<10000000 AND created_at<?", now.Unix()).Scan(&local).Error)
	rvCheck(t, m.tokenMeterStore().Raw("SELECT count(*) FROM token_meter_observations INDEXED BY idx_tm_obs_time WHERE created_at<?", now.Unix()-tokenMeterObservationRetention).Scan(&expired).Error)
	backlog := src - local
	data.peak = max(data.peak, backlog)
	data.late = max(data.late, now.Unix()-states["live"].Through)
	duration := time.Since(start).Seconds()
	t.Logf("minute=%d sealed=%d committed=%d backlog=%d expired_due=%d counters=%+v first_due=%d repeat_due=%d facts=%d wall=%.1f insert_s=%.3f assess_s=%.3f live=%d ingest=%d assess=%d repair=%d target=%d queue_max_us=%d wal_max=%d", i+1, src, local, backlog, expired, flow, q.First, q.Repeat, q.Facts, duration, float64(flow.Added)/duration, float64(flow.First+flow.Rechecked)/duration, states["live"].Through, states["ingest"].Through, states["assess"].Through, states["repair"].Through, now.Unix(), data.queue, data.wal)
	if src != expected || flow.Added != local || backlog < 0 || backlog > weekSurge+500 || q.Facts != weekHistory+flow.Added-flow.Retired || q.Facts > int64(m.cfg.TokenMeterMaxObservations) || states["live"].Through > now.Unix() || states["assess"].Through > states["ingest"].Through || cur.ThroughTs != now.Unix() {
		t.Error("week coverage", src, expected, flow.Added)
	}
	if i%15 == 0 && (expired != 0 || flow.Retired-before.Retired < 7100) {
		t.Error("retention fell behind")
	}
	if i >= 5 && (backlog != 0 || states["live"].Through != now.Unix()) {
		t.Error("peak recovery stalled")
	}
	if q.First+q.Repeat > 1200 || duration > float64(60*(i+1)+5) {
		t.Errorf("sustained rate fell behind %+v", q)
	}
	data.prior = q.First + q.Repeat
	acLogMemory(t, i, m)
}
func weekCoverage(t *testing.T, m *Monitor, f *tokenMeterWebFixture, cur CloudWatchPreRouteCursor, base time.Time, data weekCounters) {
	states, err := tokenMeterStates(m.tokenMeterStore(), "source-test")
	rvCheck(t, err)
	end := base.Unix() + (weekMinutes-1)*60
	var retry, pilot, repairs, nonces, ten, ready int64
	rvCheck(t, m.tokenMeterStore().Raw("SELECT COUNT(*) FILTER(WHERE next_phase>=2), COUNT(*) FILTER(WHERE link_status='pilot'), COUNT(*) FILTER(WHERE log_id BETWEEN 1000 AND 1031),COUNT(*) FILTER(WHERE first_checked_at>0), COUNT(*) FILTER(WHERE next_phase>=3),COUNT(*) FILTER(WHERE created_at<?) FROM token_meter_observations INDEXED BY sqlite_autoindex_token_meter_observations_1 WHERE source_epoch='source-test' AND log_id<10000000", end-600).Row().Scan(&retry, &pilot, &repairs, &nonces, &ten, &ready))
	var stable, active int64
	var pub GroupGovernanceRealtimePublication
	var mins GroupGovernanceMinuteCoverage
	rvCheck(t, m.storeDB.First(&pub, 1).Error)
	rvCheck(t, m.storeDB.First(&mins, 1).Error)
	rvCheck(t, m.storeDB.Raw("SELECT sum(count) FROM stability_reject_hours WHERE node=?", cloudWatchPreRouteNode).Scan(&stable).Error)
	money, err := customerMoneyMinutesCovered(m.storeDB, base.Unix()-60, end)
	rvCheck(t, err)
	m.acEvaluateInputs(t.Context(), time.Unix(end, 0), acLoadSamples(end))
	rvCheck(t, m.storeDB.Raw("SELECT COUNT(DISTINCT r.kind) FROM ac_rule r JOIN ac_event e ON r.id=e.rule JOIN ac_source_cursor c ON c.rule=r.id WHERE e.status='active' AND c.status='ok'").Scan(&active).Error)
	t.Logf("pilot=%d repaired=%d first_new=%d five_min=%d ten_min=%d eligible=%d peak_backlog=%d max_live_lag=%d active_kinds=%d errors=%d customer=%v model=%d governance=%d stable=%d", pilot, repairs, nonces, retry, ten, ready, data.peak, data.late, active, m.acFailures.Load(), money, mins.ThroughTs, pub.Through, stable)
	flow := m.tokenFlow()
	if pilot != 1 || repairs != 32 || nonces != flow.Added || retry <= ten || ten < ready || ready < 2500 || flow.Rechecked < weekMinutes*60*25 || data.prior > 500 || flow.Deferred != 0 || flow.Retired != 2*900*796/100 || states["assess"].Through != end-600 || states["ingest"].Through != end-600 {
		t.Error("coverage did not recover", flow, states["assess"])
	}
	if !money || mins.ThroughTs != end || cur.ThroughTs != end || pub.Through < end-60 || stable != weekMinutes || m.acFailures.Load() != 0 || m.cfg.AlertCenter.Evaluate && active != 5 || !m.cfg.AlertCenter.Evaluate && active != 0 {
		t.Error("shared module stalled")
	}
	weekReconcile(t, m, f, base)
}

func weekReconcile(t *testing.T, m *Monitor, f *tokenMeterWebFixture, base time.Time) {
	from, to := base.Unix()-60, base.Unix()+240
	var n int64
	rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs WHERE type=2 AND created_at>=? AND created_at<?", from, to).Scan(&n))
	body := tokenWebJSON(t, f.request(t, "detection/query", f.root, "", gin.H{"source_epoch": "source-test", "from": from, "to": to}, 200))
	s := tokenObj(body["summary"])
	t.Logf("fixed_source=%d total=%v unprocessed=%v complete=%v", n, s["observed_results"], s["unprocessed_requests"], s["source_complete"])
	// Synthetic candidates in the alert exercise are intentionally separate
	// from raw source logs. Count original consumption identities independently.
	var facts int64
	rvCheck(t, m.tokenMeterStore().Raw("SELECT COUNT(*) FROM token_meter_observations INDEXED BY idx_tm_report_obs WHERE source_epoch='source-test' AND created_at>=? AND created_at<? AND log_id>=100001 AND log_id<9000000 AND checked_at>0", from, to).Scan(&facts).Error)
	var injected int64
	rvCheck(t, m.tokenMeterStore().Raw("SELECT COUNT(*) FROM token_meter_findings WHERE source_epoch='source-test' AND current=1 AND log_id>=9000000 AND log_id<10000000 AND occurred_at>=? AND occurred_at<?", from, to).Scan(&injected).Error)
	checkWeekWindow(t, n, facts, injected, s)
}

func checkWeekWindow(t *testing.T, n, facts, injected int64, s map[string]any) {
	t.Helper()
	if n != facts || n != 2868 || injected != 5 || s["observed_results"] != float64(n+injected) || s["source_complete"] != true || s["unprocessed_requests"] != 0.0 {
		t.Error("source reconciliation", facts, n, injected, s)
	}
}

// Invoke the same preflight, snapshot validation and restore as runtime.
// A rejected preflight is a capacity failure, never a successful backup.
func TestTokenMeterWeekBackup(t *testing.T) {
	dir := os.Getenv("WB_WEEK_DIR")
	if dir == "" {
		t.Skip("isolated week fixture only")
	}
	if _, e := os.Stat(filepath.Join(dir, "week.fixture")); e != nil {
		t.Fatal("not an isolated fixture")
	}
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	raw, err := m.storeDB.DB()
	rvCheck(t, err)
	rvCheck(t, raw.Close())
	m.cfg.StorePath = filepath.Join(dir, "week.db")
	m.cfg.UsageFactsStorePath = filepath.Join(dir, "facts.db")
	m.cfg.StoreBackupDir = filepath.Join(dir, "snapshot")
	m.cfg.StoreBackupEnabled = true
	m.storeDB, err = gorm.Open(sqlite.Open(m.cfg.StorePath+"?mode=rw&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)"), &gorm.Config{})
	rvCheck(t, err)
	m.usageFactsDB, err = gorm.Open(sqlite.Open(m.cfg.UsageFactsStorePath+"?mode=rw&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)"), &gorm.Config{})
	rvCheck(t, err)
	if os.Getenv("WB_SPLIT_METER") == "yes" {
		m.cfg.TokenMeterStorePath = filepath.Join(dir, tokenMeterStoreFile)
		m.tokenMeterDB, err = gorm.Open(sqlite.Open(m.cfg.TokenMeterStorePath+"?mode=rw&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)"), &gorm.Config{})
		rvCheck(t, err)
		verifySplitLoadStores(t, m)
	}
	start := time.Now()
	file, err := m.createStoreBackupSet(t.Context(), start, true, true)
	t.Logf("week backup elapsed=%v error=%v", time.Since(start), err)
	rvCheck(t, err)
	restore := filepath.Join(dir, "recovered")
	start = time.Now()
	rvCheck(t, RestoreStoreBackupSet(t.Context(), file, restore, "week.db", "facts.db"))
	t.Logf("restore=%v split=%t", time.Since(start), m.tokenMeterDB != nil)
	if m.tokenMeterDB != nil {
		checkSplitWeekRestore(t, m, restore)
	}
}

func weekOpenFixture(t *testing.T, dir string) (*Monitor, time.Time) {
	t.Helper()
	config := LoadSettings()
	enabled := os.Getenv("WB_COMPARE") == "on"
	if weekLimit() != "536870912" || config.TokenMeterMaxObservations != 5000000 || config.TokenMeterEmailEnabled || !enabled && os.Getenv("WB_COMPARE") != "off" {
		t.Fatal("explicit isolated settings required")
	}
	m := tokenMeterTestMonitor(t)
	t.Cleanup(m.Close)
	raw, e := m.storeDB.DB()
	rvCheck(t, e)
	rvCheck(t, raw.Close())
	c := &m.cfg
	c.StorePath = filepath.Join(dir, "week.db")
	c.UsageFactsStorePath = filepath.Join(dir, "facts.db")
	c.StoreBackupDir = filepath.Join(dir, "backup")
	c.StoreBackupEnabled = true
	c.TokenMeterMaxObservations = config.TokenMeterMaxObservations
	c.TokenMeterPageSize = config.TokenMeterPageSize
	c.GroupGovernanceEnabled, c.CapacityEnabled, c.AlertsDisabled = true, true, true
	c.SessionSecret = randomSecret()
	c.AlertCenter = AlertCenterSettings{Enabled: true, Environment: "test", Evaluate: enabled, RetentionDays: 30}
	if _, err := os.Stat(filepath.Join(dir, "week.fixture")); err != nil {
		t.Fatal("not an isolated fixture")
	}
	if os.Getenv("WB_SPLIT_METER") == "yes" {
		c.TokenMeterStorePath = filepath.Join(dir, tokenMeterStoreFile)
		if _, err := os.Stat(c.TokenMeterStorePath); err != nil {
			t.Fatal("missing split prototype", err)
		}
		rvCheck(t, m.openStore(c.StorePath))
		verifySplitLoadStores(t, m)
	} else {
		m.storeDB, e = gorm.Open(sqlite.Open(c.StorePath+"?mode=rw&_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=temp_store(2)"), &gorm.Config{})
		rvCheck(t, e)
		rvCheck(t, m.openUsageFactsStore(c.UsageFactsStorePath, false))
	}
	enableTestNginxEvidence(t, m)
	states, err := tokenMeterStates(m.tokenMeterStore(), "source-test")
	rvCheck(t, err)
	base := time.Unix(states["live"].Through+60, 0)
	if states["ingest"].Through != 0 || states["live"].Through <= 0 || c.NginxEvidenceMode != "pilot" {
		t.Fatal("wrong seed")
	}
	q := acLoadHealth(t, m, base)
	if q.Facts != weekHistory || q.Repeat < 1 || q.First != 0 {
		t.Fatal("wrong history", q)
	}
	return m, base
}

func checkSplitWeekRestore(t *testing.T, m *Monitor, dir string) {
	t.Helper()
	for _, member := range []string{"week.db", "facts.db", tokenMeterStoreFile} {
		info, err := os.Stat(filepath.Join(dir, member))
		rvCheck(t, err)
		if info.Size() == 0 {
			t.Fatal("missing backup member", member)
		}
	}
	restored := &Monitor{}
	defer restored.Close()
	restored.cfg.StorePath = filepath.Join(dir, "week.db")
	restored.cfg.UsageFactsStorePath = filepath.Join(dir, "facts.db")
	restored.cfg.TokenMeterStorePath = filepath.Join(dir, tokenMeterStoreFile)
	restored.cfg.UsageFactsHistorySourceEpoch = m.cfg.UsageFactsHistorySourceEpoch
	restored.cfg.StoreBackupDir = filepath.Join(dir, "startup")
	restored.cfg.StoreBackupEnabled = true
	rvCheck(t, restored.openStore(restored.cfg.StorePath))
	verifySplitLoadStores(t, restored)
	verify := func(db *gorm.DB) int64 {
		var n, h, r int64
		rvCheck(t, db.Raw("SELECT COUNT(*),(SELECT SUM(n) FROM token_meter_health_counts),(SELECT SUM(n) FROM token_meter_observation_counts) FROM token_meter_observations").Row().Scan(&n, &h, &r))
		if n != h || n != r || n == 0 {
			t.Fatal("counter drift", n, h, r)
		}
		return n
	}
	n := verify(m.tokenMeterStore())
	if n != verify(restored.tokenMeterStore()) {
		t.Fatal("inconsistent restored store")
	}
	before, err := tokenMeterStates(m.tokenMeterStore(), m.cfg.UsageFactsHistorySourceEpoch)
	rvCheck(t, err)
	after, err := tokenMeterStates(restored.tokenMeterStore(), m.cfg.UsageFactsHistorySourceEpoch)
	rvCheck(t, err)
	if !maps.Equal(before, after) {
		t.Fatal("cursor drift after restart")
	}
	t.Logf("reopened three stores rows=health=reports=%d cursors=%d", n, len(after))
}
