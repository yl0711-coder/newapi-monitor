package monitor

import (
	"context"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Opt-in load fixture. Build a v75-shaped file on temporary storage and copy
// it once to a new file. Run the migration/worker phase in a separate cgroup.
func TestTokenMeterMixedLoadSeed(t *testing.T) {
	path := os.Getenv("TOKEN_METER_MIXED_SEED")
	if path == "" {
		t.Skip("requires an exclusive synthetic fixture destination")
	}
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	now := time.Now().Truncate(time.Minute)
	if err := m.runTokenMeterAssessmentRound(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	db := m.storeDB
	for _, name := range []string{"idx_tm_pending_through", "idx_tm_health", "idx_tm_recheck_due"} {
		if err := db.Exec("DROP INDEX " + name).Error; err != nil {
			t.Fatal(err)
		}
	}
	for _, stmt := range []string{"DROP TRIGGER tm_health_insert", "DROP TRIGGER tm_health_update", "DROP TRIGGER tm_health_delete", "DROP TABLE token_meter_health_counts"} {
		if err := db.Exec(stmt).Error; err != nil {
			t.Fatal(err)
		}
	}
	backlog := os.Getenv("TOKEN_METER_LOAD_PROFILE") == "backlog"
	total := 1599980
	if backlog {
		total = 1599173
	}
	// Only the oldest 2,000 records are outside the seven-day retention
	// boundary. Keep report and count triggers active for the full population.
	started := time.Now()
	for offset := 0; offset < total; offset += 50000 {
		n := min(50000, total-offset)
		if backlog {
			seedTokenMeterBacklog(t, m, offset, n, now.Unix())
			continue
		}
		if err := db.Exec(`WITH RECURSIVE s(i) AS (SELECT ? UNION ALL SELECT i+1 FROM s WHERE i<?)
  INSERT INTO token_meter_observations (source_epoch,log_id,created_at,link_status,next_check_at,checked_at,first_checked_at,check_hash)
  SELECT 'source-test',10000000+i, CASE WHEN i<=2000 THEN ?+i/10 ELSE ?+i/4 END,'pending',9223372036854775807,?,?,'historical' FROM s`,
			offset+1, offset+n, now.Unix()-tokenMeterObservationRetention-600, now.Unix()-500000, now.Unix()-3600, now.Unix()-3600).Error; err != nil {
			t.Fatal(err)
		}
		if offset%250000 == 0 {
			t.Logf("seeded=%d elapsed=%s", offset+n, time.Since(started))
		}
	}
	src := m.cfg.StorePath
	m.Close()
	if info, err := os.Stat(src + "-wal"); err == nil && info.Size() != 0 {
		t.Fatal("unexpected committed WAL after close")
	} else if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	r, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	out, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	size, err := io.Copy(out, r)
	closeErr := out.Close()
	if err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
	t.Logf("historical rows=%d bytes=%d elapsed=%s", total, size, time.Since(started))
}

// Run against a disposable copy, never against the input file itself. The
// original observation count is twenty below the production default ceiling.
func TestTokenMeterMixedLoadRecovery(t *testing.T) {
	seed := os.Getenv("TOKEN_METER_MIXED_INPUT")
	if seed == "" {
		t.Skip("requires TestTokenMeterMixedLoadSeed output")
	}
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	dir, err := os.MkdirTemp(filepath.Dir(seed), "mixed-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	path := filepath.Join(dir, "mixed.db")
	tokenMeterFixtureFile(t, seed, path)
	raw, err := m.storeDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	if err = raw.Close(); err != nil {
		t.Fatal(err)
	}
	m.cfg.StorePath = path
	db, err := gorm.Open(sqlite.Open(path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=temp_store(2)"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	m.storeDB = db
	for _, name := range []string{"idx_tm_pending_through", "idx_tm_health", "idx_tm_recheck_due"} {
		if db.Migrator().HasIndex(&TokenMeterObservation{}, name) {
			t.Fatal("unexpected v76 index before migration", name)
		}
	}
	start := time.Now()
	if err = migrateTokenMeterMain(db); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"idx_tm_pending_through", "idx_tm_health", "idx_tm_recheck_due"} {
		if !db.Migrator().HasIndex(&TokenMeterObservation{}, name) {
			t.Fatal("missing migrated index", name)
		}
	}
	t.Logf("v76 migration=%s", time.Since(start))
	m.cfg.CapacityEnabled, m.cfg.GroupGovernanceEnabled, m.cfg.AlertsDisabled = true, true, true
	m.cfg.NginxEvidenceMode = "off"
	m.cfg.SessionSecret = strings.Repeat("isolated-load-", 4)
	f := &tokenMeterWebFixture{m: m, r: gin.New(), root: m.signSession("local-review", roleRoot, time.Now().Unix())}
	m.RegisterRoutes(f.r)
	poll := func(path string) map[string]any {
		start := time.Now()
		result := tokenWebJSON(t, f.request(t, path, f.root, "", nil, 200))
		t.Logf("path=%s elapsed=%s facts=%v first=%v recheck=%v", path, time.Since(start), result["facts"], result["awaiting_first_assessment"], result["awaiting_reassessment"])
		return result
	}
	if poll("health")["facts"] != float64(1599980) {
		t.Fatal("wrong starting count")
	}
	poll("detection/health")
	base := time.Now().Truncate(time.Minute)
	// A backlog in the first repair window exceeds remaining capacity.
	for i := range 32 {
		tokenMeterAddTestLog(t, m, int64(i+1000), base.Unix()-tokenMeterRepairLookback+int64(i+1), 7, 100, 120, "")
	}
	cursor := CloudWatchPreRouteCursor{ID: cloudWatchPreRouteCursorID, CoverageFromTs: base.Unix() - 60, ThroughTs: base.Unix() - 60, NextTs: base.Unix() - 60, SemanticsVersion: cloudWatchPreRouteVersion}
	var previous int64
	for i := range 14 {
		now := base.Add(time.Duration(i) * time.Minute)
		for j := range 4 {
			tokenMeterAddTestLog(t, m, int64(i*4+j+1), now.Unix()-60+int64(j), 7, 100, 120, "")
		}
		if i == 1 {
			if _, err = m.prodDB.Exec("UPDATE logs SET quota=161 WHERE id=1"); err != nil {
				t.Fatal(err)
			}
		}
		if i == 10 {
			// The sealed reread sees the correction while live rows await first decisions.
			m.runTokenMeterSourceRound(t.Context(), now)
			got := poll("detection/health")
			if got["awaiting_first_assessment"].(float64) < 4 || got["awaiting_reassessment"].(float64) < 1 {
				t.Fatal("missing concurrent queues")
			}
		}
		mixedWorkerTurn(t, m, now, &cursor)
		if err := m.runTokenMeterAssessmentRound(t.Context(), now); err != nil {
			t.Fatal(err)
		}
		state, err := tokenMeterStates(db, "source-test")
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 && (state["repair"].Error != "capacity" || state["repair"].Through != base.Unix()-tokenMeterRepairLookback) {
			t.Fatal("capacity not fenced")
		}
		if i > 0 && state["repair"].CursorAt == previous {
			t.Fatal("repair stalled", i)
		}
		previous = state["repair"].CursorAt
		end := now.Unix()
		if state["live"].Through != end || state["ingest"].Through != end-tokenMeterSealDelay || state["assess"].Through != state["ingest"].Through {
			t.Fatalf("round %d live=%d ingest=%d assess=%d", i, state["live"].Through, state["ingest"].Through, state["assess"].Through)
		}
		var publication GroupGovernanceRealtimePublication
		if err := db.First(&publication, 1).Error; err != nil {
			t.Fatal(err)
		}
		t.Logf("round=%d live=%d ingest=%d assess=%d repair_cursor=%d governance=%d rejection=%d timing=%+v", i, end, state["ingest"].Through, state["assess"].Through, previous, publication.Through, cursor.ThroughTs, m.tokenMeterLastTiming("live"))
	}
	end := base.Unix() + 13*60
	var minute GroupGovernanceMinuteCoverage
	var pub GroupGovernanceRealtimePublication
	var total int64
	covered, err := customerMoneyMinutesCovered(db, base.Unix()-60, end)
	if err != nil || !covered || db.First(&minute, 1).Error != nil || minute.ThroughTs != end || db.First(&pub, 1).Error != nil || pub.Through < end-60 || cursor.ThroughTs != end || db.Raw("SELECT sum(count) FROM stability_reject_hours WHERE node=?", cloudWatchPreRouteNode).Scan(&total).Error != nil || total != 14 {
		t.Fatal("shared progress", covered, minute.ThroughTs, pub.Through, cursor.ThroughTs, total, err)
	}
	var facts struct{ N, First, Corrected int64 }
	if err = db.Raw("SELECT count(*) n,sum(first_checked_at>0) first,sum(log_id=1 AND quota=161 AND checked_at>0) corrected FROM token_meter_observations WHERE source_epoch=? AND log_id<10000000", "source-test").Scan(&facts).Error; err != nil || facts.N != 88 || facts.First != 88 || facts.Corrected != 1 {
		t.Fatal(facts, err)
	}
	t.Logf("workers=%+v model=%d customer=%t stability=%d", facts, minute.ThroughTs, covered, total)
	// The fixture has one capacity rejection and no scheduled cleanup.
	// Check both budgets independently, including the surviving identities.
	checkRetained := func(retired int64) {
		t.Helper()
		n := poll("health")["facts"].(float64)
		flow := m.tokenFlow()
		var remaining struct{ N, Oldest, Newest int64 }
		rvCheck(t, db.Raw(`SELECT COUNT(*) n, MIN(log_id) oldest, MAX(log_id) newest
 FROM token_meter_observations WHERE source_epoch=? AND log_id BETWEEN 10000001 AND 10002000`, "source-test").Scan(&remaining).Error)
		t.Logf("retained=%v expired=%d oldest_remaining=%d flow=%+v", n, retired, remaining.Oldest, flow)
		if n != float64(1599980-retired+88) || flow.Retired != retired || flow.Handled != retired || flow.Deferred != 0 ||
			remaining.N != 2000-retired || remaining.Oldest != 10000001+retired || remaining.Newest != 10002000 {
			t.Fatal("retained rows", n, remaining, flow)
		}
	}
	checkRetained(250)
	poll("detection/health")
	processed, err := m.expireTokenMeterObservations(t.Context(), end-tokenMeterObservationRetention)
	if err != nil || processed != 1000 {
		t.Fatal("scheduled expiry", processed, err)
	}
	checkRetained(1250)
}

func mixedWorkerTurn(t *testing.T, m *Monitor, now time.Time, cursor *CloudWatchPreRouteCursor) {
	t.Helper()
	runMixedTurn(t, m, now, cursor, true)
}

func runMixedTurn(t *testing.T, m *Monitor, now time.Time, cursor *CloudWatchPreRouteCursor, tokenWorkers bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	end := now.Unix()
	ready := make(chan struct{})
	close(ready)
	jobs := []func() error{
		func() error { m.runTokenMeterSourceRound(ctx, now); return ctx.Err() },
		func() error { return m.runTokenMeterAssessmentRound(ctx, now) },
		func() error {
			return m.writeCustomerHealthMoney(ctx, func(tx *gorm.DB) error { return publishCustomerMoneyMinutes(tx, end-60, end) })
		},
		func() error {
			return m.commitSampleMinutes(ctx, ready, func(tx *gorm.DB) error { return publishModelMinuteCoverage(tx, end-60, end, end) })
		},
		func() error { return m.syncGroupGovernanceRealtime(ctx, now) },
		func() error {
			rows := []RejectionSample{{Node: cloudWatchPreRouteNode, BucketTs: end - 60, Reason: "route_no_channel", Model: "fixture", Count: 1}}
			if err := m.publishCloudWatchPreRouteWindow(ctx, cursor, end-60, end, rows, end); err != nil {
				return err
			}
			return m.rollupStabilityRejections(end - 3600)
		},
	}
	offset := 0
	if !tokenWorkers {
		offset = 2
	}
	jobs = jobs[offset:]
	results := make(chan error, len(jobs))
	for i, job := range jobs {
		go func() {
			start := time.Now()
			phase := m.tokenBackupPhase()
			err := job()
			t.Logf("phase=%s job=%s us=%d error=%v", phase, []string{"source", "assess", "customer", "model", "governance", "stability"}[i+offset], time.Since(start).Microseconds(), err)
			results <- err
		}()
	}
	for range jobs {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

// Construct pending rows, ordinary FIFO rechecks and settled facts in one
// epoch. Use the real report triggers and both due indexes. Only settled rows
// cross the seven-day boundary during the run. No cursor is injected.
func seedTokenMeterBacklog(t *testing.T, m *Monitor, offset, n int, now int64) {
	t.Helper()
	const settled = 1599173 - 1088862 - 388589
	const checked = settled + 388589
	const stmt = `WITH RECURSIVE s(i) AS (SELECT ? UNION ALL SELECT i+1 FROM s WHERE i<?)
 INSERT INTO token_meter_observations(source_epoch,log_id,created_at,arrived_at,user_id,channel_id,model,group_name,
 protocol,route,subject,unit,usage_json,input_hash,link_status,next_check_at,checked_at,first_checked_at,check_hash)
 SELECT 'source-test',10000000+i,
 CASE WHEN i<=2000 THEN ?+i/10 ELSE ?+i/4 END,
 ?,1+i%32,7,'historical','group-a','chat','/v1/chat/completions','unknown','quota','{}',printf('row-%d',i),
 CASE WHEN i<=? THEN 'source_off' ELSE 'pending' END,
 CASE WHEN i<=? THEN 9223372036854775807 WHEN i<=? THEN ? ELSE ? END,
 CASE WHEN i<=? THEN ? ELSE 0 END,CASE WHEN i<=? THEN ? ELSE 0 END,
 CASE WHEN i<=? THEN 'historical' ELSE '' END FROM s`
	rvCheck(t, m.storeDB.Exec(stmt, offset+1, offset+n, now-tokenMeterObservationRetention-600, now-500000,
		now-3600, checked, settled, checked, now-120, now-60, checked, now-3600, checked, now-3600, checked).Error)
}
