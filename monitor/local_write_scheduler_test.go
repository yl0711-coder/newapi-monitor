package monitor

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestLocalWriteShortDeadlineAging(t *testing.T) {
	start := time.Now()
	ctx, cancel := context.WithDeadline(t.Context(), start.Add(localWriteAging+350*time.Millisecond))
	defer cancel()
	queue := []*localWriteRequest{
		{ctx: ctx, priority: localWriteBackground, queuedAt: start, sequence: 1},
		{ctx: context.Background(), priority: localWriteTokenCoverage, queuedAt: start, sequence: 2},
		{ctx: context.Background(), priority: localWriteNormal, queuedAt: start, sequence: 3},
	}
	if chooseLocalWrite(queue, start) != 1 {
		t.Fatal("short deadline jumped the initial priority order")
	}
	turn := start.Add(localWriteAging / 4)
	if chooseLocalWrite(queue, turn) != 0 {
		t.Fatal("minute projection could expire behind successive coverage commits")
	}
	queue[2].queuedAt = turn.Add(-localWriteAging)
	if chooseLocalWrite(queue, turn) != 2 {
		t.Fatal("aged writer lost its turn")
	}
	queue[2].queuedAt = start
	queue[0].ctx = context.Background()
	if chooseLocalWrite(queue, turn) != 1 {
		t.Fatal("ordinary background work preempted token coverage")
	}
}

func TestLocalWritePanicRollbackAndRecovery(t *testing.T) {
	m := newTestMonitor(t)
	defer m.Close()
	m.cfg.AlertsDisabled = true
	stats, err := m.runLocalWriteWithStats(t.Context(), localWriteTokenCoverage, func(tx *gorm.DB) error {
		if err := tx.Create(&TokenMeterState{SourceEpoch: "failed", Task: "live"}).Error; err != nil {
			return err
		}
		panic("private callback input")
	})
	if !errors.Is(err, errBackgroundTaskPanicked) || localWriteFailureType(err) != "callback_panic" || stats.Stage != "write" || stats.Attempts != 1 || stats.Body <= 0 || stats.Finish <= 0 {
		t.Fatal("panic result", err, stats)
	}
	last, ok := m.lastBackgroundPanic()
	if !ok || last.Task != "local_write" || last.Count != 1 || !slices.Contains(m.appendRuntimeReadyReasons(nil, time.Now()), "background_task_panicked") {
		t.Fatal("missing panic health", last)
	}
	if err := m.runLocalWrite(t.Context(), localWriteBackground, func(tx *gorm.DB) error {
		return tx.Create(&TokenMeterState{SourceEpoch: "survived", Task: "live"}).Error
	}); err != nil {
		t.Fatal(err)
	}
	var epochs []string
	if err := m.storeDB.Model(&TokenMeterState{}).Where("source_epoch IN ('failed','survived')").Pluck("source_epoch", &epochs).Error; err != nil || !slices.Equal(epochs, []string{"survived"}) {
		t.Fatal("rollback or subsequent commit failed", epochs, err)
	}
}

func TestLocalWritePanicWithCancellationAndShutdown(t *testing.T) {
	m := newTestMonitor(t)
	defer m.Close()
	m.cfg.AlertsDisabled = true
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- m.runLocalWrite(ctx, localWriteNormal, func(*gorm.DB) error {
			close(entered)
			<-release
			panic("injected cancellation race")
		})
	}()
	select {
	case <-entered:
	case err := <-result:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("writer did not enter")
	}
	cancel()
	waiter := make(chan error, 1)
	go func() {
		waiter <- m.runLocalWrite(t.Context(), localWriteNormal, func(*gorm.DB) error { return errors.New("must not run") })
	}()
	closed := make(chan struct{}, 2)
	for range 2 {
		go func() { m.closeLocalWriteScheduler(); closed <- struct{}{} }()
	}
	select {
	case <-m.localWriteStop:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("stop was not signalled")
	}
	select {
	case err := <-result:
		close(release)
		t.Fatal("returned early", err)
	default:
	}
	close(release)
	select {
	case err := <-result:
		if !errors.Is(err, errBackgroundTaskPanicked) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("panic result lost")
	}
	select {
	case err := <-waiter:
		if err == nil || (!errors.Is(err, context.Canceled) && err.Error() != "本地写入调度已关闭") {
			t.Fatal("waiter", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter stranded")
	}
	for range 2 {
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("shutdown stranded")
		}
	}
}

func TestLocalWriteAcceptedCancellation(t *testing.T) {
	t.Run("BudgetInterruption", checkLocalWriteBudgetInterruption)
	m := newTestMonitor(t)
	defer m.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- m.runLocalWrite(ctx, localWriteNormal, func(tx *gorm.DB) error {
			err := tx.Create(&TokenMeterState{SourceEpoch: "cancel", Task: "ingest"}).Error
			close(entered)
			<-release
			if err != nil {
				return err
			}
			return ctx.Err()
		})
	}()
	<-entered
	cancel()
	short, stop := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer stop()
	err := m.runLocalWrite(short, localWriteNormal, func(*gorm.DB) error { return errors.New("queued callback should not run") })
	select {
	case <-result:
		close(release)
		t.Fatal("returned before transaction finished")
	default:
	}
	close(release)
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(<-result, context.Canceled) {
		t.Fatal("wrong cancellation result", err)
	}
	var count int64
	if err := m.storeDB.Model(&TokenMeterState{}).Where("source_epoch='cancel'").Count(&count).Error; err != nil || count != 0 {
		t.Fatal("canceled write persisted", count, err)
	}
	stats, err := m.runLocalWriteWithStats(t.Context(), localWriteNormal, func(tx *gorm.DB) error {
		return tx.Create(&TokenMeterState{SourceEpoch: "after", Task: "ingest"}).Error
	})
	if err != nil || stats.Attempts != 1 || stats.Body <= 0 || stats.Finish <= 0 {
		t.Fatal("no recovery", stats, err)
	}
}

func TestSharedWriterTokenProgress(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	m.cfg.GroupGovernanceEnabled = true
	m.cfg.CapacityEnabled = true
	m.cfg.NginxEvidenceMode = "off"
	now := time.Now().Truncate(time.Minute)
	start := now.Unix()
	ready := make(chan struct{})
	close(ready)
	for i := range 3 {
		tick := now.Add(time.Duration(i) * time.Minute)
		end := tick.Unix()
		tokenMeterAddTestLog(t, m, int64(1+i), end-60, 7, 100, 120, "")
		jobs := []func() error{
			func() error { m.runTokenMeterSourceRound(t.Context(), tick); return nil },
			func() error { return m.runTokenMeterAssessmentRound(t.Context(), tick) },
			func() error {
				return m.writeCustomerHealthMoney(t.Context(), func(tx *gorm.DB) error { return publishCustomerMoneyMinutes(tx, end-60, end) })
			},
			func() error {
				return m.commitSampleMinutes(t.Context(), ready, func(tx *gorm.DB) error { return publishModelMinuteCoverage(tx, end-60, end, end) })
			},
			func() error { return m.syncGroupGovernanceRealtime(t.Context(), tick) },
			func() error { return m.rollupStabilityRejections(end - 3600) },
		}
		results := make(chan error, len(jobs))
		for _, job := range jobs {
			go func() { results <- job() }()
		}
		for range jobs {
			if err := <-results; err != nil {
				t.Error(err)
			}
		}
		if err := m.runTokenMeterAssessmentRound(t.Context(), tick); err != nil {
			t.Fatal(err)
		}
		state, err := tokenMeterStates(m.storeDB, "source-test")
		if err != nil || state["live"].Through != end || state["ingest"].Through != end-tokenMeterSealDelay || state["assess"].Through != state["ingest"].Through || state["repair"].Through != start-tokenMeterRepairLookback+int64(i+1)*300 {
			t.Fatal("incomplete prefixes", i, err)
		}
		var n int64
		if err := m.storeDB.Model(&TokenMeterObservation{}).Where("checked_at>0").Count(&n).Error; err != nil || n != int64(i+1) {
			t.Fatal("missing decision", i, n, err)
		}
		t.Logf("round=%d live=%d ingest=%d assess=%d repair=%d timing=%+v", i, end, state["ingest"].Through, state["assess"].Through, state["repair"].Through, m.tokenMeterLastTiming("live"))
	}
}

func TestTokenMeterPressureRecovery(t *testing.T) {
	t.Run("StillDueAfterOutage", checkStillDueAfterOutage)
	t.Run("ExpiryStageOrder", checkExpiryStageOrder)
	t.Run("OverdueDebit", checkTokenMeterOverdueDebit)
	t.Run("ExpiryBehindPending", checkTokenMeterExpiryBehindPending)
	t.Run("ResumeAfterSmallerPage", checkResumeTokenPressure)
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	m.cfg.TokenMeterMaxObservations = 2
	now := time.Now().Truncate(time.Minute)
	cutoff := now.Unix() - tokenMeterObservationRetention
	rows := []TokenMeterObservation{{SourceEpoch: "source-test", LogID: 1, CreatedAt: cutoff - 1, CheckedAt: cutoff, NextCheckAt: cutoff + 1}, {SourceEpoch: "source-test", LogID: 2, CreatedAt: cutoff, CheckedAt: cutoff}}
	if err := m.storeDB.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	tokenMeterAddTestLog(t, m, 3, now.Unix()-60, 7, 100, 120, "")
	m.runTokenMeterSourceRound(t.Context(), now)
	state, err := tokenMeterStates(m.storeDB, "source-test")
	if err != nil || state["live"].Error != "capacity" || state["live"].Through != now.Unix()-300 {
		t.Fatal("capacity skipped page", err)
	}
	m.runTokenMeterSourceRound(t.Context(), now.Add(30*time.Second))
	state, err = tokenMeterStates(m.storeDB, "source-test")
	var ids []int64
	if err != nil || state["live"].Through != now.Unix() || m.storeDB.Model(&TokenMeterObservation{}).Order("log_id").Pluck("log_id", &ids).Error != nil || len(ids) != 2 || ids[0] != 2 || ids[1] != 3 {
		t.Fatal("wrong retained identities", ids, err)
	}
}

// Subtract reinserted facts with a current finding from the partial index
// count. Drive the exception join from findings, avoiding one probe per
// unchecked row. Both counts belong to the same SQLite statement snapshot.
const tokenMeterQueueSQL = `WITH totals AS (
 SELECT count(*) AS n FROM token_meter_observations INDEXED BY idx_tm_health
 WHERE source_epoch=? AND (COALESCE(checked_at,0)=0 OR next_check_at BETWEEN 1 AND ?)
), firsts AS (
 SELECT (SELECT count(*) FROM token_meter_observations o INDEXED BY idx_tm_first_due
 WHERE o.source_epoch=? AND ` + tokenMeterUnassessedObservationSQL + `) -
 (SELECT count(*) FROM token_meter_findings f CROSS JOIN token_meter_observations o
 WHERE f.source_epoch=? AND f.current=1 AND o.source_epoch=f.source_epoch AND o.log_id=f.log_id AND ` + tokenMeterUnassessedObservationSQL + `) AS n
) SELECT firsts.n AS unassessed,totals.n-firsts.n AS recheck FROM totals CROSS JOIN firsts`

// Compare the transactional summary with the original indexed SQL, including
// exact second boundaries, a reinserted finding, rollback and epoch changes.
func TestTokenMeterHealthCounterTransitions(t *testing.T) {
	f := tokenWebFixture(t)
	defer f.m.Close()
	db := f.m.storeDB
	type queue struct{ Unassessed, Recheck int64 }
	type link struct {
		LinkStatus string
		N, Active  int64
	}
	check := func(tx *gorm.DB) {
		t.Helper()
		for _, epoch := range []string{"fixture", "moved"} {
			for _, now := range []int64{100, 101, time.Now().Unix()} {
				var actual, expected queue
				if err := tx.Raw(tokenHealthQueueSQL, now, epoch, epoch).Scan(&actual).Error; err != nil {
					t.Fatal(err)
				}
				if err := tx.Raw(tokenMeterQueueSQL, epoch, now, epoch, epoch).Scan(&expected).Error; err != nil || expected != actual {
					t.Fatal("queue", epoch, actual, expected, err)
				}
			}
			var got, want []link
			if err := tx.Raw(tokenHealthLinksSQL, epoch).Scan(&got).Error; err != nil {
				t.Fatal(err)
			}
			if err := tx.Raw("SELECT link_status,count(*) AS n,count(*) FILTER (WHERE next_check_at BETWEEN 1 AND 9223372036854775806) AS active FROM token_meter_observations INDEXED BY idx_tm_health WHERE source_epoch=? GROUP BY link_status", epoch).Scan(&want).Error; err != nil || !slices.Equal(got, want) {
				t.Fatal("links", epoch, got, want, err)
			}
		}
	}
	check(db)
	for _, stmt := range []string{
		"UPDATE token_meter_observations SET checked_at=0,first_checked_at=0,check_hash='' WHERE log_id=1",
		"UPDATE token_meter_observations SET next_check_at=101,checked_at=98,link_status='linked' WHERE log_id=3",
		"UPDATE token_meter_observations SET source_epoch='moved',next_check_at=NULL WHERE log_id=3",
		"DELETE FROM token_meter_observations WHERE source_epoch='moved'",
	} {
		if err := db.Exec(stmt).Error; err != nil {
			t.Fatal(err)
		}
		check(db)
	}
	rollback := errors.New("test abort")
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("DELETE FROM token_meter_observations").Error; err != nil {
			return err
		}
		check(tx)
		return rollback
	}); !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	check(db)
	if err := db.Exec("DROP TRIGGER tm_health_delete").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Transaction(migrateTokenHealthCounts); err != nil {
		t.Fatal(err)
	}
	check(db)
	for _, stmt := range []struct {
		q    string
		args []any
	}{{tokenHealthLinksSQL, []any{"fixture"}}, {tokenHealthQueueSQL, []any{100, "fixture", "fixture"}}} {
		var steps []struct{ Detail string }
		if err := db.Raw("EXPLAIN QUERY PLAN "+stmt.q, stmt.args...).Scan(&steps).Error; err != nil {
			t.Fatal(err)
		}
		indexed := false
		for _, step := range steps {
			t.Log(step.Detail)
			if strings.Contains(step.Detail, "SEARCH token_meter_health_counts USING PRIMARY KEY") {
				indexed = true
			}
			if strings.Contains(step.Detail, "SCAN o ") || strings.Contains(step.Detail, "TEMP B-TREE") {
				t.Fatal(step.Detail)
			}
		}
		if !indexed {
			t.Fatal("missing epoch lookup")
		}
	}
}

func TestTokenMeterIndexedHealth(t *testing.T) {
	f := tokenWebFixture(t)
	defer f.m.Close()
	db := f.m.storeDB
	var plan []struct{ Detail string }
	if err := db.Raw("EXPLAIN QUERY PLAN "+tokenMeterQueueSQL, "fixture", time.Now().Unix(), "fixture", "fixture").Scan(&plan).Error; err != nil {
		t.Fatal(err)
	}
	var details string
	for _, step := range plan {
		details += step.Detail + "\n"
	}
	if !strings.Contains(details, "idx_tm_health") || !strings.Contains(details, "idx_tm_first_due") || strings.Contains(details, "TEMP B-TREE") {
		t.Fatal(details)
	}
	t.Log(details)
	// A correction with a retained current finding is a reassessment.
	if err := db.Exec("UPDATE token_meter_observations SET checked_at=0 WHERE log_id=1").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE token_meter_observations SET next_check_at=1 WHERE log_id=3").Error; err != nil {
		t.Fatal(err)
	}
	const extra = 1599976
	n := 0
	if os.Getenv("TOKEN_METER_HEALTH_SCALE") == "1" {
		// Isolate the polling query from ingest cost on this disposable fixture.
		// A negative timestamp is outside the report projection and its triggers.
		n = extra
		if err := db.Exec(`WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s WHERE i<?)
    INSERT INTO token_meter_observations(source_epoch,log_id,created_at,link_status,next_check_at,checked_at)
    SELECT 'fixture',i+10,-i,'pending',5,0 FROM s`, n).Error; err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{"health", "detection/health"} {
		before := time.Now()
		got := tokenWebJSON(t, f.request(t, path, f.root, "", nil, 200))
		t.Logf("health=%s rows=%d elapsed=%s", path, n+4, time.Since(before))
		if path == "health" {
			if got["facts"] != float64(n+4) {
				t.Fatal("wrong totals", got["facts"])
			}
		} else if got["awaiting_first_assessment"] != float64(n+1) || got["awaiting_reassessment"] != float64(2) {
			t.Fatal("wrong queue", got["awaiting_first_assessment"], got["awaiting_reassessment"])
		}
	}
}

func TestTokenMeterPressureProtectsPending(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	cut := time.Now().Unix() - tokenMeterObservationRetention
	rows := []TokenMeterObservation{{SourceEpoch: "source-test", LogID: 1, CreatedAt: cut - 1}, {SourceEpoch: "source-test", LogID: 2, CreatedAt: cut - 2, CheckedAt: cut, NextCheckAt: 2}}
	if err := m.storeDB.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if n, err := m.expireTokenMeterBatch(t.Context(), cut, true); err != nil || n != 0 {
		t.Fatal("pressure consumed pending checks", n, err)
	}
}
func TestPreRoutePublicationFailureRecovery(t *testing.T) {
	for _, op := range []string{"start_query", "get_query_results", "query_status", "query_result_pagination"} {
		if got := preRouteFailureStage(newCloudWatchLogsError(cwLogsErrFailed, op, nil)); got != "cloudwatch_"+op {
			t.Fatal(got)
		}
	}
	if got := preRouteFailureStage(errors.New("cloudwatch continuous parse failed")); got != "parse" {
		t.Fatal(got)
	}
	m := newTestMonitor(t)
	defer m.Close()
	now := time.Unix(1800000123, 0)
	m.cfg.CloudWatchPreRouteEnabled = true
	m.cfg.RetentionDays = 7
	start := metricFinalizeTarget(now.Unix()) - 120
	state := CloudWatchPreRouteCursor{ID: 1, NextTs: start, ThroughTs: start, CoverageFromTs: start, SemanticsVersion: cloudWatchPreRouteVersion}
	if err := m.storeDB.Create(&state).Error; err != nil {
		t.Fatal(err)
	}
	rows := []RejectionSample{{Node: cloudWatchPreRouteNode, BucketTs: start, Reason: "route_no_channel", Model: "fixture", Grp: "g", UserID: 7, Count: 3}}
	for _, tc := range []struct{ table, stage string }{{"rejection_samples", "facts_insert"}, {"cloud_watch_pre_route_cursors", "cursor_save"}} {
		operation := "INSERT"
		if tc.stage == "cursor_save" {
			operation = "UPDATE"
		}
		if err := m.storeDB.Exec("CREATE TRIGGER fail_publish BEFORE " + operation + " ON " + tc.table + " BEGIN SELECT RAISE(ABORT,'injected'); END").Error; err != nil {
			t.Fatal(err)
		}
		err := m.publishCloudWatchPreRouteWindow(t.Context(), &state, start, start+60, rows, start+120)
		if err == nil || preRouteFailureStage(err) != tc.stage || state.ThroughTs != start {
			t.Fatal(tc.stage, err)
		}
		var persisted CloudWatchPreRouteCursor
		var n int64
		if m.storeDB.First(&persisted).Error != nil || persisted.ThroughTs != start || m.storeDB.Model(&RejectionSample{}).Count(&n).Error != nil || n != 0 {
			t.Fatal("partial result after rollback")
		}
		if err := m.storeDB.Exec("DROP TRIGGER fail_publish").Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := m.publishCloudWatchPreRouteWindow(t.Context(), &state, start+60, start+120, nil, start+120); err == nil {
		t.Fatal("jumped over failed minute")
	}
	if err := m.publishCloudWatchPreRouteWindow(t.Context(), &state, start, start+60, rows, start+120); err != nil {
		t.Fatal(err)
	}
	if err := m.publishCloudWatchPreRouteWindow(t.Context(), &state, start+60, start+120, nil, start+120); err != nil || state.ThroughTs != start+120 || state.Status != "caught_up" {
		t.Fatal("recovery failed", err)
	}
	report, err := m.buildModelStatisticsReport(t.Context(), "24h", now)
	if err != nil {
		t.Fatal(err)
	}
	_, more, _, stats, err := m.queryRejectPage(stabilityScope{FromTs: start, ToTs: start + 120}, alertRejectFilter{Limit: 20})
	if err != nil || more || stats.Total != 3 || len(report.Models) != 1 || report.Models[0].UnavailableRoutes != stats.Total {
		t.Fatal("inconsistent recovered rejection totals", err, stats.Total, len(report.Models))
	}
}
