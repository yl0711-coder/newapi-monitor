package monitor

import (
	"context"
	"database/sql"
	"gorm.io/gorm"
	"slices"
	"strings"
	"testing"
	"time"
)

type projectionReplayFact struct {
	UserID    int
	Grp       string
	ModelName string
	Requests  int
}

// Model statistics and FRT share these user-minute projections. Force an
// actual WAL commit after the sampler's reconciliation read, before its
// first write. Removing the source row then detects a retry of the SQL read.
func TestTokenMeterConcurrentMinuteSnapshotRetry(t *testing.T) {
	m, end := modelFRTFixture(t, false)
	// Exercise the documented fallback when the queued handle is unavailable.
	m.queuedWriteRetryAt = time.Now().Add(time.Hour)
	source := frtRecomputeProdDB(t)
	m.prodDB = source
	from := end - 60
	frtRecomputeInsertLog(t, source, 1, from+2, 101, 2, 1, 7, "group", "model", `{"frt":200}`, 1)
	var dbFile string
	if err := m.storeDB.Raw("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&dbFile).Error; err != nil {
		t.Fatal(err)
	}
	writer, err := sql.Open("sqlite", dbFile)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	attempts := 0
	callback := m.storeDB.Callback().Create()
	const hook = "test:minute-read-wal-advance"
	if err := callback.Before("gorm:create").Register(hook, func(tx *gorm.DB) {
		if tx.Statement.Table != "capacity_user_minute_samples" {
			return
		}
		attempts++
		if attempts != 1 {
			return
		}
		if _, err := writer.Exec("INSERT INTO token_meter_states(source_epoch,task,last_success) VALUES('isolated-contention','live',1)"); err != nil {
			_ = tx.AddError(err)
			return
		}
		if _, err := source.Exec("DELETE FROM logs"); err != nil {
			_ = tx.AddError(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = callback.Remove(hook) }()
	if _, err := m.sampleCustomerHealthRangeLow(t.Context(), from, end); err != nil {
		t.Fatal("minute snapshot promotion", err)
	}
	if attempts != 2 {
		t.Fatalf("expected a fresh local transaction, attempts=%d", attempts)
	}
	var sample CapacityUserMinuteSample
	if err := m.storeDB.Where("bucket_ts=? AND user_id=101", from).Take(&sample).Error; err != nil || sample.Success != 1 || sample.TtftObserved != 1 {
		t.Fatalf("lost shared model/FRT evidence: requests=%d FRT=%d err=%v", sample.Success, sample.TtftObserved, err)
	}
	t.Log("real WAL interleave; two local publication attempts, source removed after initial read, one request and one FRT observation")
}

// Replay the hour reported by the independent collector. Another main-store
// writer spans all four retries of the old deferred transaction. The new
// publication must wait before it reads, without holding the source slot.
func TestIndependentMinutePublicationWaitsForWriterAndCatchesUp(t *testing.T) {
	const from int64 = 1796707020
	const firstTarget = from + 3600
	const oldThrough = from + customerHealthSourceReplaySeconds
	now := time.Unix(firstTarget, 0).Add(customerHealthSourceFinalizeDelay)
	m := modelStatisticsWindowFixture(t, true, now, oldThrough, oldThrough, firstTarget+120)
	source := frtRecomputeProdDB(t)
	m.prodDB = source
	for i, at := range []int64{from, firstTarget - 60, firstTarget, firstTarget + 60} {
		frtRecomputeInsertLog(t, source, i+1, at+2, 101, 2, 1, 7, "group", "model", `{"frt":200}`, 1)
	}
	queued, err := m.queuedWriteStore().DB()
	if err != nil {
		t.Fatal(err)
	}
	// Hold a distinct connection, as the Token writer does on the shared WAL.
	main, err := m.storeDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	locker, err := main.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer locker.Close()
	if _, err := locker.ExecContext(t.Context(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	collectorCtx, stopCollector := context.WithCancel(t.Context())
	run := func(target int64) {
		at := time.Unix(target, 0).Add(customerHealthSourceFinalizeDelay)
		ctx, cancel := context.WithTimeout(collectorCtx, 15*time.Second)
		defer cancel()
		m.runCustomerHealthSource(ctx, func() time.Time {
			if m.customerHealthSourceThrough.Load() >= target {
				cancel()
			}
			return at
		}, m.sampleCustomerHealthRangeLow, func(context.Context, time.Duration) bool { return false })
	}
	done := make(chan struct{})
	go func() { defer close(done); run(firstTarget) }()
	defer func() {
		stopCollector()
		_, _ = locker.ExecContext(context.Background(), "ROLLBACK")
		<-done
	}()
	deadline := time.Now().Add(4 * time.Second)
	for queued.Stats().InUse == 0 && time.Now().Before(deadline) {
		select {
		case <-done:
			t.Fatal("collector abandoned the window while the writer was busy")
		default:
		}
		time.Sleep(5 * time.Millisecond)
	}
	if queued.Stats().InUse == 0 {
		t.Fatal("minute transaction did not wait for SQLite's writer")
	}
	probe, cancelProbe := context.WithTimeout(t.Context(), 500*time.Millisecond)
	release, err := m.acquireBackgroundSourceCritical(probe)
	cancelProbe()
	if err != nil {
		t.Fatal("replica slot held during local publication", err)
	}
	release()
	var checkpoint CustomerHealthSourceCursor
	if err := m.storeDB.First(&checkpoint, 1).Error; err != nil || checkpoint.ThroughTs != oldThrough {
		t.Fatal("uncommitted minute visible", checkpoint.ThroughTs, err)
	}
	// The first ten-minute read has finished. Removing this row distinguishes
	// waiting for the local writer from re-reading that source slice.
	if _, err := source.Exec("DELETE FROM logs WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	if _, err := locker.ExecContext(t.Context(), "COMMIT"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(16 * time.Second):
		t.Fatal("collector failed to resume")
	}
	for _, target := range []int64{firstTarget, firstTarget + 60, firstTarget + 120} {
		if target != firstTarget {
			run(target)
		}
		at := time.Unix(target, 0).Add(customerHealthSourceFinalizeDelay)
		health := m.customerHealthCollectionStatus(customerHealthDayStart(target), target)
		model, err := m.buildModelStatisticsReport(t.Context(), "24h", at)
		if err != nil {
			t.Fatal(err)
		}
		frt, err := m.buildModelFRTReport(t.Context(), "24h", "", at)
		if err != nil {
			t.Fatal(err)
		}
		if health.TargetTs != target || model.TargetTs != target || frt.Target.Unix() != target {
			t.Fatalf("unexpected report targets: customer=%d model=%d FRT=%d", health.TargetTs, model.TargetTs, frt.Target.Unix())
		}
		if health.ThroughTs != target || model.ActualThroughTs != target || frt.ActualThroughTs != target || model.LagSeconds != 0 || frt.LagSeconds != 0 {
			t.Fatalf("target=%d customer=%d model=%d FRT=%d", target, health.ThroughTs, model.ActualThroughTs, frt.ActualThroughTs)
		}
		t.Logf("target=%d customer=%d model=%d FRT=%d", target, health.ThroughTs, model.ActualThroughTs, frt.ActualThroughTs)
	}
	var row CapacityUserMinuteSample
	if err := m.storeDB.Where("user_id=? AND bucket_ts=?", 101, from).Take(&row).Error; err != nil || row.Success != 1 || row.TtftObserved != 1 {
		t.Fatal("first source slice was lost or counted twice", row.Success, row.TtftObserved, err)
	}
}

func TestSamplerReplacesOnlyCompleteMinutesAndSelectedProjections(t *testing.T) {
	m, end := modelFRTFixture(t, false)
	src := frtRecomputeProdDB(t)
	m.prodDB = src
	start := end - 4*60
	middle := start + 60
	ctx := t.Context()
	insert := func(id int, at int64, user int, group, model string) {
		t.Helper()
		frtRecomputeInsertLog(t, src, id, at, user, 2, 1, 7, group, model, `{"frt":200}`, 1)
	}
	exec := func(q string) {
		t.Helper()
		if _, err := src.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	const metrics = "metric_samples"
	const users = "capacity_user_minute_samples"
	check := func(table string, bucket int64, want ...projectionReplayFact) {
		t.Helper()
		user := "0 AS user_id"
		if table == users {
			user = "user_id"
		}
		var got []projectionReplayFact
		if err := m.storeDB.Table(table).Select(user+", grp, model_name, success+anomaly+failed AS requests").
			Where("bucket_ts=?", bucket).Order("grp,model_name,user_id").Scan(&got).Error; err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s minute %d: got %+v, want %+v", table, bucket, got, want)
		}
	}
	insert(1, start+2, 101, "g", "old")
	insert(2, middle+1, 101, "g", "old")
	insert(3, middle+2, 102, "g", "old")
	insert(4, middle+3, 103, "g", "stable")
	insert(5, middle+4, 104, "g", "stable")
	insert(6, middle+5, 101, "h", "old")
	insert(7, start+122, 101, "g", "old")
	insert(8, start+182, 101, "g", "old")
	if _, err := m.sampleRange(ctx, start, end); err != nil {
		t.Fatal(err)
	}
	exec("UPDATE logs SET model_name='new' WHERE id IN (1,2,3,7,8)")
	exec("DELETE FROM logs WHERE id=4")
	metricFacts := []projectionReplayFact{{0, "g", "new", 2}, {0, "g", "stable", 1}, {0, "h", "old", 1}}
	userFacts := []projectionReplayFact{{101, "g", "new", 1}, {102, "g", "new", 1}, {104, "g", "stable", 1}, {101, "h", "old", 1}}
	for range 2 {
		if _, err := m.sampleRange(ctx, start+1, start+123); err != nil {
			t.Fatal(err)
		}
		check(metrics, middle, metricFacts...)
		check(users, middle, userFacts...)
		for _, edge := range []int64{start, start + 120} {
			check(metrics, edge, projectionReplayFact{0, "g", "new", 1}, projectionReplayFact{0, "g", "old", 1})
			check(users, edge, projectionReplayFact{101, "g", "old", 1})
		}
		check(metrics, start+180, projectionReplayFact{0, "g", "old", 1})
		check(users, start+180, projectionReplayFact{101, "g", "old", 1})
	}

	// A user-table failure occurs after metric cleanup. The corrected values
	// and the removed keys must roll back together on both tables.
	exec("UPDATE logs SET model_name='retry' WHERE id IN (2,3)")
	if err := m.storeDB.Exec(`CREATE TRIGGER reject_user_delete BEFORE DELETE ON capacity_user_minute_samples
 WHEN OLD.model_name='new' BEGIN SELECT RAISE(ABORT,'reject user cleanup'); END`).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := m.sampleRange(ctx, middle, middle+60); err == nil || !strings.Contains(err.Error(), "reject user cleanup") {
		t.Fatalf("expected the injected cleanup failure, got %v", err)
	}
	check(metrics, middle, metricFacts...)
	check(users, middle, userFacts...)
	if err := m.storeDB.Exec("DROP TRIGGER reject_user_delete").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := m.sampleCustomerHealthRangeLow(ctx, middle, middle+60); err != nil {
		t.Fatal(err)
	}
	userFacts[0].ModelName, userFacts[1].ModelName = "retry", "retry"
	check(users, middle, userFacts...)
	check(metrics, middle, metricFacts...)
	exec("DELETE FROM logs")
	if _, err := m.sampleMetricRangeLow(ctx, middle, middle+60); err != nil {
		t.Fatal(err)
	}
	check(metrics, middle)
	check(users, middle, userFacts...)
	if _, err := m.sampleRange(ctx, middle, middle+60); err != nil {
		t.Fatal(err)
	}
	check(metrics, middle)
	check(users, middle)

	// A minute-aligned right edge alone cannot certify that a bucket has
	// closed. A future fixture makes this independent of test clock rollover.
	unclosed := time.Now().Add(time.Hour).Unix() / 60 * 60
	insert(11, unclosed+1, 101, "g", "missing")
	insert(12, unclosed+2, 101, "g", "updated")
	if _, err := m.sampleRange(ctx, unclosed, unclosed+60); err != nil {
		t.Fatal(err)
	}
	exec("DELETE FROM logs WHERE id=11")
	insert(13, unclosed+3, 101, "g", "updated")
	if _, err := m.sampleRange(ctx, unclosed, unclosed+60); err != nil {
		t.Fatal(err)
	}
	check(metrics, unclosed, projectionReplayFact{0, "g", "missing", 1}, projectionReplayFact{0, "g", "updated", 2})
	check(users, unclosed, projectionReplayFact{101, "g", "missing", 1}, projectionReplayFact{101, "g", "updated", 2})
	if covered, err := customerMoneyMinutesCovered(m.storeDB, unclosed, unclosed+60); err != nil || covered {
		t.Fatal("live upsert published a money minute proof", covered, err)
	}
}

func TestSamplerMinuteProofFollowsSourceRead(t *testing.T) {
	m, _ := modelFRTFixture(t, false)
	m.prodDB = frtRecomputeProdDB(t)
	ctx := t.Context()
	minute := time.Now().Unix() / 60 * 60
	from, end := minute-26*60, minute+10*60
	if _, err := m.sampleRange(ctx, from, end); err != nil {
		t.Fatal(err)
	}
	var proof GroupGovernanceMinuteCoverage
	if err := m.storeDB.First(&proof, 1).Error; err != nil {
		t.Fatal(err)
	}
	if proof.FromTs != from || proof.ThroughTs < minute || proof.ThroughTs >= end {
		t.Fatal("sliced proof failed to preserve the closed prefix", proof)
	}
	if covered, err := customerMoneyMinutesCovered(m.storeDB, from, proof.ThroughTs); err != nil || !covered {
		t.Fatal("closed money prefix", covered, err)
	}
	if covered, err := customerMoneyMinutesCovered(m.storeDB, end-60, end); err != nil || covered {
		t.Fatal("open money tail", covered, err)
	}
	// Advance the publication clock past the original right edge. The first
	// read had not covered its last minute; later complete slices cannot fill it.
	through := extendSampleMinutePrefix(from, from, from+9*60)
	through = extendSampleMinutePrefix(through, from+10*60, from+20*60)
	if through != from+9*60 {
		t.Fatal("later slice skipped an unread minute", through)
	}
	if err := m.storeDB.Where("id=1").Delete(&GroupGovernanceMinuteCoverage{}).Error; err != nil {
		t.Fatal(err)
	}
	_, closed, err := m.sampleRangeSlice(ctx, from, end, false, true, true, false)
	if err != nil || closed < minute || closed >= end {
		t.Fatal("closed upper bound of a single source read", closed, err)
	}
	if err := publishModelMinuteCoverage(m.storeDB, from, closed, end+60); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.First(&proof, 1).Error; err != nil || proof.ThroughTs != closed {
		t.Fatal("late publication certified the open tail", proof, err)
	}
}

func TestSamplerMoneyReconcileUsesOnlyVerifiedMinuteRows(t *testing.T) {
	m := newTestMonitor(t)
	day := customerHealthDayStart(time.Now().Unix())
	w := customerMoneySlice{ids: []int64{101}, day: day, from: day, to: day + customerMoneyStep}
	if err := publishCustomerMoney(m.storeDB, w, []CustomerHealthMoneyBucket{{UserID: 101, BucketTs: day, FromMinutes: true}}, w.to); err != nil {
		t.Fatal(err)
	}
	if err := publishCustomerMoneyMinutes(m.storeDB, day, w.to); err != nil {
		t.Fatal(err)
	}
	old := CapacityUserMinuteSample{BucketTs: day + 60, UserID: 101, Quota: 30 * quotaPerUSD}
	if err := m.storeDB.Create(&old).Error; err != nil {
		t.Fatal(err)
	}
	// Both rows are in the same 15-minute bucket. Only the first minute
	// is being replaced; the existing $30 already contributes through SQLite.
	samples := []CapacityUserMinuteSample{{BucketTs: day, UserID: 101, Quota: 20 * quotaPerUSD}, old}
	if err := reconcileCustomerMoneyMinutes(m.storeDB, day, day+60, samples); err != nil {
		t.Fatal(err)
	}
	var got CustomerHealthMoneyBucket
	if err := m.storeDB.First(&got, "bucket_ts=? AND user_id=101", day).Error; err != nil || got.SpendQuota != 50*quotaPerUSD {
		t.Fatal("uncertified minute counted again in the compact bucket", got, err)
	}
}
