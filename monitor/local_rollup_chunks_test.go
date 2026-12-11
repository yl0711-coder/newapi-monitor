package monitor

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"gorm.io/gorm"
)

func TestLocalRollupChunksAreHourAlignedAndContiguous(t *testing.T) {
	const h = int64(3600)
	got := localRollupChunks(10*h+120, 12*h+59*60)
	want := [][2]int64{{10*h + 120, 11 * h}, {11 * h, 12 * h}, {12 * h, 13 * h}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("chunks=%v want=%v", got, want)
	}
	if got := localRollupChunks(5*h, 5*h); !reflect.DeepEqual(got, [][2]int64{{5 * h, 6 * h}}) {
		t.Fatalf("single bucket chunks=%v", got)
	}
	if got := localRollupChunks(6*h, 5*h); len(got) != 0 {
		t.Fatalf("empty span chunks=%v", got)
	}
}

// seedRollupFixture writes the same fictional minute facts into a store:
// several channels/models/groups across 30 hours, rows of an older
// classification version, a stale hour row without minutes, an hour already
// complete in the stability ingest ledger and rejection minutes.
func seedRollupFixture(t *testing.T, m *Monitor, base int64) {
	t.Helper()
	const h = int64(3600)
	var minutes []MetricSample
	var rejects []RejectionSample
	for hour := int64(0); hour < 30; hour++ {
		if hour == 7 { // a whole hour without traffic
			continue
		}
		for minute := int64(0); minute < 60; minute += 7 {
			bucket := base + hour*h + minute*60
			for ch := 1; ch <= 3; ch++ {
				minutes = append(minutes, MetricSample{
					BucketTs: bucket, ChannelID: ch, ModelName: []string{"model-a", "model-b"}[int(minute)%2], Grp: []string{"g1", "g2"}[ch%2],
					Success: hour + minute + int64(ch), Anomaly: minute % 3, Failed: int64(ch) % 2, Tokens: 100 * hour, Quota: 7 * minute,
					SumUseTime: 30 + minute, MaxUseTime: int(5 + hour), Err5xx: int64(ch) % 2, Ttft1k: 1, TtftObserved: 1, TtftMaxMs: int(900 + minute),
				})
			}
			rejects = append(rejects, RejectionSample{BucketTs: bucket, Node: "node-a", Reason: "no_available_channel",
				Model: "model-a", Grp: "g1", UserID: 10 + hour%3, Count: 1 + minute%4})
		}
	}
	// Older classification rows must be ignored by both forms.
	minutes = append(minutes, MetricSample{BucketTs: base + 3*h + 60, ChannelID: 9, ModelName: "model-old", Grp: "g1",
		Success: 999, TrafficClassVersion: stabilityTrafficClassificationVersion - 1})
	if err := m.upsertSamples(minutes); err != nil {
		t.Fatal(err)
	}
	if err := m.upsertRejections(rejects); err != nil {
		t.Fatal(err)
	}
	// Hour 7 keeps its stale hour row (neither form rebuilds an hour without
	// minutes); hour 12 is already complete and must not be re-summed.
	if err := m.storeDB.Create(&HourSample{HourTs: base + 7*h, Success: 42, TrafficClassVersion: stabilityTrafficClassificationVersion}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&StabilityHourIngestState{HourTs: base + 12*h, Status: "complete", Requests: 5,
		TrafficClassVersion: stabilityTrafficClassificationVersion, JobID: "fixture"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&StabilityHourSample{HourTs: base + 12*h, ChannelID: 1, ModelName: "model-a", Grp: "g1", Success: 5,
		TrafficClassVersion: stabilityTrafficClassificationVersion}).Error; err != nil {
		t.Fatal(err)
	}
}

// legacyRollups is the reference: the three statements exactly as they were
// before chunking (copied from c27bec1 monitor/store.go rollupHourRange with
// toTs<=0 and monitor/stability_store.go), one statement per table over
// [since, ∞). It deliberately does not call any current helper, so the
// equivalence test compares the new chunked code with the original SQL.
func legacyRollups(t *testing.T, m *Monitor, since int64) {
	t.Helper()
	v := stabilityTrafficClassificationVersion
	if err := m.storeDB.Exec(`INSERT INTO hour_samples (hour_ts, success, anomaly, failed, tokens, quota, sum_use_time, traffic_class_version)
		SELECT (bucket_ts/3600)*3600 AS hour_ts,
		  SUM(success), SUM(anomaly), SUM(failed), SUM(tokens), SUM(quota), SUM(sum_use_time), ?
		FROM metric_samples WHERE bucket_ts >= ? AND +traffic_class_version = ?
		GROUP BY hour_ts
		ON CONFLICT(hour_ts) DO UPDATE SET
		  success=excluded.success, anomaly=excluded.anomaly, failed=excluded.failed,
		  tokens=excluded.tokens, quota=excluded.quota, sum_use_time=excluded.sum_use_time,
		  traffic_class_version=excluded.traffic_class_version`, v, since, v).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Exec(`INSERT INTO stability_hour_samples (
		hour_ts, channel_id, model_name, grp, success, anomaly, failed,
		anomaly_billed, anomaly_free, anomaly_stream, anomaly_quota,
		sum_use_time, max_use_time, tokens, quota, refund_records, refund_quota, err_4xx, err_5xx, err_timeout, err_other,
		ttft_500, ttft_1k, ttft_2k, ttft_5k, ttft_10k, ttft_inf, ttft_max_ms, ttft_observed, ttft_over_3s,
		traffic_class_version, ttft_semantics_version)
		SELECT (bucket_ts/3600)*3600 AS hour_ts, channel_id, model_name, grp,
		  SUM(success), SUM(anomaly), SUM(failed),
		  SUM(anomaly_billed), SUM(anomaly_free), SUM(anomaly_stream), SUM(anomaly_quota),
		  SUM(sum_use_time), MAX(max_use_time), SUM(tokens), SUM(quota), SUM(refund_records), SUM(refund_quota),
		  SUM(err_4xx), SUM(err_5xx), SUM(err_timeout), SUM(err_other),
		  SUM(ttft_500), SUM(ttft_1k), SUM(ttft_2k), SUM(ttft_5k), SUM(ttft_10k), SUM(ttft_inf), MAX(ttft_max_ms), SUM(ttft_observed), SUM(ttft_over_3s), ?, MIN(COALESCE(ttft_semantics_version,0))
		FROM metric_samples WHERE bucket_ts >= ? AND +traffic_class_version = ?
		  AND NOT EXISTS (
		    SELECT 1 FROM stability_hour_ingest_states hs
		    WHERE hs.hour_ts=(metric_samples.bucket_ts/3600)*3600 AND hs.status='complete'
		      AND hs.traffic_class_version=?
		  )
		GROUP BY hour_ts, channel_id, model_name, grp
		ON CONFLICT(hour_ts, channel_id, model_name, grp) DO UPDATE SET
		  success=excluded.success, anomaly=excluded.anomaly, failed=excluded.failed,
		  anomaly_billed=excluded.anomaly_billed, anomaly_free=excluded.anomaly_free,
		  anomaly_stream=excluded.anomaly_stream, anomaly_quota=excluded.anomaly_quota,
		  sum_use_time=excluded.sum_use_time, max_use_time=excluded.max_use_time,
		  tokens=excluded.tokens, quota=excluded.quota,
		  err_4xx=excluded.err_4xx, err_5xx=excluded.err_5xx,
		  err_timeout=excluded.err_timeout, err_other=excluded.err_other,
		  refund_records=excluded.refund_records, refund_quota=excluded.refund_quota,
		  ttft_500=excluded.ttft_500, ttft_1k=excluded.ttft_1k, ttft_2k=excluded.ttft_2k,
		  ttft_5k=excluded.ttft_5k, ttft_10k=excluded.ttft_10k, ttft_inf=excluded.ttft_inf,
		  ttft_max_ms=excluded.ttft_max_ms, ttft_observed=excluded.ttft_observed, ttft_over_3s=excluded.ttft_over_3s,
		  traffic_class_version=excluded.traffic_class_version,
		  ttft_semantics_version=excluded.ttft_semantics_version`, v, since, v, v).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Exec(`INSERT INTO stability_reject_hours (hour_ts, node, reason, model, grp, user_id, count)
		SELECT (bucket_ts/3600)*3600 AS hour_ts, node, reason, model, grp, user_id, SUM(count)
		FROM rejection_samples WHERE bucket_ts >= ?
		GROUP BY hour_ts, node, reason, model, grp, user_id
		ON CONFLICT(hour_ts, node, reason, model, grp, user_id) DO UPDATE SET count=excluded.count`, since).Error; err != nil {
		t.Fatal(err)
	}
}

func rollupOutputs(t *testing.T, m *Monitor) ([]HourSample, []StabilityHourSample, []StabilityRejectHour) {
	t.Helper()
	var hours []HourSample
	var stability []StabilityHourSample
	var rejects []StabilityRejectHour
	if err := m.storeDB.Order("hour_ts").Find(&hours).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Order("hour_ts, channel_id, model_name, grp").Find(&stability).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Order("hour_ts, node, reason, model, grp, user_id").Find(&rejects).Error; err != nil {
		t.Fatal(err)
	}
	return hours, stability, rejects
}

func TestChunkedRollupsEqualSingleStatementRollups(t *testing.T) {
	const h = int64(3600)
	base := int64(1_700_000_000) / h * h
	for _, since := range []int64{0, base + 2*h, base + 2*h + 25*60} { // low, aligned and mid-hour lower bounds
		legacy, chunked := newTestMonitor(t), newTestMonitor(t)
		seedRollupFixture(t, legacy, base)
		seedRollupFixture(t, chunked, base)
		legacyRollups(t, legacy, since)
		if err := chunked.rollupHours(since); err != nil {
			t.Fatal(err)
		}
		if err := chunked.rollupStabilityHours(since); err != nil {
			t.Fatal(err)
		}
		if err := chunked.rollupStabilityRejections(since); err != nil {
			t.Fatal(err)
		}
		lh, ls, lr := rollupOutputs(t, legacy)
		ch, cs, cr := rollupOutputs(t, chunked)
		if len(lh) < 25 || len(ls) < 50 || len(lr) < 25 {
			t.Fatalf("fixture too small: hours=%d stability=%d rejects=%d", len(lh), len(ls), len(lr))
		}
		if !reflect.DeepEqual(lh, ch) {
			t.Fatalf("since=%d hour_samples differ\nlegacy=%+v\nchunked=%+v", since, lh, ch)
		}
		if !reflect.DeepEqual(ls, cs) {
			t.Fatalf("since=%d stability_hour_samples differ", since)
		}
		if !reflect.DeepEqual(lr, cr) {
			t.Fatalf("since=%d stability_reject_hours differ", since)
		}
	}
}

func TestChunkedRollupRunsOneStatementPerHour(t *testing.T) {
	const h = int64(3600)
	base := int64(1_700_000_000) / h * h
	m := newTestMonitor(t)
	seedRollupFixture(t, m, base)
	var calls, maxSpan int64
	if err := m.runLocalRollupChunks("metric_samples", base, func(from, to int64) (int64, error) {
		calls++
		maxSpan = max(maxSpan, to-from)
		return 0, nil
	}); err != nil {
		t.Fatal(err)
	}
	if calls != 30 || maxSpan != h {
		t.Fatalf("calls=%d maxSpan=%d, want 30 one-hour statements", calls, maxSpan)
	}
}

// Startup rollups and the probe/infra/problem writers run concurrently right
// after a restart. Injected BUSY_SNAPSHOT failures (what a WAL read-to-write
// upgrade returns without waiting) and real lock contention from the rollups
// must not surface to the writers.
func TestStartupRollupsAndProbeWritesDoNotSurfaceBusy(t *testing.T) {
	const h = int64(3600)
	base := int64(1_700_000_000) / h * h
	m := newTestMonitor(t)
	m.cfg.StabilityEnabled = true
	seedRollupFixture(t, m, base)
	var injected atomic.Int32
	injected.Store(3)
	if err := m.storeDB.Callback().Create().Before("gorm:create").Register("test:infra_busy_snapshot", func(db *gorm.DB) {
		if (db.Statement.Table == "infra_samples" || db.Statement.Table == "stability_problem_samples") && injected.Add(-1) >= 0 {
			_ = db.AddError(localBusyTestError{})
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.storeDB.Callback().Create().Remove("test:infra_busy_snapshot") })

	var wg sync.WaitGroup
	rollupErr := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 3; i++ {
			for _, run := range []func(int64) error{m.rollupHours, m.rollupStabilityHours, m.rollupStabilityRejections} {
				if err := run(base); err != nil {
					rollupErr <- err
					return
				}
			}
		}
	}()
	var writeErrs []error
	for i := int64(0); i < 20; i++ {
		bucket := base + 40*h + i*60
		if err := m.upsertInfra(context.Background(), []InfraSample{{BucketTs: bucket, Resource: "probe.example.test", RType: "probe", Metric: "status_code", Value: 200}}); err != nil {
			writeErrs = append(writeErrs, err)
		}
		if err := m.upsertStabilityProblems([]StabilityProblemSample{{BucketTs: bucket, Source: "newapi", SignatureHash: "fixture", ChannelID: 1,
			ModelName: "model-a", Grp: "g1", Count: 1, TrafficClassVersion: stabilityTrafficClassificationVersion}}); err != nil {
			writeErrs = append(writeErrs, err)
		}
		if _, err := m.loadOrExtendStabilityProblemLiveCursor(context.Background(), bucket, bucket+60, bucket); err != nil {
			writeErrs = append(writeErrs, err)
		}
	}
	wg.Wait()
	close(rollupErr)
	if err := <-rollupErr; err != nil {
		t.Fatalf("rollup failed: %v", err)
	}
	for _, err := range writeErrs {
		var coded interface{ Code() int }
		if errors.As(err, &coded) || stabilityLocalWriteBusy(err) {
			t.Fatalf("BUSY surfaced to a writer: %v", err)
		}
		t.Fatalf("writer failed: %v", err)
	}
	if injected.Load() >= 0 {
		t.Fatalf("injected BUSY_SNAPSHOT errors were not all exercised: %d left", injected.Load())
	}
	var infra int64
	if err := m.storeDB.WithContext(context.Background()).Model(&InfraSample{}).Count(&infra).Error; err != nil || infra != 20 {
		t.Fatalf("infra rows=%d err=%v", infra, err)
	}
}

// seedGlobalRefundMinutes writes one unattributed refund minute per hour so
// every rewritten stability hour is a changed global economics fact.
func seedGlobalRefundMinutes(t *testing.T, m *Monitor, base int64, hours int) {
	t.Helper()
	rows := make([]MetricSample, 0, hours)
	for i := 0; i < hours; i++ {
		rows = append(rows, MetricSample{BucketTs: base + int64(i)*3600 + 120, ChannelID: 0, ModelName: "refund", Grp: "g1",
			RefundRecords: int64(i + 1), RefundQuota: int64(1000 * (i + 1))})
	}
	if err := m.upsertSamples(rows); err != nil {
		t.Fatal(err)
	}
}

func globalFactHours(t *testing.T, m *Monitor) []int64 {
	t.Helper()
	var hours []int64
	if err := m.storeDB.Model(&ChannelEconomicsGlobalHourFact{}).Order("hour_ts").Pluck("hour_ts", &hours).Error; err != nil {
		t.Fatal(err)
	}
	return hours
}

// The economics enqueue after chunked stability rollups queues every hour
// already rewritten, also when a later hour fails.
func TestChunkedStabilityRollupEnqueuesWrittenHoursEvenOnFailure(t *testing.T) {
	const h = int64(3600)
	base := int64(1_700_000_000) / h * h
	newMonitor := func() *Monitor {
		m := newTestMonitor(t)
		m.cfg.ChannelCostClosureEnabled = true
		m.cfg.ChannelCostClosureDomains = []string{"upstream.example.test"}
		seedGlobalRefundMinutes(t, m, base, 4)
		return m
	}

	ok := newMonitor()
	if err := ok.rollupStabilityHours(base); err != nil {
		t.Fatal(err)
	}
	if got, want := globalFactHours(t, ok), []int64{base, base + h, base + 2*h, base + 3*h}; !reflect.DeepEqual(got, want) {
		t.Fatalf("success enqueued hours=%v want=%v", got, want)
	}

	failing := newMonitor()
	injected := errors.New("injected rollup failure (fixture)")
	if err := failing.storeDB.Callback().Raw().Before("gorm:raw").Register("test:fail_third_hour", func(db *gorm.DB) {
		sqlText := db.Statement.SQL.String()
		if len(db.Statement.Vars) > 2 && strings.Contains(sqlText, "INSERT INTO stability_hour_samples") && db.Statement.Vars[1] == base+2*h {
			_ = db.AddError(injected)
		}
	}); err != nil {
		t.Fatal(err)
	}
	err := failing.rollupStabilityHours(base)
	if !errors.Is(err, injected) {
		t.Fatalf("rollup err=%v, want injected failure", err)
	}
	if got, want := globalFactHours(t, failing), []int64{base, base + h}; !reflect.DeepEqual(got, want) {
		t.Fatalf("partial pass enqueued hours=%v want=%v (hours written before the failure)", got, want)
	}
}

// Shutdown cancels the bounded local-write retries of infra samples and the
// live problem cursor instead of letting them run to their budget.
func TestLocalWriteRetriesHonorCallerContext(t *testing.T) {
	m := newTestMonitor(t)
	m.cfg.StabilityEnabled = true
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := m.upsertInfra(ctx, []InfraSample{{BucketTs: 60, Resource: "probe.example.test", RType: "probe", Metric: "status_code", Value: 200}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("upsertInfra err=%v, want canceled", err)
	}
	if _, err := m.loadOrExtendStabilityProblemLiveCursor(ctx, 60, 120, 120); !errors.Is(err, context.Canceled) {
		t.Fatalf("live cursor err=%v, want canceled", err)
	}
}
