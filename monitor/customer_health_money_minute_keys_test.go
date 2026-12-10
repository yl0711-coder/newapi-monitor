package monitor

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func queueTestMinuteRead(ctx context.Context, t *testing.T, m *Monitor, from, to int64, wantQueued int) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := m.sampleRangeWithPriorityOptions(ctx, from, to, false, true, false)
		done <- err
	}()
	for {
		m.samplePublishMu.Lock()
		n := len(m.samplePublishQueue)
		m.samplePublishMu.Unlock()
		if n == wantQueued {
			return done
		}
		select {
		case err := <-done:
			t.Fatalf("read returned before queueing: %v", err)
		case <-ctx.Done():
			t.Fatalf("queued %d publications, wanted %d", n, wantQueued)
		case <-time.After(time.Millisecond):
		}
	}
}

func TestCustomerHealthMoneyDirectReadAfterPendingMinute(t *testing.T) {
	m := newTestMonitor(t)
	src := customerMoneyTestMinuteSource(t, m)
	customerMoneyTestMember(t, m, "pending replay", 101)
	day := customerHealthDayStart(time.Now().Unix())
	now := time.Unix(day+3600+120, 0)
	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	// Hold local publication only. The first source query reads an empty
	// window; its fifteen minutes have not yet been committed.
	_, finish := m.reserveSamplePublication(0, 0)
	unblock := sync.OnceFunc(finish)
	defer unblock()
	older := queueTestMinuteRead(ctx, t, m, day, day+900, 2)
	if _, err := src.Exec("INSERT INTO logs(user_id,created_at,type,model_name,quota) VALUES(101,?,2,'m',?)", day+1, 45*quotaPerUSD); err != nil {
		t.Fatal(err)
	}
	if ok, err := m.runCustomerHealthMoneyTurn(ctx, now); err != nil || ok {
		t.Fatal("direct read published across a pending older minute", ok, err)
	}
	var certified int64
	if err := m.storeDB.Model(&CustomerHealthMoneyDay{}).Where("user_id=101").Count(&certified).Error; err != nil || certified != 0 {
		t.Fatal("yielding a direct read published its coverage", certified, err)
	}
	unblock()
	if err := <-older; err != nil {
		t.Fatal(err)
	}
	// Another completed read covering yesterday cannot overwrite today's
	// facts, so it must not prevent the next direct read from publishing.
	_, finishOther := m.reserveSamplePublication(day-60, day)
	defer finishOther()
	if ok, err := m.runCustomerHealthMoneyTurn(ctx, now.Add(time.Second)); err != nil || !ok {
		t.Fatal("direct read failed to resume for its own window", ok, err)
	}
	var b CustomerHealthMoneyBucket
	if err := m.storeDB.Where("user_id=101 AND bucket_ts=?", day).Take(&b).Error; err != nil || b.SpendQuota != 45*quotaPerUSD || b.FromMinutes || b.NeedsCheck {
		t.Fatal("latest independent source amount", b, err)
	}
	t.Log("older empty fifteen-minute read delayed the independent read; retry published $45 with an unrelated minute still pending")
}

func TestCustomerHealthMoneyOrderedMinuteReplay(t *testing.T) {
	m, end := modelFRTFixture(t, true)
	src := frtRecomputeProdDB(t)
	m.prodDB = src
	start := end - 60
	if err := m.storeDB.Exec(`CREATE TRIGGER fail_one_replay BEFORE INSERT ON capacity_user_minute_samples
 WHEN NEW.quota=13 BEGIN SELECT RAISE(FAIL,'rejected test amount'); END`).Error; err != nil {
		t.Fatal(err)
	}
	// Hold the minute publisher's writer connection. Source reads go through
	// the normal shared gate and finish while the oldest publication is stuck.
	db, err := m.queuedWriteStore().DB()
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	held, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	result := func(done <-chan error) error {
		t.Helper()
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			t.Fatal("publication did not finish")
			return ctx.Err()
		}
	}
	updateQuota := func(q int64) {
		t.Helper()
		if _, err := src.Exec("UPDATE logs SET quota=? WHERE id=1", q); err != nil {
			t.Fatal(err)
		}
	}
	empty := queueTestMinuteRead(ctx, t, m, start, end, 1)
	frtRecomputeInsertLog(t, src, 1, start, 101, 2, 1, 7, "g", "m", `{}`, 1)
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	cancelled := queueTestMinuteRead(cancelCtx, t, m, start, end, 2)
	updateQuota(13)
	failed := queueTestMinuteRead(ctx, t, m, start, end, 3)
	updateQuota(45 * quotaPerUSD)
	latest := queueTestMinuteRead(ctx, t, m, start, end, 4)
	cancel()
	if err := result(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatal("middle publication cancellation", err)
	}
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	if err := result(empty); err != nil {
		t.Fatal(err)
	}
	if err := result(failed); err == nil || !strings.Contains(err.Error(), "rejected test amount") {
		t.Fatal("expected SQLite to reject the intermediate amount", err)
	}
	if err := result(latest); err != nil {
		t.Fatal(err)
	}
	var row CapacityUserMinuteSample
	if err := m.storeDB.Where("user_id=101").Take(&row).Error; err != nil || row.Quota != 45*quotaPerUSD {
		t.Fatal("latest minute after held empty read, cancellation and rollback", row, err)
	}
	t.Log("4 overlapping reads completed while SQLite was held; old empty read, cancelled read and rolled-back write left the latest $45 minute intact")
}

func TestCustomerHealthMoneyMinuteReplayPreservesDeferredClassification(t *testing.T) {
	m, end := modelFRTFixture(t, true)
	src := frtRecomputeProdDB(t)
	m.prodDB = src
	start := end - 60
	frtRecomputeInsertLog(t, src, 1, start, 101, 5, 1, 7, "g", "survives", `{"error_code":"array_above_max_length"}`, 1)
	frtRecomputeInsertLog(t, src, 2, start+1, 101, 2, 1, 7, "g", "removed", `{}`, 1)
	if _, err := src.Exec("UPDATE logs SET content='status_code=502, request failed' WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	check := func(wantRows int) {
		t.Helper()
		if _, err := m.sampleRangeWithPriorityOptions(t.Context(), start, end, false, true, true); err != nil {
			t.Fatal(err)
		}
		var rows []CapacityUserMinuteSample
		if err := m.storeDB.Where("user_id=101").Order("model_name DESC").Find(&rows).Error; err != nil || len(rows) != wantRows {
			t.Fatal("minute keys after replay", rows, err)
		}
		s := rows[0]
		if s.ModelName != "survives" || s.Failed != 1 || s.CustomerHealthFailed != 0 || s.CustomerHealthVersion != customerHealthStabilityPolicyVersion {
			t.Fatal("downstream error lost its previous classification", s)
		}
	}
	check(2)
	if _, err := src.Exec("DELETE FROM logs WHERE id=2"); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Exec("UPDATE logs SET content=? WHERE id=1", strings.Repeat("x", 16385)); err != nil {
		t.Fatal(err)
	}
	check(1)
}

func TestCustomerHealthMoneyMinuteKeysAndModelReports(t *testing.T) {
	m, end := modelFRTFixture(t, true)
	src := frtRecomputeProdDB(t)
	m.prodDB = src
	start := end - 120
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := src.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	sample := func(from, to int64) {
		t.Helper()
		if _, err := m.sampleCustomerHealthRangeLow(t.Context(), from, to); err != nil {
			t.Fatal(err)
		}
	}
	for i, typ := range []int{2, 2, 6, 6} {
		frt := `{"frt":200}`
		if i == 1 {
			frt = `{"frt":600}`
		}
		frtRecomputeInsertLog(t, src, i+1, start+int64(i), 101, typ, 1, 7, "", "original", frt, 1)
	}
	exec("UPDATE logs SET `group`=NULL WHERE id IN (2,4)")
	exec("UPDATE logs SET quota=CASE id WHEN 1 THEN ? WHEN 2 THEN ? WHEN 3 THEN ? END",
		20*quotaPerUSD, 25*quotaPerUSD, 7*quotaPerUSD)
	check := func(model string) {
		t.Helper()
		var rows []CapacityUserMinuteSample
		if err := m.storeDB.Where("user_id=101").Find(&rows).Error; err != nil || len(rows) != 1 {
			t.Fatal("wanted one minute key after full replay", rows, err)
		}
		fact := rows[0]
		if fact.Grp != "" || fact.ModelName != model || fact.Quota != 45*quotaPerUSD || fact.RefundQuota != 7*quotaPerUSD ||
			fact.MoneyUnknownQuota != 1 || fact.FRTSumMs == nil || *fact.FRTSumMs != 800 || fact.FRTSumObserved != 2 {
			t.Fatal("minute facts disagree with source rows", fact)
		}
		models, err := m.buildModelStatisticsReport(t.Context(), "24h", modelFRTTestNow)
		if err != nil || len(models.Models) != 1 {
			t.Fatal("unexpected models", models.Models, err)
		}
		r := models.Models[0]
		if r.Model != model || r.RoutedRequests != 2 || r.TTFTObserved != 2 {
			t.Fatal("model report counted superseded keys", r)
		}
		frt := modelFRTBuild(t, m, "24h", "")
		if len(frt.Channels) != 1 || len(frt.Channels[0].Groups) != 1 || len(frt.Channels[0].Groups[0].Models) != 1 {
			t.Fatal("FRT report dimensions", frt.Channels)
		}
		v := frt.Channels[0].Groups[0].Models[0]
		if v.Model != model || v.FRT.Observed == nil || *v.FRT.Observed != 2 || v.FRT.MeanMs == nil || *v.FRT.MeanMs != 400 {
			t.Fatal("FRT report counted superseded keys", v)
		}
	}
	sample(start, end)
	check("original")
	exec("UPDATE logs SET model_name='corrected'")
	sample(start, start+60)
	sample(start+60, end)
	check("corrected")
	if err := m.storeDB.Model(&CapacityUserMinuteSample{}).Where("user_id=101").UpdateColumns(map[string]any{
		"frt_sum_ms": nil, "frt_sum_observed": 0, "frt_sum_version": 0,
	}).Error; err != nil {
		t.Fatal(err)
	}
	state, err := m.RecomputeFRTSum(t.Context(), start, end)
	if err != nil || state.RowsUpdated != 1 || state.RowsSampleMismatch != 0 {
		t.Fatal("independent FRT recomputation uses different keys", state, err)
	}
	check("corrected")
	exec("DELETE FROM logs")
	sample(start+1, start+60)
	check("corrected")
	sample(start, start+60)
	var count int64
	if err := m.storeDB.Model(&CapacityUserMinuteSample{}).Where("user_id=101").Count(&count).Error; err != nil || count != 0 {
		t.Fatal("empty full reread left rows behind", count, err)
	}
	t.Log("group NULL/empty: charges $20+$25, known refund $7, unknown refunds 1; corrected model alone has 2 requests, 2 FRT observations, sum 800 ms, mean 400 ms including historical recompute; partial read kept facts, empty full read removed them")
}
