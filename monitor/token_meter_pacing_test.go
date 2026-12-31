package monitor

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func checkTokenMeterTransferFeedback(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	for _, c := range []struct{ limit, rows, want int }{{181, 94, 62}, {213, 190, 106}, {500, 27, 18}, {16, 0, 8}, {2, 0, 1}} {
		m.recordTokenMeterTiming("live", tokenMeterTaskTiming{PageLimit: c.limit, Rows: c.rows, Failure: "source_receive_timeout", ReceiveUS: 790000, WaitUS: 14000000})
		m.recordTokenMeterTiming("live", tokenMeterTaskTiming{Failure: "source_wait_timeout"})
		if got := m.tokenSourceLimit("live", 500); got != c.want {
			t.Fatal(c, got)
		}
	}
	m.recordTokenMeterTiming("live", tokenMeterTaskTiming{PageLimit: 120, Rows: 16, SourceBytes: 1 << 20, SourceSQLUS: 320000})
	if m.tokenSourceLimit("live", 500) > 15 || m.tokenSourceLimit("ingest", 500) != 500 {
		t.Fatal("wide page feedback was lost or leaked")
	}
	m.recordTokenMeterTiming("ingest", tokenMeterTaskTiming{PageLimit: 200, Rows: 200, SourceSQLUS: 910000})
	if m.tokenSourceLimit("ingest", 500) >= 200 {
		t.Fatal("almost timed out, grew page")
	}
}

func checkTokenMeterRecentRestart(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	ctx := t.Context()
	now := time.Now().Truncate(time.Minute)
	epoch := "source-test"
	m.cfg.TokenMeterPageSize = 2
	old := now.Add(-48 * time.Hour)
	for _, task := range []string{"live", "ingest"} {
		_, err := m.scanTokenMeterPage(ctx, task, old, 2)
		rvCheck(t, err)
	}
	for i := range 6 {
		tokenMeterAddTestLog(t, m, int64(1+i), now.Unix()-30, 7, 100, 120, "")
	}
	tokenMeterAddTestLog(t, m, 7, old.Unix()+1, 7, 100, 120, "")
	tokenMeterAddTestLog(t, m, 8, old.Unix()-500, 7, 100, 120, "")
	tokenMeterAddTestLog(t, m, 9, now.Unix()-3500, 7, 100, 120, "")
	m.runTokenMeterSourceRound(ctx, now)
	get := func() map[string]TokenMeterState {
		states, err := tokenMeterStates(m.storeDB, epoch)
		rvCheck(t, err)
		return states
	}
	s := get()
	if s["recent"].CursorID != 4 || s["recent"].Through != now.Unix()-60 || s["live"].Through != old.Unix()+300 || s["ingest"].Through != old.Unix()-300 {
		t.Fatalf("first round: %+v", s)
	}
	m.cfg.TokenMeterMaxObservations = 6
	if _, err := m.scanTokenMeterPage(ctx, "recent", now, 2); !errors.Is(err, errTokenMeterCapacity) || get()["recent"].CursorID != 4 {
		t.Fatal("failed tail moved", err)
	}
	source := m.prodDB
	m.prodDB = nil
	m = verify17Restart(t, m)
	m.prodDB = source
	m.cfg.TokenMeterMaxObservations = tokenMeterDefaultObservationLimit
	m.runTokenMeterSourceRound(ctx, now)
	tokenMeterDrain(t, m, now)
	s = get()
	h := gin.H{}
	rvCheck(t, m.tokenMeterIngestHealth(m.storeDB, h, s, epoch, now.Unix()))
	if s["recent"].Through != now.Unix() || s["ingest"].Through >= now.Unix()-600 || s["assess"].Through > s["ingest"].Through || h["facts"] != int64(9) || len(h["tasks"].([]gin.H)) != 4 {
		t.Fatal("recovery", s, h)
	}
	for range 4 {
		m.runTokenMeterSourceRound(ctx, now)
	}
	if get()["repair"].CursorAt <= now.Unix()-3600 {
		t.Fatal("repair stalled")
	}
	var n int64
	rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Count(&n).Error)
	if n != 9 {
		t.Fatal("duplicate or lost observation", n)
	}
	t.Logf("recent=%d verified=%d assessed=%d unique=%d", s["recent"].Through, s["ingest"].Through, s["assess"].Through, n)
}

func checkTokenMeterOverdueDebit(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute)
	old := now.Add(-8 * 24 * time.Hour)
	tokenMeterAddTestLog(t, m, 44, old.Unix()-1, 7, 100, 120, "")
	_, err := m.scanTokenMeterPage(t.Context(), "live", old, 100)
	rvCheck(t, err)
	for _, pressure := range []bool{true, false} {
		n, e := m.expireTokenMeterBatch(t.Context(), now.Unix()-tokenMeterObservationRetention, pressure)
		if e != nil || n != 0 {
			t.Fatal("unassessed debit expired", pressure, n, e)
		}
	}
	tokenMeterDrain(t, m, now)
	for _, pressure := range []bool{true, false} {
		if n, err := m.expireTokenMeterBatch(t.Context(), now.Unix()-tokenMeterObservationRetention, pressure); err != nil || n != 0 {
			t.Fatal("queued comparison retired", pressure, n, err)
		}
	}
	tokenMeterDrain(t, m, now.Add(time.Minute))
	n, e := m.expireTokenMeterBatch(t.Context(), now.Unix()-tokenMeterObservationRetention, true)
	if e != nil || n != 1 || m.tokenFlow().First != 1 || m.tokenFlow().Rechecked != 1 {
		t.Fatal("settled debit", n, e, m.tokenFlow())
	}
}

func checkTokenMeterAssessmentKeyPlan(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	for _, tc := range []struct {
		wait int64
		want int
	}{{50, 8}, {75000, 4}} {
		m.recordTokenMeterTiming("assess", tokenMeterTaskTiming{PageLimit: 4, QueueUS: tc.wait, BodyUS: 70000, FinishUS: 70000})
		if n := m.tokenAssessmentLimit(); n != tc.want {
			t.Fatal("writer recovery", tc, n)
		}
	}
	ds := make([]tokenMeterDecision, 32)
	var ids []int
	for i := range ds {
		ds[i].o.SourceEpoch = "source-test"
		ds[i].o.LogID = int64(i + 1)
		ids = append(ids, i)
	}
	for _, schedule := range []bool{true, false} {
		for _, width := range []int{1, 2, 4, 8, 16, 32} {
			q, args := tokenObservationUpdate(ds, ids[:width], schedule)
			var plan []struct{ Detail string }
			rvCheck(t, m.storeDB.Raw("EXPLAIN QUERY PLAN "+q, args...).Scan(&plan).Error)
			var indexed bool
			for _, p := range plan {
				indexed = indexed || strings.Contains(p.Detail, "source_epoch=? AND log_id=?")
			}
			if !indexed {
				t.Fatalf("schedule=%v rows=%d plan=%v", schedule, width, plan)
			}
			t.Logf("schedule=%v rows=%d plan=%v", schedule, width, plan)
		}
	}
}

// Real reader, writer, pilot assessor and shared publishers, on isolated
// stores. Accelerate only the clock supplied to the ordinary worker turns.
func checkTokenMeterBacklogShares(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	enableTestNginxEvidence(t, m)
	m.cfg.NginxEvidenceMode = "pilot"
	m.cfg.SessionSecret = randomSecret()
	m.cfg.AlertsDisabled, m.cfg.CapacityEnabled, m.cfg.GroupGovernanceEnabled = true, true, true
	stop := tokenMeterChannelProbe(t, m)
	defer stop()
	base := time.Now().Truncate(time.Minute)
	old := base.Add(-24 * time.Hour)
	ctx := t.Context()
	for _, task := range []string{"live", "ingest"} {
		_, err := m.scanTokenMeterPage(ctx, task, old, 125)
		rvCheck(t, err)
	}
	rvCheck(t, wbInsertRange(ctx, m, base.Unix()-60, 0, 360))
	for i := range 360 {
		tokenMeterAddTestLog(t, m, int64(1+i), old.Unix()-600+int64(i*10), 7, 100, 120, "")
	}
	tokenMeterAddTestLog(t, m, 2000, base.Unix()-3550, 7, 100, 120, "")
	m.cfg.TokenMeterPageSize = 125
	cur := CloudWatchPreRouteCursor{ID: cloudWatchPreRouteCursorID, CoverageFromTs: base.Unix() - 60, ThroughTs: base.Unix() - 60, NextTs: base.Unix() - 60, SemanticsVersion: cloudWatchPreRouteVersion}
	before := old.Unix() - 600
	for i := range 6 {
		now := base.Add(time.Duration(i) * time.Minute)
		start := time.Now()
		mixedWorkerTurn(t, m, now, &cur)
		for tick := 1; tick < 12; tick++ {
			at := now.Add(time.Duration(tick) * 5 * time.Second)
			if tick%6 == 0 {
				m.runTokenMeterSourceRound(ctx, at)
			}
			rvCheck(t, m.runTokenMeterAssessmentRound(ctx, at))
		}
		states, e := tokenMeterStates(m.storeDB, "source-test")
		rvCheck(t, e)
		var live, checked int64
		rvCheck(t, m.storeDB.Raw("SELECT COUNT(*),COALESCE(SUM(checked_at>0),0) FROM token_meter_observations WHERE log_id>=100001").Row().Scan(&live, &checked))
		want := int64(i+1) * 60 * 796 / 100
		if live != want || checked != live || states["recent"].Through != now.Unix() || states["ingest"].Through <= before || states["assess"].Through > states["ingest"].Through || time.Since(start) >= time.Minute {
			t.Fatal("progress", i, live, want, checked, states)
		}
		before = states["ingest"].Through
		t.Logf("i=%d tail=%d checked=%d live=%d verified=%d assessed=%d repair=%d flow=%+v elapsed=%s", i, live, checked, states["live"].Through, before, states["assess"].Through, states["repair"].CursorAt, m.tokenFlow(), time.Since(start))
	}
	end := base.Unix() + 300
	ok, err := customerMoneyMinutesCovered(m.storeDB, base.Unix()-60, end)
	rvCheck(t, err)
	var pub GroupGovernanceRealtimePublication
	rvCheck(t, m.storeDB.First(&pub, 1).Error)
	var total, late int64
	rvCheck(t, m.storeDB.Raw("SELECT sum(count) FROM stability_reject_hours WHERE node=?", cloudWatchPreRouteNode).Scan(&total).Error)
	rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Where("log_id=2000 AND checked_at>0").Count(&late).Error)
	if !ok || pub.Through < end-60 || cur.ThroughTs != end || total != 6 || late != 1 || m.tokenFlow().Rechecked == 0 {
		t.Fatal(ok, pub.Through, cur.ThroughTs, total, late, m.tokenFlow())
	}
}

// Reproduce the observed wait separately from transport. A 7s minimum
// spacing between starts consumes ~56s for eight serial admissions. The
// one-second SQL+receive budget is identical to the ordinary worker.
func checkTokenMeterDelayedTail(t *testing.T) {
	if os.Getenv("WB_SLOW_SOURCE") != "yes" {
		t.Skip("opt-in serial source timing")
	}
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	enableTestNginxEvidence(t, m)
	m.cfg.NginxEvidenceMode = "pilot"
	base := time.Now().Truncate(time.Minute)
	old := base.Add(-48 * time.Hour)
	ctx := t.Context()
	for _, task := range []string{"live", "ingest"} {
		_, err := m.scanTokenMeterPage(ctx, task, old, 125)
		rvCheck(t, err)
	}
	rvCheck(t, wbInsertRange(ctx, m, base.Unix()-60, 0, 60))
	tokenMeterAddTestLog(t, m, 1, old.Unix()-590, 7, 100, 120, "")
	tokenMeterAddTestLog(t, m, 2, old.Unix()+1, 7, 100, 120, "")
	tokenMeterAddTestLog(t, m, 3, base.Unix()-3540, 7, 100, 120, "")
	_, err := m.prodDB.Exec("ALTER TABLE logs RENAME TO profile_source; CREATE VIEW logs AS SELECT id,created_at,type,user_id,channel_id,tm_test_delayed_model(model_name) model_name,`group`,prompt_tokens,completion_tokens,quota,is_stream,request_id,other FROM profile_source")
	rvCheck(t, err)
	m.cfg.TokenMeterPageSize = 150
	m.cfg.BackgroundSourceMinStartIntervalMS = 7000
	start := time.Now()
	for i := range 2 {
		at := base.Add(time.Duration(i) * 30 * time.Second)
		m.runTokenMeterSourceRound(ctx, at)
		sample := m.tokenMeterLastTiming("recent")
		if sample == nil || sample.Failure != "" || sample.WaitUS < 5000000 || sample.ReceiveUS < 10000 {
			t.Fatal("missing delayed transfer", sample)
		}
		t.Logf("turn=%d recent=%+v", i, sample)
		rvCheck(t, m.runTokenMeterAssessmentRound(ctx, at))
	}
	tokenMeterDrain(t, m, base.Add(time.Minute))
	states, err := tokenMeterStates(m.storeDB, "source-test")
	rvCheck(t, err)
	var count, checked int64
	rvCheck(t, m.storeDB.Raw("SELECT COUNT(*),COALESCE(SUM(checked_at>0),0) FROM token_meter_observations").Row().Scan(&count, &checked))
	elapsed := time.Since(start)
	t.Logf("wall=%s unique=%d checked=%d recent=%d verified=%d assess=%d repair=%d", elapsed, count, checked, states["recent"].Through, states["ingest"].Through, states["assess"].Through, states["repair"].CursorAt)
	if count != 480 || checked != count || elapsed >= time.Minute || states["recent"].Through != base.Unix() || states["ingest"].Through <= old.Unix()-600 || states["assess"].Through > states["ingest"].Through {
		t.Fatal("incomplete progress", states)
	}
}

func checkTokenMeterExpiryBehindPending(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Unix()
	old := now - tokenMeterObservationRetention - 90000
	rvCheck(t, m.storeDB.Exec(`WITH RECURSIVE q(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM q WHERE n<17000)
 INSERT INTO token_meter_observations(source_epoch,log_id,created_at,next_check_at,input_hash,checked_at,first_checked_at,link_status)
 SELECT 'source-test',n,?+n/3,?,?,0,0,'pending' FROM q`, old, old, "ordinary").Error)
	rvCheck(t, m.storeDB.Create(&TokenMeterObservation{SourceEpoch: "source-test", LogID: 18000, CreatedAt: old + 6100, CheckedAt: old + 6200, FirstCheckedAt: old + 6200, NextCheckAt: 1<<63 - 1}).Error)
	for i, want := range []int64{0, 1} {
		n, err := m.expireTokenMeterBatch(t.Context(), now-tokenMeterObservationRetention, true)
		if err != nil || n != want || i == 0 && !m.tokenMeterLifecycle.pressureDue.Load() {
			t.Fatal(i, n, err)
		}
	}
	rvCheck(t, m.cleanupTokenMeter(t.Context(), time.Unix(now, 0)))
	var pending int64
	rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Where("checked_at=0").Count(&pending).Error)
	if pending != 17000 || m.tokenFlow().Retired != 1 {
		t.Fatal("lost pending checks", pending, m.tokenFlow())
	}
}
