package monitor

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// WB_SAVED_BACKLOG uses a disposable copy of the v75 backlog fixture.
// Keep the original capacity guard and week-long volume profile independent.
func savedBacklogRecovery(t *testing.T, m *Monitor, base time.Time, cursor *CloudWatchPreRouteCursor) {
	const minutes = 17
	cfg := LoadSettings()
	if weekLimit() != "536870912" || cfg.TokenMeterMaxObservations != 5000000 || cfg.TokenMeterEmailEnabled || m.cfg.NginxEvidenceMode != "pilot" || !m.cfg.AlertCenter.Evaluate {
		t.Fatal("requires isolated pilot fixture, evaluation on, mail off and 5M candidate")
	}
	m.cfg.TokenMeterMaxObservations = cfg.TokenMeterMaxObservations
	m.cfg.TokenMeterPageSize = cfg.TokenMeterPageSize
	initial := acLoadHealth(t, m, base)
	if initial != (acLoadQueue{First: 1088862, Repeat: 388589, Facts: 1599173}) {
		t.Fatal(initial)
	}
	for _, lane := range []string{"live", "ingest"} {
		_, err := m.scanTokenMeterPage(t.Context(), lane, base.Add(-31*time.Minute), 96)
		rvCheck(t, err)
	}
	recoverySource(t, m, base)
	more, err := m.scanTokenMeterPage(t.Context(), "recent", base.Add(-30*time.Minute), 96)
	rvCheck(t, err)
	pinned := tailState(t, m, "recent")
	if !more || pinned.CursorID != 1000095 || pinned.WindowTo != base.Unix()-1800 {
		t.Fatal("not a saved page", pinned)
	}
	t.Logf("cap=%d saved_id=%d saved_to=%d now=%d", cfg.TokenMeterMaxObservations, pinned.CursorID, pinned.WindowTo, base.Unix())
	m = restartTailMonitor(t, m)
	defer m.Close()
	enableTestNginxEvidence(t, m)
	if tailState(t, m, "recent") != pinned {
		t.Fatal("resumed a different page")
	}
	router := gin.New()
	m.registerWorkbenches(router)
	m.cfg.BackgroundSourceMinStartIntervalMS = 2000
	tokenMeterPutEdge(t, m, "stream-1", "edge-1", base.Unix()-60, 8000, m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, "identity")
	defer tokenMeterChannelProbe(t, m)()
	f := tokenMeterWebFixture{m: m, r: gin.New(), root: m.signSession("local-review", roleRoot, time.Now().Unix())}
	m.RegisterRoutes(f.r)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	start := time.Now()
	wg.Go(func() {
		if err := weekProducer(ctx, m, base, start, minutes); err != nil {
			t.Error(err)
		}
	})
	wg.Go(func() { recoveryReader(ctx, t, m, base, start) })
	wg.Go(func() { recoveryAssessor(ctx, t, m, base, start) })
	var p recoveryProgress
	for i := range minutes {
		now := base.Add(time.Duration(i) * time.Minute)
		rvCheck(t, m.storeDB.Create(&TokenMeterFinding{SourceEpoch: "source-test", UserID: 7, LogID: 9000000 + int64(i), Revision: 1, Current: true, Risk: true, Severity: "high", PublishedAt: now.Unix(), OccurredAt: now.Unix() - 20, RulesJSON: "[]"}).Error)
		wbStreamEvaluate(t.Context(), m, now)
		runMixedTurn(t, m, now, cursor, false)
		if i%15 == 0 {
			work, stop := context.WithTimeout(t.Context(), 25*time.Second)
			err := m.cleanupTokenMeter(work, now)
			stop()
			rvCheck(t, err)
		}
		wbStreamHTTP(t, m, router, &f, base, now)
		time.Sleep(time.Until(start.Add(time.Duration(i*60+56) * time.Second)))
		m.acEvaluateInputs(t.Context(), now.Add(55*time.Second), acLoadSamples(now.Unix()))
		p.observeBacklog(t, m, *cursor, base, now, start, i)
		time.Sleep(time.Until(start.Add(time.Duration((i+1)*60) * time.Second)))
	}
	cancel()
	wg.Wait()
	last := acLoadHealth(t, m, base.Add(minutes*time.Minute))
	if p.drops < 2 || p.recent < 2 || p.last != recoveryMissing || p.caught < 1 || last.First >= initial.First || last.Repeat >= initial.Repeat || m.acFailures.Load() != 0 {
		t.Fatal("incomplete queue recovery", p, initial, last, m.tokenFlow())
	}
	weekReconcile(t, m, &f, base)
}

func (p *recoveryProgress) observeBacklog(t *testing.T, m *Monitor, cur CloudWatchPreRouteCursor, base, now, start time.Time, i int) {
	states, err := tokenMeterStates(m.storeDB, "source-test")
	rvCheck(t, err)
	q := acLoadHealth(t, m, now.Add(55*time.Second))
	flow := m.tokenFlow()
	var src, local, history, repair, assessed, five, ten int64
	rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs WHERE created_at<? AND type=2", now.Unix()).Scan(&src))
	rvCheck(t, m.storeDB.Raw(`SELECT count(*),count(*) FILTER(WHERE log_id>=1000000),
 count(*) FILTER(WHERE log_id BETWEEN 1000 AND 1031),count(*) FILTER(WHERE first_checked_at>0),
 count(*) FILTER(WHERE log_id<1000000 AND next_phase>=2),count(*) FILTER(WHERE log_id<1000000 AND next_phase>=3)
 FROM token_meter_observations INDEXED BY sqlite_autoindex_token_meter_observations_1
 WHERE source_epoch='source-test' AND log_id<9000000`).Row().Scan(&local, &history, &repair, &assessed, &five, &ten))
	want := int64((i+1)*60*796/100 + recoveryMissing + 32)
	if i >= 3 {
		want += weekSurge
	}
	live, tail, complete, assess := states["live"].Through, states["recent"].Through, states["ingest"].Through, states["assess"].Through
	lag := now.Unix() - max(live, tail)
	if history > p.last {
		p.drops++
	}
	if tail >= base.Unix() {
		p.recent++
	}
	if local == src && live == now.Unix() && complete == now.Unix()-600 {
		p.caught++
	}
	p.last = history
	elapsed := time.Since(start).Seconds()
	pending := recoveryMissing - history
	t.Logf("minute=%d elapsed=%.1f target=%d sealed=%d local=%d history_left=%d repair=%d recent=%d live=%d ingest=%d assess=%d lag=%d first_due=%d repeat_due=%d first=%d repeat=%d retired=%d checked_new=%d five=%d ten=%d insert_s=%.2f queue_us=%d", i, elapsed, now.Unix(), src, local, pending, repair, tail, live, complete, assess, lag, q.First, q.Repeat, flow.First, flow.Rechecked, flow.Retired, assessed, five, ten, float64(local-96)/elapsed, m.tokenMeterLastTiming("assess").QueueUS)
	acLogMemory(t, i, m)
	if src != want || local > src || local != 96+flow.Added || q.Facts != 1599173+local-flow.Retired || flow.Retired != 2000 || complete > now.Unix()-600 || assess > complete || lag < 0 || lag > 60 || cur.ThroughTs != now.Unix() {
		t.Fatal("coverage or accounting", want, flow)
	}
	if i == 0 && (tail != base.Unix() || local-history-repair != 477 || complete >= base.Unix()-600) {
		t.Fatal("saved page stranded latest minute")
	}
	if i >= 15 && (pending != 0 || repair != 32 || ten < 1000 || five <= ten || assess < base.Unix()+240) {
		t.Fatal("shared backlog stalled")
	}
}
