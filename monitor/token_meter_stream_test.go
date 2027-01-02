package monitor

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// WB_PILOT_STREAM runs on the original backlog fixture. The source clock
// and the consumer have separate commits. Capacity failures are observable
// backpressure. The input never stops or advances a local cursor for them.
func wbStream(t *testing.T, m *Monitor, base time.Time, cursor *CloudWatchPreRouteCursor, router *gin.Engine, prior acLoadQueue) {
	f := tokenMeterWebFixture{m: m, r: gin.New(), root: m.signSession("local-review", roleRoot, time.Now().Unix())}
	m.RegisterRoutes(f.r)
	tokenMeterPutEdge(t, m, "stream-1", "edge-1", base.Unix()-60, 8000, m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, "identity")
	const minutes = 12
	// One closed minute is present at startup. During every worker turn
	// the independent source is filling the next, still open minute.
	_, err := m.prodDB.Exec("PRAGMA journal_mode=WAL")
	rvCheck(t, err)
	rvCheck(t, wbInsertRange(t.Context(), m, base.Unix()-60, 0, 60))
	start := time.Now()
	ctx, stop := context.WithCancel(t.Context())
	results := make(chan error, minutes)
	completeSource := make(chan struct{})
	go func() {
		defer close(completeSource)
		for i := range minutes {
			for j := range 60 {
				sec := int64(i*60 + j)
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Until(start.Add(time.Duration(sec)*time.Second + 500*time.Millisecond))):
				}
				if e := wbInsertRange(ctx, m, base.Unix()-60, sec+60, 1); e != nil {
					results <- e
					return
				}
			}
			results <- nil
		}
	}()
	defer func() { stop(); <-completeSource }()
	var input, high, blocked int64
	var capacity bool
	previous := m.tokenFlow()
	t.Cleanup(func() {
		if t.Failed() {
			for _, task := range []string{"live", "ingest", "repair", "assess"} {
				t.Logf("task=%s timing=%+v", task, m.tokenMeterLastTiming(task))
			}
		}
	})
	for i := range minutes {
		now := base.Add(time.Duration(i) * time.Minute)
		input = int64(i+1) * 60 * 796 / 100
		rvCheck(t, m.tokenMeterStore().Create(&TokenMeterFinding{SourceEpoch: "source-test", UserID: 7, LogID: 9000000 + int64(i), Revision: 1, Current: true, Risk: true, Severity: "high", PublishedAt: now.Unix(), OccurredAt: now.Unix() - 20, RulesJSON: "[]"}).Error)
		eval := make(chan struct{})
		go func() { defer close(eval); wbStreamEvaluate(t.Context(), m, now) }()
		mixedWorkerTurn(t, m, now, cursor)
		<-eval
		m.acEvaluateInputs(t.Context(), now, acLoadSamples(now.Unix()))
		wbStreamHTTP(t, m, router, &f, base, now)
		// The split worker can assess faster than the fixed 30 s control
		// replays old pages. Use the real backlog cadence in that arm.
		lastSource := now
		for tick := range 12 {
			at := now.Add(time.Duration(tick) * 5 * time.Second)
			if tick != 0 {
				interval := 30 * time.Second
				if m.tokenMeterDB != nil {
					interval = m.tokenSourceInterval(lastSource)
				}
				if at.Sub(lastSource) >= interval {
					m.runTokenMeterSourceRound(t.Context(), at)
					lastSource = at
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				err := m.runTokenMeterAssessmentRound(ctx, at)
				cancel()
				rvCheck(t, err)
			}
			if x := m.tokenMeterLastTiming("assess"); x != nil {
				t.Logf("turn=%d phase=%s sample=%+v", i*12+tick, m.tokenBackupPhase(), x)
			}
			if tick > 0 && (i == 0 || m.tokenBackupPhase() != "idle") {
				wbStreamHTTP(t, m, router, &f, base, now)
			}
			for _, name := range []string{"live", "ingest", "repair", "assess"} {
				if sample := m.tokenMeterLastTiming(name); sample != nil {
					high = max(high, sample.QueueUS)
					if sample.FailureType == "capacity" {
						capacity = true
					}
				}
			}
			if wait := time.Until(start.Add(time.Duration(60*i+5*(tick+1)) * time.Second)); wait > 0 {
				time.Sleep(wait)
			}
		}
		rvCheck(t, <-results)
		var produced int64
		rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs WHERE id>=100001").Scan(&produced))
		if produced != int64(i+2)*60*796/100 {
			t.Fatal("source commit mismatch", produced)
		}
		t.Logf("per_second commits=%d produced_since_start=%d open_minute=%d", 60*(i+1), produced-60*796/100, produced-input)
		q := acLoadHealth(t, m, now.Add(59*time.Second))
		flow := m.tokenFlow()
		// This arm runs no scheduled cleanup. Retirements are possible
		// only after a capacity rejection, even if slot four recovered.
		capacity = capacity || flow.Retired > 0
		states, err := tokenMeterStates(m.tokenMeterStore(), "source-test")
		rvCheck(t, err)
		live := states["live"]
		blocked = input + 32 - flow.Added
		var oldest, omitted int64
		rvCheck(t, m.tokenMeterStore().Raw("SELECT created_at FROM token_meter_observations AS o INDEXED BY idx_tm_first_due WHERE source_epoch=? AND "+tokenMeterUnassessedObservationSQL+" ORDER BY created_at,log_id LIMIT 1", "source-test").Scan(&oldest).Error)
		rvCheck(t, m.tokenMeterStore().Raw("SELECT COUNT(*) FROM token_meter_observations INDEXED BY sqlite_autoindex_token_meter_observations_1 WHERE source_epoch='source-test' AND log_id>=100001 AND log_id<=? AND created_at<?", 100000+input, live.Through).Scan(&omitted).Error)
		complete := max(int64(0), min(input, (live.Through-base.Unix()+60)*796/100))
		if omitted != complete || states["assess"].Through != oldest || q.Facts != 1599173+flow.Added-flow.Retired || q.Facts > tokenMeterDefaultObservationLimit || cursor.ThroughTs != now.Unix() {
			t.Fatal("coverage", omitted, complete, oldest, states["assess"].Through, q, flow)
		}
		elapsed := time.Since(start).Seconds()
		t.Logf("minute=%d source=%d wall_s=%.1f source_per_s=%.3f stored_per_s=%.3f checks_per_s=%.3f input_backlog=%d due_net=%d added=%d first=%d repeat=%d scheduled=%d requeued=%d expired=%d total=%+v live=%d ingest=%d assess=%d oldest=%d repair=%d model=%d queue_us_max=%d capacity=%t", i+1, input, elapsed, float64(input)/elapsed, float64(flow.Added)/elapsed, float64(flow.First+flow.Rechecked)/elapsed, blocked, q.First+q.Repeat-prior.First-prior.Repeat, flow.Added-previous.Added, flow.First-previous.First, flow.Rechecked-previous.Rechecked, flow.Scheduled-previous.Scheduled, flow.Rescheduled-previous.Rescheduled, flow.Retired-previous.Retired, flow, live.Through, states["ingest"].Through, states["assess"].Through, oldest, states["repair"].CursorAt, cursor.ThroughTs, high, capacity)
		acLogMemory(t, i, m)
		prior, previous = q, flow
	}
	wbCheckStream(t, m, base, cursor.ThroughTs, previous, capacity, blocked)
	wbCheckStreamRules(t, m)
}
func wbInsertRange(ctx context.Context, m *Monitor, from, second, seconds int64) error {
	tx, err := m.prodDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for j := second; j < second+seconds; j++ {
		for id := j * 796 / 100; id < (j+1)*796/100; id++ {
			if _, err = tx.ExecContext(ctx, "INSERT INTO logs VALUES(?,?,2,42,7,'model-a','group-a',100,10,120,0,?,?)", 100001+id, from+j, fmt.Sprint("stream-", id+1), tokenMeterPriceFixture); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}
func wbStreamEvaluate(ctx context.Context, m *Monitor, now time.Time) {
	var observers []func(LogChainRow, logChainFault)
	p := m.acObserve(true, &observers)
	for _, observe := range observers {
		for j := range 8 {
			observe(LogChainRow{ID: now.Unix() + int64(j), UserID: 7, CreatedAt: now.Unix() - 20, ModelName: "model"}, logChainFault{})
		}
	}
	m.acPublishErrors(ctx, p, sampleMinuteWindow{from: now.Unix() - 600, to: now.Unix()}, true)
	m.acEvaluateInputs(ctx, now, acLoadSamples(now.Unix()))
}
func wbStreamHTTP(t *testing.T, m *Monitor, r *gin.Engine, f *tokenMeterWebFixture, base, now time.Time) {
	start := time.Now()
	wbCall(t, m, r, "/alert-center/overview", nil, nil, 200)
	t.Logf("phase=%s overview=%s", m.tokenBackupPhase(), time.Since(start))
	for _, path := range []string{"health", "detection/health", "detection/query"} {
		var in any
		if path == "detection/query" {
			in = gin.H{"source_epoch": "source-test", "from": base.Unix() - 60, "to": min(base.Unix()+240, now.Unix())}
		}
		start = time.Now()
		w := f.request(t, path, f.root, "", in, 200)
		if path == "detection/query" {
			t.Logf("report_phase=%s http=%d timing=%s", m.tokenBackupPhase(), w.Code, w.Header().Get("Server-Timing"))
		}
		v := tokenWebJSON(t, w)
		t.Logf("phase=%s endpoint=%s elapsed=%s evidence=%v", m.tokenBackupPhase(), path, time.Since(start), v["entry_outcomes"])
	}
}
func wbCheckStream(t *testing.T, m *Monitor, base time.Time, end int64, flow tokenMeterFlow, capacity bool, blocked int64) {
	var repair, late, repeats, stable int64
	for q, dst := range map[string]*int64{"log_id BETWEEN 1000 AND 1031": &repair, "log_id>=100001 AND log_id<10000000 AND next_phase>=3": &repeats, "log_id=100001 AND link_status='pilot'": &late} {
		rvCheck(t, m.tokenMeterStore().Table("token_meter_observations INDEXED BY sqlite_autoindex_token_meter_observations_1").Where("source_epoch='source-test' AND "+q).Count(dst).Error)
	}
	var pub GroupGovernanceRealtimePublication
	var minute GroupGovernanceMinuteCoverage
	money, err := customerMoneyMinutesCovered(m.storeDB, base.Unix()-60, end)
	rvCheck(t, err)
	rvCheck(t, m.storeDB.First(&minute, 1).Error)
	rvCheck(t, m.storeDB.First(&pub, 1).Error)
	rvCheck(t, m.storeDB.Raw("SELECT sum(count) FROM stability_reject_hours WHERE node=?", cloudWatchPreRouteNode).Scan(&stable).Error)
	t.Logf("repair=%d pilot=%d ten_minute_checks=%d customer=%t model=%d governance=%d stability=%d ac_failures=%d", repair, late, repeats, money, minute.ThroughTs, pub.Through, stable, m.acFailures.Load())
	if !capacity || blocked <= 0 || flow.Retired != 2000 || flow.Rescheduled == 0 || repair != 32 || late != 1 || repeats == 0 || !money || minute.ThroughTs != end || pub.Through < end-60 || stable != 12 || m.acFailures.Load() != 0 {
		t.Error("mixed stream evidence incomplete")
	}
}

func wbCheckStreamRules(t *testing.T, m *Monitor) {
	t.Helper()
	var rows []struct {
		Kind, Status string
		Active       int64
	}
	rvCheck(t, m.storeDB.Raw("SELECT r.kind,c.status,(SELECT COUNT(*) FROM ac_event e WHERE e.rule=r.id AND e.status='active') AS active FROM ac_rule r LEFT JOIN ac_source_cursor c ON c.rule=r.id").Scan(&rows).Error)
	if len(rows) != 5 {
		t.Fatal("missing business rules", len(rows))
	}
	for _, row := range rows {
		want := "ok"
		if row.Kind == "token" {
			want = "partial"
		}
		t.Logf("business kind=%s active=%d status=%s", row.Kind, row.Active, row.Status)
		if !m.cfg.AlertCenter.Evaluate {
			if row.Active != 0 || row.Status != "" {
				t.Error("spurious activity while disabled", row)
			}
			continue
		}
		if row.Active == 0 || row.Status != want {
			t.Error("incorrect business evaluation", row)
		}
	}
}
