package monitor

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// Separate from the capacity guard: the stream must actually catch up here.
// The clock offset applies equally to producer, readers, cleanup and reports.
const recoveryMinutes = 32
const recoveryMissing = 1800 * 796 / 100

func weekRecovery(t *testing.T, dir string) {
	m, origin := weekOpenFixture(t, dir)
	base := origin.Add(30 * time.Minute)
	c := &m.cfg
	c.BackgroundSourceMinStartIntervalMS = 2000
	c.StoreBackupRetention = 2
	_, err := m.scanTokenMeterPage(t.Context(), "ingest", origin.Add(-time.Minute), 500)
	rvCheck(t, err)
	for i := range 2 {
		recoveryExpiry(t, m, origin.Add(time.Duration(i)*15*time.Minute), i*15-30)
	}
	weekSeedDebt(t, m, base)
	recoverySource(t, m, base)
	for _, kind := range acKinds() {
		r := acTestRule()
		r.Name, r.Kind = kind, kind
		saveLoadRule(t, m, r, base.Unix()-1800)
	}
	tokenMeterPutEdge(t, m, "stream-1", "edge-1", base.Unix()-60, 8000, c.NginxEvidenceHMACKeyID, c.NginxEvidenceHMACKey, "identity")
	defer tokenMeterChannelProbe(t, m)()
	router := gin.New()
	m.registerWorkbenches(router)
	f := tokenMeterWebFixture{m: m, r: gin.New(), root: m.signSession("local-review", roleRoot, time.Now().Unix())}
	m.RegisterRoutes(f.r)
	cur := CloudWatchPreRouteCursor{ID: cloudWatchPreRouteCursorID, CoverageFromTs: base.Unix() - 60, ThroughTs: base.Unix() - 60, NextTs: base.Unix() - 60, SemanticsVersion: cloudWatchPreRouteVersion}
	t.Logf("rows=%d base=%d backlog=%d cgroup=%s cap=%d evaluation=%v", weekHistory, base.Unix(), recoveryMissing, weekLimit(), c.TokenMeterMaxObservations, c.AlertCenter.Evaluate)
	ctx, cancel := context.WithCancel(t.Context())
	start := time.Now()
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := weekProducer(ctx, m, base, start, recoveryMinutes); err != nil {
			t.Error(err)
		}
	})
	wg.Go(func() { recoveryReader(ctx, t, m, base, start) })
	wg.Go(func() { recoveryAssessor(ctx, t, m, base, start) })
	defer func() { cancel(); wg.Wait() }()
	var progress recoveryProgress
	var backup sync.WaitGroup
	defer backup.Wait()
	for i := range recoveryMinutes {
		now := base.Add(time.Duration(i) * time.Minute)
		if i == 8 {
			backup.Go(func() { recoveryBackup(t, m) })
		}
		rvCheck(t, m.tokenMeterStore().Create(&TokenMeterFinding{SourceEpoch: "source-test", UserID: 7, LogID: 9000000 + int64(i), Revision: 1, Current: true, Risk: true, Severity: "high", PublishedAt: now.Unix(), OccurredAt: now.Unix() - 20, RulesJSON: "[]"}).Error)
		wbStreamEvaluate(t.Context(), m, now)
		t.Run(fmt.Sprintf("shared-%d", i), func(t *testing.T) { runMixedTurn(t, m, now, &cur, false) })
		if i%15 == 0 {
			recoveryExpiry(t, m, now, i)
		}
		t.Run(fmt.Sprintf("api-%d", i), func(t *testing.T) { wbStreamHTTP(t, m, router, &f, base, now) })
		time.Sleep(time.Until(start.Add(time.Duration(i*60+56) * time.Second)))
		// The first rule scan can legitimately precede the new seal. As
		// in the live worker, revisit this minute after collection.
		m.acEvaluateInputs(t.Context(), now.Add(55*time.Second), acLoadSamples(now.Unix()))
		progress.observe(t, m, cur, base, now, start, i)
		time.Sleep(time.Until(start.Add(time.Duration((i+1)*60) * time.Second)))
	}
	cancel()
	wg.Wait()
	weekCheckDebt(t, m, recoveryMinutes-1, base)
	progress.verify(t, m, base, cur)
	weekReconcile(t, m, &f, base)
	t.Logf("wall=%v", time.Since(start))
}

func recoverySource(t *testing.T, m *Monitor, base time.Time) {
	_, err := m.prodDB.Exec("PRAGMA journal_mode=WAL")
	rvCheck(t, err)
	for i := range 32 {
		tokenMeterAddTestLog(t, m, 1000+int64(i), base.Unix()-tokenMeterRepairLookback+int64(i+1), 7, 100, 120, "")
	}
	_, err = m.prodDB.Exec("WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i+1<?) INSERT INTO logs SELECT 1000000+i,?+i*100/796,2,42,7,'model-a','group-a',100,10,120,0,'history-'||i,? FROM n", recoveryMissing, base.Unix()-1860, tokenMeterPriceFixture)
	rvCheck(t, err)
	rvCheck(t, wbInsertRange(t.Context(), m, base.Unix()-60, 0, 60))
	// Delay real row fetches. Keep writes and the composite source index.
	_, err = m.prodDB.Exec("ALTER TABLE logs RENAME TO history_source; CREATE VIEW logs AS SELECT id,created_at,type,user_id,channel_id,CASE WHEN id%5=0 THEN tm_test_delayed_model(model_name) ELSE model_name END model_name,`group`,prompt_tokens,completion_tokens,quota,is_stream,request_id,other FROM history_source; CREATE TRIGGER feed INSTEAD OF INSERT ON logs BEGIN INSERT INTO history_source VALUES(new.id,new.created_at,new.type,new.user_id,new.channel_id,new.model_name,new.`group`,new.prompt_tokens,new.completion_tokens,new.quota,new.is_stream,new.request_id,new.other); END")
	rvCheck(t, err)
}

func recoveryReader(ctx context.Context, t *testing.T, m *Monitor, base, start time.Time) {
	for ctx.Err() == nil {
		began := time.Now()
		m.runTokenMeterSourceRound(ctx, base.Add(began.Sub(start)))
		for _, task := range []string{"recent", "live", "ingest", "repair"} {
			if s := m.tokenMeterLastTiming(task); s != nil && s.ObservedAt >= began.Unix() {
				t.Logf("lane=%s elapsed_s=%.1f phase=%s status=%s error=%s limit=%d rows=%d wait_us=%d read_us=%d queue_us=%d commit_us=%d lag=%d", task, time.Since(start).Seconds(), m.tokenBackupPhase(), s.Status, s.Failure, s.PageLimit, s.Rows, s.WaitUS, s.SourceSQLUS, s.QueueUS, s.WriteUS, s.LagSeconds)
				if s.Failure != "" && ctx.Err() == nil {
					t.Errorf("source %+v", s)
				}
			}
		}
		if !waitSourceLifecycle(ctx, m.tokenSourceInterval(began)-time.Since(began)) {
			return
		}
	}
}

func recoveryAssessor(ctx context.Context, t *testing.T, m *Monitor, base, start time.Time) {
	for ctx.Err() == nil {
		began := time.Now()
		work, stop := context.WithTimeout(ctx, 5*time.Second)
		err := m.runTokenMeterAssessmentRound(work, base.Add(began.Sub(start)))
		stop()
		if err != nil && ctx.Err() == nil {
			t.Errorf("assessment %v", err)
		}
		if !waitSourceLifecycle(ctx, max(250*time.Millisecond, 5*time.Second-time.Since(began))) {
			return
		}
	}
}

func recoveryExpiry(t *testing.T, m *Monitor, now time.Time, i int) {
	ctx, stop := context.WithTimeout(t.Context(), 25*time.Second)
	defer stop()
	before := m.tokenFlow()
	start := time.Now()
	err := m.cleanupTokenMeter(ctx, now)
	n := m.tokenFlow().Retired - before.Retired
	t.Logf("expiry minute=%d retired=%d elapsed=%s rate=%.2f error=%v", i, n, time.Since(start), float64(n)/time.Since(start).Seconds(), err)
	rvCheck(t, err)
	if n != 7164 {
		t.Errorf("expiry expected 7164 got %d", n)
	}
}

type recoveryProgress struct{ last, drops, recent, caught, maxLag int64 }

func (p *recoveryProgress) observe(t *testing.T, m *Monitor, cur CloudWatchPreRouteCursor, base, now, start time.Time, i int) {
	q := acLoadHealth(t, m, now.Add(55*time.Second))
	states, err := tokenMeterStates(m.tokenMeterStore(), "source-test")
	rvCheck(t, err)
	f := m.tokenFlow()
	var src, local, history, repair, expired int64
	rvCheck(t, m.prodDB.QueryRow("SELECT COUNT(*) FROM logs WHERE created_at<?", now.Unix()).Scan(&src))
	rvCheck(t, m.tokenMeterStore().Raw("SELECT COUNT(*),COUNT(*) FILTER(WHERE log_id>=1000000),COUNT(*) FILTER(WHERE log_id BETWEEN 1000 AND 1031) FROM token_meter_observations INDEXED BY sqlite_autoindex_token_meter_observations_1 WHERE source_epoch='source-test' AND log_id<10000000").Row().Scan(&local, &history, &repair))
	rvCheck(t, m.tokenMeterStore().Raw("SELECT COUNT(*) FROM token_meter_observations INDEXED BY idx_tm_obs_time WHERE created_at<?", now.Unix()-tokenMeterObservationRetention).Scan(&expired).Error)
	want := int64((i+1)*60*796/100 + recoveryMissing + 32)
	if i >= 3 {
		want += weekSurge
	}
	live, tail, ingest, assess := states["live"].Through, states["recent"].Through, states["ingest"].Through, states["assess"].Through
	lag := now.Unix() - max(live, tail)
	p.maxLag = max(p.maxLag, lag)
	if tail >= base.Unix() {
		p.recent++
	}
	if history > p.last {
		p.drops++
	}
	if live == now.Unix() && ingest == now.Unix()-600 && local == src {
		p.caught++
	}
	p.last = history
	wal := m.tokenWALSize()
	t.Logf("minute=%d seconds=%.2f target=%d sealed=%d added=%d remaining=%d history_left=%d repaired=%d first=%d repeat=%d retired=%d expired=%d first_due=%d repeat_due=%d stock=%d recent=%d live=%d complete=%d assess=%d repair=%d lag=%d wal=%d", i, time.Since(start).Seconds(), now.Unix(), src, local, src-local, recoveryMissing-history, repair, f.First, f.Rechecked, f.Retired, expired, q.First, q.Repeat, q.Facts, tail, live, ingest, assess, states["repair"].Through, lag, wal)
	acLogMemory(t, i, m)
	if src != want || local != f.Added || local > src || q.Facts != weekHistory+local-f.Retired || q.Facts > int64(m.cfg.TokenMeterMaxObservations) || assess > ingest || ingest > now.Unix()-600 || lag < 0 || lag > 60 || cur.ThroughTs != now.Unix() || i%15 == 0 && expired != 0 {
		t.Error("invalid progress", want, f)
	}
	if i >= recoveryMinutes-2 && (src != local || history != recoveryMissing || repair != 32 || live != now.Unix() || assess != now.Unix()-600 || q.First+q.Repeat > 500) {
		t.Error("did not recover", q)
	}
}

func (p *recoveryProgress) verify(t *testing.T, m *Monitor, base time.Time, cur CloudWatchPreRouteCursor) {
	end := base.Unix() + (recoveryMinutes-1)*60
	var pub GroupGovernanceRealtimePublication
	var mins GroupGovernanceMinuteCoverage
	var stable, active, first, repeat, eligible, pilot int64
	rvCheck(t, m.storeDB.First(&pub, 1).Error)
	rvCheck(t, m.storeDB.First(&mins, 1).Error)
	rvCheck(t, m.storeDB.Raw("SELECT sum(count) FROM stability_reject_hours WHERE node=?", cloudWatchPreRouteNode).Scan(&stable).Error)
	money, err := customerMoneyMinutesCovered(m.storeDB, base.Unix()-60, end)
	rvCheck(t, err)
	var rules []struct {
		Kind, Status string
		Active       int64
	}
	rvCheck(t, m.storeDB.Raw("SELECT r.kind,c.status,(SELECT COUNT(*) FROM ac_event e WHERE e.rule=r.id AND e.status='active') AS active FROM ac_rule r LEFT JOIN ac_source_cursor c ON c.rule=r.id").Scan(&rules).Error)
	t.Logf("alert sources=%+v", rules)
	rvCheck(t, m.storeDB.Raw("SELECT COUNT(DISTINCT r.kind) FROM ac_rule r JOIN ac_event e ON r.id=e.rule JOIN ac_source_cursor c ON c.rule=r.id WHERE e.status='active' AND c.status='ok'").Scan(&active).Error)
	rvCheck(t, m.tokenMeterStore().Raw("SELECT COUNT(*) FILTER(WHERE first_checked_at>0),COUNT(*) FILTER(WHERE next_phase>=3 AND created_at<?),COUNT(*) FILTER(WHERE created_at<?),COUNT(*) FILTER(WHERE link_status='pilot') FROM token_meter_observations INDEXED BY sqlite_autoindex_token_meter_observations_1 WHERE source_epoch='source-test' AND log_id<10000000", end-600, end-600).Row().Scan(&first, &repeat, &eligible, &pilot))
	f := m.tokenFlow()
	t.Logf("progress=%+v first_new=%d ten_min=%d eligible=%d pilot=%d flow=%+v customer=%v model=%d governance=%d stable=%d active=%d errors=%d", p, first, repeat, eligible, pilot, f, money, mins.ThroughTs, pub.Through, stable, active, m.acFailures.Load())
	if p.drops < 2 || p.recent < 2 || p.caught < 2 || f.Retired != 5*7164 || first != f.Added || repeat != eligible || eligible < 20000 || pilot != 1 || f.Rechecked < recoveryMinutes*60*25 {
		t.Error("incomplete recovery")
	}
	if !money || mins.ThroughTs != end || cur.ThroughTs != end || pub.Through < end-60 || stable != recoveryMinutes || m.acFailures.Load() != 0 || m.cfg.AlertCenter.Evaluate && active != 5 || !m.cfg.AlertCenter.Evaluate && active != 0 {
		t.Error("shared coverage")
	}
}

func recoveryBackup(t *testing.T, m *Monitor) {
	ctx, stop := context.WithTimeout(t.Context(), 600*time.Second)
	defer stop()
	start := time.Now()
	file, err := m.createStoreBackupSet(ctx, start, true, true)
	t.Logf("snapshot wall=%s err=%v", time.Since(start), err)
	if err != nil {
		t.Error(err)
		return
	}
	dir := filepath.Join(t.TempDir(), "restore")
	start = time.Now()
	err = RestoreStoreBackupSet(t.Context(), file, dir, "week.db", "facts.db")
	t.Logf("restore wall=%s split=%t err=%v", time.Since(start), m.tokenMeterDB != nil, err)
	if err != nil {
		t.Error(err)
		return
	}
	name := "week.db"
	if m.tokenMeterDB != nil {
		name = tokenMeterStoreFile
		for _, member := range []string{"week.db", "facts.db", name} {
			if info, e := os.Stat(filepath.Join(dir, member)); e != nil || info.Size() == 0 {
				t.Errorf("restore missing %s: %v", member, e)
				return
			}
		}
	}
	db, err := sql.Open("sqlite", filepath.Join(dir, name)+"?mode=ro&immutable=1")
	if err != nil {
		t.Error(err)
		return
	}
	defer db.Close()
	var health, reports, ingest, checked int64
	err = db.QueryRow("SELECT (SELECT sum(n) FROM token_meter_health_counts),(SELECT sum(n) FROM token_meter_observation_counts),(SELECT through FROM token_meter_states WHERE task='ingest'),(SELECT through FROM token_meter_states WHERE task='assess')").Scan(&health, &reports, &ingest, &checked)
	t.Logf("restore health=%d report=%d ingest=%d checked=%d", health, reports, ingest, checked)
	if err != nil || health < 4700000 || health != reports || checked > ingest || checked <= 0 {
		t.Error("restored inventory", err)
	}
}
