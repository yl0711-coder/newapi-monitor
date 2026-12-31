package monitor

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

// Accelerate the business clock only. Real collection, assessment, expiry,
// publication and HTTP requests keep their ordinary wall-clock budgets.
func TestTokenMeterExtendedRecovery(t *testing.T) {
	dir := os.Getenv("WB_EXTENDED")
	if dir == "" {
		t.Skip("requires a private copy of the full offline week fixture")
	}
	m, base := weekOpenFixture(t, dir)
	if !m.cfg.AlertCenter.Evaluate {
		t.Fatal("requires all workbenches")
	}
	for _, kind := range acKinds() {
		r := acTestRule()
		r.Kind, r.Name = kind, kind
		rvSave(t, m, r, base.Unix()-1800)
	}
	for i := range 32 {
		tokenMeterAddTestLog(t, m, 1000+int64(i), base.Unix()-tokenMeterRepairLookback+int64(i+1), 7, 100, 120, "")
	}
	const scope = "source_epoch='source-test' AND log_id BETWEEN 11800001 AND 11840000"
	for i, set := range []string{"checked_at=0,first_checked_at=0,check_hash='',next_phase=0,next_check_at=created_at+30", "next_phase=3,next_check_at=created_at+86401"} {
		op := "<="
		if i == 1 {
			op = ">"
		}
		q := m.storeDB.Exec("UPDATE token_meter_observations SET link_status='pending',"+set+" WHERE "+scope+" AND log_id"+op+"11820000 AND created_at<?", base.Unix()-86401)
		rvCheck(t, q.Error)
		if q.RowsAffected != 20000 {
			t.Fatal("debt", q.RowsAffected)
		}
	}
	cur := CloudWatchPreRouteCursor{ID: cloudWatchPreRouteCursorID, CoverageFromTs: base.Unix() - 60, ThroughTs: base.Unix() - 60, NextTs: base.Unix() - 60, SemanticsVersion: cloudWatchPreRouteVersion}
	router := gin.New()
	m.registerWorkbenches(router)
	f := tokenMeterWebFixture{m: m, r: gin.New(), root: m.signSession("local-review", roleRoot, time.Now().Unix())}
	m.RegisterRoutes(f.r)
	started := time.Now()
	const minutes = 66
	var queue, remaining int64
	for i := range minutes {
		now := base.Add(time.Duration(i) * time.Minute)
		extendedInputs(t, m, base, now, int64(i))
		wbStreamEvaluate(t.Context(), m, now)
		mixedWorkerTurn(t, m, now, &cur)
		if i%15 == 0 {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			e := m.cleanupTokenMeter(ctx, now)
			cancel()
			rvCheck(t, e)
		}
		for tick := 1; tick < 12; tick++ {
			at := now.Add(time.Duration(tick) * 5 * time.Second)
			if tick == 6 {
				m.runTokenMeterSourceRound(t.Context(), at)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			e := m.runTokenMeterAssessmentRound(ctx, at)
			cancel()
			rvCheck(t, e)
			for _, name := range []string{"assess", "live", "ingest", "repair"} {
				if x := m.tokenMeterLastTiming(name); x != nil {
					if x.Failure != "" {
						t.Fatalf("%s %+v", name, x)
					}
					queue = max(queue, x.QueueUS)
				}
			}
		}
		if i%5 == 0 {
			wbStreamHTTP(t, m, router, &f, base, now)
		}
		m.acEvaluateInputs(t.Context(), now, acLoadSamples(now.Unix()))
		remaining = extendedProgress(t, m, now, started, i, queue, scope)
	}
	checkExtendedCoverage(t, m, &f, base, base.Unix()+60*(minutes-1), remaining, cur)
}

func extendedInputs(t *testing.T, m *Monitor, base, now time.Time, i int64) {
	t.Helper()
	rvCheck(t, wbInsertRange(t.Context(), m, base.Unix()-60, i*60, 60))
	// Use the real formula-delta rule, not injected findings. Send late
	// receipts after the previous minute has already been assessed.
	tokenMeterAddTestLog(t, m, 500000+i, now.Unix()-32, 7, 100, 600000, fmt.Sprintf("risk-%d", i))
	if i == 0 {
		return
	}
	for j := range 6 {
		var rows []NginxRequestEvidence
		for n := range 10 {
			sec := (i-1)*60 + int64(j*10+n)
			req := fmt.Sprint("stream-", sec*796/100+1)
			length := int64(8192 + n)
			e := NginxRequestEvidence{EventID: tokenMeterProjectionHash(req), EventMS: (base.Unix() - 60 + sec) * 1000, ReceivedAt: now.Unix() - 1, Node: "fixture", Route: "/v1/messages", Method: "POST", Status: 200, RequestLength: &length, RequestLengthState: "valid", HMACKeyID: m.cfg.NginxEvidenceHMACKeyID, OneAPIIDHMAC: nginxEvidenceIDHMAC(m.cfg.NginxEvidenceHMACKey, "oneapi-request-id", req)}
			e.ContentEncoding = "identity"
			rows = append(rows, e)
			if sec%60 == 0 {
				e.EventID = tokenMeterProjectionHash(req + "-conflict")
				rows = append(rows, e)
			}
		}
		rvCheck(t, m.nginxEvidenceDB.Transaction(func(tx *gorm.DB) error { return saveNginxEvidenceRows(tx, rows) }))
	}
}

func extendedProgress(t *testing.T, m *Monitor, now, started time.Time, i int, queue int64, scope string) int64 {
	t.Helper()
	var first, repeat int64
	rvCheck(t, m.storeDB.Raw("SELECT count(*) FILTER(WHERE checked_at=0),count(*) FILTER(WHERE checked_at>0) FROM token_meter_observations WHERE "+scope+" AND next_check_at<=?", now.Unix()+55).Row().Scan(&first, &repeat))
	q := acLoadHealth(t, m, now.Add(55*time.Second))
	states, err := tokenMeterStates(m.storeDB, "source-test")
	rvCheck(t, err)
	flow := m.tokenFlow()
	t.Logf("business_min=%d wall_s=%.3f old_first=%d old_repeat=%d queue_max_us=%d counters=%+v live=%d ingest=%d assess=%d repair=%d", i+1, time.Since(started).Seconds(), first, repeat, queue, flow, states["live"].Through, states["ingest"].Through, states["assess"].Through, states["repair"].Through)
	if q.Facts != weekHistory+flow.Added-flow.Retired || states["assess"].Through > states["ingest"].Through || flow.Deferred != 0 {
		t.Fatal("coverage accounting", q)
	}
	return first + repeat
}

func checkExtendedCoverage(t *testing.T, m *Monitor, f *tokenMeterWebFixture, base time.Time, end, remaining int64, cur CloudWatchPreRouteCursor) {
	t.Helper()
	var pilot, conflict, hour, repairs, risk, received, covered, src, active int64
	db := m.storeDB
	rvCheck(t, db.Raw(`SELECT count(*) FILTER(WHERE link_status='pilot'),count(*) FILTER(WHERE link_status='conflict'),count(*) FILTER(WHERE next_phase>=4),count(*) FILTER(WHERE log_id BETWEEN 1000 AND 1031),count(*) FROM token_meter_observations INDEXED BY sqlite_autoindex_token_meter_observations_1 WHERE source_epoch='source-test' AND log_id<10000000 AND checked_at>0`).Row().Scan(&pilot, &conflict, &hour, &repairs, &received))
	rvCheck(t, db.Raw("SELECT count(*) FROM token_meter_findings WHERE source_epoch='source-test' AND log_id BETWEEN 500000 AND 500065 AND risk=1 AND current=1").Scan(&risk).Error)
	rvCheck(t, db.Raw("SELECT count(distinct r.kind) FROM ac_rule r JOIN ac_event e ON r.id=e.rule").Scan(&active).Error)
	rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs").Scan(&src))
	from, to := base.Unix()-60, base.Unix()+240
	rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs WHERE created_at>=? AND created_at<?", from, to).Scan(&covered))
	body := tokenWebJSON(t, f.request(t, "detection/query", f.root, "", gin.H{"source_epoch": "source-test", "from": from, "to": to}, 200))
	summary := tokenObj(body["summary"])
	states, e := tokenMeterStates(db, "source-test")
	rvCheck(t, e)
	t.Logf("source=%d received=%d first_hour=%d conflict=%d pilot=%d real_candidates=%d repairs=%d fixed=%d report=%v complete=%v active_kinds=%d", src, received, hour, conflict, pilot, risk, repairs, covered, summary["observed_results"], summary["source_complete"], active)
	if remaining != 0 || received != src || repairs != 32 || pilot != 65*59 || conflict != 65 || hour < 2000 || risk != 66 || active != 5 || m.acFailures.Load() != 0 || cur.ThroughTs != end || states["live"].Through != end || states["ingest"].Through != end-600 || states["assess"].Through != end-600 || summary["observed_results"] != float64(covered) || summary["source_complete"] != true || summary["unprocessed_requests"] != 0.0 {
		t.Fatal("long window incomplete", remaining, states["assess"])
	}
}
