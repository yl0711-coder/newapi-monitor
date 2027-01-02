package monitor

import (
	"context"
	"fmt"
	"github.com/gin-gonic/gin"
	"os"
	"testing"
	"time"
)

func TestTokenMeterPilotFlow(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	enableTestNginxEvidence(t, m)
	m.cfg.NginxEvidenceMode = "pilot"
	now := time.Now().Truncate(time.Minute)
	at := now.Unix() - 120
	for i, key := range []string{"one", "two", "", "later"} {
		tokenMeterAddTestLog(t, m, int64(i+1), at, 7, 100, 120, key)
	}
	put := func(key, ref string) {
		tokenMeterPutEdge(t, m, key, ref, at, 8000, m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, "identity")
	}
	put("one", "a")
	put("two", "b")
	put("two", "c")
	_, err := m.scanTokenMeterPage(t.Context(), "live", now, 500)
	rvCheck(t, err)
	checkPending := func(first, pending int64) {
		h := gin.H{}
		rvCheck(t, m.tokenMeterIngestHealth(m.storeDB, h, nil, "source-test", now.Unix()))
		counts := h["entry_outcomes"].(gin.H)
		if counts["pending_no_check"] != first || counts["pending_checked"] != pending || counts["pending_including_unassessed"] != first+pending {
			t.Fatal(counts)
		}
	}
	checkPending(4, 0)
	tokenMeterDrain(t, m, now)
	checkPending(0, 1)
	var rows []TokenMeterObservation
	rvCheck(t, m.storeDB.Order("log_id").Find(&rows).Error)
	for i, want := range []string{"pilot", "conflict", "identity_unavailable", "pending"} {
		if len(rows) != 4 || rows[i].LinkStatus != want {
			t.Fatal(i, want)
		}
	}
	if rows[3].NextCheckAt != at+300 {
		t.Fatal("empty lookup scheduled every minute", rows[3].NextCheckAt-at)
	}
	tokenMeterDrain(t, m, now.Add(60*time.Second))
	put("later", "d")
	tokenMeterDrain(t, m, now.Add(61*time.Second))
	checkPending(0, 0)
	f := m.tokenFlow()
	if f.First != 4 || f.Rechecked != 1 || f.Added != 4 || f.Rescheduled != 1 {
		t.Fatal(f)
	}
	var o TokenMeterObservation
	rvCheck(t, m.storeDB.Where("log_id=4").Take(&o).Error)
	if o.LinkStatus != "pilot" {
		t.Fatal("journal missed late pilot evidence")
	}
	t.Logf("pilot=2 conflict=1 missing=1 pending=1->0 flow=%+v", f)
}

// Replay the measured five-minute volumes and a synthetic burst. Clock time
// is advanced only at worker boundaries, never by setting a database cursor.
func TestTokenMeterSustainedPilot(t *testing.T) {
	if os.Getenv("TM_SUSTAIN") != "yes" {
		t.Skip("isolated five-second worker replay")
	}
	m := tokenMeterTestMonitor(t)
	enableTestNginxEvidence(t, m)
	m.cfg.NginxEvidenceMode = "pilot"
	base := time.Now().Truncate(time.Minute).Add(-2 * time.Hour)
	m.cfg.SessionSecret = randomSecret()
	f := tokenMeterWebFixture{m: m, r: gin.New(), admin: m.signSession("local-admin", roleAdmin, time.Now().Unix())}
	m.RegisterRoutes(f.r)
	var id, prior int64
	start := time.Now()
	// Long mode overlaps a full hour of first checks with the 5, 10
	// and 60 minute rechecks. Then drain only already scheduled work.
	minutes := 18
	if os.Getenv("TM_OVERLAP") == "yes" {
		minutes = 70
	}
	for minute := range minutes + 62 {
		now := base.Add(time.Duration(minute) * time.Minute)
		n := 0
		switch {
		case minute < 5:
			n = 205
			if minute == 4 {
				n += 3
			}
		case minute < 10:
			n = 400
		case minute < 15:
			n = 480
		case minute == 15:
			n = 960
		case minute < minutes:
			n = 480
		}
		if n > 0 {
			tx, err := m.prodDB.Begin()
			rvCheck(t, err)
			for i := range n {
				id++
				_, err = tx.Exec("INSERT INTO logs VALUES(?,?,2,42,7,'model-a','group-a',100,10,120,0,?,?)", id, now.Unix()-60+int64(i*60/n), fmt.Sprint("local-", id), tokenMeterPriceFixture)
				rvCheck(t, err)
			}
			rvCheck(t, tx.Commit())
		}
		tick := time.Now()
		for i := range 12 {
			at := now.Add(time.Duration(i*5) * time.Second)
			if i%6 == 0 {
				m.runTokenMeterSourceRound(t.Context(), at)
			}
			c, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			err := m.runTokenMeterAssessmentRound(c, at)
			cancel()
			rvCheck(t, err)
		}
		q := acLoadHealth(t, m, now.Add(55*time.Second))
		delta := q.First + q.Repeat - prior
		prior += delta
		t.Logf("minute=%d input=%d committed=%+v due_net=%d wall=%v", minute, n, m.tokenFlow(), delta, time.Since(tick))
		if time.Since(tick) >= time.Minute {
			t.Fatal("minute throughput exceeded")
		}
	}
	flow := m.tokenFlow()
	if flow.Added != id || flow.First != id || flow.Rechecked != id*3 || prior != 0 {
		t.Fatal(flow, id, prior)
	}
	for _, window := range []struct{ offset, n int64 }{{0, 1028}, {5, 2000}} {
		at := base.Unix() - 60 + window.offset*60
		for range 2 {
			body := tokenWebJSON(t, f.request(t, "detection/query", f.admin, "", gin.H{"source_epoch": "source-test", "from": at, "to": at + 300}, 200))
			s := tokenObj(body["summary"])
			t.Logf("window=%d n=%d complete=%v unprocessed=%v insufficient=%v updates=%v candidates=%v", at, window.n, s["source_complete"], s["unprocessed_requests"], s["insufficient_requests"], s["update_pending_requests"], s["candidate_requests"])
			if s["source_complete"] != true || s["insufficient_requests"] != float64(window.n) || s["candidate_requests"] != 0.0 || s["unprocessed_requests"] != 0.0 || s["update_pending_requests"] != 0.0 {
				t.Fatal("window accounting")
			}
		}
	}
	t.Log("total wall", time.Since(start))
}
