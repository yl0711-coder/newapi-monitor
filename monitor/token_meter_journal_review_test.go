package monitor

import (
	"fmt"
	"github.com/gin-gonic/gin"
	"testing"
	"time"
)

func TestTokenMeterRuleAndJournal(t *testing.T) {
	for _, collision := range []bool{false, true} {
		t.Run(fmt.Sprint(collision), func(t *testing.T) {
			m := tokenMeterTestMonitor(t)
			defer m.Close()
			enableTestNginxEvidence(t, m)
			const epoch = "source-test"
			now := time.Now().Truncate(time.Minute)
			at := now.Unix() - tokenMeterObservationRetention + 60
			// A sealed minute is full of already-judged requests.
			for j := 1; j <= 33; j++ {
				tokenMeterAddTestLog(t, m, int64(j), at, 7, 100, 120, fmt.Sprint("evt-", j))
			}
			_, e := m.scanTokenMeterPage(t.Context(), "ingest", time.Unix(at+60+tokenMeterSealDelay, 0), 500)
			rvCheck(t, e)
			tokenMeterDrain(t, m, now.Add(-5*time.Minute))
			tokenMeterDrain(t, m, now.Add(-4*time.Minute))
			var n int64
			db := m.storeDB
			rvCheck(t, db.Table("token_meter_observations").Where("checked_at>0 AND next_check_at=?", int64(1<<63-1)).Count(&n).Error)
			if n != 33 {
				t.Fatal("must start with 33 settled rows", n)
			}
			old := m.tokenMeterRulePolicy(epoch)
			m.cfg.TokenMeterMinInput = 123456
			p := m.tokenMeterRulePolicy(epoch)
			if p.Fingerprint == old.Fingerprint {
				t.Fatal("no policy change")
			}
			assessed, e := m.assessTokenMeter(t.Context(), now.Add(-2*time.Minute))
			rvCheck(t, e)
			if assessed != 32 {
				t.Fatal("wrong first batch", assessed)
			}
			// Pause immediately after successfully scheduling the last chunk, like a worker cancellation.
			s, ok, e := m.claimTokenMeter(t.Context(), TokenMeterState{SourceEpoch: epoch, Task: "assess"})
			rvCheck(t, e)
			if !ok {
				t.Fatal("claim failed")
			}
			more, e := m.advanceTokenMeterRuleChanges(t.Context(), s, p, now.Unix()-60)
			rvCheck(t, e)
			if more {
				t.Fatal("expected end of policy scan")
			}
			m.releaseTokenMeter(t.Context(), s, "assessment_failed")
			type snap struct {
				Marker, Checked, Through, Ingest int64
				Pending                          bool
			}
			read := func() snap {
				states, e := tokenMeterStates(db, epoch)
				rvCheck(t, e)
				var o TokenMeterObservation
				rvCheck(t, db.Where("source_epoch=? AND log_id=33", epoch).Take(&o).Error)
				h := gin.H{}
				rvCheck(t, m.tokenMeterDetectionHealth(db, h, states, epoch, now.Unix()))
				return snap{o.NextCheckAt, o.CheckedAt, states["assess"].Through, states["ingest"].Through, h["rule_policy_recheck_pending"].(bool)}
			}
			before := read()
			if !before.Pending || before.Marker != 2 || before.Through > at {
				t.Fatal("fixture not queued", before)
			}
			end := 32
			if collision {
				end = 33
			}
			for j := 1; j <= end; j++ {
				id := fmt.Sprint("evt-", j)
				tokenMeterPutEdge(t, m, id, "edge-"+id, at, 8000, m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, "identity")
			}
			assessed, e = m.assessTokenMeter(t.Context(), now)
			rvCheck(t, e)
			after := read()
			t.Logf("edge_count=%d assessed=%d before=%+v after=%+v", end, assessed, before, after)
			if assessed != 32 {
				t.Fatal("insufficient contention", assessed)
			}
			if !collision && after.Checked == before.Checked {
				t.Fatal("priority control missing")
			}
			if after.Checked == before.Checked && (!after.Pending || after.Through > at) {
				t.Errorf("rule revision not executed but health or coverage published as complete")
			}
			rvCheck(t, db.Table("token_meter_observations").Where("log_id=33").Count(&n).Error)
			_, e = m.expireTokenMeterBatch(t.Context(), now.Unix()+120-tokenMeterObservationRetention, true)
			rvCheck(t, e)
			var left int64
			rvCheck(t, db.Table("token_meter_observations").Where("log_id=33").Count(&left).Error)
			t.Logf("target before pressure=%d after=%d", n, left)
			if after.Checked == before.Checked && left == 0 {
				t.Error("unprocessed policy target deleted under pressure")
			}
		})
	}
}
