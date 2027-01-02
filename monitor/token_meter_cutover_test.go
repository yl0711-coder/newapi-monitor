package monitor

import (
	"fmt"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestTokenMeterEdgeCutoverQueue(t *testing.T) {
	for _, count := range []int{32, 33} {
		for _, role := range []string{"pilot", "verified"} {
			for _, delay := range []int64{1, 5} {
				t.Run(fmt.Sprintf("%s_rows%d_delay%d", role, count, delay), func(t *testing.T) {
					m := tokenMeterTestMonitor(t)
					defer m.Close()
					enableTestNginxEvidence(t, m)
					m.cfg.NginxEvidenceMode = role
					const epoch = "source-test"
					ctx := t.Context()
					db := m.storeDB
					at := time.Now().Truncate(time.Minute).Unix() - 86580
					tm := func(dt int64) time.Time { return time.Unix(at+dt, 0) }
					for j := 1; j <= count; j++ {
						tokenMeterAddTestLog(t, m, int64(j), at, 7, 100, 120, fmt.Sprint("rv-", j))
					}
					_, err := m.scanTokenMeterPage(ctx, "ingest", tm(60+tokenMeterSealDelay), 500)
					rvCheck(t, err)
					for _, age := range []int64{900, 3600, 3700} {
						tokenMeterDrain(t, m, tm(age))
					}
					for j := 1; j <= count; j++ {
						tokenMeterPutEdge(t, m, fmt.Sprint("rv-", j), fmt.Sprint("rv-e-", j), at, 8000, m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, "identity")
					}
					n, err := m.assessTokenMeter(ctx, tm(86399))
					rvCheck(t, err)
					if n != 32 {
						t.Fatal("first batch", n)
					}
					read := func() TokenMeterObservation {
						var o TokenMeterObservation
						rvCheck(t, db.Where("source_epoch=? AND log_id=?", epoch, count).Take(&o).Error)
						return o
					}
					queued := read()
					if count == 33 && (queued.WakeReasons&tokenWakeEntry == 0 || queued.NextCheckAt > at+86399) {
						t.Fatal("not queued")
					}
					tokenMeterDrain(t, m, tm(86399+delay))
					after := read()
					var actual int64
					want := "pilot"
					if role == "verified" {
						want = "linked"
					}
					rvCheck(t, db.Model(&TokenMeterObservation{}).Where("source_epoch=? AND link_status=?", epoch, want).Count(&actual).Error)
					states, err := tokenMeterStates(db, epoch)
					rvCheck(t, err)
					h := gin.H{}
					rvCheck(t, m.tokenMeterDetectionHealth(db, h, states, epoch, at+86399+delay))
					t.Logf("available=%d first_batch=%d previously_queued_last=%d second_age=%d linked=%d last=%s remaining_bits=%d pending=%v", count, n, queued.WakeReasons, 86399+delay, actual, after.LinkStatus, after.WakeReasons, h["pending_sample_count"])
					if actual != int64(count) {
						t.Error("entry was known and queued before expiry but ignored")
					}
				})
			}
		}
	}
}
