package monitor

import (
	"testing"
	"time"
)

func TestTokenMeterReceiptWhileRunning(t *testing.T) {
	for _, mode := range []string{"pilot", "verified"} {
		for _, tc := range []struct {
			label          string
			start, receipt int64
			want           string
		}{
			{"post_late", 86402, 86401, "expired"},
			{"same_turn_late", 86400, 86401, "expired"},
			{"pre_delayed", 86402, 86399, "linked"},
			{"boundary", 86400, 86400, "linked"},
		} {
			t.Run(mode+"_"+tc.label, func(t *testing.T) {
				m := tokenMeterTestMonitor(t)
				defer m.Close()
				enableTestNginxEvidence(t, m)
				m.cfg.NginxEvidenceMode = mode
				at := time.Now().Truncate(time.Minute).Unix() - 86580
				tm := func(s int64) time.Time { return time.Unix(at+s, 0) }
				id := "turn-" + mode + "-" + tc.label
				tokenMeterAddTestLog(t, m, 1, at, 7, 100, 120, id)
				_, err := m.scanTokenMeterPage(t.Context(), "ingest", tm(60+tokenMeterSealDelay), 500)
				rvCheck(t, err)
				tokenMeterDrain(t, m, tm(3700))
				// All batches within a worker turn receive one start time; a later batch
				// may see a receipt already stamped in the following second.
				tokenMeterPutEdge(t, m, id, "receipt", at, 8000, m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, "identity")
				rvCheck(t, m.nginxEvidenceDB.Model(&NginxRequestEvidence{}).Where("event_id=?", tokenMeterProjectionHash("receipt")).Update("received_at", at+tc.receipt).Error)
				var o TokenMeterObservation
				for _, clock := range []int64{tc.start, 86405, 86470, 86540, 86610, 90000, 604900} {
					if clock == tc.start {
						rvCheck(t, m.wakeTokenMeterEntries(t.Context(), "source-test", tm(clock)))
						var ticket TokenMeterObservation
						rvCheck(t, m.storeDB.Where("log_id=1").Take(&ticket).Error)
						if ticket.WakeReasons&tokenWakeEntry == 0 || ticket.tokenEntryTimely() != (tc.receipt <= tokenEntryLifetime) {
							t.Fatal("receipt time lost", ticket.WakeReasons)
						}
					}
					tokenMeterDrain(t, m, tm(clock))
					o = TokenMeterObservation{}
					rvCheck(t, m.storeDB.Where("log_id=1").Take(&o).Error)
					states, err := tokenMeterStates(m.storeDB, "source-test")
					rvCheck(t, err)
					if clock == tc.start && tc.receipt > tokenEntryLifetime && (o.WakeReasons != 0 || o.LinkStatus != "expired") {
						t.Fatal("late-only ticket survived successful read", o.WakeReasons, o.LinkStatus)
					}
					t.Logf("start=%d receipt=%d tick=%d status=%s wake=%d next_age=%d assess=%d ingest=%d", tc.start, tc.receipt, clock, o.LinkStatus, o.WakeReasons, o.NextCheckAt-at, states["assess"].Through-at, states["ingest"].Through-at)
				}
				want := tc.want
				if want == "linked" && mode == "pilot" {
					want = mode
				}
				if o.WakeReasons != 0 || o.LinkStatus != want {
					t.Errorf("stuck after 7 days: want=%s got=%s bits=%d", want, o.LinkStatus, o.WakeReasons)
				}
				states, err := tokenMeterStates(m.storeDB, "source-test")
				rvCheck(t, err)
				if states["assess"].Through != states["ingest"].Through || states["ingest"].Through <= at {
					t.Fatal("coverage still blocked", states["assess"])
				}
				n, err := m.expireTokenMeterBatch(t.Context(), at+604900-tokenMeterObservationRetention, false)
				rvCheck(t, err)
				if n != 1 {
					t.Fatal("scheduled expiry", n)
				}
			})
		}
	}
}
