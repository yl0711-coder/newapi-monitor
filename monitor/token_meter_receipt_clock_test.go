package monitor

import (
	"context"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestTokenMeterRealTurn(t *testing.T) {
	for _, mode := range []string{"pilot", "verified"} {
		t.Run(mode, func(t *testing.T) {
			m := tokenMeterTestMonitor(t)
			defer m.Close()
			enableTestNginxEvidence(t, m)
			m.cfg.NginxEvidenceMode = mode
			boundary := time.Now().Unix() + 2
			at := boundary - tokenEntryLifetime
			tm := func(s int64) time.Time { return time.Unix(at+s, 0) }
			tokenMeterAddTestLog(t, m, 1, at, 7, 100, 120, "rv-real")
			_, err := m.scanTokenMeterPage(t.Context(), "ingest", tm(60+tokenMeterSealDelay), 500)
			rvCheck(t, err)
			tokenMeterDrain(t, m, tm(3700))
			var arrival int64
			// Hold only the first journal read, just as if some other operation held the connection.
			rvCheck(t, m.nginxEvidenceDB.Callback().Row().Before("gorm:row").Register("rv:receipt", func(tx *gorm.DB) {
				if arrival != 0 || !strings.Contains(tx.Statement.SQL.String(), "source_id,generation FROM nginx_evidence_change_clock_v1") {
					return
				}
				time.Sleep(time.Until(time.Unix(boundary+1, 10000000)))
				arrival = time.Now().Unix()
				length := int64(8000)
				e := NginxRequestEvidence{EventID: tokenMeterProjectionHash("live-receipt"), EventMS: at * 1000, Node: "fixture", Route: "/v1/messages", Method: "POST", Status: 200, RequestLength: &length, RequestLengthState: "valid", HMACKeyID: m.cfg.NginxEvidenceHMACKeyID, OneAPIIDHMAC: nginxEvidenceIDHMAC(m.cfg.NginxEvidenceHMACKey, "oneapi-request-id", "rv-real"), ReceivedAt: arrival}
				rvCheck(t, m.nginxEvidenceDB.Create(&e).Error)
			}))
			time.Sleep(time.Until(time.Unix(boundary, 20000000)))
			start := time.Now()
			if start.Unix() != boundary {
				t.Fatal("timer overshot")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			err = m.runTokenMeterAssessmentRound(ctx, start)
			rvCheck(t, err)
			t.Logf("real round: start_age=%d actual_receipt_age=%d wall_ms=%d", start.Unix()-at, arrival-at, time.Since(start).Milliseconds())
			if arrival <= boundary {
				t.Fatal("no recorded late receipt")
			}
			for _, age := range []int64{86465, 86530, 90000, 604900} {
				tokenMeterDrain(t, m, tm(age))
				var o TokenMeterObservation
				rvCheck(t, m.storeDB.Where("log_id=1").Take(&o).Error)
				states, err := tokenMeterStates(m.storeDB, "source-test")
				rvCheck(t, err)
				t.Logf("advance_to_age=%d status=%s wake=%d next_age=%d assess=%d ingest=%d", age, o.LinkStatus, o.WakeReasons, o.NextCheckAt-at, states["assess"].Through-at, states["ingest"].Through-at)
				if o.LinkStatus != "expired" || o.WakeReasons != 0 || states["assess"].Through != states["ingest"].Through {
					t.Errorf("late-only receipt still blocking coverage")
				}
			}
			for _, pressure := range []bool{true, false} {
				n, err := m.expireTokenMeterBatch(t.Context(), at+100, pressure)
				rvCheck(t, err)
				t.Logf("7d cleanup pressure=%v reclaimed=%d", pressure, n)
				if pressure && n != 1 || !pressure && n != 0 {
					t.Fatal("wrong expiry count", n)
				}
			}
		})
	}
}
