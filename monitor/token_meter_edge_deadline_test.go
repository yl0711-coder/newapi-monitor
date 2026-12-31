package monitor

import (
	"fmt"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestTokenMeterEvidenceBeforeExpiry(t *testing.T) {
	for _, mode := range []string{"pilot", "verified"} {
		for _, age := range []int64{86400, 86401, 86406} {
			for _, events := range []int{0, 1, 2} {
				t.Run(fmt.Sprintf("%s_%d_%d", mode, age, events), func(t *testing.T) {
					m := tokenMeterTestMonitor(t)
					defer m.Close()
					enableTestNginxEvidence(t, m)
					m.cfg.NginxEvidenceMode = mode
					const epoch = "source-test"
					ctx := t.Context()
					at := time.Now().Truncate(time.Minute).Unix() - 86520
					tm := func(d int64) time.Time { return time.Unix(at+d, 0) }
					tokenMeterAddTestLog(t, m, 1, at, 7, 100, 120, "rv18-late")
					_, err := m.scanTokenMeterPage(ctx, "ingest", tm(60+tokenMeterSealDelay), 500)
					rvCheck(t, err)
					read := func() TokenMeterObservation {
						var o TokenMeterObservation
						rvCheck(t, m.storeDB.Where("source_epoch=? AND log_id=1", epoch).Take(&o).Error)
						return o
					}
					for _, d := range []int64{900, 3600, 3700} {
						tokenMeterDrain(t, m, tm(d))
					}
					initial := read()
					if initial.LinkStatus != "pending" {
						t.Fatal("unexpected initial status", initial.LinkStatus)
					}
					for i := 0; i < events; i++ {
						tokenMeterPutEdge(t, m, "rv18-late", fmt.Sprint("receipt", i), at, int64(8000+i), m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, "identity")
					}
					rvCheck(t, m.wakeTokenMeterEntries(ctx, epoch, tm(86399)))
					queued := read()
					if events > 0 && (queued.WakeReasons&tokenWakeEntry == 0 || queued.NextCheckAt > tm(86399).Unix()) {
						t.Fatal("not woken before expiry", queued.WakeReasons)
					}
					tokenMeterDrain(t, m, tm(age))
					got := read()
					t.Logf("mode=%s incoming=%d ticket_at=86399 ticket=%d run_at=%d outcome=%s remaining=%d next=%d", mode, events, queued.WakeReasons, age, got.LinkStatus, got.WakeReasons, got.NextCheckAt)
					if events == 0 {
						if age > 86400 && got.LinkStatus != "expired" {
							t.Error("expiry control")
						}
						return
					}
					want := map[string]string{"pilot": "pilot", "verified": "linked"}[mode]
					if events == 2 {
						want = "conflict"
					}
					if got.LinkStatus != want || got.WakeReasons != 0 {
						t.Errorf("lost entry wake, wanted %s", want)
					}
				})
			}
		}
	}
}

func TestTokenMeterReceiptClockAndInterruptedReview(t *testing.T) {
	for _, mode := range []string{"pilot", "verified"} {
		t.Run(mode, func(t *testing.T) {
			m := tokenMeterTestMonitor(t)
			enableTestNginxEvidence(t, m)
			m.cfg.NginxEvidenceMode = mode
			m.cfg.NginxEvidencePreviousHMACKeyID = "key-0"
			m.cfg.NginxEvidencePreviousHMACKey = m.cfg.NginxEvidenceHMACKey + "old"
			ctx := t.Context()
			const epoch = "source-test"
			at := time.Now().Truncate(time.Minute).Unix() - 86580
			tm := func(age int64) time.Time { return time.Unix(at+age, 0) }
			for id := int64(1); id <= 4; id++ {
				tokenMeterAddTestLog(t, m, id, at, 7, 100, 120, fmt.Sprint("clock-", id))
			}
			_, err := m.scanTokenMeterPage(ctx, "ingest", tm(60+tokenMeterSealDelay), 500)
			rvCheck(t, err)
			tokenMeterDrain(t, m, tm(3700))
			put := func(id, arrival int64, previous bool) {
				key, value := m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey
				if previous {
					key, value = m.cfg.NginxEvidencePreviousHMACKeyID, m.cfg.NginxEvidencePreviousHMACKey
				}
				ref := fmt.Sprintf("entry-%d-%d", id, arrival)
				tokenMeterPutEdge(t, m, fmt.Sprint("clock-", id), ref, at, 8011, key, value, "identity")
				rvCheck(t, m.nginxEvidenceDB.Model(&NginxRequestEvidence{}).Where("event_id=?", tokenMeterProjectionHash(ref)).Update("received_at", at+arrival).Error)
			}
			put(1, 86397, true)
			rvCheck(t, m.wakeTokenMeterEntries(ctx, epoch, tm(86399)))
			put(1, 86401, false) // Must not manufacture a conflict.
			put(2, 86400, true)
			put(2, 86399, false)
			put(3, 86401, false)
			put(4, 86390, false)
			rvCheck(t, m.wakeTokenMeterEntries(ctx, epoch, tm(86402)))
			rvCheck(t, m.nginxEvidenceDB.Callback().Query().Before("gorm:query").Register("clock:fail", func(tx *gorm.DB) { _ = tx.AddError(fmt.Errorf("isolated read fault")) }))
			_, err = m.assessTokenMeter(ctx, tm(86403))
			rvCheck(t, err)
			var pending int64
			rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Where("(wake_reasons & ?)<>0 AND next_check_at=?", tokenWakeEntry, at+86463).Count(&pending).Error)
			states, err := tokenMeterStates(m.storeDB, epoch)
			rvCheck(t, err)
			if pending != 4 || states["assess"].Through > at {
				t.Fatal("read failure lost review", pending, states["assess"])
			}
			for _, pressure := range []bool{true, false} {
				n, e := m.expireTokenMeterBatch(ctx, at+10, pressure)
				rvCheck(t, e)
				if n != 0 {
					t.Fatal("expired queued evidence")
				}
			}
			m = verify17Restart(t, m)
			rvCheck(t, m.openNginxEvidenceStore())
			tokenMeterDrain(t, m, tm(86463))
			var rows []TokenMeterObservation
			rvCheck(t, m.storeDB.Order("log_id").Find(&rows).Error)
			want := "pilot"
			if mode == "verified" {
				want = "linked"
			}
			if len(rows) != 4 {
				t.Fatal("lost rows")
			}
			for i, status := range []string{want, "conflict", "expired", want} {
				if rows[i].LinkStatus != status || rows[i].WakeReasons != 0 {
					t.Errorf("row=%d status=%s want=%s wake=%d", i+1, rows[i].LinkStatus, status, rows[i].WakeReasons)
				}
			}
			// Verified matches may require another bounded peer dispatch.
			tokenMeterDrain(t, m, tm(86468))
			states, err = tokenMeterStates(m.storeDB, epoch)
			rvCheck(t, err)
			if states["assess"].Through != states["ingest"].Through {
				t.Fatal("did not recover", states["assess"])
			}
		})
	}
}
