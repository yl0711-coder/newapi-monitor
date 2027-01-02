package monitor

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestTokenMeterLateReceiptRecovery(t *testing.T) {
	t.Run("wake_plan", tokenMeterReceiptWakePlan)
	for _, mode := range []string{"pilot", "verified"} {
		t.Run(mode, func(t *testing.T) {
			m := tokenMeterTestMonitor(t)
			enableTestNginxEvidence(t, m)
			m.cfg.NginxEvidenceMode = mode
			m.cfg.NginxEvidencePreviousHMACKeyID = "old-key"
			m.cfg.NginxEvidencePreviousHMACKey = m.cfg.NginxEvidenceHMACKey + "old"
			const epoch = "source-test"
			at := time.Now().Truncate(time.Minute).Unix() - 86580
			tm := func(age int64) time.Time { return time.Unix(at+age, 0) }
			for id := int64(1); id <= 3; id++ {
				tokenMeterAddTestLog(t, m, id, at, 7, 100, 120, fmt.Sprint("legacy-", id))
			}
			ctx := t.Context()
			_, err := m.scanTokenMeterPage(ctx, "ingest", tm(60+tokenMeterSealDelay), 500)
			rvCheck(t, err)
			tokenMeterDrain(t, m, tm(3700))
			put := func(id, received int64, previous bool) {
				k, v := m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey
				if previous {
					k, v = m.cfg.NginxEvidencePreviousHMACKeyID, m.cfg.NginxEvidencePreviousHMACKey
				}
				event := fmt.Sprintf("witness-%d-%d", id, received)
				tokenMeterPutEdge(t, m, fmt.Sprint("legacy-", id), event, at, 8000, k, v, "identity")
				rvCheck(t, m.nginxEvidenceDB.Model(&NginxRequestEvidence{}).Where("event_id=?", tokenMeterProjectionHash(event)).Update("received_at", received).Error)
			}
			put(1, at+86401, false)
			put(2, at+86401, false)
			put(2, at+86400, true)
			put(3, 0, false)
			rvCheck(t, m.wakeTokenMeterEntries(ctx, epoch, tm(86400)))
			// A pre-fix database can already have the stale "timely" bit
			// and a retry from a failed read. The journal has advanced.
			rvCheck(t, m.storeDB.Exec("UPDATE token_meter_observations SET wake_reasons=?, next_check_at=? WHERE source_epoch=? AND log_id=1", tokenWakeEntry|tokenWakeBeforeExpiry|tokenWakeReadRetry, at+86405, epoch).Error)
			rvCheck(t, m.nginxEvidenceDB.Callback().Query().Before("gorm:query").Register("receipt:offline", func(tx *gorm.DB) { _ = tx.AddError(errors.New("isolated read failure")) }))
			_, err = m.assessTokenMeter(ctx, tm(86405))
			rvCheck(t, err)
			var pending int64
			rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Where("wake_reasons & ? = ? AND next_check_at=?", tokenWakeEntry|tokenWakeReadRetry, tokenWakeEntry|tokenWakeReadRetry, at+86465).Count(&pending).Error)
			states, err := tokenMeterStates(m.storeDB, epoch)
			rvCheck(t, err)
			if pending != 3 || states["assess"].Through > at {
				t.Fatal("failed reads released pending evidence", pending, states)
			}
			for _, pressure := range []bool{true, false} {
				n, err := m.expireTokenMeterBatch(ctx, at+100, pressure)
				rvCheck(t, err)
				if n != 0 {
					t.Fatal("pending evidence expired", n)
				}
			}
			m = verify17Restart(t, m)
			rvCheck(t, m.openNginxEvidenceStore())
			tokenMeterDrain(t, m, tm(86465))
			tokenMeterDrain(t, m, tm(86470))
			var rows []TokenMeterObservation
			rvCheck(t, m.storeDB.Order("log_id").Find(&rows).Error)
			if len(rows) != 3 {
				t.Fatal("missing observations")
			}
			want := "pilot"
			if mode == "verified" {
				want = "linked"
			}
			for i, status := range []string{"expired", want, want} {
				o := rows[i]
				if o.LinkStatus != status || o.WakeReasons != 0 || o.NextCheckAt <= at+604900 {
					t.Errorf("row %d expected %s, got %s wake=%d next=%d", o.LogID, status, o.LinkStatus, o.WakeReasons, o.NextCheckAt)
				}
			}
			states, err = tokenMeterStates(m.storeDB, epoch)
			rvCheck(t, err)
			if states["assess"].Through != states["ingest"].Through || states["assess"].Through <= at {
				t.Fatal("stale coverage after retry", states)
			}
			n, err := m.expireTokenMeterBatch(ctx, tm(604900).Unix()-tokenMeterObservationRetention, false)
			rvCheck(t, err)
			if n != 3 {
				t.Fatal("scheduled cleanup", n)
			}
		})
	}
}

func tokenMeterReceiptWakePlan(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	db := m.storeDB
	const now int64 = 90000
	receipts := [][3]any{{"k", "a", now + 1}, {"old", "b", now - 1}}
	var details []struct{ Detail string }
	rvCheck(t, db.Raw("EXPLAIN QUERY PLAN "+tokenEntryWakeSQL, tokenMeterProjectionJSON(receipts), "one", "one", tokenWakeEntry, tokenEntryLifetime, tokenWakeBeforeExpiry, tokenEntryLifetime, now, tokenWakeLateReceipt, now).Scan(&details).Error)
	plan := fmt.Sprint(details)
	t.Log(plan)
	for _, index := range []string{"idx_tm_obs_request (key_id=? AND request_hmac=?)", "idx_tm_obs_previous (previous_key_id=? AND previous_hmac=?)", "INTEGER PRIMARY KEY (rowid=?)"} {
		if !strings.Contains(plan, index) {
			t.Fatal("missing indexed lookup", index)
		}
	}
	rvCheck(t, db.Exec(`INSERT INTO token_meter_observations(source_epoch,log_id,created_at,key_id,request_hmac,previous_key_id,previous_hmac,next_check_at) VALUES
        ('one',1,3600,'k','a','','',90005),('one',2,3601,'k','a','','',90005),
        ('one',3,3600,'k','a','old','b',2),('two',4,3600,'k','a','old','b',90005)`).Error)
	rvCheck(t, tokenEntryWake(db, "one", now, receipts))
	var rows []TokenMeterObservation
	rvCheck(t, db.Order("log_id").Find(&rows).Error)
	if len(rows) != 4 {
		t.Fatal("missing identities")
	}
	for i, want := range []int64{tokenWakeEntry | tokenWakeLateReceipt, tokenWakeEntry | tokenWakeBeforeExpiry, tokenWakeEntry | tokenWakeBeforeExpiry, 0} {
		o := rows[i]
		if o.WakeReasons != want || o.WorkVersion != []int64{1, 1, 1, 0}[i] || o.NextCheckAt != []int64{now, now, 2, 90005}[i] {
			t.Errorf("id=%d bits=%d version=%d next=%d", o.LogID, o.WakeReasons, o.WorkVersion, o.NextCheckAt)
		}
	}
}
