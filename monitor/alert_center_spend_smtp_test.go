package monitor

import (
	"context"
	"errors"
	"testing"
	"time"
)

func checkAlertCenterSpendRevisionSMTP(t *testing.T) {
	for _, mode := range []string{"normal", "change_lease", "corrected_twice", "lost_after_data", "startup_disabled_then_canceled", "record_only_then_canceled", "historical_then_canceled"} {
		t.Run(mode, func(t *testing.T) {
			m, _ := wbFixture(t)
			chSeedCompany(t, m, "company-17", 17)
			day := time.Date(2026, 12, 17, 0, 0, 0, 0, cstLocation).Unix()
			ts := day + 10*3600
			for i := 0; i < 14; i++ {
				d := day - int64(i)*86400
				end := d + 86400
				if i == 0 {
					end = ts
				}
				rvCheck(t, m.storeDB.Create(&CustomerHealthMoneyDay{UserID: 17, DayTs: d, Version: customerMoneyVersion, ThroughTs: end, CheckedAt: ts}).Error)
				if i > 0 {
					rvCheck(t, m.storeDB.Create(&CustomerHealthMoneyBucket{UserID: 17, BucketTs: d + 900, SpendQuota: 100 * quotaPerUSD}).Error)
				}
			}
			r := rvMail(t, m, "spend", ts, 465)
			r.Confirm = 2
			r.Recovery = true
			r = rvSave(t, m, r, ts-120)
			var minutes []int64
			var at int64
			m.acSender = func(ctx context.Context, _ AlertConfig, subject, body, id string) error {
				cfg, opt, received := acSMTPFixture(t, "success")
				err := sendSMTP(ctx, cfg, subject, body, id, opt)
				if err != nil {
					t.Errorf("fixture %v", err)
					return err
				}
				if <-received == "" {
					t.Fatal("no data")
				}
				minutes = append(minutes, at)
				if mode == "lost_after_data" {
					return errors.New("simulated lost acknowledgement after accepted data")
				}
				return nil
			}
			late := mode == "startup_disabled_then_canceled" || mode == "record_only_then_canceled" || mode == "historical_then_canceled"
			twice := mode == "corrected_twice" || mode == "lost_after_data"
			for _, minute := range []int64{1, 15, 16, 17, 30, 45, 60, 75} {
				at = minute
				now := time.Unix(ts+minute*60, 0).Add(customerHealthSourceFinalizeDelay)
				chSeedCompleteTodaySource(t, m, now)
				rvCheck(t, m.storeDB.Model(&CustomerHealthMoneyDay{}).Where("user_id=? AND day_ts=?", 17, day).Update("through_ts", ts+(minute/15)*900).Error)
				if late && minute == 15 || twice && minute == 16 {
					rvCheck(t, m.storeDB.Create(&CustomerHealthMoneyBucket{UserID: 17, BucketTs: ts, SpendQuota: 100 * quotaPerUSD}).Error)
				}
				if late && minute == 16 || twice && minute == 17 {
					rvCheck(t, m.storeDB.Model(&CustomerHealthMoneyBucket{}).Where("user_id=? AND bucket_ts=?", 17, ts).Update("spend_quota", 0).Error)
				}
				if mode == "startup_disabled_then_canceled" {
					m.cfg.AlertCenter.Notify = minute != 16
				}
				if mode == "record_only_then_canceled" && (minute == 16 || minute == 17) {
					r.Notify = minute != 16
					r = rvSave(t, m, r, now.Unix()-1)
				}
				b := m.evaluateRule(t.Context(), r, acCursor{}, now, &acInputs{}, true)
				if len(b.Facts) != 1 || b.Facts[0].Unknown || b.Facts[0].Hit == (late && minute == 15 || twice && minute == 16) {
					t.Fatal("wrong money source", minute, b)
				}
				m.acEvaluate(t.Context(), now)
				if late && minute == 30 || mode == "change_lease" && minute == 15 {
					d, err := m.claimDelivery(t.Context(), now.Unix())
					rvCheck(t, err)
					if d.ID == "" || d.Attempts != 0 {
						t.Fatal("bad lease", minute)
					}
					r.Notify = false
					r = rvSave(t, m, r, now.Unix()+1)
					r.Notify = true
					r = rvSave(t, m, r, now.Unix()+2)
				} else {
					m.sendDelivery(t.Context(), now.Unix())
				}
				var state acState
				rvCheck(t, m.storeDB.Table("ac_subject_state").Where("rule=?", r.ID).Take(&state).Error)
				t.Logf("minute=%d window=%d hit=%v hits=%d cycle=%d accepted_by_fake_smtp_at=%v", minute, (b.Facts[0].Stamp-ts)/60, b.Facts[0].Hit, state.Hits, state.Cycle, minutes)
			}
			var states []struct {
				Kind, State, Result string
				Attempts            int
			}
			rvCheck(t, m.storeDB.Table("ac_delivery").Select("kind,state,result,attempts").Order("rowid").Scan(&states).Error)
			t.Logf("mode=%s receipts=%v deliveries=%+v", mode, minutes, states)
			if len(minutes) != 1 || rvActive(t, m, r) != 1 {
				t.Error("one active alert must notify once only across edits and leases")
			}
		})
	}
}
