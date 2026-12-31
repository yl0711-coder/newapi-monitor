package monitor

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func checkAlertCenterSpendLedger(t *testing.T) {
	for _, mode := range []string{"leased_revision", "in_flight", "accepted", "restart", "lost_ack", "lease_history", "lease_disabled", "lease_record_only", "lease_normal", "no_lease", "legitimate_new_cycle", "lease_changed_receiver"} {
		t.Run(mode, func(t *testing.T) {
			m, _ := wbFixture(t)
			ts := time.Now().Truncate(15 * time.Minute).Unix()
			r := rvMail(t, m, "spend", ts, 465)
			r.Confirm = 2
			r.Recovery = true
			r = rvSave(t, m, r, ts-120)
			var sent []string
			var at int64
			m.acSender = func(ctx context.Context, cfg AlertConfig, subj, body, id string) error {
				sent = append(sent, fmt.Sprintf("%s +%d", subj, at-ts))
				if mode == "lost_ack" {
					return errors.New("ack lost")
				}
				return nil
			}
			pub := func(min, observed int64, hit bool) {
				at = ts + observed*60
				if mode == "in_flight" && min == 15 {
					at = ts + 900 + observed - 15
				}
				f := acFact{Subject: "公司 17", Membership: "fixed", Stamp: ts + min*60, Through: ts + min*60, Evidence: fmt.Sprint(hit), Hit: hit}
				rvPub(t, m, r, acBatch{Status: "ok", Through: f.Through, Facts: []acFact{f}}, at)
			}
			send := func() { m.sendDelivery(t.Context(), at) }
			var want = 1
			pub(0, 0, true)
			switch mode {
			case "leased_revision", "in_flight":
				pub(15, 15, true)
				d, err := m.claimDelivery(t.Context(), at)
				rvCheck(t, err)
				if d.ID == "" {
					t.Fatal("missing lease")
				}
				var env acEnvelope
				if mode == "in_flight" {
					env, err = m.acPrepareBatch(m.storeDB, d, at)
					rvCheck(t, err)
					if len(env.rows) != 1 {
						t.Fatal("not admitted")
					}
				}
				pub(15, 16, false)
				pub(15, 17, true)
				send()
				if len(sent) != 0 {
					t.Fatal("revision dispatched")
				}
				if mode == "in_flight" {
					rvCheck(t, m.acFinishBatch(env.rows, nil, at))
					want = 0
				}
				pub(30, 30, true)
				send()
				pub(45, 45, true)
				send()
			case "accepted", "restart", "lost_ack", "legitimate_new_cycle":
				pub(15, 15, true)
				send()
				if len(sent) != 1 {
					t.Fatal("initial", sent)
				}
				if mode == "legitimate_new_cycle" {
					pub(30, 30, false)
					send()
					pub(45, 45, false)
					send()
					pub(60, 60, true)
					send()
					pub(75, 75, true)
					send()
					want = 3
				} else {
					pub(15, 16, false)
					send()
					if mode == "restart" {
						m = verify17Restart(t, m)
					}
					pub(15, 17, true)
					send()
					pub(15, 18, false)
					send()
					pub(15, 19, true)
					send()
					if len(sent) != 1 {
						t.Fatal("same window", sent)
					}
					pub(30, 30, true)
					send()
					pub(45, 45, true)
					send()
				}
			default:
				if mode != "lease_normal" {
					pub(15, 15, false)
					if mode == "lease_disabled" || mode == "no_lease" {
						m.cfg.AlertCenter.Notify = false
					}
					if mode == "lease_record_only" {
						r.Notify = false
						r = rvSave(t, m, r, ts+915)
					}
					pub(15, 16, true)
					send()
					if len(sent) != 0 {
						t.Fatal("revised sent immediately")
					}
					m.cfg.AlertCenter.Notify = true
					if mode == "lease_record_only" {
						r.Notify = true
						r = rvSave(t, m, r, ts+1000)
					}
					pub(30, 30, true)
				} else {
					pub(15, 15, true)
				}
				if mode != "no_lease" {
					d, e := m.claimDelivery(t.Context(), at)
					rvCheck(t, e)
					if d.ID == "" || d.Attempts != 0 {
						t.Fatal("bad initial lease", d.ID != "", d.Attempts)
					}
					r.Notify = false
					r = rvSave(t, m, r, at+1)
					if mode == "lease_changed_receiver" {
						var cfg AlertConfig
						rvCheck(t, m.storeDB.First(&cfg, 1).Error)
						cfg.Recipients = "other@example.invalid"
						rvCheck(t, m.saveAlertConfig(cfg))
						want = 0
					}
					r.Notify = true
					r = rvSave(t, m, r, at+60)
					if mode == "lease_normal" {
						pub(30, 30, true)
						send()
					}
				} else {
					send()
				}
				for _, i := range []int64{45, 60, 75} {
					pub(i, i, true)
					send()
				}
			}
			var rows []struct {
				Cycle, Hits, Through int64
				Status, Delivery     string
			}
			rvCheck(t, m.storeDB.Table("ac_event").Select("cycle,hits,through,status,delivery").Order("cycle").Scan(&rows).Error)
			var logs []struct {
				Kind, State, Result string
				Attempts            int
			}
			rvCheck(t, m.storeDB.Table("ac_delivery").Select("kind,state,result,attempts").Order("rowid").Scan(&logs).Error)
			t.Logf("events=%+v attempts=%+v calls=%v", rows, logs, sent)
			if mode != "legitimate_new_cycle" && len(rows) != 1 {
				t.Errorf("cycle split: %v", rows)
			}
			if len(sent) != want || rvActive(t, m, r) != 1 {
				t.Errorf("expected outbound calls=%d active=1; actual=%d active=%d", want, len(sent), rvActive(t, m, r))
			}
		})
	}
}
