package monitor

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func checkSpendRoundTrip(t *testing.T) {
	for _, phase := range []string{"before", "during", "after", "restart"} {
		for _, kind := range []string{"remind", "recovery"} {
			t.Run(phase+"_"+kind, func(t *testing.T) {
				m, _ := wbFixture(t)
				ts := time.Now().Truncate(15*time.Minute).Unix() - 3600
				r := rvMail(t, m, "spend", ts, 465)
				r.Confirm = 2
				r.Recovery = true
				r.Cooldown = 0
				r.Reminder = 0
				if kind == "remind" {
					r.Reminder = 15
				}
				r = rvSave(t, m, r, ts-120)
				pub := func(window, at int64, hit bool) {
					f := acFact{Subject: "company17", Membership: "roster", Stamp: ts + window*60, Through: ts + window*60, Evidence: fmt.Sprint(hit), Hit: hit}
					rvPub(t, m, r, acBatch{Status: "ok", Through: f.Through, Facts: []acFact{f}}, ts+at)
				}
				mails := []string{}
				m.acSender = func(ctx context.Context, _ AlertConfig, subject, body, id string) error {
					cfg, opt, received := acSMTPFixture(t, "success")
					err := sendSMTP(ctx, cfg, subject, body, id, opt)
					rvCheck(t, err)
					if <-received == "" {
						t.Fatal("no data")
					}
					mails = append(mails, subject)
					if len(mails) == 1 && phase != "before" {
						pub(15, 902, false)
						if phase == "after" {
							pub(15, 904, true)
						}
					}
					return nil
				}
				pub(0, 0, true)
				pub(15, 900, true)
				m.sendDelivery(t.Context(), ts+900)
				if phase == "restart" {
					m = verify17Restart(t, m)
				}
				if phase == "before" {
					pub(15, 902, false)
				}
				if phase != "after" {
					pub(15, 904, true)
				}
				var s acState
				rvCheck(t, m.storeDB.Table("ac_subject_state").Where("rule=?", r.ID).Take(&s).Error)
				var n int64
				rvCheck(t, m.storeDB.Table("ac_delivery").Where("event=? AND kind='open' AND state='accepted'", s.Active).Count(&n).Error)
				if s.LastSent != ts+900 || s.Cycle != 1 || n != 1 || len(mails) != 1 {
					t.Fatalf("invalid control, cycle=%d accepted=%d receipts=%d", s.Cycle, n, len(mails))
				}
				pub(30, 1806, kind == "remind")
				m.sendDelivery(t.Context(), ts+1806)
				if kind == "recovery" {
					pub(45, 2706, false)
					m.sendDelivery(t.Context(), ts+2706)
				}
				t.Logf("accepted_open=%d cycle=%d last_sent=%d fake_smtp_receipts=%v", n, s.Cycle, s.LastSent, mails)
				if len(mails) != 2 || !strings.HasSuffix(mails[1], kind) {
					t.Errorf("lost %s", kind)
				}
			})
		}
	}
}
