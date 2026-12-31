package monitor

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

// Accepted is the normal success return from the send path. Put it on
// either side of a temporary retraction, still inside the same window.
func checkSpendAckOrder(t *testing.T) {
	for _, finish := range []string{"before", "during", "after"} {
		for _, action := range []string{"recovery", "remind"} {
			t.Run(finish+"_"+action, func(t *testing.T) {
				m, _ := wbFixture(t)
				ts := time.Now().Truncate(15 * time.Minute).Unix()
				r := rvMail(t, m, "spend", ts, 465)
				r.Confirm = 2
				r.Recovery = true
				r.Reminder = 0
				r.Cooldown = 0
				if action == "remind" {
					r.Reminder = 15
				}
				r = rvSave(t, m, r, ts-120)
				var mail []string
				m.acSender = func(ctx context.Context, cfg AlertConfig, subj, body, id string) error {
					mail = append(mail, subj)
					return nil
				}
				pub := func(min, offset int64, hit bool) {
					f := acFact{Subject: "公司 17", Membership: "fixed", Stamp: ts + min*60, Through: ts + min*60, Evidence: fmt.Sprint(hit), Hit: hit}
					rvPub(t, m, r, acBatch{Status: "ok", Through: f.Through, Facts: []acFact{f}}, ts+min*60+offset)
				}
				pub(0, 0, true)
				pub(15, 0, true)
				d, err := m.claimDelivery(t.Context(), ts+900)
				rvCheck(t, err)
				var env acEnvelope
				rvCheck(t, m.wbWrite(t.Context(), func(tx *gorm.DB) error { var e error; env, e = m.acPrepareBatch(tx, d, ts+900); return e }))
				if len(env.rows) != 1 {
					t.Fatal("missing initial open")
				}
				ack := func(sec int64) { rvCheck(t, m.acFinishBatch(env.rows, nil, ts+900+sec)) }
				if finish == "before" {
					ack(1)
				}
				pub(15, 2, false)
				if finish == "during" {
					ack(3)
				}
				pub(15, 4, true)
				if finish == "after" {
					ack(5)
				}
				var s acState
				rvCheck(t, m.storeDB.Table("ac_subject_state").Where("rule=?", r.ID).Take(&s).Error)
				var n int64
				rvCheck(t, m.storeDB.Table("ac_delivery").Where("event=? AND kind='open' AND state='accepted'", s.Active).Count(&n).Error)
				if want := ts + 900 + map[string]int64{"before": 1, "during": 3, "after": 5}[finish]; s.LastSent != want {
					t.Errorf("receipt time=%d want=%d", s.LastSent, want)
				}
				if n != 1 || s.Cycle != 1 {
					t.Fatalf("opening ledger=%d cycle=%d", n, s.Cycle)
				}
				pub(30, 6, action == "remind")
				m.sendDelivery(t.Context(), ts+1806)
				if action == "recovery" {
					pub(45, 6, false)
					m.sendDelivery(t.Context(), ts+2706)
				}
				var ledger []acDelivery
				rvCheck(t, m.storeDB.Table("ac_delivery").Order("rowid").Find(&ledger).Error)
				for _, l := range ledger {
					t.Logf("kind=%s state=%s result=%s attempts=%d", l.Kind, l.State, l.Result, l.Attempts)
				}
				t.Logf("after_reinstatement cycle=%d accepted_openings=%d last_sent=%d following_mail=%v", s.Cycle, n, s.LastSent, mail)
				if len(mail) != 1 || !strings.Contains(mail[0], action) {
					t.Errorf("missing %s after acknowledged first alert", action)
				}
			})
		}
	}
}
