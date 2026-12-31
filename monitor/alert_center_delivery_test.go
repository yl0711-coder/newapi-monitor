package monitor

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAlertCenterSuppressionFences(t *testing.T) {
	t.Run("SpendLedger", checkAlertCenterSpendLedger)
	t.Run("SpendAckOrder", checkSpendAckOrder)
	t.Run("SpendRoundTrip", checkSpendRoundTrip)
	t.Run("SpendRevisionSMTP", checkAlertCenterSpendRevisionSMTP)
	m, _ := wbFixture(t)
	m.cfg.AlertCenter.Notify = true
	m.cfg.AlertCenter.SingleOwner = true
	now := acMinute(time.Now().Unix())
	cfg := defaultAlertConfig()
	cfg.Enabled = true
	cfg.SMTPHost = "smtp.invalid"
	cfg.SMTPPort = 465
	cfg.Recipients = "test@example.invalid"
	if err := m.saveAlertConfig(cfg); err != nil {
		t.Fatal(err)
	}
	draft := acTestRule()
	draft.Receiver = "global"
	draft.Notify = true
	draft.SilentFrom = now
	draft.SilentTo = now + 60
	r, err := acSaveRule(m.storeDB, m.cfg.AlertCenter.Environment, "test", draft, now-120)
	if err != nil {
		t.Fatal(err)
	}
	publish := func(at int64, subject string) {
		t.Helper()
		cur, e := acCursorFor(m.storeDB, r)
		if e != nil {
			t.Fatal(e)
		}
		b := acBatch{Through: at, Status: "ok", Facts: []acFact{{Subject: subject, Stamp: at, Through: at, Hit: true}}}
		if e = m.acPublish(t.Context(), r, cur, b, at); e != nil {
			t.Fatal(e)
		}
	}
	sends := 0
	m.acSender = func(_ context.Context, _ AlertConfig, _, _, _ string) error {
		sends++
		if sends == 1 {
			return errACBeforeSend
		}
		return nil
	}
	publish(now, "A")
	m.sendDelivery(t.Context(), now)
	if sends != 0 {
		t.Fatal("silence bypass")
	}
	publish(now+60, "A")
	m.sendDelivery(t.Context(), now+60)
	m.sendDelivery(t.Context(), now+119)
	if sends != 1 {
		t.Fatal("retry before backoff", sends)
	}
	m.sendDelivery(t.Context(), now+120)
	if sends != 2 {
		t.Fatal("pre-send retry", sends)
	}
	publish(now+180, "B")
	cfg.Recipients = "changed@example.invalid"
	if err = m.saveAlertConfig(cfg); err != nil {
		t.Fatal(err)
	}
	m.sendDelivery(t.Context(), now+180)
	if sends != 2 {
		t.Fatal("receiver changed")
	}
	publish(now+240, "C")
	d, err := m.claimDelivery(t.Context(), now+240)
	if err != nil || d.ID == "" {
		t.Fatal(err, "missing lease")
	}
	newer, err := m.claimDelivery(t.Context(), now+301)
	if err != nil || d.ID != newer.ID || d.Lease == newer.Lease {
		t.Fatal(err, "lease takeover")
	}
	if err = m.finishDelivery(d, nil, now+301); !errors.Is(err, errWBConflict) {
		t.Fatal("old owner", err)
	}
	if err = m.storeDB.Exec("UPDATE ac_delivery SET state='sending' WHERE id=?", d.ID).Error; err != nil {
		t.Fatal(err)
	}
	m.sendDelivery(t.Context(), now+400)
	var event acEvent
	if err = m.storeDB.Table("ac_event").Where("id=?", d.Event).Take(&event).Error; err != nil || event.Delivery != "unknown" || sends != 2 {
		t.Fatal("lost ack", event.Delivery, err)
	}
}
