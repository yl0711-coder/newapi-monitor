package monitor

import (
	"context"
	"fmt"
	"gorm.io/gorm"
	"testing"
	"time"
)

func TestAlertCenterRevisedWindowRestart(t *testing.T) {
	m, _ := wbFixture(t)
	m.cfg.UsageFactsHistorySourceEpoch = "source"
	ts := acMinute(time.Now().Unix())
	r := rvMail(t, m, "errors", ts, 465)
	m.acSender = func(context.Context, AlertConfig, string, string, string) error {
		t.Fatal("backfilled event escaped")
		return nil
	}
	for i, n := range []int{4, 5, 5, 4, 4} {
		rvMinute(t, m, ts-600, ts, ts-60, n)
		m.acEvaluate(t.Context(), time.Unix(ts+int64(i), 0))
		m.sendDelivery(t.Context(), ts+int64(i))
		expected := int64(0)
		if n == 5 {
			expected = 1
		}
		if rvActive(t, m, r) != expected {
			t.Fatal("stale projection", n)
		}
		if i == 1 {
			// Reuse the SQLite database with a new Monitor and no in-memory counters.
			m.closeLocalWriteScheduler()
			resumed := &Monitor{cfg: m.cfg, storeDB: m.storeDB.Session(&gorm.Session{NewDB: true}), acSender: m.acSender}
			registerTestWriterCleanup(t, resumed)
			m = resumed
		}
	}
	var changes int64
	rvCheck(t, m.storeDB.Table("ac_event_change").Count(&changes).Error)
	if changes != 2 {
		t.Fatal("duplicate change", changes)
	}
	var e acEvent
	rvCheck(t, m.storeDB.Table("ac_event").Take(&e).Error)
	if e.Hits != 1 || e.Status != "revised" {
		t.Fatal(e)
	}
}
func TestAlertCenterDurableTokenBaseline(t *testing.T) {
	m, _ := wbFixture(t)
	m.cfg.TokenMeterEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	ts := acMinute(time.Now().Unix())
	rvCheck(t, m.storeDB.Create(&TokenMeterState{SourceEpoch: "epoch", Task: "assess", Through: ts - tokenMeterSealDelay}).Error)
	put := func(id, revision int64, risk bool) {
		rvCheck(t, m.storeDB.Model(&TokenMeterFinding{}).Where("source_epoch=? AND log_id=?", "epoch", id).Update("current", false).Error)
		rvCheck(t, m.storeDB.Create(&TokenMeterFinding{SourceEpoch: "epoch", UserID: 7, LogID: id, Revision: revision, Current: true, Risk: risk, PublishedAt: ts - 1, OccurredAt: ts - 1, RulesJSON: "[]"}).Error)
	}
	r := acTestRule()
	r.Kind = "token"
	save := func() { var e error; r, e = acSaveRule(m.storeDB, "test", "support", r, ts-10, "epoch"); rvCheck(t, e) }
	put(10, 1, true)
	save()
	put(11, 1, true)
	check := func(count int64) {
		t.Helper()
		for range 2 {
			m.acEvaluate(t.Context(), time.Unix(ts+59, 0))
		}
		if rvActive(t, m, r) != count {
			t.Fatal("bad active count", rvActive(t, m, r), count)
		}
	}
	check(1)
	put(11, 2, false)
	check(0)
	put(11, 3, true)
	check(1)
	r.Enabled = false
	save()
	put(12, 1, true)
	r.Enabled = true
	save()
	put(13, 1, true)
	check(1)
	r.Scope = "7"
	save()
	put(14, 1, true)
	check(1)
	m.cfg.UsageFactsHistorySourceEpoch = "other"
	if b := m.acTokens(m.storeDB, r, acCursor{}, ts, false); b.Status == "ok" || len(b.Facts) > 0 {
		t.Fatal("epoch changed")
	}
	var sends int64
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("state<>'suppressed'").Count(&sends).Error)
	if sends != 0 {
		t.Fatal("duplicate channel")
	}
}

func TestAlertCenterOver100AndResume(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix())
	m.cfg.UsageFactsHistorySourceEpoch = "source"
	r := rvSave(t, m, acTestRule(), ts-900)
	p := &acErrorProjection{seen: map[int64]bool{}, counts: map[acErrorKey]int{}}
	var rows []CustomerHealthRow
	var groups []CustomerHealthGroup
	var members []CustomerHealthMember
	for i := int64(1); i <= 205; i++ {
		row := rvCustomer(ts)
		row.GroupID = i
		rows = append(rows, row)
		groups = append(groups, CustomerHealthGroup{ID: i, Name: fmt.Sprintf("g%d", i)})
		members = append(members, CustomerHealthMember{GroupID: i, UserID: i})
		for j := range 5 {
			p.observe(LogChainRow{Type: 5, ID: i*10 + int64(j), UserID: i, CreatedAt: ts - 60, ModelName: "m"}, logChainFault{})
		}
	}
	rvCheck(t, m.storeDB.CreateInBatches(groups, 100).Error)
	rvCheck(t, m.storeDB.CreateInBatches(members, 100).Error)
	read, _, err := m.acMoneyRows(t.Context(), time.Unix(ts, 0))
	if err != nil || len(read) != 205 {
		t.Fatal("customer page", len(read), err)
	}
	dr := acTestRule()
	dr.Kind = "balance"
	dr = rvSave(t, m, dr, ts-120)
	rvPub(t, m, dr, acMoney(dr, rows, ts), ts)
	if n := rvActive(t, m, dr); n != 205 {
		t.Fatal(n)
	}
	m.acPublishErrors(t.Context(), p, sampleMinuteWindow{from: ts - 600, to: ts}, true)
	b := m.acErrors(m.storeDB, r, ts)
	if len(b.Facts) != 205 {
		t.Fatal(b.Status, len(b.Facts))
	}
	rvCheck(t, m.acCommitPage(t.Context(), r, acCursor{}, b, 100, ts))
	if n := rvActive(t, m, r); n != 100 {
		t.Fatal(n)
	}
	m.closeLocalWriteScheduler()
	m = &Monitor{cfg: m.cfg, storeDB: m.storeDB}
	registerTestWriterCleanup(t, m)
	rvPub(t, m, r, b, ts)
	if n := rvActive(t, m, r); n != 205 {
		t.Fatal(n)
	}
	rvMinute(t, m, ts-540, ts+60, ts, 0)
	b = m.evaluateRule(t.Context(), r, acCursor{}, time.Unix(ts+60, 0), &acInputs{}, false)
	if len(b.Facts) != 205 {
		t.Fatal("incomplete active object read")
	}
	rvPub(t, m, r, b, ts+60)
	if n := rvActive(t, m, r); n != 0 {
		t.Fatal(n)
	}
}
func TestAlertCenterCleanupSafetyAndFailure(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix()) - 10*86400
	m.cfg.UsageFactsHistorySourceEpoch = "test"
	m.cfg.AlertCenter.RetentionDays = 2
	r := rvSave(t, m, acTestRule(), ts-1200)
	rvMinute(t, m, ts-600, ts, ts-60, 6)
	b := acBatch{Status: "ok", Through: ts}
	for _, subject := range []string{"active", "unknown", "expired"} {
		b.Facts = append(b.Facts, acFact{Subject: subject, Hit: true, Stamp: ts, Through: ts})
	}
	rvPub(t, m, r, b, ts)
	b.Through += 60
	for i := range b.Facts {
		b.Facts[i].Hit = i == 0
		b.Facts[i].Stamp += 60
		b.Facts[i].Through += 60
	}
	rvPub(t, m, r, b, ts+60)
	rvCheck(t, m.storeDB.Exec("UPDATE ac_delivery SET state='unknown' WHERE event IN (SELECT id FROM ac_event WHERE subject='unknown')").Error)
	m.acMaintain(t.Context(), ts+10*86400)
	for table, count := range map[string]int64{"ac_coverage": 0, "ac_error_minute": 0, "ac_event": 2, "ac_event_change": 4, "ac_subject_state": 2, "ac_subject_sample": 2, "ac_rule_revision": 1, "ac_audit": 1} {
		var n int64
		rvCheck(t, m.storeDB.Table(table).Count(&n).Error)
		if n != count {
			t.Fatal(table, n, count, m.acFailures.Load())
		}
	}
	rvCheck(t, m.storeDB.Exec("CREATE TRIGGER ac_fail BEFORE INSERT ON ac_event_change BEGIN SELECT RAISE(ABORT,'inject');END").Error)
	b.Through += 60
	b.Facts = b.Facts[:1]
	b.Facts[0].Stamp += 60
	b.Facts[0].Through += 60
	prior, e := acCursorFor(m.storeDB, r)
	rvCheck(t, e)
	if m.acPublish(t.Context(), r, prior, b, ts+120) == nil || m.acFailures.Load() != 1 {
		t.Fatal("failed publication invisible")
	}
	after, e := acCursorFor(m.storeDB, r)
	rvCheck(t, e)
	if after != prior {
		t.Fatal("cursor advanced after rollback")
	}
}
