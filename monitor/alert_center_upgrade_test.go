package monitor

import (
	"context"
	"errors"
	"gorm.io/gorm"
	"strings"
	"testing"
	"time"
)

func TestAlertCenterV78TokenUpgrade(t *testing.T) {
	m, now, put := decToken(t)
	db := m.storeDB
	// Recreate the former schema and an unconsumed baseline. Old and new
	// publications intentionally have the same second and unordered log IDs.
	for _, sql := range []string{"DROP TRIGGER ac_token_publish", "DROP TRIGGER ac_token_prune", "DROP TABLE ac_token_publication", "DROP TABLE ac_token_clock", "DROP TABLE sd_evidence_run"} {
		rvCheck(t, db.Exec(sql).Error)
	}
	r := acTestRule()
	r.ID, r.Kind, r.Condition, r.Version, r.Effective, r.BaselineEpoch, r.Baseline = wbID(), "token", 1, 1, now-120, "epoch", 1
	put(5000, now-1)
	rvCheck(t, db.Exec("INSERT INTO ac_rule VALUES(?,?,?,?,?,?,?,?,?)", r.ID, m.cfg.AlertCenter.Environment, r.Kind, 1, 1, true, wbJSON(r), now-120, r.Effective).Error)
	for i := range 101 {
		put(int64(900-i), now-1)
	}
	rvCheck(t, migrateWorkbenches(db))
	// The new insert reuses the last legacy rowid while the old page is pending.
	rvCheck(t, db.Exec("DELETE FROM token_meter_findings WHERE log_id=800").Error)
	put(2, now-1)
	m.acEvaluate(t.Context(), time.Unix(now, 0))
	c, e := acCursorFor(db, r)
	rvCheck(t, e)
	if c.Status != "partial" || c.Position != 101 || rvActive(t, m, r) != 100 {
		t.Fatal(c, rvActive(t, m, r))
	}
	var path, mode string
	rvCheck(t, db.Raw("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path).Error)
	rvCheck(t, db.Raw("PRAGMA journal_mode").Scan(&mode).Error)
	if path == "" || mode != "wal" {
		t.Fatal("expected disposable WAL database", mode)
	}
	m.closeLocalWriteScheduler()
	raw, e := db.DB()
	rvCheck(t, e)
	rvCheck(t, raw.Close())
	restarted := &Monitor{cfg: m.cfg}
	rvCheck(t, restarted.openStore(path))
	t.Cleanup(func() { restarted.Close() })
	db = restarted.storeDB
	rvCheck(t, migrateWorkbenches(db))
	restarted.acEvaluate(t.Context(), time.Unix(now+1, 0))
	c, e = acCursorFor(db, r)
	rvCheck(t, e)
	if c.Status != "ok" || c.Position != 103 || rvActive(t, restarted, r) != 101 {
		t.Fatal(c, rvActive(t, restarted, r))
	}
	// Empty the journal, reuse the rowid again, and verify the clock survived.
	rvCheck(t, db.Exec("DELETE FROM token_meter_findings WHERE log_id=2").Error)
	var n int64
	rvCheck(t, db.Table("ac_token_publication").Count(&n).Error)
	if n != 0 {
		t.Fatal("orphan publication", n)
	}
	rvCheck(t, db.Create(&TokenMeterFinding{SourceEpoch: "epoch", UserID: 7, LogID: 1, Revision: 1, Current: true, Risk: true, PublishedAt: now - 1, OccurredAt: now - 1, RulesJSON: "[]"}).Error)
	for i := range 2 {
		restarted.acEvaluate(t.Context(), time.Unix(now+int64(2+i), 0))
	}
	c, e = acCursorFor(db, r)
	rvCheck(t, e)
	if c.Status != "ok" || c.Position != 104 || rvActive(t, restarted, r) != 102 {
		t.Fatal(c, rvActive(t, restarted, r))
	}
	var plan []struct{ Detail string }
	rvCheck(t, db.Raw("EXPLAIN QUERY PLAN SELECT p.seq,f.risk"+acPublicationPage, "epoch", 101, 104, 101).Scan(&plan).Error)
	t.Logf("cursor=%+v plan=%+v", c, plan)
	if len(plan) != 2 || !strings.Contains(plan[0].Detail, "ac_token_page") || !strings.Contains(plan[1].Detail, "SEARCH f") {
		t.Fatal("unindexed candidate seek", plan)
	}
}

func TestAlertCenterCoverageBetweenScans(t *testing.T) {
	m, router := wbFixture(t)
	m.cfg.TokenMeterEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	now := acMinute(time.Now().Unix())
	rvCheck(t, m.storeDB.Create(&TokenMeterState{SourceEpoch: "epoch", Task: "assess", Through: now}).Error)
	r := acTestRule()
	r.Kind = "token"
	r = rvSave(t, m, r, now-120)
	m.acEvaluate(t.Context(), time.Unix(now, 0))
	check := func(want string) {
		t.Helper()
		var v struct{ Cursors []acCursor }
		wbCall(t, m, router, "/alert-center/overview", nil, &v, 200)
		if len(v.Cursors) != 1 || v.Cursors[0].Status != want || v.Cursors[0].Rule != r.ID {
			t.Fatal(v.Cursors, want)
		}
	}
	check("ok")
	rvCheck(t, m.storeDB.Create(&TokenMeterFinding{SourceEpoch: "epoch", UserID: 7, LogID: 21, Revision: 1, Current: true, Risk: true, PublishedAt: now, OccurredAt: now, RulesJSON: "[]"}).Error)
	check("partial")
	m.acEvaluate(t.Context(), time.Unix(now+1, 0))
	check("ok")
}

func TestAlertCenterRosterPolicy(t *testing.T) {
	for _, kind := range []string{"balance", "spend"} {
		t.Run(kind, func(t *testing.T) {
			m, _ := wbFixture(t)
			now := acMinute(time.Now().Unix())
			interval := int64(60)
			if kind == "spend" {
				now -= now % customerMoneyStep
				interval = customerMoneyStep
			}
			r := rvMail(t, m, kind, now, 465)
			r.Aggregate = 90
			r.Recovery = true
			r.Confirm = 2
			r = rvSave(t, m, r, now-120)
			mails := decMail(t, m)
			sample := func(i int64, fp string, hit bool) {
				at := now + interval*i
				in := acLoadSamples(at)
				row := &in.Money[0]
				row.SpendPattern.MembershipFingerprint = fp
				if !hit {
					row.SpendPattern.Decision = "normal"
					row.SpendPattern.Low = false
					row.SpendPattern.Reason = "净消耗达到本公司预警下限"
					*row.SpendPattern.TodayUSD = 80
					*row.Members[0].Balance.Quota = 200
					row.CompanyBalance = customerCompanyBalance(row.Members)
					row.CompanyBalance.compareDailySpend(row.SpendPattern)
				}
				m.acEvaluateInputs(t.Context(), time.Unix(at, 0), in)
				// Deliver while the observation is fresh, after the roster change
				// has had a chance to invalidate the pending notification.
				m.sendDelivery(t.Context(), at)
			}
			sample(0, "a", true)
			sample(1, "a", true)
			if rvActive(t, m, r) != 1 {
				t.Fatal("first cycle")
			}
			sample(2, "b", true)
			if rvActive(t, m, r) != 0 {
				t.Fatal("inherited confirmation")
			}
			sample(3, "b", true)
			sample(4, "b", true)
			sample(5, "b", true)
			if rvActive(t, m, r) != 1 || len(*mails) != 1 {
				t.Fatal("stale pending opening", *mails)
			}
			sample(6, "b", false)
			sample(7, "b", false)
			sample(8, "c", false)
			sample(9, "c", false)
			if rvActive(t, m, r) != 0 || len(*mails) != 1 {
				t.Fatal("false recovery after roster change", *mails)
			}
			sample(10, "c", true)
			sample(11, "c", true)
			m.acEvaluateInputs(t.Context(), time.Unix(now+12*interval, 0), &acInputs{MoneyRead: true, Target: now + 12*interval})
			m.sendDelivery(t.Context(), now+15*interval)
			var pending int64
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("state IN ('pending','leased','sending')").Count(&pending).Error)
			if pending != 0 || rvActive(t, m, r) != 0 || len(*mails) != 1 {
				t.Fatal("removed company still active", pending, *mails)
			}
		})
	}
}

func TestAlertCenterAdoptLegacyCompany(t *testing.T) {
	m, _ := wbFixture(t)
	now := acMinute(time.Now().Unix())
	r := rvMail(t, m, "balance", now, 465)
	mails := decMail(t, m)
	b := acMoney(r, []CustomerHealthRow{rvCustomer(now)}, now)
	b.Facts[0].Subject += " / signed"
	b.Facts[0].Membership = ""
	rvPub(t, m, r, b, now)
	m.sendDelivery(t.Context(), now)
	m.acEvaluateInputs(t.Context(), time.Unix(now+60, 0), acLoadSamples(now+60))
	m.sendDelivery(t.Context(), now+61)
	var events []acEvent
	rvCheck(t, m.storeDB.Table("ac_event").Find(&events).Error)
	if len(*mails) != 1 || len(events) != 1 || events[0].Subject != "公司 1" || events[0].Status != "active" || events[0].Hits != 2 {
		t.Fatal(*mails, events)
	}
}

func TestAlertCenterGovernanceModelScope(t *testing.T) {
	m, _ := wbFixture(t)
	m.cfg.GroupGovernanceEnabled = true
	now := acMinute(time.Now().Unix())
	r := acTestRule()
	r.Kind, r.Scope, r.Model = "pause", "A", "demo"
	r = rvSave(t, m, r, now-120)
	// A valid action for another model cannot cover the specified model.
	for i := range 4 {
		at := now + int64(i)*60
		in := acLoadSamples(at)
		g := in.Report
		g.Channels[0].Group = "A"
		g.Channels[0].ChannelID = 1
		e := &g.Channels[0].Evidence[0]
		e.From = at - 60
		e.To = at
		e.Model = "demo"
		other := g.Actions[0].Triggers[0]
		other.Model = "other"
		other.MetricKey = "other"
		otherMetric := *e
		otherMetric.Model = "other"
		otherMetric.Key = "other"
		if i == 0 {
			g.Actions[0].Triggers = append(g.Actions[0].Triggers, other)
			b := acGovernance(r, g)
			if b.Status != "ok" || len(b.Facts) != 1 || strings.Contains(b.Facts[0].Evidence, "other") {
				t.Fatal(b)
			}
		} else {
			g.Actions[0].Triggers = []ggActionTrigger{other}
			if i == 1 {
				e.From = at
			}
			if i == 2 {
				g.ConfigReady = false
			}
		}
		g.Channels[0].Evidence = append(g.Channels[0].Evidence, otherMetric)
		m.acEvaluateInputs(t.Context(), time.Unix(at, 0), in)
		if n := rvActive(t, m, r); n != []int64{1, 1, 1, 0}[i] {
			t.Fatalf("window %d active=%d", i, n)
		}
	}
	var event acEvent
	rvCheck(t, m.storeDB.Table("ac_event").Where("rule=?", r.ID).Take(&event).Error)
	if event.Status != "recovered" || event.Through != now+180 {
		t.Fatal(event)
	}
}

func TestAlertCenterReminderOffAfterLease(t *testing.T) {
	m, _ := wbFixture(t)
	now := acMinute(time.Now().Unix())
	r := rvMail(t, m, "errors", now, 465)
	r.Reminder = 1
	r = rvSave(t, m, r, now-120)
	mails := decMail(t, m)
	decFact(t, m, r, now, true)
	m.sendDelivery(t.Context(), now)
	decFact(t, m, r, now+60, true)
	d, err := m.claimDelivery(t.Context(), now+60)
	rvCheck(t, err)
	if d.Kind != "remind" {
		t.Fatal(d)
	}
	r.Reminder = 0
	r = rvSave(t, m, r, now+61)
	b, err := m.acPrepareBatch(m.storeDB, d, now+62)
	rvCheck(t, err)
	if len(b.rows) > 0 {
		t.Fatal("disabled reminder escaped lease")
	}
	r.Reminder = 1
	r = rvSave(t, m, r, now+63)
	decFact(t, m, r, now+120, true)
	m.sendDelivery(t.Context(), now+120)
	if len(*mails) != 2 || !strings.Contains((*mails)[1], "remind") {
		t.Fatal(*mails)
	}
}

func TestAlertCenterSharedQueueRecovery(t *testing.T) {
	m, _ := wbFixture(t)
	m.cfg.UsageFactsHistorySourceEpoch = "fixture"
	m.cfg.AlertCenter.RetentionDays = 30
	now := acMinute(time.Now().Unix())
	p := &acErrorProjection{seen: map[int64]bool{}, counts: map[acErrorKey]int{}}
	p.observe(LogChainRow{ID: 1, UserID: 7, CreatedAt: now - 60}, logChainFault{})
	w := sampleMinuteWindow{from: now - 600, to: now}
	ready, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- m.runLocalWrite(t.Context(), localWriteTokenCoverage, func(tx *gorm.DB) error {
			close(ready)
			<-release
			return nil
		})
	}()
	select {
	case <-ready:
	case err := <-done:
		t.Fatal("holder", err)
	}
	// The shared writer may be serving several higher-priority transactions
	// or finishing a WAL checkpoint. Neither update can claim the writer yet.
	tmr := time.AfterFunc(600*time.Millisecond, func() { close(release) })
	defer tmr.Stop()
	maintained := make(chan struct{})
	go func() { defer close(maintained); m.acMaintain(t.Context(), now) }()
	m.acPublishErrors(t.Context(), p, w, true)
	<-maintained
	rvCheck(t, <-done)
	if m.acFailures.Load() != 0 || m.acErrorGap.Load() != 0 || m.acCleanAt.Load() != now {
		t.Fatal("lost update during transient queue", m.acFailures.Load(), m.acErrorGap.Load(), m.acCleanAt.Load())
	}
	if b := m.acErrors(m.storeDB, acTestRule(), now); b.Status != "ok" || len(b.Facts) != 1 {
		t.Fatal(b)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	m.acPublishErrors(ctx, p, sampleMinuteWindow{from: now - 540, to: now + 60}, true)
	if m.acFailures.Load() != 1 || m.acErrorGap.Load() != now+60 {
		t.Fatal("cancellation lost")
	}
	var n int64
	rvCheck(t, m.storeDB.Table("ac_coverage").Where("bucket>=?", now).Count(&n).Error)
	if n != 0 {
		t.Fatal("advanced after cancellation")
	}
	m.acPublishErrors(t.Context(), p, sampleMinuteWindow{from: now - 540, to: now + 60}, true)
	if m.acErrorGap.Load() != 0 || m.acFailures.Load() != 1 {
		t.Fatal("missing replay or lost failure")
	}
	err := m.acShortWrite(t.Context(), "test_rollback", now, 50*time.Millisecond, func(tx *gorm.DB) error {
		if e := tx.Exec("DELETE FROM ac_coverage").Error; e != nil {
			return e
		}
		<-tx.Statement.Context.Done()
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) || m.acFailures.Load() != 2 {
		t.Fatal("work deadline not respected", err)
	}
	rvCheck(t, m.storeDB.Table("ac_coverage").Count(&n).Error)
	if n != 11 {
		t.Fatal("short write did not roll back", n)
	}
}
