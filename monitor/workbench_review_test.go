package monitor

import (
	"context"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func rvCheck(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func rvSave(t *testing.T, m *Monitor, d acRule, at int64) acRule {
	t.Helper()
	r, e := acSaveRule(m.storeDB, m.cfg.AlertCenter.Environment, "review", d, at)
	rvCheck(t, e)
	return r
}
func rvActive(t *testing.T, m *Monitor, r acRule) int64 {
	t.Helper()
	var n int64
	rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND status='active'", r.ID).Count(&n).Error)
	return n
}
func rvPub(t *testing.T, m *Monitor, r acRule, b acBatch, at int64) {
	t.Helper()
	p, e := acCursorFor(m.storeDB, r)
	rvCheck(t, e)
	rvCheck(t, m.acPublish(t.Context(), r, p, b, at))
}
func TestReviewSDACTokenFirstTick(t *testing.T) {
	m, _ := wbFixture(t)
	m.cfg.TokenMeterEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	now := acMinute(time.Now().Unix())
	rvCheck(t, m.storeDB.Create(&TokenMeterState{SourceEpoch: "epoch", Task: "assess", Through: now}).Error)
	d := acTestRule()
	d.Kind = "token"
	r := rvSave(t, m, d, now-55)
	f := TokenMeterFinding{SourceEpoch: "epoch", UserID: 7, LogID: 123, Revision: 1, Current: true, Risk: true, PublishedAt: now - 20, OccurredAt: now - 30, RulesJSON: "[]"}
	rvCheck(t, m.storeDB.Create(&f).Error)
	b := m.acTokens(m.storeDB, r, acCursor{}, now, true)
	if b.Status != "ok" || len(b.Facts) != 1 || !b.Facts[0].Hit || b.Facts[0].Historical {
		t.Fatalf("bad source %#v", b)
	}
	for _, ts := range []int64{now, now + 60} {
		m.acEvaluate(t.Context(), time.Unix(ts, 0))
	}
	p, e := acCursorFor(m.storeDB, r)
	rvCheck(t, e)
	if n := rvActive(t, m, r); n != 1 {
		t.Errorf("rule effective T-55s, candidate T-20s, preview live hit=1, events after two evaluations=%d, cursor=%+v", n, p)
	}
}
func rvMinute(t *testing.T, m *Monitor, from, to, bucket int64, n int) {
	t.Helper()
	p := &acErrorProjection{seen: map[int64]bool{}, counts: map[acErrorKey]int{}}
	for i := 1; i <= n; i++ {
		p.observe(LogChainRow{ID: int64(i), UserID: 7, CreatedAt: bucket, ModelName: "model"}, logChainFault{})
	}
	m.acPublishErrors(t.Context(), p, sampleMinuteWindow{from: from, to: to}, true)
}
func TestReviewSDACMinuteRevision(t *testing.T) {
	m, _ := wbFixture(t)
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	now := acMinute(time.Now().Unix())
	r := rvSave(t, m, acTestRule(), now-1200)
	for _, n := range []int{4, 5} {
		rvMinute(t, m, now-600, now, now-60, n)
		b := m.acErrors(m.storeDB, r, now)
		if b.Status != "ok" || len(b.Facts) != 1 || b.Facts[0].Hit != (n == 5) {
			t.Fatalf("bad snapshot %#v", b)
		}
		m.acEvaluate(t.Context(), time.Unix(now+int64(n), 0))
		t.Logf("same window, preview hit=%t, count=%d active=%d", b.Facts[0].Hit, n, rvActive(t, m, r))
	}
	if n := rvActive(t, m, r); n != 1 {
		t.Errorf("same window correction 4 to 5, threshold 5, want 1 event, got %d", n)
	}
}
func TestReviewSDACConfirmGap(t *testing.T) {
	m, _ := wbFixture(t)
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	now := acMinute(time.Now().Unix())
	d := acTestRule()
	d.Confirm = 2
	d.Window = 1
	r := rvSave(t, m, d, now-600)
	rvMinute(t, m, now-60, now, now-60, 5)
	m.acEvaluate(t.Context(), time.Unix(now, 0))
	rvMinute(t, m, now, now+60, now, 0)
	b := m.acErrors(m.storeDB, r, now+60)
	if b.Status != "ok" || len(b.Facts) != 0 {
		t.Fatal("middle minute not empty", b)
	}
	rvMinute(t, m, now+60, now+120, now+60, 5)
	m.acEvaluate(t.Context(), time.Unix(now+120, 0))
	if n := rvActive(t, m, r); n != 0 {
		t.Errorf("one-minute counts [5,0,5], continuous confirmations=2, ticks 1 and 3, expected no event, got %d", n)
	}
}
func rvMail(t *testing.T, m *Monitor, kind string, now int64, port int) acRule {
	t.Helper()
	m.cfg.AlertCenter.Notify = true
	m.cfg.AlertCenter.SingleOwner = true
	cfg := defaultAlertConfig()
	cfg.Enabled = true
	cfg.SMTPHost = "127.0.0.1"
	cfg.SMTPPort = port
	cfg.SMTPFrom = "operator@example.invalid"
	cfg.Recipients = "operator@example.invalid"
	rvCheck(t, m.saveAlertConfig(cfg))
	d := acTestRule()
	d.Kind = kind
	d.Notify = true
	d.Receiver = "global"
	return rvSave(t, m, d, now-120)
}
func TestReviewSDACBeforeSend(t *testing.T) {
	m, _ := wbFixture(t)
	now := acMinute(time.Now().Unix())
	ln, e := net.Listen("tcp", "127.0.0.1:0")
	rvCheck(t, e)
	port := ln.Addr().(*net.TCPAddr).Port
	rvCheck(t, ln.Close())
	r := rvMail(t, m, "errors", now, port)
	rvPub(t, m, r, acBatch{Through: now, Status: "ok", Facts: []acFact{{Subject: "A", Stamp: now, Through: now, Hit: true}}}, now)
	m.acSender = func(ctx context.Context, cfg AlertConfig, s, b, id string) error {
		err := sendMailWithContext(ctx, cfg, s, b, id)
		t.Logf("real mail helper, isolated loopback only: %v , beforeSend=%t", err, errors.Is(err, errACBeforeSend))
		return err
	}
	m.sendDelivery(t.Context(), now)
	var row acDelivery
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("rule=?", r.ID).Take(&row).Error)
	if row.State != "pending" || row.NextAt != now+60 {
		t.Errorf("connection refused before SMTP, expected pending retry +60, got state=%s result=%s attempts=%d delay=%d", row.State, row.Result, row.Attempts, row.NextAt-now)
	}
}
func rvCustomer(ts int64) CustomerHealthRow {
	n := int64(99)
	row := CustomerHealthRow{GroupID: 1, Members: []CustomerHealthMember{{UserID: 1}}}
	row.Members[0].Balance.State = "current"
	row.Members[0].Balance.CapturedAt = ts
	row.Members[0].Balance.Quota = &n
	row.SpendPattern.AsOfTs = ts
	row.SpendPattern.Weekday.Full.medianQuota = big.NewRat(100, 1)
	row.SpendPattern.MembershipFingerprint = "signed"
	row.CompanyBalance = customerCompanyBalance(row.Members)
	row.CompanyBalance.compareDailySpend(row.SpendPattern)
	return row
}
func TestReviewSDACPartialCompany(t *testing.T) {
	m, _ := wbFixture(t)
	now := acMinute(time.Now().Unix())
	r := rvMail(t, m, "balance", now, 465)
	sent := 0
	m.acSender = func(context.Context, AlertConfig, string, string, string) error { sent++; return nil }
	for _, ts := range []int64{now, now + 60} {
		rows := []CustomerHealthRow{rvCustomer(ts), {GroupID: 2}}
		if ts > now {
			rows[1] = rvCustomer(ts)
			rows[1].GroupID = 2
			*rows[1].Members[0].Balance.Quota = 150
			rows[1].CompanyBalance = customerCompanyBalance(rows[1].Members)
			rows[1].CompanyBalance.compareDailySpend(rows[1].SpendPattern)
		}
		b := acMoney(r, rows, ts)
		if !b.Facts[0].Hit || b.Facts[1].Hit || b.Facts[1].Unknown != (ts == now) {
			t.Fatal("bad fixture", b)
		}
		rvPub(t, m, r, b, ts)
		m.sendDelivery(t.Context(), ts)
		var a acEvent
		rvCheck(t, m.storeDB.Table("ac_event").Where("rule=?", r.ID).Take(&a).Error)
		t.Logf("A balance 99 vs 100, B unknown=%t, status=%s, event=%s, delivery=%s, sends=%d", b.Facts[1].Unknown, b.Status, a.Status, a.Delivery, sent)
	}
	if sent != 1 {
		t.Errorf("after B restored coverage, A still hit should have sent once, got %d", sent)
	}
}

type rvArkLimited struct{ sdSimulator }

func (rvArkLimited) GetTask(ctx context.Context, d sdDelivery, id, identifier string) sdResult {
	return sdArkResponse(&http.Response{StatusCode: 429, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"RateLimitExceeded"}}`))}, false, id, identifier)
}
func TestReviewSDACArk429(t *testing.T) {
	m, r := wbFixture(t)
	_, path := sdFixtureCase(t, m, r)
	m.sdProvider = rvArkLimited{}
	p, a := sdPrepare(t, m, r, path, "success", "", true)
	wbCall(t, m, r, p+"/confirm", a, nil, 202)
	id := strings.TrimPrefix(p, "/seedance/runs/")
	rvCheck(t, m.sdPoll(t.Context(), id, time.Now().Unix()+10))
	var out struct {
		Run   sdRun
		Steps []sdStep
	}
	wbCall(t, m, r, p, nil, &out, 200)
	if len(out.Steps) != 2 {
		t.Fatal(len(out.Steps))
	}
	s := out.Steps[0]
	if s.HTTP != 429 || s.Status != "limited" || out.Run.State != "limited" {
		t.Errorf("injected Ark 429, expected limited with HTTP 429, got state=%s HTTP=%d status=%s code=%q", out.Run.State, s.HTTP, s.Status, s.Code)
	}
}
func TestReviewSDACChangedVersion(t *testing.T) {
	m, r := wbFixture(t)
	d, path := sdFixtureCase(t, m, r)
	p, a := sdPrepare(t, m, r, path, "failure", "", true)
	wbCall(t, m, r, p+"/confirm", a, nil, 202)
	old := strings.TrimPrefix(p, "/seedance/runs/")
	for i := 1; i <= 3; i++ {
		rvCheck(t, m.sdPoll(t.Context(), old, time.Now().Unix()+int64(i*60)))
	}
	v := sdDeliveryInput{Customer: "A", Alias: d.Alias, Account: "pool", Provider: "simulation", Identifier: "server", Model: "demo", Project: "demo", Version: 1, Key: wbID()}
	wbCall(t, m, r, "/seedance/deliveries/"+d.ID+"/versions", v, nil, 200)
	var out struct {
		Run           sdRun
		Nonce, Digest string
	}
	spec := sdSpec{Parent: old, Kind: "text", Mode: "retest", Scenario: "missing", Duration: 4, Resolution: "480p", Payer: "support"}
	wbCall(t, m, r, path+"/preview", map[string]any{"Version": 2, "After": old, "Spec": spec}, &out, 200)
	wbCall(t, m, r, "/seedance/runs/"+out.Run.ID+"/confirm", map[string]any{"Consent": true, "Version": 2, "Digest": out.Digest, "Nonce": out.Nonce}, nil, 202)
	for i := 1; i <= 3; i++ {
		rvCheck(t, m.sdPoll(t.Context(), out.Run.ID, time.Now().Unix()+int64(i*60)))
	}
	var c struct {
		Before, After sdRun
		Conclusion    string
	}
	wbCall(t, m, r, path+"/compare", map[string]any{"Before": old, "After": out.Run.ID}, &c, 200)
	if c.Before.State != "failed" || c.After.State != "succeeded" || c.After.Artifact {
		t.Fatal("incorrect test input")
	}
	t.Logf("v1=%s v2=%s Artifact=%t conclusion=%s", c.Before.State, c.After.State, c.After.Artifact, c.Conclusion)
	if strings.Contains(c.Conclusion, "替代版本可用") {
		t.Error("missing output marked usable without limiting the conclusion to the confirmed stage")
	}
}
func TestReviewSDACScopedGov(t *testing.T) {
	m, _ := wbFixture(t)
	m.cfg.GroupGovernanceEnabled = true
	now := acMinute(time.Now().Unix())
	d := acTestRule()
	d.Kind = "pause"
	d.Scope = "A"
	r := rvSave(t, m, d, now-120)
	a := ggAction{Kind: "pause", Subtype: "channel", Scope: []string{"A"}, ChannelID: 1, Triggers: []ggActionTrigger{{Group: "A", MetricKey: "mk", ChannelID: 1, Model: "demo", From: now - 60, To: now, Rule: ggRuleResult{Active: true, Eligible: true}}}}
	g := ggRealtimeReport{Through: now, RequestsComplete: true, ConfigReady: true, AdviceReady: true, Actions: []ggAction{a}, Channels: []ggChannelMetrics{{Evidence: []ggChannelEvidence{{Key: "mk", Alternatives: []ggAlternative{{ChannelID: 2, Success: 4, Headroom: 1}}}}}}}
	for _, ts := range []int64{now, now + 60} {
		g.Through = ts
		if ts > now {
			g.Actions[0].Triggers[0].From = ts
			g.Actions[0].Triggers[0].To = ts
		}
		cur, e := acCursorFor(m.storeDB, r)
		rvCheck(t, e)
		b := m.evaluateRule(t.Context(), r, cur, time.Unix(ts, 0), &acInputs{GroupRead: true, Report: &g}, false)
		rvPub(t, m, r, b, ts)
		t.Logf("scope=A, pause action present, interval=%d, status=%s, active=%d", g.Actions[0].Triggers[0].To-g.Actions[0].Triggers[0].From, b.Status, rvActive(t, m, r))
		if rvActive(t, m, r) != 1 {
			t.Errorf("invalid window must not certify recovery")
		}
	}
}
func TestReviewSDACNotQueued(t *testing.T) {
	m, r := wbFixture(t)
	_, path := sdFixtureCase(t, m, r)
	code := 429
	in := sdEvidenceInput{Observed: time.Now().Unix(), Version: 1, Stage: "create", Source: "upstream", Identifier: "unknown", HTTP: &code, Text: "Task not queued", Code: "RateLimitExceeded"}
	wbCall(t, m, r, path+"/evidence", in, nil, 200)
	var o struct{ Evidence []sdEvidence }
	wbCall(t, m, r, path, nil, &o, 200)
	e := o.Evidence[0]
	if strings.Contains(e.Finding, "任务已排队") {
		t.Errorf("HTTP 429 RateLimitExceeded, text 'Task not queued' stored as %s", e.Finding)
	}
}
