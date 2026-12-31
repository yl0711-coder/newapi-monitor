package monitor

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

func decMail(t *testing.T, m *Monitor) *[]string {
	var mails []string
	m.acSender = func(_ context.Context, _ AlertConfig, subject, body, id string) error {
		mails = append(mails, subject)
		return nil
	}
	return &mails
}
func decLog(t *testing.T, m *Monitor, mails *[]string) {
	var q []struct{ Kind, State, Result string }
	rvCheck(t, m.storeDB.Table("ac_delivery").Order("rowid").Find(&q).Error)
	t.Logf("sent=%v queue=%+v", *mails, q)
}
func decFact(t *testing.T, m *Monitor, r acRule, at int64, hit bool) {
	rvPub(t, m, r, acBatch{Through: at, Status: "ok", Facts: []acFact{{Subject: "用户 7", Stamp: at, Through: at, Hit: hit}}}, at)
}
func TestDecReviewReopen(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix())
	r := rvMail(t, m, "errors", ts, 465)
	r.Recovery = true
	r.Aggregate = 90
	r = rvSave(t, m, r, ts-100)
	mails := decMail(t, m)
	for delta := int64(0); delta <= 300; delta += 10 {
		at := ts + delta
		if delta%60 == 0 {
			decFact(t, m, r, at, delta != 120)
		}
		m.sendDelivery(t.Context(), at)
	}
	decLog(t, m, mails)
	if rvActive(t, m, r) != 1 || len(*mails) != 2 || strings.Contains(strings.Join(*mails, " "), "recovery") {
		t.Error("expected only two openings, no overdue recovery after recurrence")
	}
}
func TestDecReviewRecovery(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix())
	r := rvMail(t, m, "balance", ts, 465)
	r.Recovery = true
	r.Aggregate = 120
	r = rvSave(t, m, r, ts-100)
	mails := decMail(t, m)
	for delta := int64(0); delta <= 900; delta += 10 {
		at := ts + delta
		if delta%60 == 0 {
			row := rvCustomer(at)
			if delta >= 180 {
				*row.Members[0].Balance.Quota = 150
				row.CompanyBalance = customerCompanyBalance(row.Members)
				row.CompanyBalance.compareDailySpend(row.SpendPattern)
			}
			b := acMoney(r, []CustomerHealthRow{row}, at)
			if b.Status != "ok" || len(b.Facts) != 1 || b.Facts[0].Hit != (delta < 180) {
				t.Fatal("unexpected balance fixture", b)
			}
			rvPub(t, m, r, b, at)
		}
		m.sendDelivery(t.Context(), at)
	}
	decLog(t, m, mails)
	if rvActive(t, m, r) != 0 || len(*mails) != 2 || !strings.Contains((*mails)[1], "recovery") {
		t.Error("complete healthy samples for 12 minutes, expected open and recovery")
	}
}
func TestDecReviewReminderOff(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix())
	r := rvMail(t, m, "errors", ts, 465)
	r.Reminder = 1
	r = rvSave(t, m, r, ts-100)
	mails := decMail(t, m)
	decFact(t, m, r, ts, true)
	m.sendDelivery(t.Context(), ts)
	decFact(t, m, r, ts+60, true)
	r.Reminder = 0
	rvSave(t, m, r, ts+61)
	m.sendDelivery(t.Context(), ts+70)
	decLog(t, m, mails)
	if len(*mails) != 1 {
		t.Error("reminders disabled before send, expected only opening")
	}
}
func TestDecReviewFutureSilence(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix())
	r := rvMail(t, m, "errors", ts, 465)
	r.Aggregate = 30
	r = rvSave(t, m, r, ts-100)
	mails := decMail(t, m)
	decFact(t, m, r, ts, true)
	r.SilentFrom = ts + 3600
	r.SilentTo = ts + 7200
	r = rvSave(t, m, r, ts+1)
	m.sendDelivery(t.Context(), ts+30)
	decFact(t, m, r, ts+60, true)
	m.sendDelivery(t.Context(), ts+90)
	decLog(t, m, mails)
	if len(*mails) != 1 {
		t.Error("future silence should not suppress current open")
	}
}
func TestDecReviewGovernance(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	g := acLoadSamples(ts).Report
	g.Channels[0].Group = "A"
	g.Channels[0].ChannelID = 1
	e := &g.Channels[0].Evidence[0]
	e.From = ts - 60
	e.To = ts
	e.Model = "demo"
	r := acTestRule()
	r.Kind = "pause"
	r.Scope = "A"
	r.Model = "demo"
	rvCheck(t, validateRule(r))
	first := acGovernance(r, g)
	if first.Status != "ok" || len(first.Facts) != 1 {
		t.Fatalf("missing first valid model %+v", first)
	}
	g.Actions = append(g.Actions, ggAction{Kind: "pause", Subtype: "channel", Scope: []string{"A"}, ChannelID: 3, Triggers: []ggActionTrigger{{Group: "A", MetricKey: "mk3", ChannelID: 3, Model: "other", From: ts - 60, To: ts, Rule: ggRuleResult{Active: true, Eligible: true}}}})
	g.Channels = append(g.Channels, ggChannelMetrics{Evidence: []ggChannelEvidence{{Key: "mk3", Model: "other", From: ts - 60, To: ts, Alternatives: []ggAlternative{{ChannelID: 2, Success: 4, Headroom: 1}}}}})
	g.Channels[1].Group = "A"
	g.Channels[1].ChannelID = 3
	all := r
	all.Model = ""
	a := acGovernance(all, g)
	if len(a.Facts) != 2 {
		t.Fatalf("invalid fixture: both models should qualify %+v", a)
	}
	b := acGovernance(r, g)
	if b.Status != "ok" || len(b.Facts) != 1 {
		t.Errorf("filter demo alone=%d, all models=%d, filtered demo with unrelated model=%d status=%s", len(first.Facts), len(a.Facts), len(b.Facts), b.Status)
	}
}
func TestDecReviewMembership(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix())
	d := acTestRule()
	d.Kind = "balance"
	r := rvSave(t, m, d, ts-120)
	for i := 0; i < 4; i++ {
		at := ts + int64(i*60)
		row := rvCustomer(at)
		if i > 0 {
			row.Members[0].UserID = 2
		}
		if i >= 2 {
			*row.Members[0].Balance.Quota = 150
		}
		row.SpendPattern.MembershipFingerprint = customerHealthMembershipFingerprint([]customerHealthCompany{{members: row.Members}})
		row.CompanyBalance = customerCompanyBalance(row.Members)
		row.CompanyBalance.compareDailySpend(row.SpendPattern)
		in := &acInputs{MoneyRead: true, Money: []CustomerHealthRow{row}, Target: at}
		m.acEvaluateInputs(t.Context(), time.Unix(at, 0), in)
		n := rvActive(t, m, r)
		t.Logf("company=1 member=%d quota=%d active=%d", row.Members[0].UserID, *row.Members[0].Balance.Quota, n)
		if n > 1 || i >= 2 && n != 0 {
			t.Errorf("old membership remains active at sample %d", i)
		}
	}
}
func decToken(t *testing.T) (*Monitor, int64, func(int64, int64)) {
	m, _ := wbFixture(t)
	m.cfg.TokenMeterEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	now := acMinute(time.Now().Unix())
	rvCheck(t, m.storeDB.Create(&TokenMeterState{SourceEpoch: "epoch", Task: "assess", Through: now - tokenMeterSealDelay}).Error)
	put := func(id, at int64) {
		rvCheck(t, m.storeDB.Create(&TokenMeterFinding{SourceEpoch: "epoch", UserID: 7, LogID: id, Revision: 1, Current: true, Risk: true, PublishedAt: at, OccurredAt: at, RulesJSON: "[]"}).Error)
	}
	return m, now, put
}
func TestDecReviewReuse(t *testing.T) {
	m, now, put := decToken(t)
	put(1, now-91*86400)
	d := acTestRule()
	d.Kind = "token"
	r, err := acSaveRule(m.storeDB, m.cfg.AlertCenter.Environment, "support", d, now-120, "epoch")
	rvCheck(t, err)
	m.acEvaluate(t.Context(), time.Unix(now-60, 0))
	rvCheck(t, m.cleanupTokenMeter(t.Context(), time.Unix(now, 0)))
	put(2, now-1)
	var id int64
	rvCheck(t, m.storeDB.Raw("SELECT rowid FROM token_meter_findings WHERE log_id=2").Scan(&id).Error)
	m.acEvaluate(t.Context(), time.Unix(now, 0))
	m.acEvaluate(t.Context(), time.Unix(now+1, 0))
	n := rvActive(t, m, r)
	c, err := acCursorFor(m.storeDB, r)
	rvCheck(t, err)
	b := m.acTokens(m.storeDB, r, acCursor{}, now, true)
	if len(b.Facts) != 1 || !b.Facts[0].Hit || b.Facts[0].Historical {
		t.Fatalf("bad fixture %+v", b)
	}
	if n != 1 {
		t.Errorf("baseline=%d new rowid=%d preview hit=1 active=%d cursor=%d status=%s", r.Baseline, id, n, c.Position, c.Status)
	}
}
func TestDecReviewBacklog(t *testing.T) {
	m, now, put := decToken(t)
	d := acTestRule()
	d.Kind = "token"
	r, err := acSaveRule(m.storeDB, m.cfg.AlertCenter.Environment, "support", d, now-120, "epoch")
	rvCheck(t, err)
	for i := 1; i <= 205; i++ {
		put(int64(i), now-1)
	}
	for i := 0; i < 3; i++ {
		m.acEvaluate(t.Context(), time.Unix(now+int64(i), 0))
		n := rvActive(t, m, r)
		c, err := acCursorFor(m.storeDB, r)
		rvCheck(t, err)
		t.Logf("tick=%d active=%d consumed=%d status=%s", i+1, n, c.Position, c.Status)
		if n != []int64{100, 200, 205}[i] || c.Status != []string{"partial", "partial", "ok"}[i] {
			t.Fatal("coverage and consumed candidates disagree", n, c.Status)
		}
	}
}
func TestDecReviewRetestEvidence(t *testing.T) {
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
	spec := sdSpec{Parent: old, Kind: "text", Mode: "retest", Scenario: "success", Duration: 4, Resolution: "480p", Payer: "support"}
	wbCall(t, m, r, path+"/preview", map[string]any{"Version": 2, "After": old, "Spec": spec}, &out, 200)
	wbCall(t, m, r, "/seedance/runs/"+out.Run.ID+"/confirm", map[string]any{"Consent": true, "Version": 2, "Digest": out.Digest, "Nonce": out.Nonce}, nil, 202)
	for i := 1; i <= 3; i++ {
		rvCheck(t, m.sdPoll(t.Context(), out.Run.ID, time.Now().Unix()+int64(i*60)))
	}
	code := 500
	f := sdEvidenceInput{Delivery: d.ID, Version: 2, Observed: time.Now().Unix(), Source: "customer", Stage: "callback", HTTP: &code, Identifier: "unknown"}
	wbCall(t, m, r, path+"/evidence", f, nil, 409)
	f.RunID = old
	wbCall(t, m, r, path+"/evidence", f, nil, 409)
	f.RunID = out.Run.ID
	f.Version = 1
	wbCall(t, m, r, path+"/evidence", f, nil, 409)
	f.Version = 2
	wbCall(t, m, r, path+"/evidence", f, nil, 200)
	var detail struct{ Evidence []sdEvidence }
	wbCall(t, m, r, path, nil, &detail, 200)
	if len(detail.Evidence) != 1 || detail.Evidence[0].RunID != out.Run.ID || detail.Evidence[0].Version != 2 {
		t.Fatal("evidence bound outside v2")
	}
	var cmp struct {
		Before, After sdRun
		Stages        sdStages
	}
	wbCall(t, m, r, path+"/compare", map[string]any{"Before": old, "After": out.Run.ID}, &cmp, 200)
	if cmp.After.Version != 2 || cmp.After.State != "succeeded" {
		t.Fatalf("bad fixture %d %s", cmp.After.Version, cmp.After.State)
	}
	if cmp.Stages.Delivery != "客户反馈回调失败" || cmp.Stages.Generation != "已成功" || cmp.Before.State != "failed" {
		t.Errorf("v2 callback HTTP 500: wrong attribution %+v", cmp.Stages)
	}
}
func TestDecReviewMismatch(t *testing.T) {
	m, r := wbFixture(t)
	cfg := &m.cfg.Seedance
	cfg.Simulation = false
	cfg.Environment = "fixture"
	cfg.Ark = true
	cfg.Probe = true
	var d sdDelivery
	wbCall(t, m, r, "/seedance/deliveries", sdDeliveryInput{Customer: "A", Alias: "approved", Provider: "ark", Model: "fixture", Project: "demo", Account: "acct", Subject: "subject", Pool: "pool", ExternalRef: "ref", Verified: true, Concurrency: 2, Key: wbID(), Identifier: "server"}, &d, 200)
	now := time.Now().Unix()
	var k struct{ ID string }
	wbCall(t, m, r, "/seedance/cases", map[string]any{"Delivery": d.ID, "Version": 1, "Occurred": now, "Zone": "Asia/Shanghai", "Operation": "create", "Impact": "单次", "Expected": "正常生成"}, &k, 200)
	path := "/seedance/cases/" + k.ID
	cfg.Contract = wbJSON([]sdContract{{Owner: "operator", Environment: "fixture", Customer: "A", Delivery: d.ID, Version: 1, Account: d.Account, Project: d.Project, Model: d.Model, Identifier: d.Identifier, KeyVersion: "1", Expires: now + 900, Tasks: map[string]sdTaskPermit{"approved": {"job", k.ID, now + 500}}}})
	sdTestNetwork(t, m, r, d)
	count := 0
	m.sdProvider = sdArk{client: &http.Client{Transport: sdWire(func(req *http.Request) (*http.Response, error) {
		count++
		return sdResponse(200, `{"id":"job","status":"succeeded","safety_identifier":"wrong","content":{"video_url":"https://fixture.invalid/file"}}`), nil
	})}}
	var ex struct{ ID string }
	wbCall(t, m, r, path+"/lookup", map[string]any{"Version": 1, "Delivery": d.ID, "External": "approved"}, &ex, 202)
	rvCheck(t, m.sdPoll(t.Context(), ex.ID, now+30))
	var step sdStep
	rvCheck(t, m.storeDB.Table("sd_step").Where("run=?", ex.ID).Take(&step).Error)
	if count != 1 {
		t.Fatal("wrong call count", count)
	}
	var view struct {
		Run    sdRun
		Stages sdStages
	}
	response := wbRequest(m, r, "/seedance/runs/"+ex.ID, nil, "support", roleRoot)
	if response.Code != 200 || strings.Contains(response.Body.String(), "wrong") || strings.Contains(response.Body.String(), "fixture.invalid") {
		t.Fatal("unredacted upstream identifier or artifact")
	}
	wbCall(t, m, r, "/seedance/runs/"+ex.ID, nil, &view, 200)
	if view.Run.Artifact || view.Stages.Acceptance == "已受理" || view.Stages.Generation == "已成功" || !strings.Contains(view.Stages.Query, "不匹配") {
		t.Fatal("untrusted task result", view.Stages)
	}
	if step.Identifier != "mismatch" || step.Status != "query_unknown" {
		t.Errorf("fixture identifier mismatch: stored HTTP=%d status=%s identifier=%q", step.HTTP, step.Status, step.Identifier)
	}
}

func TestDecReviewExternalPending(t *testing.T) {
	m, r := wbFixture(t)
	cfg := &m.cfg.Seedance
	cfg.Simulation = false
	cfg.Environment = "fixture"
	cfg.Ark = true
	cfg.Probe = true
	var d sdDelivery
	wbCall(t, m, r, "/seedance/deliveries", sdDeliveryInput{Customer: "A", Alias: "approved", Provider: "ark", Model: "fixture", Project: "demo", Account: "acct", Subject: "subject", Pool: "pool", ExternalRef: "ref", Verified: true, Concurrency: 2, Key: wbID(), Identifier: "server"}, &d, 200)
	now := time.Now().Unix()
	var k struct{ ID string }
	wbCall(t, m, r, "/seedance/cases", map[string]any{"Delivery": d.ID, "Version": 1, "Occurred": now, "Zone": "Asia/Shanghai", "Operation": "create", "Impact": "单次", "Expected": "正常生成"}, &k, 200)
	path := "/seedance/cases/" + k.ID
	cfg.Contract = wbJSON([]sdContract{{Owner: "operator", Environment: "fixture", Customer: "A", Delivery: d.ID, Version: 1, Account: d.Account, Project: d.Project, Model: d.Model, Identifier: d.Identifier, KeyVersion: "1", Expires: now + 900, Tasks: map[string]sdTaskPermit{"approved": {"job", k.ID, now + 500}}}})
	sdTestNetwork(t, m, r, d)
	count := 0
	m.sdProvider = sdArk{client: &http.Client{Transport: sdWire(func(req *http.Request) (*http.Response, error) {
		count++
		return sdResponse(200, `{"id":"job","status":"succeeded","safety_identifier":"wrong","content":{"video_url":"https://fixture.invalid/file"}}`), nil
	})}}
	var ex struct{ ID string }
	wbCall(t, m, r, path+"/lookup", map[string]any{"Version": 1, "Delivery": d.ID, "External": "approved"}, &ex, 202)
	var data struct {
		Run   sdRun
		Steps []sdStep
	}
	wbCall(t, m, r, "/seedance/runs/"+ex.ID, nil, &data, 200)
	if count != 0 || len(data.Steps) != 0 {
		t.Fatal("unexpected lookup")
	}
	s, _, e := sdAssessStages(m.storeDB, sdRun{}, data.Run, false)
	rvCheck(t, e)
	if s.Acceptance == "已受理" || data.Run.State != "pending_lookup" || s.Query != "待查询" {
		t.Errorf("external alias before first query: calls=%d steps=%d status=%s acceptance=%s", count, len(data.Steps), data.Run.State, s.Acceptance)
	}
}
func TestDecReviewAcceptedThenLimited(t *testing.T) {
	m, r := wbFixture(t)
	_, path := sdFixtureCase(t, m, r)
	m.sdProvider = rvArkLimited{}
	p, a := sdPrepare(t, m, r, path, "success", "", true)
	wbCall(t, m, r, p+"/confirm", a, nil, 202)
	id := strings.TrimPrefix(p, "/seedance/runs/")
	rvCheck(t, m.sdPoll(t.Context(), id, time.Now().Unix()+10))
	var v struct {
		Run   sdRun
		Steps []sdStep
	}
	wbCall(t, m, r, p, nil, &v, 200)
	if len(v.Steps) != 2 || v.Steps[1].Status != "accepted" || v.Steps[0].Status != "limited" || v.Steps[0].HTTP != 429 {
		t.Fatal("bad fixture")
	}
	s, _, e := sdAssessStages(m.storeDB, sdRun{}, v.Run, true)
	rvCheck(t, e)
	if s.Acceptance != "已受理" || s.Query != "查询限流" || s.Generation == "已成功" {
		t.Errorf("POST=%s GET=%d (%s) compare acceptance=%s", v.Steps[1].Status, v.Steps[0].HTTP, v.Steps[0].Status, s.Acceptance)
	}
}
func TestDecReviewControlSimpleRecovery(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix())
	r := rvMail(t, m, "balance", ts, 465)
	r.Recovery = true
	r = rvSave(t, m, r, ts-100)
	mails := decMail(t, m)
	for i := int64(0); i < 3; i++ {
		at := ts + i*60
		row := rvCustomer(at)
		if i >= 1 {
			*row.Members[0].Balance.Quota = 150
			row.CompanyBalance = customerCompanyBalance(row.Members)
			row.CompanyBalance.compareDailySpend(row.SpendPattern)
		}
		rvPub(t, m, r, acMoney(r, []CustomerHealthRow{row}, at), at)
		m.sendDelivery(t.Context(), at)
	}
	decLog(t, m, mails)
	if len(*mails) != 2 || !strings.Contains((*mails)[1], "recovery") {
		t.Error("positive control expected recovery")
	}
}
func TestDecReviewControlTokenNoCleanup(t *testing.T) {
	m, now, put := decToken(t)
	put(1, now-91*86400)
	d := acTestRule()
	d.Kind = "token"
	r, err := acSaveRule(m.storeDB, m.cfg.AlertCenter.Environment, "support", d, now-120, "epoch")
	rvCheck(t, err)
	m.acEvaluate(t.Context(), time.Unix(now-60, 0))
	put(2, now-1)
	m.acEvaluate(t.Context(), time.Unix(now, 0))
	m.acEvaluate(t.Context(), time.Unix(now+1, 0))
	if n := rvActive(t, m, r); n != 1 {
		t.Errorf("without cleanup, wanted 1 active, got %d", n)
	}
}

func TestSeedanceIdentifierResponseMatrix(t *testing.T) {
	create := sdResponse(200, `{"id":"job","safety_identifier":"other-value"}`)
	result := sdArkResponse(create, true, "", "test-value")
	rvCheck(t, create.Body.Close())
	if result.Status != "unknown" || result.Identifier != "mismatch" || result.Task != "" || result.Artifact {
		t.Fatal("mismatched create cannot be trusted or retried")
	}
	for _, tc := range []struct {
		code                int
		body, status, label string
		artifact            bool
	}{
		{200, `{"id":"job","status":"succeeded","safety_identifier":"test-value","content":{"video_url":"https://fixture.invalid/file"}}`, "succeeded", "matched", true},
		{200, `{"id":"job","status":"running"}`, "running", "missing", false},
		{200, `{"id":"job","status":"succeeded","safety_identifier":"other-value","content":{"video_url":"https://fixture.invalid/file"}}`, "succeeded", "mismatch", false},
		{200, `{"id":"other","status":"succeeded","safety_identifier":"test-value"}`, "query_unknown", "", false},
		{429, `{"error":{"code":"RateLimitExceeded"}}`, "limited", "", false},
	} {
		var video string
		response := sdResponse(tc.code, tc.body)
		result := sdDecodeArk(response, false, "job", "test-value", &video)
		rvCheck(t, response.Body.Close())
		if result.Status != tc.status || result.Identifier != tc.label || result.Artifact != tc.artifact || (video != "") != tc.artifact || strings.Contains(wbJSON(result), "-value") {
			t.Fatal("unsafe or incorrect identifier evidence", tc.label)
		}
	}
}

func TestSeedanceAcceptanceSurvivesWait(t *testing.T) {
	m, r := wbFixture(t)
	_, path := sdFixtureCase(t, m, r)
	p, a := sdPrepare(t, m, r, path, "success", "", true)
	wbCall(t, m, r, p+"/confirm", a, nil, 202)
	id := strings.TrimPrefix(p, "/seedance/runs/")
	now := time.Now().Unix()
	check := func(state string) sdRun {
		t.Helper()
		var d struct {
			Run    sdRun
			Stages sdStages
		}
		wbCall(t, m, r, p, nil, &d, 200)
		if d.Stages.Acceptance != "已受理" || d.Run.State != state {
			t.Fatal(state, d.Stages, d.Run.State)
		}
		return d.Run
	}
	first := check("accepted")
	rvCheck(t, m.sdPoll(t.Context(), id, now+950))
	waiting := check("wait_timeout")
	if first.Seq != waiting.Seq {
		t.Fatal("invented upstream step")
	}
	wbCall(t, m, r, p+"/resume", map[string]any{"Version": 1, "Seq": waiting.Seq}, nil, 200)
	resumed := check("pending_lookup")
	wbCall(t, m, r, p+"/stop-wait", map[string]any{"Version": 1, "Seq": resumed.Seq}, nil, 200)
	check("stopped")
}

func TestSeedanceFeedbackCaseBoundary(t *testing.T) {
	m, r := wbFixture(t)
	d, path := sdFixtureCaseWithAlias(t, m, r, "feedback")
	other, foreign := sdFixtureCaseWithAlias(t, m, r, "outside")
	p, a := sdPrepare(t, m, r, path, "success", "", true)
	in := sdEvidenceInput{RunID: strings.TrimPrefix(p, "/seedance/runs/"), Version: 1, Delivery: d.ID, Stage: "callback", Identifier: "unknown", Source: "customer", Observed: time.Now().Unix()}
	wbCall(t, m, r, path+"/evidence", in, nil, 409)
	wbCall(t, m, r, p+"/confirm", a, nil, 202)
	in.Delivery = other.ID
	wbCall(t, m, r, foreign+"/evidence", in, nil, 409)
	in.Delivery = d.ID
	in.Observed -= 120
	wbCall(t, m, r, path+"/evidence", in, nil, 409)
	var n int64
	rvCheck(t, m.storeDB.Table("sd_evidence").Count(&n).Error)
	if n != 0 {
		t.Fatal("unrelated evidence was inserted")
	}
}
