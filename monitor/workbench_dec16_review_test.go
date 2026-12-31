package monitor

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestDec16IndependentRecoveryRetry(t *testing.T) {
	for _, n := range []int{1, 2, 4} {
		t.Run([]string{"", "one_failure", "two_failures", "", "exhausted"}[n], func(t *testing.T) {
			m, _ := wbFixture(t)
			m.cfg.UsageFactsHistorySourceEpoch = "epoch"
			ts := acMinute(time.Now().Unix())
			r := rvMail(t, m, "errors", ts, 465)
			r.Window = 1
			r.Recovery = true
			r = rvSave(t, m, r, ts-120)
			open, recoveries := 0, 0
			m.acSender = func(_ context.Context, _ AlertConfig, subject, body, id string) error {
				if strings.HasSuffix(subject, "recovery") {
					recoveries++
					if recoveries <= n {
						return errACRetryRejected
					}
				} else {
					open++
				}
				return nil
			}
			for delta := int64(0); delta <= 1440; delta += 10 {
				if delta == 180 && n == 2 {
					var path string
					rvCheck(t, m.storeDB.Raw("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path).Error)
					if path == "" {
						t.Fatal("missing db")
					}
					reopened := &Monitor{cfg: m.cfg, acSender: m.acSender}
					m.Close()
					rvCheck(t, reopened.openStore(path))
					t.Cleanup(reopened.Close)
					m = reopened
				}
				at := ts + delta
				if delta%60 == 0 {
					k := 0
					if delta == 0 {
						k = 5
					}
					rvMinute(t, m, at-60, at, at-60, k)
					m.acEvaluate(t.Context(), time.Unix(at, 0))
					c, err := acCursorFor(m.storeDB, r)
					rvCheck(t, err)
					if c.Through != at || c.Status != "ok" {
						t.Fatalf("bad cursor %+v", c)
					}
				}
				m.sendDelivery(t.Context(), at)
			}
			var row acDelivery
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("rule=? AND kind='recovery'", r.ID).Take(&row).Error)
			t.Logf("clock=1440 opening=%d active=%d recovery_calls=%d state=%s result=%s next=%d", open, rvActive(t, m, r), recoveries, row.State, row.Result, row.NextAt-ts)
			want := "accepted"
			if n == 4 {
				want = "failed"
			}
			if open != 1 || rvActive(t, m, r) != 0 || recoveries != min(4, n+1) || row.State != want {
				t.Error("temporary rejection, recovery did not finish despite complete healthy updates")
			}
		})
	}
}
func TestDec16IndependentReminderChange(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix())
	r := rvMail(t, m, "errors", ts, 465)
	r.Reminder = 1
	r = rvSave(t, m, r, ts-120)
	mails := decMail(t, m)
	decFact(t, m, r, ts, true)
	m.sendDelivery(t.Context(), ts)
	decFact(t, m, r, ts+60, true)
	r.Reminder = 60
	r.Cooldown = 30
	r = rvSave(t, m, r, ts+61)
	m.sendDelivery(t.Context(), ts+70)
	decLog(t, m, mails)
	if len(*mails) != 1 {
		t.Errorf("current reminder=%d min cooldown=%d min, sent reminder at +70s", r.Reminder, r.Cooldown)
	}
}
func TestDec16IndependentPreview(t *testing.T) {
	m, router := wbFixture(t)
	m.cfg.TokenMeterEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	now := acMinute(time.Now().Unix())
	rvCheck(t, m.storeDB.Create(&TokenMeterState{SourceEpoch: "epoch", Task: "assess", Through: now}).Error)
	d := acTestRule()
	d.Kind = "token"
	d.Scope = "7"
	r, err := acSaveRule(m.storeDB, m.cfg.AlertCenter.Environment, "support", d, now-1200, "epoch")
	rvCheck(t, err)
	for i := int64(1); i <= 101; i++ {
		user := int64(8)
		if i == 1 {
			user = 7
		}
		rvCheck(t, m.storeDB.Create(&TokenMeterFinding{SourceEpoch: "epoch", UserID: user, LogID: i, Revision: 1, Current: true, Risk: true, PublishedAt: now - 2, OccurredAt: now - 660, RulesJSON: "[]"}).Error)
	}
	var v struct {
		Batch         acBatch
		Hits, Unknown int
	}
	wbCall(t, m, router, "/alert-center/rules/preview", r, &v, 200)
	if rvActive(t, m, r) != 0 {
		t.Fatal("preview wrote events")
	}
	for i := int64(0); i <= 1; i++ {
		m.acEvaluate(t.Context(), time.Unix(now+i, 0))
	}
	c, err := acCursorFor(m.storeDB, r)
	rvCheck(t, err)
	t.Logf("101 candidates in one second, 1 in scope. preview status=%s hits=%d missing=%d, evaluation status=%s active=%d", v.Batch.Status, v.Hits, v.Unknown, c.Status, rvActive(t, m, r))
	if rvActive(t, m, r) != 1 || c.Status != "ok" {
		t.Fatal("unexpected final evaluation")
	}
	if v.Hits != 1 || v.Unknown != 0 || v.Batch.Status != "ok" {
		t.Error("scoped preview reported zero with complete coverage")
	}
}
func TestDec16IndependentCaseFeedback(t *testing.T) {
	m, r := wbFixture(t)
	d, p := sdFixtureCase(t, m, r)
	runPath, a := sdPrepare(t, m, r, p, "success", "", true)
	wbCall(t, m, r, runPath+"/confirm", a, nil, 202)
	id := strings.TrimPrefix(runPath, "/seedance/runs/")
	for i := 1; i <= 3; i++ {
		rvCheck(t, m.sdPoll(t.Context(), id, time.Now().Unix()+int64(i*60)))
	}
	code := 500
	f := sdEvidenceInput{Delivery: d.ID, RunID: id, Version: 1, Observed: time.Now().Unix(), Source: "customer", Stage: "callback", HTTP: &code, Identifier: "unknown"}
	wbCall(t, m, r, p+"/evidence", f, nil, 200)
	var result struct {
		Run    sdRun
		Stages sdStages
	}
	wbCall(t, m, r, runPath, nil, &result, 200)
	if result.Stages.Delivery != "客户反馈回调失败" || result.Stages.Generation != "已成功" {
		t.Fatalf("fixture error %+v", result.Stages)
	}
	t.Logf("before subsequent evidence: %+v", result.Stages)
	// The observation timestamp, rather than arrival order, controls feedback.
	code = 200
	f.Observed++
	f.Stage = "lookup"
	for i := 0; i < 5; i++ {
		f.RequestID = "synthetic-" + string(rune('a'+i))
		wbCall(t, m, r, p+"/evidence", f, nil, 200)
	}
	var detail struct{ Evidence []sdEvidence }
	wbCall(t, m, r, p, nil, &detail, 200)
	wbCall(t, m, r, runPath, nil, &result, 200)
	t.Logf("after five unrelated query records, evidence=%d: %+v", len(detail.Evidence), result.Stages)
	if len(detail.Evidence) != 6 || detail.Evidence[5].Stage != "callback" {
		t.Fatal("missing stored evidence")
	}
	if result.Stages.Delivery != "客户反馈回调失败" {
		t.Error("callback failure no longer used although no later callback occurred")
	}
	export := func(want string) {
		w := wbRequest(m, r, p+"/report", map[string]any{"Audience": "upstream", "Export": true, "Delivery": d.ID}, "support", roleRoot)
		if w.Code != 200 || !strings.Contains(w.Body.String(), want) || !strings.Contains(w.Body.String(), "生成已成功") {
			t.Fatal("export did not preserve independent stages", w.Code, w.Body.String())
		}
	}
	export("客户反馈回调失败")
	f.Stage = "callback"
	f.Observed += 2
	f.RequestID = "later"
	wbCall(t, m, r, p+"/evidence", f, nil, 200)
	f.Observed--
	f.RequestID = "older"
	code = 500
	wbCall(t, m, r, p+"/evidence", f, nil, 200)
	f.Observed += 2
	f.RequestID = "wrong"
	f.Identifier = "mismatch"
	wbCall(t, m, r, p+"/evidence", f, nil, 200)
	export("客户反馈回调成功")
}
func TestDec16IndependentFailedTask(t *testing.T) {
	m, r := wbFixture(t)
	d, path := sdFixtureCase(t, m, r)
	code := 200
	plain := sdEvidenceInput{Version: 1, Delivery: d.ID, Observed: time.Now().Unix(), Source: "upstream", Stage: "lookup", Identifier: "unknown", HTTP: &code, TaskStatus: "failed"}
	first, err := sdDiagnose(plain)
	rvCheck(t, err)
	if !strings.Contains(first, "failed") {
		t.Fatal("control needs failed task status")
	}
	plain.Code = "TaskFailed"
	wbCall(t, m, r, path+"/evidence", plain, nil, 200)
	var detail struct{ Evidence []sdEvidence }
	wbCall(t, m, r, path, nil, &detail, 200)
	if len(detail.Evidence) != 1 {
		t.Fatalf("fixture error %d", len(detail.Evidence))
	}
	f := detail.Evidence[0]
	t.Logf("HTTP 200 lookup, status=failed; without task code=%s, with task code=%s", first, f.Finding)
	if !strings.Contains(f.Finding, "查询成功") || !strings.Contains(f.Finding, "failed") {
		t.Error("explicit terminal status lost when task-level error is present")
	}
	w := wbRequest(m, r, path+"/report", map[string]any{"Audience": "upstream", "Export": true}, "support", roleRoot)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "HTTP 200 TaskFailed") || !strings.Contains(w.Body.String(), f.Finding) {
		t.Fatal("missing terminal diagnosis", w.Code, w.Body.String())
	}
	for _, tc := range []struct {
		http                   int
		code, status, id, want string
	}{
		{200, "TaskFailed", "", "matched", "明确错误"},
		{200, "PermissionDenied", "failed", "matched", "明确错误"},
		{200, "", "unspecified", "unknown", "需另核对"},
		{429, "TaskFailed", "failed", "matched", "查询受限"},
		{200, "TaskFailed", "failed", "mismatch", "未采信"},
	} {
		plain.HTTP, plain.Code, plain.TaskStatus, plain.Identifier = &tc.http, tc.code, tc.status, tc.id
		got, err := sdDiagnose(plain)
		if err != nil || !strings.Contains(got, tc.want) || strings.Contains(got, "生成未成功") {
			t.Fatal(tc, got, err)
		}
	}
}

func TestDec16IndependentBound(t *testing.T) {
	r := make([]byte, 9<<20)
	c := make([]byte, 8<<20)
	limit := 16 << 20
	if len(r) > limit || len(c) > limit {
		t.Fatal("bad inputs")
	}
	for _, a := range [][]byte{r, c} {
		raw, err := ggPackPublication(a)
		rvCheck(t, err)
		plain, err := ggUnpackPublication(raw)
		rvCheck(t, err)
		if len(plain) != len(a) {
			t.Fatal("reader input error")
		}
	}
	if err := ggCheckPublicationBound(r, c); err != nil {
		t.Errorf("reader accepts each segment, both within v1.20.0 bounds. writer: %s", err)
	}
	if ggCheckPublicationBound(make([]byte, limit+1), nil) == nil {
		t.Fatal("oversize report should be rejected")
	}
}

func TestDec16ReminderLeaseAndCooldown(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix())
	r := rvMail(t, m, "errors", ts, 465)
	r.Reminder = 1
	r = rvSave(t, m, r, ts-120)
	mails := decMail(t, m)
	decFact(t, m, r, ts, true)
	m.sendDelivery(t.Context(), ts)
	decFact(t, m, r, ts+60, true)
	lease, err := m.claimDelivery(t.Context(), ts+60)
	rvCheck(t, err)
	if lease.Lease == "" || lease.Kind != "remind" {
		t.Fatal("missing lease")
	}
	r.Reminder, r.Cooldown = 60, 30
	r = rvSave(t, m, r, ts+61)
	batch, err := m.acPrepareBatch(m.storeDB, lease, ts+70)
	rvCheck(t, err)
	if len(batch.rows) > 0 {
		t.Fatal("old lease still valid")
	}
	var row acDelivery
	read := func(want int64) {
		rvCheck(t, m.storeDB.Table("ac_delivery").Where("id=?", lease.ID).Take(&row).Error)
		if row.NextAt != ts+want || row.State != "pending" || row.Lease != "" {
			t.Fatal("wrong reminder due", row, want)
		}
	}
	read(3600)
	r.Reminder = 30
	r = rvSave(t, m, r, ts+78)
	read(1800)
	r.Cooldown, r.Reminder = 0, 2
	r = rvSave(t, m, r, ts+80)
	read(120)
	m.sendDelivery(t.Context(), ts+119)
	if len(*mails) != 1 {
		t.Fatal("early")
	}
	decFact(t, m, r, ts+120, true)
	m.sendDelivery(t.Context(), ts+120)
	m.sendDelivery(t.Context(), ts+121)
	if len(*mails) != 2 {
		t.Fatal("expected one due reminder", *mails)
	}
}
func TestDec16PreviewDisclosesBudget(t *testing.T) {
	m, router := wbFixture(t)
	m.cfg.TokenMeterEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	now := time.Now().Unix()
	rvCheck(t, m.storeDB.Create(&TokenMeterState{SourceEpoch: "epoch", Task: "assess", Through: acMinute(now)}).Error)
	r := acTestRule()
	r.Kind, r.Scope = "token", "7"
	rvCheck(t, m.storeDB.Exec("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1001) INSERT INTO token_meter_findings(source_epoch,log_id,user_id,revision,current,risk,published_at,occurred_at,rules_json) SELECT 'epoch',i,CASE WHEN i=1 THEN 7 ELSE 8 END,1,1,1,?,?,'[]' FROM n", now, now-660).Error)
	var v struct {
		Batch  acBatch
		Reason string
		Hits   int
	}
	wbCall(t, m, router, "/alert-center/rules/preview", r, &v, 200)
	if v.Batch.Status != "partial" || !strings.Contains(v.Reason, "未完整评估") {
		t.Fatal(v.Batch.Status, v.Reason)
	}
	var n int64
	for _, table := range []string{"ac_source_cursor", "ac_event", "ac_delivery"} {
		rvCheck(t, m.storeDB.Table(table).Count(&n).Error)
		if n != 0 {
			t.Fatal(table, n)
		}
	}
}
