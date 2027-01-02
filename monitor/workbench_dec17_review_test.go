package monitor

import (
	"context"
	"errors"
	"github.com/gin-gonic/gin"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEdge19ConflictingCallback(t *testing.T) {
	m, router := wbFixture(t)
	d, p := sdFixtureCase(t, m, router)
	runPath, a := sdPrepare(t, m, router, p, "success", "", true)
	wbCall(t, m, router, runPath+"/confirm", a, nil, 202)
	id := strings.TrimPrefix(runPath, "/seedance/runs/")
	for i := 1; i <= 3; i++ {
		rvCheck(t, m.sdPoll(t.Context(), id, time.Now().Unix()+int64(i*60)))
	}
	code := 500
	f := sdEvidenceInput{Delivery: d.ID, RunID: id, Version: 1, Observed: time.Now().Unix(), Source: "customer", Stage: "callback", HTTP: &code, Identifier: "unknown"}
	wbCall(t, m, router, p+"/evidence", f, nil, 200)
	var result struct {
		Run    sdRun
		Stages sdStages
	}
	wbCall(t, m, router, runPath, nil, &result, 200)
	t.Logf("before: %+v", result.Stages)
	if result.Stages.Delivery != "客户反馈回调失败" {
		t.Fatal("failed control")
	}
	code = 200
	f.Code = "PermissionDenied"
	f.RequestID = "denied-200"
	f.Observed++
	wbCall(t, m, router, p+"/evidence", f, nil, 200)
	var det struct{ Evidence []sdEvidence }
	wbCall(t, m, router, p, nil, &det, 200)
	wbCall(t, m, router, runPath, nil, &result, 200)
	t.Logf("HTTP=200 code=%s finding=%s stages=%+v", det.Evidence[0].Code, det.Evidence[0].Finding, result.Stages)
	w := wbRequest(m, router, p+"/report", map[string]any{"Audience": "upstream", "Export": true, "Delivery": d.ID}, "support", roleRoot)
	if w.Code != 200 {
		t.Fatal("report", w.Code)
	}
	t.Logf("upstream report HTTP=%d contains permission error=%v contains callback success=%v", w.Code, strings.Contains(w.Body.String(), "PermissionDenied"), strings.Contains(w.Body.String(), "回调成功"))
	if strings.Contains(w.Body.String(), "回调成功") {
		t.Error("conflicting callback is called successful in upstream export")
	}
	if strings.Contains(result.Stages.Delivery, "回调成功") {
		t.Error("explicit failure in 200 envelope cannot certify successful callback")
	}
}
func TestEdge19Aggregate(t *testing.T) {
	m, _ := wbFixture(t)
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	ts := acMinute(time.Now().Unix())
	r := rvMail(t, m, "errors", ts, 465)
	r.Window = 1
	r.Confirm = 2
	r.Aggregate = 90
	r = rvSave(t, m, r, ts-120)
	var mail []string
	m.acSender = func(_ context.Context, _ AlertConfig, subject, body, id string) error {
		mail = append(mail, subject+" "+body)
		return nil
	}
	for i, n := range []int{6, 6, 1, 1} {
		at := ts + int64(i)*60
		rvMinute(t, m, at-60, at, at-60, n)
		m.acEvaluate(t.Context(), time.Unix(at, 0))
		for x := at; x < at+60; x += 10 {
			m.sendDelivery(t.Context(), x)
		}
	}
	decLog(t, m, &mail)
	if len(mail) != 1 || !strings.Contains(mail[0], "6 条正式错误日志") || !strings.Contains(mail[0], "当前观测值 1") || rvActive(t, m, r) != 0 {
		t.Fatal("opening or recovery", mail)
	}
	if len(mail) > 0 && strings.Contains(mail[0], "1 条正式错误日志") {
		t.Error("opening advertises below-threshold evidence instead of the triggering evidence")
	}
}
func TestEdge19SendingSwitch(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix())
	r := rvMail(t, m, "errors", ts, 465)
	r.Reminder = 1
	r = rvSave(t, m, r, ts-120)
	var mail []string
	m.acSender = func(_ context.Context, _ AlertConfig, subject, body, id string) error {
		mail = append(mail, subject)
		if len(mail) == 2 {
			r.Reminder = 0
			r = rvSave(t, m, r, ts+61)
			return errACRetryRejected
		}
		return nil
	}
	for i := int64(0); i <= 20; i++ {
		at := ts + i*60
		if i == 5 {
			r.Reminder = 1
			r = rvSave(t, m, r, at-1)
		}
		if i == 5 || i == 20 {
			var e acEvent
			rvCheck(t, m.storeDB.Table("ac_event").Where("rule=?", r.ID).Take(&e).Error)
			t.Logf("minute %d, reminder=%d, prior hits=%d status=%s delivery=%s", i, r.Reminder, e.Hits, e.Status, e.Delivery)
		}
		decFact(t, m, r, at, true)
		m.sendDelivery(t.Context(), at)
	}
	decLog(t, m, &mail)
	if len(mail) <= 2 {
		t.Error("no new reminders after re-enabling with fresh hits")
	}
}

func checkDec17ReminderInFlight(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failure error
		want    int
	}{{"accepted", nil, 3}, {"unknown", errors.New("lost acknowledgement"), 2}, {"temporary", errACRetryRejected, 3}} {
		t.Run(tc.name, func(t *testing.T) {
			base, _ := wbFixture(t)
			cfg := base.cfg
			dir := t.TempDir()
			cfg.StorePath = filepath.Join(dir, "main.db")
			cfg.UsageFactsStorePath = filepath.Join(dir, "facts.db")
			cfg.StoreBackupDir = filepath.Join(dir, "backup")
			m := &Monitor{cfg: cfg}
			rvCheck(t, m.openStore(cfg.StorePath))
			t.Cleanup(m.Close)
			now := acMinute(time.Now().Unix())
			r := rvMail(t, m, "errors", now, 465)
			r.Reminder = 1
			r = rvSave(t, m, r, now-120)
			n := 0
			sender := func(_ context.Context, _ AlertConfig, subject, body, id string) error {
				n++
				if n == 2 {
					r.Reminder = 0
					r = rvSave(t, m, r, now+61)
					return tc.failure
				}
				return nil
			}
			m.acSender = sender
			for i := int64(0); i < 7; i++ {
				at := now + 60*i
				if i == 3 {
					cfg := m.cfg
					m.Close()
					m = &Monitor{cfg: cfg, acSender: sender}
					rvCheck(t, m.openStore(cfg.StorePath))
					t.Cleanup(m.Close)
					r.Reminder = 5
					r = rvSave(t, m, r, at-1)
				}
				decFact(t, m, r, at, true)
				m.sendDelivery(t.Context(), at)
				if i == 2 {
					var last int64
					rvCheck(t, m.storeDB.Raw("SELECT last_sent FROM ac_subject_state WHERE rule=?", r.ID).Scan(&last).Error)
					if last != now && tc.failure != nil || tc.failure == nil && last != now+60 {
						t.Fatal("cooldown changed", last)
					}
				}
				if i < 5 && n > 2 {
					t.Fatal("early reminder")
				}
			}
			if n != tc.want {
				t.Fatal(n)
			}
		})
	}
}

func checkDec17CallbackChronology(t *testing.T) {
	m, r := wbFixture(t)
	d, path := sdFixtureCase(t, m, r)
	runPath, auth := sdPrepare(t, m, r, path, "success", "", true)
	wbCall(t, m, r, runPath+"/confirm", auth, nil, 202)
	id := strings.TrimPrefix(runPath, "/seedance/runs/")
	now := time.Now().Unix()
	wrong := sdEvidenceInput{RunID: id, Delivery: d.ID, Version: d.Version, TaskID: "other", Source: "customer", Stage: "callback", Observed: now, Code: "OK", Identifier: "matched"}
	wbCall(t, m, r, path+"/evidence", wrong, nil, 409)
	for _, tc := range []struct {
		at       int64
		code     string
		http     int
		id, want string
	}{
		{0, "", 500, "matched", "回调失败"}, {3, "custom", 200, "matched", "回调失败"}, {4, "PermissionDenied", 200, "matched", "冲突"}, {5, "OK", 200, "mismatch", "冲突"}, {6, "Success", 200, "matched", "回调成功"}, {2, "", 500, "matched", "回调成功"},
	} {
		f := sdEvidenceInput{RunID: id, Delivery: d.ID, Version: d.Version, Source: "customer", Stage: "callback", Observed: now + tc.at, HTTP: &tc.http, Code: tc.code, Identifier: tc.id}
		wbCall(t, m, r, path+"/evidence", f, nil, 200)
		var v struct{ Stages sdStages }
		wbCall(t, m, r, runPath, nil, &v, 200)
		if !strings.Contains(v.Stages.Delivery, tc.want) {
			t.Fatal(tc, v.Stages)
		}
		for _, audience := range []string{"customer", "upstream"} {
			w := wbRequest(m, r, path+"/report", gin.H{"Audience": audience, "Export": true, "Delivery": d.ID}, "support", roleRoot)
			if w.Code != 200 || !strings.Contains(w.Body.String(), tc.want) {
				t.Fatal(tc, audience, w.Code)
			}
		}
	}
}

func TestDec17Policies(t *testing.T) {
	t.Run("CallbackChronology", checkDec17CallbackChronology)
	t.Run("ReminderInFlight", checkDec17ReminderInFlight)
	t.Run("Aggregation", checkDec17Aggregate)
}
func checkDec17Aggregate(t *testing.T) {
	for _, tc := range []struct {
		name      string
		counts    []int
		aggregate int
		want      string
	}{
		{"sustained", []int{6, 6, 7, 8}, 90, "7 条正式错误日志"},
		{"withdrawn", []int{6, 6, 1, 1}, 150, ""},
		{"retrigger", []int{6, 6, 1, 1, 9, 9, 8, 8, 8}, 150, "9 条正式错误日志"},
		{"corrected", []int{6, 6, 7, 7}, 90, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, _ := wbFixture(t)
			m.cfg.UsageFactsHistorySourceEpoch = "epoch"
			ts := acMinute(time.Now().Unix())
			r := rvMail(t, m, "errors", ts, 465)
			r.Window, r.Confirm, r.Aggregate = 1, 2, tc.aggregate
			rvSave(t, m, r, ts-120)
			var mail []string
			m.acSender = func(_ context.Context, _ AlertConfig, subject, body, id string) error {
				mail = append(mail, body)
				return nil
			}
			for i, n := range tc.counts {
				at := ts + int64(i)*60
				rvMinute(t, m, at-60, at, at-60, n)
				m.acEvaluate(t.Context(), time.Unix(at, 0))
				if i == 1 && tc.name == "corrected" {
					rvMinute(t, m, at-60, at, at-60, 1)
					m.acEvaluate(t.Context(), time.Unix(at+1, 0))
				}
				for x := at + 2; x < at+60; x += 10 {
					m.sendDelivery(t.Context(), x)
				}
			}
			if tc.want == "" && len(mail) != 0 || tc.want != "" && (len(mail) != 1 || !strings.Contains(mail[0], tc.want)) {
				t.Fatal(tc.name, mail)
			}
		})
	}
}
