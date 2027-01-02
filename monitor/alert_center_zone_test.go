package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

func checkZoneAPI(t *testing.T) {
	m, r := wbFixture(t)
	m.cfg.UsageFactsHistorySourceEpoch = "fixture"
	var before struct{ Zones []acZoneStatus }
	wbCall(t, m, r, "/alert-center/overview", nil, &before, 200)
	if len(before.Zones) != 4 {
		t.Fatal("zones")
	}
	for i, item := range before.Zones {
		z := item.Config
		if z.Version != 0 || z.Enabled || z.Mail.Enabled || len(z.Mail.Recipients) > 0 {
			t.Fatal("defaults")
		}
		path := "/alert-center/zones/" + item.Zone + "/"
		if wbRequest(m, r, path+"save", z, "support", roleAdmin).Code != 403 {
			t.Fatal("admin changed zone")
		}
		addr := item.Zone + "@example.invalid"
		z.Enabled, z.Mail.Enabled, z.Mail.Cooldown = true, true, 10+i
		wbCall(t, m, r, path+"save", z, nil, 422)
		z.Mail.Recipients = []string{addr + "\r\nBcc: injected@example.invalid"}
		wbCall(t, m, r, path+"save", z, nil, 422)
		z.Mail.Recipients = []string{" " + addr + "，" + strings.ToUpper(addr) + "\n" + addr}
		if tr := z.Triggers; tr != nil {
			tr.Channel.Enabled = false
			tr.Customer.Enabled = false
			wbCall(t, m, r, path+"save", z, nil, 422)
			tr.Page.Enabled = true
			tr.Page.K = 6
			wbCall(t, m, r, path+"save", z, nil, 422)
			tr.Page.K = 5
			tr.Channel.Minutes = 61
			wbCall(t, m, r, path+"save", z, nil, 422)
			tr.Channel.Minutes = 60
			tr.Customer.Count = 1000000
		}
		wbCall(t, m, r, path+"preview", z, nil, 200)
		var saved acZone
		wbCall(t, m, r, path+"save", z, &saved, 200)
		wbCall(t, m, r, path+"save", z, nil, 409)
		if saved.Version != 1 || len(saved.Mail.Recipients) != 1 || saved.Mail.Recipients[0] != addr {
			t.Fatal("wrong revision or address")
		}
		var out struct{ State string }
		wbCall(t, m, r, path+"test", map[string]int{"version": 1}, &out, 200)
		if out.State != "restricted" {
			t.Fatal("notify off")
		}
	}
	var after struct {
		Zones []acZoneStatus
		Rules []acRule
	}
	wbCall(t, m, r, "/alert-center/overview", nil, &after, 200)
	if len(after.Rules) != 8 {
		t.Fatal(len(after.Rules))
	}
	for i, v := range after.Zones {
		if v.Config.Mail.Cooldown != 10+i || strings.Join(v.Config.Mail.Recipients, ",") != v.Zone+"@example.invalid" {
			t.Fatal("crossed settings")
		}
	}
	w := wbRequest(m, r, "/alert-center/overview", nil, "support", roleAdmin)
	if w.Code != 200 || strings.Contains(w.Body.String(), "@example.invalid") {
		t.Fatal("admin exposure")
	}
	wbCall(t, m, r, "/alert-center/rules", acTestRule(), nil, 409)
	wbCall(t, m, r, "/alert-center/rules", after.Rules[0], nil, 422)
	var n int64
	rvCheck(t, m.storeDB.Table("ac_delivery").Count(&n).Error)
	if n != 0 {
		t.Fatal("preview queued mail")
	}
}

func checkZoneUpgrade(t *testing.T) {
	m, r := wbFixture(t)
	old := acTestRule()
	old.Reminder = 35
	old.Cooldown = 20
	old.Scope = "7"
	var saved acRule
	wbCall(t, m, r, "/alert-center/rules", old, &saved, 200)
	for _, name := range []string{"ac_zone", "ac_zone_test", "ac_problem_minute", "ac_problem_scan", "ac_token_owner", "ac_token_wait", "ac_token_scan", "ac_dispatch_turn", "ac_test_binding", "ac_token_due"} {
		rvCheck(t, m.storeDB.Migrator().DropTable(name))
	}
	rvCheck(t, migrateWorkbenches(m.storeDB))
	rvCheck(t, migrateWorkbenches(m.storeDB))
	var after struct{ Zones []acZoneStatus }
	wbCall(t, m, r, "/alert-center/overview", nil, &after, 200)
	z := after.Zones[0].Config
	if z.Enabled || z.Mail.Enabled || z.Mail.Cooldown != 20 || z.Mail.Reminder != 35 || z.Legacy == "" {
		t.Fatal(z)
	}
	wbCall(t, m, r, "/alert-center/zones/troubleshoot/save", acZoneDefault("troubleshoot"), nil, 409)
	z.Enabled = true
	wbCall(t, m, r, "/alert-center/zones/troubleshoot/save", z, &z, 200)
	if z.Legacy != "" {
		t.Fatal("consumed authorization retained")
	}
	legacy, err := acReadRule(m.storeDB, "test", saved.ID)
	rvCheck(t, err)
	if legacy.Enabled || legacy.Scope != "7" {
		t.Fatal("legacy not retired safely")
	}
	current, err := acListRules(m.storeDB, "test", true)
	rvCheck(t, err)
	z.Triggers.Channel.Count++
	wbCall(t, m, r, "/alert-center/zones/troubleshoot/save", z, nil, 200)
	for _, v := range current {
		next, err := acReadRule(m.storeDB, "test", v.ID)
		rvCheck(t, err)
		if (next.Condition != v.Condition) != (v.Group == "channel") {
			t.Fatal("condition changed", v.Group)
		}
	}
}

func zoneRows(ts int64) []logChainSeedRow {
	var rows []logChainSeedRow
	for i := range 7 {
		row := logChainSeedRow{ID: int64(i + 1), CreatedAt: ts - 30, UserID: 7, Username: "alice", Group: "G1", ChannelID: 11, ModelName: "model", Type: 5, Content: "status_code=429 limit raw-secret", RequestID: fmt.Sprint("request-private-", i)}
		if i >= 2 && i <= 4 {
			row.UserID = 8
			row.Username = "bob"
			row.Group = "G2"
		}
		if i == 5 {
			row.ChannelID = 12
			row.CreatedAt = ts - 61
		}
		if i == 6 {
			row.Content = "status_code=429 other"
		}
		rows = append(rows, row)
	}
	return rows
}
func zoneTestRule(t *testing.T, m *Monitor, z acZone, key string, ts int64) map[string]acRule {
	t.Helper()
	rvCheck(t, m.wbWrite(t.Context(), func(tx *gorm.DB) error { return m.acStoreZone(tx, key, "tester", z, ts-1800) }))
	rules, err := acListRules(m.storeDB, m.cfg.AlertCenter.Environment, true)
	rvCheck(t, err)
	current, _, _ := acPrevious(key, rules)
	return current
}
func checkZoneCountPages(t *testing.T) {
	ts := time.Date(2026, 12, 20, 0, 1, 0, 0, cstLocation).Unix()
	base := zoneRows(ts)[0]
	var rows []logChainSeedRow
	for i := range 205 {
		v := base
		v.ID = int64(1 + i)
		if i == 204 {
			v.UserID++
		}
		rows = append(rows, v)
	}
	m := newLogChainExecMonitor(t, rows)
	m.cfg.AlertCenter = AlertCenterSettings{Enabled: true, Evaluate: true, Environment: "test"}
	m.cfg.UsageFactsHistorySourceEpoch = "fixture"
	m.cfg.BackgroundSourceMinStartIntervalMS = 1
	z := acZoneDefault("troubleshoot")
	z.Enabled = true
	z.Triggers.Channel.Count = 205
	z.Triggers.Customer.Count = 205
	rules := zoneTestRule(t, m, z, "troubleshoot", ts)
	ctx := t.Context()
	m.acEvaluate(ctx, time.Unix(ts, 0))
	m.acEvaluate(ctx, time.Unix(ts, 0))
	for _, group := range []string{"channel", "customer"} {
		r := rules["errors/"+group]
		counts, err := m.acReadProblems(m.storeDB, ts, r.Window)
		rvCheck(t, err)
		if len(counts) != 2 {
			t.Fatal("lost distinct identities", counts)
		}
		if (rvActive(t, m, r) == 1) != (group == "channel") {
			t.Fatal(group, "wrong threshold")
		}
		for _, n := range []int{204, 205, 206} {
			r.Threshold = n
			b := m.acPreviewProblems(ctx, r, time.Unix(ts, 0), &acProblemScan{From: ts - 60*int64(r.Window), To: ts})
			var hits int
			for _, f := range b.Facts {
				if f.Hit {
					hits++
				}
			}
			want := n <= 204 || n == 205 && group == "channel"
			if b.Status != "ok" || hits > 1 || (hits == 1) != want {
				t.Fatal(n, group, b)
			}
		}
	}
	scan := acProblemScan{From: ts - 60, To: ts}
	tag := LogChainRow{ID: 2, CreatedAt: ts - 1, Type: 2, ChannelID: 11, AnomalyTags: []string{"response_failed"}}
	rvCheck(t, scan.appendPage([]LogChainRow{tag, tag, {ID: 1, CreatedAt: ts - 2, Type: 2}}, false))
	if len(scan.Minutes[0].Rows) != 1 || scan.Minutes[0].Rows[0].Count != 1 || !strings.Contains(scan.Minutes[0].Rows[0].Label, "流内失败") {
		t.Fatal(scan)
	}
}
func checkZoneProjection(t *testing.T) {
	t.Run("CountPages", checkZoneCountPages)
	t.Run("ResumeOneMinute", checkZoneResumeOneMinute)
	ts := time.Date(2026, 12, 20, 0, 1, 0, 0, cstLocation).Unix()
	rows := zoneRows(ts)
	m := newLogChainExecMonitor(t, rows)
	m.cfg.AlertCenter = AlertCenterSettings{Enabled: true, Evaluate: true, Environment: "test"}
	m.cfg.UsageFactsHistorySourceEpoch = "fixture"
	m.cfg.BackgroundSourceMinStartIntervalMS = 1
	z := acZoneDefault("troubleshoot")
	z.Enabled = true
	z.Triggers.Page.Enabled = true
	rules := zoneTestRule(t, m, z, "troubleshoot", ts)
	ctx := t.Context()
	for range 2 {
		m.acEvaluate(ctx, time.Unix(ts, 0))
	}
	for group, want := range map[string]int64{"channel": 1, "customer": 2, "rank": 2} {
		r := rules["errors/"+group]
		c, err := acCursorFor(m.storeDB, r)
		rvCheck(t, err)
		if n := rvActive(t, m, r); n != want || c.Status != "ok" {
			t.Fatal(group, c, n, want)
		}
	}
	got, err := m.acReadProblems(m.storeDB, ts, 10)
	rvCheck(t, err)
	total := 0
	for _, x := range got {
		total += x.Count
	}
	if total != 7 || strings.Contains(wbJSON(got), "raw-secret") {
		t.Fatal("duplicate or unsafe projection", total)
	}
	_, err = m.prodDB.Exec("UPDATE logs SET content='status_code=429 other' WHERE id=1")
	rvCheck(t, err)
	m.acEvaluate(ctx, time.Unix(ts+2, 0))
	if rvActive(t, m, rules["errors/channel"]) != 0 {
		t.Fatal("revision not applied")
	}
	rvCheck(t, m.storeDB.Exec("DELETE FROM ac_problem_minute WHERE bucket=?", ts-180).Error)
	if _, err = m.acReadProblems(m.storeDB, ts, 5); err == nil {
		t.Fatal("missing middle minute accepted")
	}
}

func checkZoneRanking(t *testing.T) {
	var rows []LogChainRow
	for i := range 101 {
		msg := "zeta"
		if i >= 50 && i < 100 {
			msg = "alpha"
		}
		rows = append(rows, LogChainRow{ID: int64(101 - i), Type: 5, Content: msg, UserID: 42, ChannelID: 1})
	}
	r := acZoneDefault("troubleshoot").rules("troubleshoot")[2]
	top := func(n int) string { return computeLogChainBlastRadius(rows[:n]).Reasons.Items[0].Reason }
	if top(50) == top(100) || top(101) == top(100) {
		t.Fatal("fixture must distinguish rows 51-100 and 101")
	}
	for _, k := range []int{1, 5} {
		r.Threshold = k
		for _, n := range []int{0, 50, 100, 101} {
			s := logChainScope{FromTs: 1, ToTs: 601, Limit: 100, Anomaly: anomalyErrAnom}
			expected := computeLogChainBlastRadiusForScope(rows[:min(n, 100)], s, n > 100)
			got := acRankPage(r, rows[:n], s, n > 100, "test")
			if len(got.Facts) != min(k, len(expected.Reasons.Items)) {
				t.Fatal(k, n, got)
			}
			for i, v := range expected.Reasons.Items[:len(got.Facts)] {
				found := false
				for _, f := range got.Facts {
					if f.Subject == wbDigest("ac-reason/v1", v.Reason) && strings.Contains(f.Evidence, fmt.Sprintf("首屏第 %d 名", i+1)) {
						found = true
					}
				}
				if !found {
					t.Fatal(k, n, i)
				}
			}
		}
	}
}

func zoneCompany(ts int64, cents int64, stability float64) CustomerHealthRow {
	row := acLoadSamples(ts).Money[0]
	row.Company = "sample"
	row.MetricsReady = true
	row.StabilityPct = &stability
	row.Total = 100
	value := cents * quotaPerUSD / 100
	row.Members[0].Balance.Quota = &value
	row.SpendPattern.Weekday.Full.medianQuota = big.NewRat(100*quotaPerUSD, 1)
	row.CompanyBalance = customerCompanyBalance(row.Members)
	row.CompanyBalance.compareDailySpend(row.SpendPattern)
	return row
}
func checkZoneLeasedMonthly(t *testing.T) {
	m, _ := wbFixture(t)
	ts := zoneLiveCompany(t, m)
	row := zoneCompany(ts, 4999, 88)
	z := acZoneDefault("maintenance")
	z.Enabled = true
	z.Mail = acMailSettings{Enabled: true, Recipients: []string{"only@example.invalid"}, Aggregate: 5}
	cfg := defaultAlertConfig()
	cfg.Enabled = true
	cfg.SMTPHost = "smtp.invalid"
	cfg.SMTPPort = 465
	rvCheck(t, m.saveAlertConfig(cfg))
	m.cfg.AlertCenter.Notify = true
	m.cfg.AlertCenter.SingleOwner = true
	m.cfg.AlertsDisabled = false
	rules := zoneTestRule(t, m, z, "maintenance", ts)
	m.acEvaluate(t.Context(), time.Unix(ts, 0))
	d, err := m.claimDelivery(t.Context(), ts+5)
	rvCheck(t, err)
	var n int64
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("lease=? AND state='leased'", d.Lease).Count(&n).Error)
	if n != 3 {
		t.Fatal("maintenance lease", n)
	}
	wbCall(t, m, monthlyAPI(m), "/customer-health/groups/update", map[string]any{"id": row.GroupID, "monthly_card": true}, nil, 200)
	var out acEnvelope
	rvCheck(t, m.wbWrite(t.Context(), func(tx *gorm.DB) error { var e error; out, e = m.acPrepareBatch(tx, d, ts+6); return e }))
	if len(out.events) != 2 || strings.Contains(acZoneBody(out.events), "余额") || rvActive(t, m, rules["balance/"]) != 0 {
		t.Fatal("monthly switch affected other mail", len(out.events))
	}
	rvCheck(t, m.acFinishBatch(out.rows, nil, ts+7))
}
func checkZoneCompany(t *testing.T) {
	t.Run("LeasedMonthly", checkZoneLeasedMonthly)
	ts := acMinute(time.Now().Unix())
	rules := acZoneDefault("maintenance").rules("maintenance")
	for _, c := range []int64{4999, 5000, 8000} {
		for _, pct := range []float64{89.99, 90, 100} {
			row := zoneCompany(ts, c, pct)
			f := acStabilityFact(row, ts-60, ts)
			if f.Unknown || f.Hit != (pct < 90) {
				t.Fatal(c, pct, f)
			}
			b := acMoneyFact(rules[2], row, ts)
			if b.Unknown || b.Hit != (c < 5000) {
				t.Fatal(b)
			}
			row.StabilityPct = nil
			row.MonthlyCard = true
			if !acStabilityFact(row, ts-60, ts).Unknown || !acMoneyFact(rules[2], row, ts).Removed || !acMoneyFact(rules[1], row, ts).Hit {
				t.Fatal("monthly exclusion")
			}
			row.SpendPattern.Decision = "unknown"
			if !acMoneyFact(rules[1], row, ts).Unknown {
				t.Fatal("missing evidence")
			}
		}
	}
}

func zonePause(t *testing.T, m *Monitor, ts int64) *ggRealtimeReport {
	t.Helper()
	r, _ := ggActionFixture()
	r.Metrics = append(r.Metrics, r.Metrics...)
	groups := map[[2]string][]*ggMetrics{}
	for i := range r.Metrics {
		v := &r.Metrics[i]
		v.Group = "G/1"
		v.Model = "m/a"
		if i >= 3 {
			v.Group = "G/2"
			v.Model = "m/b"
			v.Rules = nil
		}
		v.Key = ggKey(ggMetricKey{v.Group, v.Model, v.ChannelID})
		groups[[2]string{v.Group, v.Model}] = append(groups[[2]string{v.Group, v.Model}], v)
	}
	p := groupGovernancePolicy()
	ggPlanActions(&r, groups, p)
	r.ConfigReady = true
	r.RequestsComplete = true
	r.AdviceReady = true
	r.Through = ts
	r.Policy = p
	r.Version = p.Version
	r.Status = "ok"
	ggSummarizeChannels(&r, &ggControl{}, "fixture", p)
	for i := range r.Channels {
		for j := range r.Channels[i].Evidence {
			v := &r.Channels[i].Evidence[j]
			v.From += ts - 6000
			v.To += ts - 6000
		}
	}
	for i := range r.Actions {
		for j := range r.Actions[i].Triggers {
			v := &r.Actions[i].Triggers[j]
			v.From += ts - 6000
			v.To += ts - 6000
		}
	}
	rvCheck(t, m.storeDB.Create(&GroupGovernanceRealtimeState{ID: 1, Through: ts, UpdatedAt: time.Now().Unix(), ReportJSON: wbJSON(r), ControlJSON: "{}"}).Error)
	fresh, err := m.loadGroupGovernanceRealtime(t.Context())
	rvCheck(t, err)
	if len(fresh.Actions) != 1 || fresh.Actions[0].Kind != "pause" || len(fresh.Actions[0].Scope) != 2 {
		t.Fatal("planner", fresh.Actions)
	}
	return fresh
}
func zonePut(t *testing.T, m *Monitor, ts, id, rev int64, risk bool) TokenMeterFinding {
	t.Helper()
	value := int64(500)
	row := TokenMeterFinding{SourceEpoch: "fixture", LogID: id, Revision: rev, Current: true, Risk: risk, OccurredAt: ts - 700, PublishedAt: ts - 10, ChannelID: 23, UserID: 11, Model: "demo", RulesJSON: `[{"Status":"hit","Code":"price"},{"Status":"hit","Code":"rate"}]`, EvidenceGrade: "A", ActualQuota: &value}
	db := m.tokenMeterStore()
	if rev > 1 {
		rvCheck(t, db.Model(&TokenMeterFinding{}).Where("source_epoch=? AND log_id=?", row.SourceEpoch, id).Update("current", false).Error)
	}
	rvCheck(t, db.Create(&row).Error)
	return row
}
func zoneSMTP(t *testing.T, m *Monitor, address string, want ...string) func() {
	cfg, opt, ch := acSMTPFixture(t, "success")
	cfg.Enabled = true
	rvCheck(t, m.saveAlertConfig(cfg))
	m.cfg.AlertsDisabled = false
	m.cfg.AlertCenter.Notify = true
	m.cfg.AlertCenter.SingleOwner = true
	sends := 0
	m.acSender = func(ctx context.Context, c AlertConfig, title, body, key string) error {
		sends++
		if c.Recipients != address || (!strings.Contains(title, "test") && !strings.Contains(title, "测试")) || strings.Contains(body, "raw-secret") || strings.Contains(body, "request-private") {
			t.Fatal("envelope or redaction")
		}
		for _, v := range want {
			if !strings.Contains(body, v) {
				t.Fatal("missing", v, body)
			}
		}
		return sendSMTP(ctx, c, title, body, key, opt)
	}
	return func() {
		if sends != 1 {
			var rows []acDelivery
			m.storeDB.Table("ac_delivery").Find(&rows)
			t.Fatal("send count", sends, rows)
		}
		select {
		case msg := <-ch:
			if !strings.Contains(msg, address) || strings.Contains(msg, "ops@example.invalid") {
				t.Fatal("SMTP to")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("SMTP receipt missing")
		}
		if m.loadAlertConfig().Recipients != cfg.Recipients {
			t.Fatal("global recipients changed")
		}
	}
}
func checkZoneWire(t *testing.T) {
	for _, key := range acZoneNames {
		t.Run(key, func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			m := newLogChainExecMonitor(t, zoneRows(ts))
			if key == "maintenance" {
				ts = zoneLiveCompany(t, m)
			}
			m.cfg.AlertCenter = AlertCenterSettings{Enabled: true, Evaluate: true, Environment: "test"}
			m.cfg.UsageFactsHistorySourceEpoch = "fixture"
			m.cfg.TokenMeterEnabled = true
			m.cfg.GroupGovernanceEnabled = true
			m.cfg.BackgroundSourceMinStartIntervalMS = 1
			z := acZoneDefault(key)
			z.Enabled = true
			addr := key + "@example.invalid"
			z.Mail = acMailSettings{Enabled: true, Recipients: []string{addr}, Aggregate: 5}
			want := map[string][]string{
				"troubleshoot": {"渠道 11", "客户 7", "客户 8", "5 分钟 5 次", "10 分钟 3 次"},
				"maintenance":  {"稳定性", "同期净消耗", "余额", "50%"},
				"token":        {"候选消费", "price", "rate", "扣费", "偏离", "不代表已确认损失"},
				"governance":   {"建议暂停渠道", "触发分组 G/1", "同时影响 G/2", "m/a", "m/b"},
			}
			done := zoneSMTP(t, m, addr, want[key]...)
			rules := zoneTestRule(t, m, z, key, ts)
			count := 1
			ready := time.Now()
			switch key {
			case "maintenance":
				count = 3
				m.acEvaluate(t.Context(), time.Unix(ts, 0))
			case "governance":
				report := zonePause(t, m, ts)
				rule := rules["pause/"]
				b := acGovernance(rule, report)
				if len(b.Facts) != 1 {
					t.Fatal(b.Status, report.Actions)
				}
				report.Channels = nil
				if acGovernance(rule, report).Status == "ok" {
					t.Fatal("missing proof")
				}
				m.acEvaluate(t.Context(), time.Unix(ts, 0))
			case "token":
				rvCheck(t, m.storeDB.Create(&TokenMeterState{SourceEpoch: "fixture", Task: "assess", Through: ts - tokenMeterSealDelay}).Error)
				zonePut(t, m, ts, 1, 1, true)
				m.acEvaluate(t.Context(), time.Unix(ts, 0))
			default:
				count = 3
				m.acEvaluate(t.Context(), time.Unix(ts, 0))
			}
			evaluated := time.Since(ready)
			started := time.Now()
			m.sendDelivery(t.Context(), ts+5)
			t.Logf("source_to_queue_us=%d aggregate_s=5 fake_smtp_us=%d", evaluated.Microseconds(), time.Since(started).Microseconds())
			m.sendDelivery(t.Context(), ts+15)
			done()
			var n int64
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("state='accepted'").Count(&n).Error)
			if int(n) != count {
				t.Fatal("wrong receipt count", n, count)
			}
		})
		t.Run(key+"Test", func(t *testing.T) {
			m, r := wbFixture(t)
			m.cfg.UsageFactsHistorySourceEpoch = "fixture"
			addr := key + "@example.invalid"
			done := zoneSMTP(t, m, addr, "测试", acZoneTitles[key])
			m.cfg.AlertCenter = AlertCenterSettings{
				Environment:    "acceptance-8204",
				Enabled:        true,
				Evaluate:       true,
				TestNotify:     true,
				TestRecipients: addr,
			}
			m.cfg.AlertsDisabled = true
			z := acZoneDefault(key)
			z.Enabled = true
			z.Mail = acMailSettings{Enabled: true, Recipients: []string{addr}}
			path := "/alert-center/zones/" + key + "/"
			wbCall(t, m, r, path+"save", z, nil, 200)
			in := map[string]int{"version": 1}
			var out struct{ State string }
			wbCall(t, m, r, path+"test", map[string]any{"version": 1, "recipients": []string{"other@example.invalid"}}, nil, 422)
			wbCall(t, m, r, path+"test", map[string]int{"version": 2}, nil, 409)
			wbCall(t, m, r, path+"test", in, &out, 200)
			if out.State != "accepted" {
				t.Fatal(out)
			}
			wbCall(t, m, r, path+"test", in, nil, 429)
			done()
			var n int64
			rvCheck(t, m.storeDB.Table("ac_event").Count(&n).Error)
			if n != 0 {
				t.Fatal("test created an event")
			}
		})
	}
}
func checkZoneCandidates(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprint("split-", split), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			p := newTokenMeterStorePaths(t)
			target := ""
			if split {
				target = p.meter
			}
			open := func() *Monitor {
				m := openTokenMeterTestStore(t, p, target)
				m.cfg.AlertCenter = AlertCenterSettings{Environment: "test", Enabled: true, Evaluate: true, Notify: true, SingleOwner: true}
				m.cfg.TokenMeterEnabled = true
				m.cfg.AlertsDisabled = false
				m.cfg.UsageFactsHistorySourceEpoch = "fixture"
				return m
			}
			m := open()
			defer func() { closeTokenMeterTestStore(t, m) }()
			cfg := defaultAlertConfig()
			cfg.Enabled = true
			cfg.SMTPHost = "smtp.invalid"
			cfg.SMTPPort = 465
			rvCheck(t, m.saveAlertConfig(cfg))
			zonePut(t, m, ts, 500, 1, true)
			z := acZoneDefault("token")
			z.Enabled = true
			z.Mail = acMailSettings{Enabled: true, Recipients: []string{"only@example.invalid"}}
			rule := zoneTestRule(t, m, z, "token", ts)["token/"]
			rvCheck(t, m.tokenMeterStore().Create(&TokenMeterState{SourceEpoch: "fixture", Task: "assess", Through: ts - tokenMeterSealDelay - 60, Error: "offline"}).Error)
			for i := range 205 {
				zonePut(t, m, ts, int64(i+1), 1, true)
			}
			tick := func() { m.acEvaluate(t.Context(), time.Unix(ts, 0)) }
			tick()
			cur, err := acCursorFor(m.storeDB, rule)
			rvCheck(t, err)
			if cur.Position > rule.Baseline || rvActive(t, m, rule) != 0 {
				t.Fatal("lag swallowed candidates", cur)
			}
			rvCheck(t, m.tokenMeterStore().Model(&TokenMeterState{}).Where("task='assess'").Updates(map[string]any{"through": ts - tokenMeterSealDelay, "error": ""}).Error)
			gap := TokenMeterState{SourceEpoch: "fixture", Task: tokenMeterRepairGapKey(ts - 710), WindowFrom: ts - 710, WindowTo: ts - 650}
			rvCheck(t, m.tokenMeterStore().Create(&gap).Error)
			tick()
			cur, err = acCursorFor(m.storeDB, rule)
			rvCheck(t, err)
			if cur.Status != "partial" || cur.Position != rule.Baseline || rvActive(t, m, rule) != 0 {
				t.Fatal("gap advanced pending position", cur)
			}
			rvCheck(t, m.tokenMeterStore().Model(&TokenMeterState{}).Where("task=?", gap.Task).Update("through", gap.WindowTo).Error)
			tick()
			if rvActive(t, m, rule) != 100 {
				t.Fatal("first page")
			}
			closeTokenMeterTestStore(t, m)
			m = open()
			tick()
			tick()
			tick()
			if rvActive(t, m, rule) != 205 {
				t.Fatal("wrong active", rvActive(t, m, rule))
			}
			var n int64
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("state='pending'").Count(&n).Error)
			if n != 205 {
				t.Fatal("mail pages", n)
			}
			d, err := m.claimDelivery(t.Context(), ts)
			rvCheck(t, err)
			var ev acEvent
			rvCheck(t, m.storeDB.Table("ac_event").Where("id=?", d.Event).Take(&ev).Error)
			var a acSummary
			rvCheck(t, json.Unmarshal([]byte(ev.Evidence), &a))
			f := zonePut(t, m, ts, a.Token.LogID, 2, false)
			if _, _, reason, err := m.acPreSend(m.storeDB, d, ts); err != nil || reason == "sending" {
				t.Fatal("obsolete receipt", reason, err)
			}
			tick()
			if rvActive(t, m, rule) != 204 {
				t.Fatal("revocation")
			}
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("id=? AND state='suppressed'", d.ID).Count(&n).Error)
			if n != 1 {
				t.Fatal("lease")
			}
			m.cfg.TokenMeterEmailEnabled = true
			zonePut(t, m, ts, 601, 1, true)
			tick()
			rvCheck(t, m.storeDB.Table("ac_event").Where("delivery='legacy_owner'").Count(&n).Error)
			if n != 1 {
				t.Fatal("legacy channel")
			}
			m.cfg.TokenMeterEmailEnabled = false
			notice := TokenMeterNotice{ID: "legacy", EventKey: tokenMeterNoticeWindow(f).EventKey, Status: "uncertain", Kind: "candidate", PayloadJSON: wbJSON(TokenMeterEvent{WindowFrom: ts - 701, WindowTo: ts})}
			rvCheck(t, m.tokenMeterStore().Create(&notice).Error)
			for j := range 51 {
				n := notice
				n.ID = fmt.Sprint("old-", j)
				n.Status = "sent"
				n.PayloadJSON = wbJSON(TokenMeterEvent{WindowFrom: ts - 2000, WindowTo: ts - 1800})
				rvCheck(t, m.tokenMeterStore().Create(&n).Error)
			}
			next, err := m.claimDelivery(t.Context(), ts)
			rvCheck(t, err)
			if _, _, why, err := m.acPreSend(m.storeDB, next, ts); err != nil || why != "legacy_owner" {
				t.Fatal("unresolved legacy", why, err)
			}
			rvCheck(t, m.tokenMeterStore().Model(&TokenMeterNotice{}).Where("id=?", notice.ID).Updates(map[string]any{"status": "paused"}).Error)
			rvCheck(t, m.wbWrite(t.Context(), func(tx *gorm.DB) error {
				_, _, why, err := m.acPreSend(tx, next, ts)
				if err == nil && why != "sending" {
					return fmt.Errorf("not claimed: %s", why)
				}
				return err
			}))
			owned, err := acOwnedWindow(m.storeDB, notice)
			rvCheck(t, err)
			if !owned {
				t.Fatal("reverse handoff")
			}
			notice.Kind = "telemetry_gap"
			owned, err = acOwnedWindow(m.storeDB, notice)
			rvCheck(t, err)
			if owned {
				t.Fatal("unrelated gap")
			}
		})
	}
}

// The unread publication must survive backpressure. Already queued candidates
// need a fresh coverage check even after a long aggregation wait or restart.
func checkZoneBackpressure(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprint("split-", split), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			p := newTokenMeterStorePaths(t)
			target := ""
			if split {
				target = p.meter
			}
			open := func() *Monitor {
				m := openTokenMeterTestStore(t, p, target)
				m.cfg.AlertCenter = AlertCenterSettings{Environment: "test", Enabled: true, Evaluate: true, Notify: true, SingleOwner: true, RetentionDays: 30}
				m.cfg.TokenMeterEnabled = true
				m.cfg.AlertsDisabled = false
				m.cfg.UsageFactsHistorySourceEpoch = "fixture"
				return m
			}
			m := open()
			defer func() { closeTokenMeterTestStore(t, m) }()
			cfg := defaultAlertConfig()
			cfg.Enabled, cfg.SMTPHost, cfg.SMTPPort = true, "smtp.invalid", 465
			rvCheck(t, m.saveAlertConfig(cfg))
			z := acZoneDefault("token")
			z.Enabled = true
			z.Mail = acMailSettings{Enabled: true, Recipients: []string{"token@example.invalid"}, Aggregate: 360}
			r := zoneTestRule(t, m, z, "token", ts)["token/"]
			rvCheck(t, m.tokenMeterStore().Create(&TokenMeterState{SourceEpoch: "fixture", Task: "assess", Through: ts - tokenMeterSealDelay}).Error)
			const total = 531
			for i := range total {
				zonePut(t, m, ts, int64(i+1), 1, true)
			}
			tick := func(at int64) acCursor {
				t.Helper()
				rvCheck(t, m.tokenMeterStore().Model(&TokenMeterState{}).Where("task='assess'").Update("through", acMinute(at)-tokenMeterSealDelay).Error)
				m.acEvaluate(t.Context(), time.Unix(at, 0))
				c, err := acCursorFor(m.storeDB, r)
				rvCheck(t, err)
				return c
			}
			for range 5 {
				tick(ts)
			}
			if rvActive(t, m, r) != 500 {
				t.Fatal("seed queue")
			}
			closeTokenMeterTestStore(t, m)
			m = open()
			at := ts + 360
			full := tick(at)
			t.Logf("full cursor=%d status=%s age=%d failures=%d", full.Position-r.Baseline, full.Status, at-full.Attempt, m.acFailures.Load())
			if full.Status != "partial" || full.Position != r.Baseline+500 || full.Attempt != at || m.acFailures.Load() != 0 {
				t.Error("full queue lost freshness or progress")
			}
			var sent int
			m.acSender = func(ctx context.Context, c AlertConfig, sub, body, key string) error {
				if c.Recipients != "token@example.invalid" || !strings.Contains(body, "候选消费") {
					t.Fatal("envelope")
				}
				sent++
				return nil
			}
			m.sendDelivery(t.Context(), at)
			partial := tick(at + 1)
			t.Logf("after one batch sent=%d cursor=%d active=%d", sent, partial.Position-r.Baseline, rvActive(t, m, r))
			if sent != 1 || partial.Position != r.Baseline+525 || partial.Status != "partial" || rvActive(t, m, r) != 525 {
				t.Fatal("25 slots must admit exactly the next 25 identities")
			}
			m.sendDelivery(t.Context(), at+10)
			if sent != 1 {
				t.Fatal("30s pacing")
			}
			m.sendDelivery(t.Context(), at+30)
			done := tick(at + 31)
			if done.Position != r.Baseline+total || done.Status != "ok" || rvActive(t, m, r) != total || sent != 2 {
				t.Fatal("lost tail", done, sent)
			}
			tick(at + 32)
			var n int64
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("state IN ('pending','accepted')").Count(&n).Error)
			if n != total || m.acFailures.Load() != 0 {
				t.Fatal("replayed or skipped", n)
			}
			checkZoneBlockedRevisions(t, m, r, ts, tick)
		})
	}
}

// Fill the queue again and publish a full unread page before the new
// revisions. The poller cannot rely on that page being consumed first.
func checkZoneBlockedRevisions(t *testing.T, m *Monitor, r acRule, ts int64, tick func(int64) acCursor) {
	t.Helper()
	for id := int64(532); id <= 550; id++ {
		zonePut(t, m, ts, id, 1, true)
	}
	at := ts + 395
	tick(at)
	for id := int64(551); id <= 650; id++ {
		zonePut(t, m, ts, id, 1, true)
	}
	d, err := m.claimDelivery(t.Context(), at)
	rvCheck(t, err)
	var entries []acEvent
	rvCheck(t, m.storeDB.Table("ac_event e").Select("e.*").Joins("JOIN ac_delivery d ON d.event=e.id").Where("d.lease=? AND d.state='leased'", d.Lease).Find(&entries).Error)
	if len(entries) != 25 {
		t.Fatal("expected full batch", len(entries))
	}
	for i, e := range entries {
		var a acSummary
		rvCheck(t, json.Unmarshal([]byte(e.Evidence), &a))
		zonePut(t, m, ts, a.Token.LogID, 2, i != 0)
	}
	var out acEnvelope
	rvCheck(t, m.wbWrite(t.Context(), func(tx *gorm.DB) error {
		var err error
		out, err = m.acPrepareBatch(tx, d, at)
		return err
	}))
	if len(out.rows) != 0 {
		t.Fatal("sent obsolete claim")
	}
	c := tick(at + 1)
	var released, refreshed int64
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("event=? AND kind='open' AND state='suppressed' AND result='revised'", entries[0].ID).Count(&released).Error)
	rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_delivery d JOIN ac_event e ON d.event=e.id WHERE d.state='pending' AND json_extract(e.evidence,'$.Token.Revision')=2").Scan(&refreshed).Error)
	t.Logf("revoked=%d updated=%d cursor=%d", released, refreshed, c.Position-r.Baseline)
	if released != 1 || refreshed != 24 || c.Position != r.Baseline+551 || c.Status != "partial" {
		t.Fatal("stale deliveries blocked the head of the journal")
	}
	// The newer item must pass all ordinary ownership and coverage checks.
	c = tick(at + 31)
	var row acDelivery
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("event=?", entries[1].ID).Take(&row).Error)
	rvCheck(t, m.wbWrite(t.Context(), func(tx *gorm.DB) error {
		_, ev, reason, err := m.acPreSend(tx, row, at+31)
		if err == nil && (reason != "sending" || !strings.Contains(ev.Evidence, "修订 2") || strings.Contains(acZoneBody([]acEvent{ev}), "修订 1")) {
			return fmt.Errorf("wrong retry evidence: %s", reason)
		}
		return err
	}))
	// Earlier attempts from the old channel still occupy this rolling day.
	for i := range 35 {
		rvCheck(t, m.storeDB.Create(&AlertLog{Ts: ts - 4000 - int64(i)*30, Kind: "token_meter_attempt", Target: "legacy"}).Error)
	}
	// The meter must seal each new minute before its candidates can send.
	for i := range 48 {
		when := at + 40 + int64(i)*30
		if i >= 20 {
			when += 86400
		}
		if i == 0 || acMinute(c.Attempt) != acMinute(when) {
			c = tick(when)
		}
		m.sendDelivery(t.Context(), when)
		if i == 19 {
			var attempts, waiting int64
			rvCheck(t, m.storeDB.Model(&AlertLog{}).Where("kind='token_meter_attempt'").Count(&attempts).Error)
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("state='pending' AND result='token_daily' AND attempts=0").Count(&waiting).Error)
			t.Logf("before rollover attempts=%d budget_pending=%d", attempts, waiting)
			if attempts != 48 || waiting == 0 {
				t.Fatal("daily ledger")
			}
		}
	}
	var accepted struct{ N, Identities int64 }
	rvCheck(t, m.storeDB.Raw("SELECT count(*) AS n,count(DISTINCT event) AS identities FROM ac_delivery WHERE state='accepted' AND kind='open'").Scan(&accepted).Error)
	t.Logf("accepted=%d distinct=%d cursor=%d status=%s", accepted.N, accepted.Identities, c.Position-r.Baseline, c.Status)
	if accepted.N != 649 || accepted.Identities != 649 || c.Status != "ok" || c.Position != r.Baseline+675 || m.acFailures.Load() != 0 {
		var left []struct {
			State, Result string
			N             int64
		}
		rvCheck(t, m.storeDB.Raw("SELECT state,result,count(*) AS n FROM ac_delivery WHERE state<>'accepted' GROUP BY state,result").Scan(&left).Error)
		t.Fatal("lost or duplicated revised notification", accepted, c, left)
	}
}

func checkZoneResumeOneMinute(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	var rows []logChainSeedRow
	v := zoneRows(ts)[0]
	for i := range 801 {
		v.ID = int64(1 + i)
		rows = append(rows, v)
	}
	m := newLogChainExecMonitor(t, rows)
	m.cfg.AlertCenter = AlertCenterSettings{Enabled: true, Evaluate: true, Environment: "test"}
	m.cfg.UsageFactsHistorySourceEpoch = "fixture"
	m.cfg.BackgroundSourceMinStartIntervalMS = 1
	z := acZoneDefault("troubleshoot")
	z.Enabled = true
	z.Triggers.Customer.Enabled = false
	z.Triggers.Channel.Minutes = 1
	z.Triggers.Channel.Count = 801
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	tick := func(at int64) acCursor {
		m.acEvaluate(t.Context(), time.Unix(at, 0))
		c, err := acCursorFor(m.storeDB, r)
		rvCheck(t, err)
		return c
	}
	if c := tick(ts); c.Status == "ok" || rvActive(t, m, r) != 0 {
		t.Fatal("partial window", c)
	}
	if c := tick(ts + 60); c.Status != "ok" || c.Through != ts || rvActive(t, m, r) != 1 {
		t.Fatal("unfinished minute lost", c, rvActive(t, m, r))
	}
	if c := tick(ts + 120); c.Through != ts+120 || rvActive(t, m, r) != 0 {
		t.Fatal("new minute", c, rvActive(t, m, r))
	}
}

func zoneLiveCompany(t *testing.T, m *Monitor) int64 {
	t.Helper()
	now := chTestNow().Truncate(time.Minute).Add(customerHealthSourceFinalizeDelay)
	ts := now.Unix()
	chSeedCompleteTodaySource(t, m, now)
	chSeedCompany(t, m, "sample", 1)
	seedZoneMoney(t, m, now)
	bucket := min(metricFinalizeTarget(ts), customerHealthSourceFinalizedThrough(now)) - 60
	rvCheck(t, m.storeDB.Create(&CapacityUserMinuteSample{BucketTs: bucket, UserID: 1, ChannelID: 7, ModelName: "m", Grp: "g", TrafficClassVersion: stabilityTrafficClassificationVersion, Success: 88, Failed: 12, CustomerHealthFailed: 12, Quota: quotaPerUSD, CustomerHealthVersion: customerHealthStabilityPolicyVersion}).Error)
	return ts
}
