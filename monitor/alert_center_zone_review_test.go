package monitor

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"gorm.io/gorm"
	"time"
)

func revZoneSetup(t *testing.T, m *Monitor) *[]string {
	t.Helper()
	m.cfg.AlertCenter = AlertCenterSettings{Environment: "test", Enabled: true, Evaluate: true, Notify: true, SingleOwner: true}
	m.cfg.UsageFactsHistorySourceEpoch = "fixture"
	m.cfg.BackgroundSourceMinStartIntervalMS = 1
	m.cfg.AlertsDisabled = false
	cfg := defaultAlertConfig()
	cfg.Enabled, cfg.SMTPHost, cfg.SMTPPort = true, "smtp.invalid", 465
	rvCheck(t, m.saveAlertConfig(cfg))
	var sent []string
	m.acSender = func(ctx context.Context, c AlertConfig, sub, body, key string) error {
		sent = append(sent, body)
		return nil
	}
	return &sent
}
func revZone(name string) acZone {
	z := acZoneDefault(name)
	z.Enabled = true
	z.Mail = acMailSettings{Enabled: true, Recipients: []string{name + "@example.invalid"}}
	return z
}
func revSeen(t *testing.T, m *Monitor, r acRule, pattern string) int64 {
	var n int64
	rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND subject LIKE ?", r.ID, pattern).Count(&n).Error)
	return n
}
func checkReviewZoneSuccessiveMinutes(t *testing.T) {
	for _, n := range []int{800, 801} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			base := zoneRows(ts)[0]
			var rows []logChainSeedRow
			for i := 0; i < n+5; i++ {
				v := base
				v.ID = int64(i + 1)
				if i >= n {
					v.CreatedAt = ts + 30
					v.ChannelID = 22
				}
				rows = append(rows, v)
			}
			m := newLogChainExecMonitor(t, rows)
			sent := revZoneSetup(t, m)
			z := revZone("troubleshoot")
			z.Triggers.Customer.Enabled = false
			z.Triggers.Channel = acCountSettings{true, 1, 5}
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
			for i := range 4 {
				at := ts + int64(i)*60
				m.acEvaluate(t.Context(), time.Unix(at, 0))
				c, e := acCursorFor(m.storeDB, r)
				rvCheck(t, e)
				m.sendDelivery(t.Context(), at+1)
				t.Logf("tick=%d state=%s throughMinusT=%d first=%d second=%d out=%d", i, c.Status, c.Through-ts, revSeen(t, m, r, "渠道 11 /%"), revSeen(t, m, r, "渠道 22 /%"), len(*sent))
			}
			if revSeen(t, m, r, "渠道 22 /%") != 1 || len(*sent) != 2 {
				t.Errorf("next minute contains exactly 5 errors on channel 22 but event or mail missing")
			}
		})
	}
}
func checkReviewZoneLateRows(t *testing.T) {
	for _, age := range []int64{90, 150} {
		t.Run(fmt.Sprint(age), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			base := zoneRows(ts)[0]
			var rows []logChainSeedRow
			for i := range 5 {
				v := base
				v.ID = int64(i + 1)
				v.CreatedAt = ts - age
				rows = append(rows, v)
			}
			m := newLogChainExecMonitor(t, rows)
			sent := revZoneSetup(t, m)
			_, err := m.prodDB.Exec("DELETE FROM logs WHERE id=5")
			rvCheck(t, err)
			z := revZone("troubleshoot")
			z.Triggers.Customer.Enabled = false
			z.Triggers.Channel = acCountSettings{true, 10, 5}
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
			m.acEvaluate(t.Context(), time.Unix(ts, 0))
			_, err = m.prodDB.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username) VALUES(?,?,?,?,5,?,?,?)", 5, base.UserID, base.ChannelID, ts-age, base.ModelName, base.Content, base.Username)
			rvCheck(t, err)
			at := ts + 60
			m.acEvaluate(t.Context(), time.Unix(at, 0))
			m.sendDelivery(t.Context(), at+1)
			s := logChainScope{FromTs: at - 600, ToTs: at, Limit: 100}
			raw, _, e := m.acProblemPage(t.Context(), s)
			rvCheck(t, e)
			items, e := m.acReadProblems(m.storeDB, at, 10)
			rvCheck(t, e)
			n := 0
			for _, v := range items {
				n += v.Count
			}
			c, e := acCursorFor(m.storeDB, r)
			rvCheck(t, e)
			t.Logf("actual=%d projected=%d status=%s events=%d out=%d", len(raw), n, c.Status, rvActive(t, m, r), len(*sent))
			if len(raw) != 5 || n != 5 || rvActive(t, m, r) != 1 || len(*sent) != 1 {
				t.Error("fresh window omits late record")
			}
		})
	}
}
func revToken(t *testing.T, split bool, ts int64, z acZone) (*Monitor, acRule, *[]string) {
	p := newTokenMeterStorePaths(t)
	target := ""
	if split {
		target = p.meter
	}
	m := openTokenMeterTestStore(t, p, target)
	t.Cleanup(func() { closeTokenMeterTestStore(t, m) })
	sent := revZoneSetup(t, m)
	m.cfg.TokenMeterEnabled = true
	r := zoneTestRule(t, m, z, "token", ts)["token/"]
	rvCheck(t, m.tokenMeterStore().Create(&TokenMeterState{SourceEpoch: "fixture", Task: "assess", Through: ts - tokenMeterSealDelay}).Error)
	return m, r, sent
}
func revTick(t *testing.T, m *Monitor, at int64) {
	rvCheck(t, m.tokenMeterStore().Model(&TokenMeterState{}).Where("task='assess'").Update("through", acMinute(at)-tokenMeterSealDelay).Error)
	m.acEvaluate(t.Context(), time.Unix(at, 0))
}
func checkReviewZoneBudget(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprint(split), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			m, r, sent := revToken(t, split, ts, revZone("token"))
			for i := range tokenMeterDailyAttempts + 1 {
				zonePut(t, m, ts, int64(i+1), 1, true)
			}
			for i := range tokenMeterDailyAttempts + 1 {
				at := ts + int64(i)*60
				revTick(t, m, at)
				m.sendDelivery(t.Context(), at+1)
			}
			var accepted int64
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("rule=? AND state='accepted'", r.ID).Count(&accepted).Error)
			t.Logf("daily cap=%d separate accepted messages in 49min=%d events=%d accepted=%d", tokenMeterDailyAttempts, len(*sent), rvActive(t, m, r), accepted)
			if len(*sent) > tokenMeterDailyAttempts {
				t.Error("candidate mail bypasses token daily budget")
			}
			var pending int64
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("state='pending' AND attempts=0 AND result='token_daily' AND next_at=?", ts+86401).Count(&pending).Error)
			if accepted != 48 || pending != 1 {
				t.Fatal("daily state", accepted, pending)
			}
			revTick(t, m, ts+86400)
			m.sendDelivery(t.Context(), ts+86401)
			if len(*sent) != 49 {
				t.Fatal("unreleased daily budget")
			}
		})
	}
}
func checkReviewZoneTokenReminder(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	z := revZone("token")
	z.Mail.Reminder = 1
	m, r, sent := revToken(t, true, ts, z)
	zonePut(t, m, ts, 101, 1, true)
	for i := range 4 {
		at := ts + int64(i)*60
		revTick(t, m, at)
		m.sendDelivery(t.Context(), at+1)
	}
	t.Logf("active=%d interval=%d elapsed=180s mail=%d", rvActive(t, m, r), r.Reminder, len(*sent))
	if len(*sent) < 2 {
		t.Error("enabled reminder never runs for unchanged active candidate")
	}
}
func checkReviewZoneRevokedRoster(t *testing.T) {
	for _, remove := range []bool{false, true} {
		t.Run(fmt.Sprint(remove), func(t *testing.T) {
			m, _ := wbFixture(t)
			ts := zoneLiveCompany(t, m)
			sent := revZoneSetup(t, m)
			row := zoneCompany(ts, 4999, 88)
			row.GroupID = 1
			row.Members[0].UserID = 1
			rvCheck(t, m.storeDB.Where("group_id=?", row.GroupID).Find(&row.Members).Error)
			z := revZone("maintenance")
			z.Mail.Aggregate = 5
			r := zoneTestRule(t, m, z, "maintenance", ts)["stability/"]
			b := acBatch{Status: "ok", Through: ts, Facts: []acFact{acStabilityFact(row, customerHealthDayStart(ts), customerHealthSourceFinalizedThrough(time.Unix(ts, 0)))}}
			rvPub(t, m, r, b, ts)
			if remove {
				a := monthlyAPI(m)
				a.POST("/customer-health/members/delete", m.removeCustomerHealthMember)
				wbCall(t, m, a, "/customer-health/members/delete", map[string]any{"group_id": row.GroupID, "user_id": 1}, nil, 200)
			}
			var left int64
			rvCheck(t, m.storeDB.Model(&CustomerHealthMember{}).Where("group_id=?", row.GroupID).Count(&left).Error)
			m.sendDelivery(t.Context(), ts+6)
			t.Logf("members at send=%d accepted messages=%d reports old rate=%t", left, len(*sent), strings.Contains(strings.Join(*sent, ""), "88%"))
			if (len(*sent) > 0) != (!remove) {
				t.Error("outdated company stability was sent after membership changed")
			}
		})
	}
}

func checkReviewZoneGapIsolation(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprint(split), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			z := revZone("token")
			m, r, sent := revToken(t, split, ts, z)
			// Same publication minute. The first log alone falls within an open gap.
			x := zonePut(t, m, ts, 1, 1, true)
			rvCheck(t, m.tokenMeterStore().Model(&TokenMeterFinding{}).Where("source_epoch=? AND log_id=?", x.SourceEpoch, x.LogID).Update("occurred_at", ts-800).Error)
			zonePut(t, m, ts, 2, 1, true)
			gap := TokenMeterState{SourceEpoch: "fixture", Task: tokenMeterRepairGapKey(ts - 810), WindowFrom: ts - 810, WindowTo: ts - 790}
			rvCheck(t, m.tokenMeterStore().Create(&gap).Error)
			b := m.acTokens(m.storeDB, r, acCursor{}, ts, true)
			if len(b.Facts) != 1 || !b.Facts[0].Hit {
				t.Fatalf("expected one safe preview hit, got %d status %s", len(b.Facts), b.Status)
			}
			for i := range 3 {
				at := ts + int64(i*60)
				revTick(t, m, at)
				m.sendDelivery(t.Context(), at+1)
			}
			c, e := acCursorFor(m.storeDB, r)
			rvCheck(t, e)
			t.Logf("preview=%d gap only covers #1, safe #2 live events=%d accepted=%d position=%d status=%s", len(b.Facts), rvActive(t, m, r), len(*sent), c.Position, c.Status)
			if len(*sent) != 1 || rvActive(t, m, r) != 1 {
				t.Error("first gap blocks the eligible candidate")
			}
			rvCheck(t, m.tokenMeterStore().Model(&TokenMeterState{}).Where("task=?", gap.Task).Update("through", gap.WindowTo).Error)
			revTick(t, m, ts+180)
			m.sendDelivery(t.Context(), ts+181)
			m.sendDelivery(t.Context(), ts+191)
			t.Logf("gap now closed events=%d accepted=%d", rvActive(t, m, r), len(*sent))
			if len(*sent) != 2 || rvActive(t, m, r) != 2 {
				t.Fatal("held log lost or duplicated")
			}
		})
	}
}

func checkReviewZoneQueueIsolation(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	z := revZone("token")
	z.Mail.Aggregate = 1
	m, _, sent := revToken(t, true, ts, z)
	for i := range 500 {
		zonePut(t, m, ts, int64(i+1), 1, true)
	}
	for range 5 {
		revTick(t, m, ts)
	}
	m.cfg.GroupGovernanceEnabled = true
	zonePause(t, m, ts+1)
	rule := zoneTestRule(t, m, revZone("governance"), "governance", ts)["pause/"]
	revTick(t, m, ts+1)
	c := func() string {
		var ev acEvent
		rvCheck(t, m.storeDB.Table("ac_event").Where("rule=?", rule.ID).Take(&ev).Error)
		return ev.Delivery
	}
	pending := func() int64 {
		var n int64
		rvCheck(t, m.storeDB.Table("ac_delivery").Where("state='pending'").Count(&n).Error)
		return n
	}
	t.Logf("queue before sending=%d, pause result=%s", pending(), c())
	if pending() != 500 {
		t.Fatal("need full queue")
	}
	m.sendDelivery(t.Context(), ts+2)
	t.Logf("after successful token send, pending=%d", pending())
	if pending() == 500 {
		t.Fatal("no capacity freed")
	}
	for _, dt := range []int64{61, 121} {
		revTick(t, m, ts+dt)
		var eligible int64
		rvCheck(t, m.storeDB.Table("ac_delivery").Where("rule=? AND state IN ('pending','leased','sending','accepted')", rule.ID).Count(&eligible).Error)
		cur, e := acCursorFor(m.storeDB, rule)
		rvCheck(t, e)
		t.Logf("tick +%ds, pending=%d, pause result=%s all mail=%d eligible pause deliveries=%d status=%s", dt, pending(), c(), len(*sent), eligible, cur.Status)
		if eligible > 0 {
			m.sendDelivery(t.Context(), ts+dt+1)
			if c() != "accepted" || pending() != 475 {
				t.Fatal("not fairly dispatched", c(), pending())
			}
			m.sendDelivery(t.Context(), ts+dt+2)
			if pending() != 450 {
				t.Fatal("not drained", pending())
			}
			return
		}
		m.sendDelivery(t.Context(), ts+dt+1)
	}
	t.Error("pause notification missing after capacity freed and reevaluation on unchanged publication")
}
func checkReviewZoneTestVersion(t *testing.T) {
	m, router := wbFixture(t)
	sent := revZoneSetup(t, m)
	m.cfg.AlertCenter = AlertCenterSettings{
		Environment:    "acceptance-8204",
		Enabled:        true,
		Evaluate:       true,
		Notify:         true,
		SingleOwner:    true,
		TestNotify:     true,
		TestRecipients: "maintenance@example.invalid",
	}
	m.cfg.AlertsDisabled = true
	z := revZone("maintenance")
	path := "/alert-center/zones/maintenance/"
	var v1, v2 acZone
	wbCall(t, m, router, path+"save", z, &v1, 200)
	var resp struct{ State string }
	wbCall(t, m, router, path+"test", map[string]any{"version": 1}, &resp, 200)
	if resp.State != "accepted" || len(*sent) != 1 {
		t.Fatal("expected control test to succeed")
	}
	v1.Mail.Recipients = []string{"replacement@example.invalid"}
	wbCall(t, m, router, path+"save", v1, &v2, 200)
	var data struct{ Zones []acZoneStatus }
	wbCall(t, m, router, "/alert-center/overview", nil, &data, 200)
	for _, d := range data.Zones {
		if d.Zone == "maintenance" {
			t.Logf("version=%d, last test displayed=%s, recipient changed, new tests=0", d.Config.Version, d.LastTest)
			if d.LastTest == "accepted" {
				t.Error("old recipient test shown after switching to untested recipients")
			}
		}
	}
}

func checkReviewZoneCompanyRuntime(t *testing.T) {
	for _, remove := range []bool{false, true} {
		t.Run(fmt.Sprint(remove), func(t *testing.T) {
			m, _ := wbFixture(t)
			sent := revZoneSetup(t, m)
			now := chTestNow().Truncate(time.Minute).Add(customerHealthSourceFinalizeDelay)
			ts := now.Unix()
			chSeedCompleteTodaySource(t, m, now)
			group := chSeedCompany(t, m, "sample", 1)
			seedZoneMoney(t, m, now)
			bucket := min(metricFinalizeTarget(ts), customerHealthSourceFinalizedThrough(now)) - 60
			rvCheck(t, m.storeDB.Create(&CapacityUserMinuteSample{BucketTs: bucket, UserID: 1, ChannelID: 7, ModelName: "m", Grp: "g", TrafficClassVersion: stabilityTrafficClassificationVersion, Success: 80, Failed: 20, CustomerHealthFailed: 20, Quota: quotaPerUSD, CustomerHealthVersion: customerHealthStabilityPolicyVersion}).Error)
			z := revZone("maintenance")
			z.Mail.Aggregate = 5
			zoneTestRule(t, m, z, "maintenance", ts)
			m.acEvaluate(t.Context(), now)
			var pending int64
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("state='pending'").Count(&pending).Error)
			if pending != 3 {
				t.Fatalf("fixture should generate 3 mail items, got %d", pending)
			}
			if remove {
				a := monthlyAPI(m)
				a.POST("/customer-health/members/delete", m.removeCustomerHealthMember)
				wbCall(t, m, a, "/customer-health/members/delete", map[string]any{"group_id": group, "user_id": 1}, nil, 200)
			}
			m.sendDelivery(t.Context(), ts+6)
			var left int64
			rvCheck(t, m.storeDB.Model(&CustomerHealthMember{}).Where("group_id=?", group).Count(&left).Error)
			body := strings.Join(*sent, "")
			t.Logf("current members=%d sent=%d stability=%t balance=%t spend=%t", left, len(*sent), strings.Contains(body, "稳定性"), strings.Contains(body, "余额"), strings.Contains(body, "同期净消耗"))
			if remove && len(*sent) > 0 {
				t.Error("all affected company results must be rechecked when all members have been removed")
			}
		})
	}
}

func checkReviewZoneGuardChanges(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	m, _ := wbFixture(t)
	sent := revZoneSetup(t, m)
	m.cfg.GroupGovernanceEnabled = true
	z := revZone("governance")
	z.Mail.Aggregate = 15
	rule := zoneTestRule(t, m, z, "governance", ts)["pause/"]
	p := zonePause(t, m, ts)
	m.acEvaluate(t.Context(), time.Unix(ts+50, 0))
	if rvActive(t, m, rule) != 1 {
		t.Fatal("expected live paused suggestion")
	}
	p.Actions = []ggAction{}
	p.PauseCount = 0
	p.Through = ts + 60
	rvCheck(t, m.storeDB.Model(&GroupGovernanceRealtimeState{}).Where("id=1").Updates(map[string]any{"through": p.Through, "report_json": wbJSON(p)}).Error)
	q, err := m.loadGroupGovernanceRealtime(t.Context())
	rvCheck(t, err)
	t.Logf("new publication has %d pause suggestions and status=%s", len(q.Actions), q.Status)
	m.sendDelivery(t.Context(), ts+66)
	if len(*sent) != 0 {
		t.Errorf("outdated pause sent after formal withdrawal, before re-evaluation")
	}
}

func checkReviewZoneCustomerWindows(t *testing.T) {
	for _, n := range []int{800, 801} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			v := zoneRows(ts)[0]
			var rows []logChainSeedRow
			for i := range n + 5 {
				v.ID = int64(1 + i)
				if i >= n {
					v.CreatedAt = ts + 30
					v.UserID = 22
					v.Username = "other"
				}
				rows = append(rows, v)
			}
			m := newLogChainExecMonitor(t, rows)
			sent := revZoneSetup(t, m)
			z := revZone("troubleshoot")
			z.Triggers.Channel.Enabled = false
			z.Triggers.Customer = acCountSettings{true, 1, 5}
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/customer"]
			for i := range 4 {
				at := ts + int64(i)*60
				m.acEvaluate(t.Context(), time.Unix(at, 0))
				c, e := acCursorFor(m.storeDB, r)
				rvCheck(t, e)
				if i == 0 && n == 801 && (c.Status == "ok" || c.Through != 0) {
					t.Fatal("unfinished page", c)
				}
				m.sendDelivery(t.Context(), at+1)
			}
			if len(*sent) != 2 || revSeen(t, m, r, "客户 7 /%") != 1 || revSeen(t, m, r, "客户 22 /%") != 1 {
				t.Fatal("customer windows lost", len(*sent))
			}
		})
	}
	for _, delta := range []int64{10, 60} {
		t.Run(fmt.Sprint("late-", delta), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			v := zoneRows(ts)[0]
			v.CreatedAt = ts - 530
			var rows []logChainSeedRow
			for i := range 5 {
				v.ID = int64(i + 1)
				rows = append(rows, v)
			}
			m := newLogChainExecMonitor(t, rows)
			sent := revZoneSetup(t, m)
			z := revZone("troubleshoot")
			z.Triggers.Customer = acCountSettings{true, 10, 5}
			z.Triggers.Channel = z.Triggers.Customer
			z.Mail.Aggregate = 1
			rs := zoneTestRule(t, m, z, "troubleshoot", ts)
			_, e := m.prodDB.Exec("DELETE FROM logs WHERE id=5")
			rvCheck(t, e)
			m.acEvaluate(t.Context(), time.Unix(ts, 0))
			_, e = m.prodDB.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username) VALUES(?,?,?,?,5,?,?,?)", 5, v.UserID, v.ChannelID, v.CreatedAt, v.ModelName, v.Content, v.Username)
			rvCheck(t, e)
			for range 2 {
				m.acEvaluate(t.Context(), time.Unix(ts+delta, 0))
				m.sendDelivery(t.Context(), ts+delta+1)
			}
			if len(*sent) != 1 || rvActive(t, m, rs["errors/channel"]) != 1 || rvActive(t, m, rs["errors/customer"]) != 1 || strings.Count((*sent)[0], "10 分钟 5 次") != 2 {
				t.Fatal("late joint aggregate", len(*sent))
			}
		})
	}
}

func checkReviewZoneWaitRestart(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprint(split), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			p := newTokenMeterStorePaths(t)
			target := ""
			if split {
				target = p.meter
			}
			m := openTokenMeterTestStore(t, p, target)
			defer func() { closeTokenMeterTestStore(t, m) }()
			revZoneSetup(t, m)
			m.cfg.TokenMeterEnabled = true
			z := revZone("token")
			z.Mail.Aggregate = 1
			r := zoneTestRule(t, m, z, "token", ts)["token/"]
			rvCheck(t, m.tokenMeterStore().Create(&TokenMeterState{SourceEpoch: "fixture", Task: "assess", Through: ts - tokenMeterSealDelay}).Error)
			gap := TokenMeterState{SourceEpoch: "fixture", Task: tokenMeterRepairGapKey(ts - 810), WindowFrom: ts - 810, WindowTo: ts - 790}
			rvCheck(t, m.tokenMeterStore().Create(&gap).Error)
			for i := range 205 {
				zonePut(t, m, ts, int64(i+1), 1, true)
			}
			setGap := func() {
				rvCheck(t, m.tokenMeterStore().Model(&TokenMeterFinding{}).Where("log_id IN (1,101,205)").Update("occurred_at", ts-800).Error)
			}
			setGap()
			for range 3 {
				revTick(t, m, ts)
			}
			inspect := func(want int64) {
				var n int64
				rvCheck(t, m.storeDB.Table("ac_token_wait").Count(&n).Error)
				if n != want {
					t.Fatal("wait", n, want)
				}
			}
			inspect(3)
			if rvActive(t, m, r) != 202 {
				t.Fatal("other identities blocked", rvActive(t, m, r))
			}
			closeTokenMeterTestStore(t, m)
			m = openTokenMeterTestStore(t, p, target)
			revZoneSetup(t, m)
			m.cfg.TokenMeterEnabled = true
			zonePut(t, m, ts, 1, 2, false)
			zonePut(t, m, ts, 101, 2, true)
			setGap()
			revTick(t, m, ts+60)
			inspect(2)
			c, e := acCursorFor(m.storeDB, r)
			rvCheck(t, e)
			if c.Status != "partial" || c.Position != r.Baseline+100 || c.Through != 0 {
				t.Fatal("unresolved floor", c)
			}
			rvCheck(t, m.tokenMeterStore().Model(&TokenMeterState{}).Where("task=?", gap.Task).Update("through", gap.WindowTo).Error)
			for range 3 {
				revTick(t, m, ts+120)
			}
			inspect(0)
			c, e = acCursorFor(m.storeDB, r)
			rvCheck(t, e)
			var a struct{ N, DistinctN, Revised int64 }
			rvCheck(t, m.storeDB.Raw("SELECT count(*) n,count(DISTINCT d.event) distinct_n,sum(json_extract(e.evidence,'$.Token.Revision')=2) revised FROM ac_delivery d JOIN ac_event e ON d.event=e.id WHERE d.state='pending'").Scan(&a).Error)
			if a.N != 204 || a.DistinctN != 204 || a.Revised != 1 || rvActive(t, m, r) != 204 || c.Status != "ok" || c.Position != r.Baseline+207 || c.Through != ts+120-tokenMeterSealDelay {
				t.Fatal(a, c)
			}
			t.Logf("restart verified=%d waiting=0 revised=%d position=%d", a.N, a.Revised, c.Position-r.Baseline)
		})
	}
}

func checkReviewZoneSharedLimit(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprint(split), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			z := revZone("token")
			z.Mail.Reminder = 1
			m, _, _ := revToken(t, split, ts, z)
			meter := m.tokenMeterStore()
			rvCheck(t, meter.Create(&TokenMeterEvent{EventKey: "legacy", Status: "active"}).Error)
			for _, id := range []string{"a", "b"} {
				rvCheck(t, meter.Create(&TokenMeterNotice{ID: id, Kind: "telemetry_gap", EventKey: "legacy", Status: "paused", ExpiresAt: ts + 3600, NextRetryAt: ts - 1}).Error)
			}
			old := func(at int64) bool {
				var n TokenMeterNotice
				rvCheck(t, meter.Transaction(func(tx *gorm.DB) error {
					main := m.storeDB
					if !split {
						main = tx
					}
					var e error
					n, e = tokenMeterNoticeClaimWith(tx, main, at, true)
					return e
				}))
				return n.ID != ""
			}
			if !old(ts) {
				t.Fatal("old not claimed")
			}
			zonePut(t, m, ts, 7, 1, true)
			calls := 0
			m.acSender = func(context.Context, AlertConfig, string, string, string) error {
				calls++
				if calls == 1 {
					return errACBeforeSend
				}
				return context.DeadlineExceeded
			}
			revTick(t, m, ts)
			m.sendDelivery(t.Context(), ts+1)
			if calls != 0 {
				t.Fatal("legacy pacing lost")
			}
			m.sendDelivery(t.Context(), ts+30)
			if calls != 1 || old(ts+59) || !old(ts+60) {
				t.Fatal("reverse handoff", calls)
			}
			for i := range 5 {
				at := ts + int64(i+1)*60
				revTick(t, m, at)
				m.sendDelivery(t.Context(), at+30)
			}
			var n, unknown int64
			rvCheck(t, m.storeDB.Model(&AlertLog{}).Where("kind='token_meter_attempt'").Count(&n).Error)
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("state='unknown' AND attempts=2").Count(&unknown).Error)
			if calls != 2 || n != 4 || unknown != 1 {
				t.Fatal("lost retry protection", calls, n, unknown)
			}
			var winners atomic.Int32
			errs := make(chan error, 8)
			for range 8 {
				go func() {
					errs <- m.wbWrite(t.Context(), func(tx *gorm.DB) error {
						why, _, err := reserveTokenAttempt(tx, ts+360, "test", "race")
						if why == "" && err == nil {
							winners.Add(1)
						}
						return err
					})
				}()
			}
			for range 8 {
				rvCheck(t, <-errs)
			}
			if winners.Load() != 1 {
				t.Fatal("concurrent claims", winners.Load())
			}
		})
	}
}

func checkReviewZoneLiveChecks(t *testing.T) {
	t.Run("leasedMoneyAndStability", func(t *testing.T) {
		m, _ := wbFixture(t)
		ts := zoneLiveCompany(t, m)
		revZoneSetup(t, m)
		z := revZone("maintenance")
		z.Mail.Aggregate = 5
		zoneTestRule(t, m, z, "maintenance", ts)
		m.acEvaluate(t.Context(), time.Unix(ts, 0))
		d, e := m.claimDelivery(t.Context(), ts+6)
		rvCheck(t, e)
		var n int64
		rvCheck(t, m.storeDB.Table("ac_delivery").Where("lease=? AND state='leased'", d.Lease).Count(&n).Error)
		if n != 3 {
			t.Fatal("raw sample", n)
		}
		rvCheck(t, m.storeDB.Model(&CapacityUserMinuteSample{}).Where("user_id=?", 1).Updates(map[string]any{"success": 90, "failed": 10, "customer_health_failed": 10}).Error)
		rvCheck(t, m.storeDB.Model(&CustomerHealthBalance{}).Where("user_id=?", 1).Update("quota", 50*quotaPerUSD).Error)
		rvCheck(t, m.storeDB.Model(&CustomerHealthMoneyBucket{}).Where("user_id=? AND bucket_ts>=?", 1, customerHealthDayStart(ts)).Update("spend_quota", 100*quotaPerUSD).Error)
		rvCheck(t, m.wbWrite(t.Context(), func(tx *gorm.DB) error {
			out, err := m.acPrepareBatch(tx, d, ts+7)
			if len(out.rows) > 0 {
				return fmt.Errorf("stale leased facts %d", len(out.rows))
			}
			return err
		}))
		rvCheck(t, m.storeDB.Table("ac_delivery").Where("state='suppressed' AND result='changed' AND attempts=0").Count(&n).Error)
		if n != 3 {
			t.Fatal("expected three withdrawals", n)
		}
	})
	for _, mode := range []string{"roster", "defer", "retry", "scope"} {
		t.Run(mode, func(t *testing.T) {
			m, _ := wbFixture(t)
			ts := acMinute(time.Now().Unix())
			sent := revZoneSetup(t, m)
			if mode == "roster" {
				ts = zoneLiveCompany(t, m)
				z := revZone("maintenance")
				z.Mail.Aggregate = 5
				zoneTestRule(t, m, z, "maintenance", ts)
				m.acEvaluate(t.Context(), time.Unix(ts, 0))
				rvCheck(t, m.storeDB.Model(&CustomerHealthMember{}).Where("user_id=1").Update("added_at", ts).Error)
				m.sendDelivery(t.Context(), ts+6)
				if len(*sent) != 0 {
					t.Fatal("old membership generation")
				}
				return
			}
			m.cfg.GroupGovernanceEnabled = true
			p := zonePause(t, m, ts)
			p.Status = "ready"
			save := func() {
				rvCheck(t, m.storeDB.Model(&GroupGovernanceRealtimeState{}).Where("id=1").Updates(map[string]any{"through": p.Through, "report_json": wbJSON(p)}).Error)
			}
			save()
			z := revZone("governance")
			z.Mail.Aggregate = 5
			r := zoneTestRule(t, m, z, "governance", ts)["pause/"]
			m.acEvaluate(t.Context(), time.Unix(ts, 0))
			if rvActive(t, m, r) != 1 {
				t.Fatal("no trigger")
			}
			if mode == "retry" {
				old := m.acSender
				tries := 0
				m.acSender = func(context.Context, AlertConfig, string, string, string) error { tries++; return errACRetryRejected }
				m.sendDelivery(t.Context(), ts+6)
				if tries != 1 {
					t.Fatal("no initial attempt")
				}
				m.acSender = old
				p.Actions = nil
				p.PauseCount = 0
				p.Through = ts + 60
				save()
				m.sendDelivery(t.Context(), ts+66)
			} else {
				if mode == "defer" {
					p.AdviceReady = false
				} else {
					for i, c := range p.Channels {
						if c.Group == "G/2" {
							p.Channels[i].Group = "other"
						}
					}
					for i, s := range p.Actions[0].Scope {
						p.Actions[0].Scope[i] = strings.ReplaceAll(s, "G/2", "other")
					}
					if b := acZoneGovernance(p); b.Status != "ok" {
						t.Fatal("scope fixture", b.Status)
					}
				}
				save()
				m.sendDelivery(t.Context(), ts+6)
				var pending int64
				rvCheck(t, m.storeDB.Table("ac_delivery").Where("state='pending' AND result='facts_pending'").Count(&pending).Error)
				if pending != 1 || len(*sent) > 0 || rvActive(t, m, r) != 1 {
					t.Fatal("unknown or changed scope", pending)
				}
				if mode == "defer" {
					p.AdviceReady = true
					save()
					m.sendDelivery(t.Context(), ts+37)
					if len(*sent) != 1 {
						t.Fatal("failed to resume")
					}
					return
				}
			}
			if len(*sent) != 0 {
				t.Fatal("stale delivery", mode)
			}
		})
	}
}
func checkReviewZoneFair(t *testing.T) {
	m, _ := wbFixture(t)
	ts := zoneLiveCompany(t, m)
	sent := revZoneSetup(t, m)
	m.prodDB, _ = newCountingFakeProdDB(t)
	m.usageDayExpr = usageDayExprSQLite
	m.cfg.TokenMeterEnabled = true
	m.cfg.GroupGovernanceEnabled = true
	for _, row := range zoneRows(ts) {
		_, err := m.prodDB.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username) VALUES(?,?,?,?,5,?,?,?)", row.ID, row.UserID, row.ChannelID, row.CreatedAt, row.ModelName, row.Content, row.Username)
		rvCheck(t, err)
	}
	z := revZone("token")
	z.Mail.Aggregate = 1
	zoneTestRule(t, m, z, "token", ts)
	rvCheck(t, m.tokenMeterStore().Create(&TokenMeterState{SourceEpoch: "fixture", Task: "assess", Through: ts - tokenMeterSealDelay}).Error)
	for i := range 550 {
		zonePut(t, m, ts, int64(i+1), 1, true)
	}
	for range 5 {
		revTick(t, m, ts)
	}
	zonePause(t, m, ts)
	for _, k := range []string{"maintenance", "governance", "troubleshoot"} {
		z = revZone(k)
		z.Mail.Aggregate = 1
		zoneTestRule(t, m, z, k, ts)
	}
	n := func(q string) int64 {
		var a int64
		rvCheck(t, m.storeDB.Table("ac_delivery").Where(q).Count(&a).Error)
		return a
	}
	revTick(t, m, ts+1)
	if n("state='pending'") != 500 || n("result='queue_full'") != 7 {
		t.Fatal("expected seven waiters", n("result='queue_full'"))
	}
	m.sendDelivery(t.Context(), ts+2)
	if n("state='pending'") != 475 {
		t.Fatal("first freed slots")
	}
	revTick(t, m, ts+3)
	if n("state='pending'") != 500 || n("result='queue_full'") != 0 {
		t.Fatal("failed to requeue all current facts", n("state='pending'"), n("result='queue_full'"))
	}
	for i := range 3 {
		m.sendDelivery(t.Context(), ts+4+int64(i))
	}
	if len(*sent) != 4 || n("state='accepted' AND receiver<>'zone:token'") != 7 {
		t.Fatal("cross-zone starvation", len(*sent), n("state='accepted' AND receiver<>'zone:token'"))
	}
	revTick(t, m, ts+10)
	if n("state='pending' AND receiver<>'zone:token'") != 0 {
		t.Fatal("duplicate")
	}
	t.Log("token=500 freed=25 rechecked=7 accepted=7 before next token")
}
func checkReviewZoneReminderControls(t *testing.T) {
	for _, mode := range []string{"disable", "withdraw", "gap", "restart"} {
		t.Run(mode, func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			p := newTokenMeterStorePaths(t)
			m := openTokenMeterTestStore(t, p, p.meter)
			defer func() { closeTokenMeterTestStore(t, m) }()
			sent := revZoneSetup(t, m)
			m.cfg.TokenMeterEnabled = true
			z := revZone("token")
			z.Mail.Reminder = 2
			z.Mail.Cooldown = 2
			r := zoneTestRule(t, m, z, "token", ts)["token/"]
			rvCheck(t, m.tokenMeterStore().Create(&TokenMeterState{SourceEpoch: "fixture", Task: "assess", Through: ts - tokenMeterSealDelay}).Error)
			zonePut(t, m, ts, 1, 1, true)
			revTick(t, m, ts)
			m.sendDelivery(t.Context(), ts)
			revTick(t, m, ts+60)
			m.sendDelivery(t.Context(), ts+60)
			if len(*sent) != 1 {
				t.Fatal("cooldown", len(*sent))
			}
			if mode == "restart" {
				closeTokenMeterTestStore(t, m)
				m = openTokenMeterTestStore(t, p, p.meter)
				sent = revZoneSetup(t, m)
				m.cfg.TokenMeterEnabled = true
			}
			gap := TokenMeterState{SourceEpoch: "fixture", Task: tokenMeterRepairGapKey(ts - 710), WindowFrom: ts - 710, WindowTo: ts - 680}
			if mode == "gap" {
				rvCheck(t, m.tokenMeterStore().Create(&gap).Error)
			}
			revTick(t, m, ts+120)
			switch mode {
			case "withdraw":
				zonePut(t, m, ts, 1, 2, false)
			case "disable":
				z.Version = 1
				z.Mail.Reminder = 0
				zoneTestRule(t, m, z, "token", ts+121)
			}
			m.sendDelivery(t.Context(), ts+120)
			if len(*sent) != 1 {
				t.Fatal("unexpected send", mode, len(*sent))
			}
			if mode == "gap" {
				rvCheck(t, m.tokenMeterStore().Model(&TokenMeterState{}).Where("task=?", gap.Task).Update("through", gap.WindowTo).Error)
			}
			revTick(t, m, ts+180)
			m.sendDelivery(t.Context(), ts+180)
			want := 1
			if mode == "gap" {
				want = 2
			}
			if len(*sent) != want || mode == "withdraw" && rvActive(t, m, r) != 0 {
				t.Fatal(mode, len(*sent), rvActive(t, m, r))
			}
		})
	}
}
func checkReviewZoneCredential(t *testing.T) {
	m, router := wbFixture(t)
	revZoneSetup(t, m)
	m.cfg.AlertCenter = AlertCenterSettings{
		Environment:    "acceptance-8204",
		Enabled:        true,
		Evaluate:       true,
		Notify:         true,
		SingleOwner:    true,
		TestNotify:     true,
		TestRecipients: "maintenance@example.invalid",
	}
	m.cfg.AlertsDisabled = true
	path := "/alert-center/zones/maintenance/"
	wbCall(t, m, router, path+"save", revZone("maintenance"), nil, 200)
	wbCall(t, m, router, path+"test", map[string]any{"version": 1}, nil, 200)
	m.cfg.AlertsDisabled = false
	state := func() string {
		var d struct{ Zones []acZoneStatus }
		wbCall(t, m, router, "/alert-center/overview", nil, &d, 200)
		for _, v := range d.Zones {
			if v.Zone == "maintenance" {
				return v.LastTest
			}
		}
		t.Fatal("missing zone")
		return ""
	}
	if state() != "accepted" {
		t.Fatal("new receipt missing")
	}
	rvCheck(t, m.storeDB.Model(&AlertConfig{}).Where("id=1").UpdateColumn("smtp_password", randomSecret()).Error)
	if state() != "" {
		t.Fatal("test result outlived credentials")
	}
}
