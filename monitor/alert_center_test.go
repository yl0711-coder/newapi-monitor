package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"math/big"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func acTestRule() acRule {
	return acRule{acCondition: acCondition{Kind: "errors", Scope: "*", Group: "customer", Window: 10, Threshold: 5, Confirm: 1}, Name: "排障", Enabled: true}
}
func TestWorkbenchNavigationAndAuthorization(t *testing.T) {
	t.Run("8204Simulation", checkWorkbench8204Simulation)
	m, r := wbFixture(t)
	for _, sd := range []bool{true, false} {
		for _, ac := range []bool{true, false} {
			m.cfg.Seedance.Enabled = sd
			m.cfg.AlertCenter.Enabled = ac
			page := m.workbenchPage(pageHTML)
			if (strings.Count(page, "data-tab=\"seedance\"") == 2) != sd || (strings.Count(page, "data-tab=\"alert-center\"") == 2) != ac || strings.Count(page, "data-tab=\"alerts\"") != 2 {
				t.Fatal("entry combination", sd, ac)
			}
			if (!strings.Contains(page, "<h2>前置错误</h2>")) == ac {
				t.Fatal("legacy navigation")
			}
		}
	}
	m.cfg.AlertCenter.Enabled = true
	if wbRequest(m, r, "/alert-center/rules", acTestRule(), "support", roleAdmin).Code != 403 {
		t.Fatal("admin writes")
	}
	if wbRequest(m, r, "/alert-center/overview", nil, "support", 1).Code != 403 {
		t.Fatal("portal access")
	}
	req := httptest.NewRequest("POST", "https://unit.invalid/alert-center/rules", nil)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Cookie", sessionCookie+"="+m.signSession("support", roleRoot, time.Now().Unix()))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != 403 {
		t.Fatal("csrf")
	}
	var rule acRule
	wbCall(t, m, r, "/alert-center/rules", acTestRule(), &rule, 200)
	wbCall(t, m, r, "/alert-center/rules/preview", rule, nil, 200)
	wbCall(t, m, r, "/alert-center/overview", nil, nil, 200)
	wbCall(t, m, r, "/alert-center/rules/"+rule.ID+"/revisions", rule, nil, 200)
	wbCall(t, m, r, "/alert-center/rules/"+rule.ID+"/revisions", rule, nil, 409)
}
func TestAlertCenterErrorBoundaries(t *testing.T) {
	t.Run("SharedBudget", checkZoneWindowSharedBudget)
	t.Run("ZeroPageRestart", checkZoneWindowRestart)
	t.Run("RecoveryRestart", checkZoneWindowRecovery)
	t.Run("NoFalseRecovery", checkZoneWindowNoFalseRecovery)
	t.Run("MidnightRevision", checkZoneMidnightRevision)
	t.Run("PagedEdge", checkZonePagedEdge)
	t.Run("LateAtWindowEdge", checkRound3LateAtWindowEdge)
	t.Run("WindowIndependence", checkRound3WindowIndependence)
	t.Run("ZoneWindowThroughput", checkZoneWindowThroughput)
	t.Run("ZoneScanIsolation", checkZoneScanIsolation)
	t.Run("ZoneHistoricalResume", checkZoneHistoricalResume)
	t.Run("ReviewZoneCustomerWindows", checkReviewZoneCustomerWindows)
	t.Run("ReviewZoneSuccessiveMinutes", checkReviewZoneSuccessiveMinutes)
	t.Run("ReviewZoneLateRows", checkReviewZoneLateRows)
	t.Run("ZoneProjection", checkZoneProjection)
	t.Run("ZoneFirstPage", checkZoneRanking)
	m, _ := wbFixture(t)
	m.cfg.UsageFactsHistorySourceEpoch = "fixture"
	now := acMinute(time.Now().Unix())
	w := sampleMinuteWindow{from: now - 600, to: now}
	var observers []func(LogChainRow, logChainFault)
	p := m.acObserve(true, &observers)
	for i := int64(1); i <= 6; i++ {
		row := LogChainRow{ID: i, UserID: 7, CreatedAt: w.from, ModelName: "model"}
		if i == 6 {
			row.CreatedAt = now
		}
		for range 2 {
			p.observe(row, logChainFault{})
		}
	}
	m.acPublishErrors(t.Context(), p, w, true)
	for _, threshold := range []int{4, 5, 6} {
		r := acTestRule()
		r.Threshold = threshold
		b := m.acErrors(m.storeDB, r, now)
		if b.Status != "ok" || len(b.Facts) != 1 || b.Facts[0].Hit != (threshold <= 5) {
			t.Fatal("wrong business boundary", b)
		}
	}
	if err := m.storeDB.Exec("DELETE FROM ac_coverage WHERE bucket=?", now-120).Error; err != nil {
		t.Fatal(err)
	}
	if b := m.acErrors(m.storeDB, acTestRule(), now); b.Status == "ok" {
		t.Fatal("gap became zero")
	}
}
func TestAlertCenterMoneyAndGovernance(t *testing.T) {
	t.Run("ReviewZoneLiveChecks", checkReviewZoneLiveChecks)
	t.Run("ReviewZoneRevokedRoster", checkReviewZoneRevokedRoster)
	t.Run("ReviewZoneCompanyRuntime", checkReviewZoneCompanyRuntime)
	t.Run("ReviewZoneGuardChanges", checkReviewZoneGuardChanges)
	t.Run("ZoneCompany", checkZoneCompany)
	r := acTestRule()
	r.Kind = "balance"
	for _, n := range []int64{99, 100, 101} {
		row := CustomerHealthRow{Members: []CustomerHealthMember{{UserID: 1}}}
		row.Members[0].Balance.State = "current"
		row.Members[0].Balance.CapturedAt = 100
		row.Members[0].Balance.Quota = &n
		row.SpendPattern.AsOfTs = 100
		row.SpendPattern.Weekday.Full.medianQuota = big.NewRat(100, 1)
		row.SpendPattern.MembershipFingerprint = "signed"
		row.CompanyBalance = customerCompanyBalance(row.Members)
		row.CompanyBalance.compareDailySpend(row.SpendPattern)
		for _, inclusive := range []bool{false, true} {
			r.Inclusive = inclusive
			f := acMoneyFact(r, row, 100)
			if f.Unknown || f.Hit != (n < 100 || inclusive && n == 100) {
				t.Fatal("balance comparison", n, inclusive)
			}
		}
	}
	g := ggRealtimeReport{Through: 120, RequestsComplete: true, ConfigReady: true, AdviceReady: true}
	a := ggAction{Kind: "pause", Subtype: "channel", Scope: []string{"A", "B"}, ChannelID: 1, Triggers: []ggActionTrigger{{MetricKey: "mk", ChannelID: 1, Model: "demo", From: 60, To: 120, Rule: ggRuleResult{Active: true, Eligible: true}}}}
	g.Actions = []ggAction{a, a}
	if b := acGovernance(r, &g); b.Status == "ok" {
		t.Fatal("missing handoff")
	}
	g.Channels = []ggChannelMetrics{{Evidence: []ggChannelEvidence{{Key: "mk", Alternatives: []ggAlternative{{ChannelID: 2, Success: 4, Headroom: 1}}}}}}
	if b := acGovernance(r, &g); len(b.Facts) != 1 {
		t.Fatal("duplicate channel", b)
	}
	g.AdviceReady = false
	if b := acGovernance(r, &g); b.Status == "ok" {
		t.Fatal("missing coverage")
	}
}
func TestAlertCenterDeliveryOwnership(t *testing.T) {
	t.Run("RefillFences", checkZoneRefillFences)
	t.Run("SpareDispatchCapacity", checkRound3SpareDispatchCapacity)
	t.Run("ZoneBudgetAndCapacity", checkZoneBudgetAndCapacity)
	t.Run("ZoneDeferredLease", checkZoneDeferredLease)
	t.Run("ZoneBudgetRollover", checkZoneBudgetRollover)
	t.Run("ReviewZoneFair", checkReviewZoneFair)
	t.Run("ReviewZoneQueueIsolation", checkReviewZoneQueueIsolation)
	t.Run("ZoneMixed", checkZoneMixed)
	m, _ := wbFixture(t)
	cfg := &m.cfg.AlertCenter
	cfg.Notify = true
	cfg.SingleOwner = true
	now := acMinute(time.Now().Unix())
	var sends atomic.Int64
	m.acSender = func(_ context.Context, _ AlertConfig, _, _, _ string) error { sends.Add(1); return nil }
	old := defaultAlertConfig()
	old.Enabled = true
	old.SMTPHost = "smtp.invalid"
	old.SMTPPort = 465
	old.Recipients = "operator@example.invalid"
	if err := m.saveAlertConfig(old); err != nil {
		t.Fatal(err)
	}
	draft := acTestRule()
	draft.Notify = true
	draft.Receiver = "global"
	draft.Recovery = true
	r, err := acSaveRule(m.storeDB, cfg.Environment, "test", draft, now-120)
	if err != nil {
		t.Fatal(err)
	}
	publish := func(at int64, hit bool, status string) {
		t.Helper()
		prior, e := acCursorFor(m.storeDB, r)
		if e != nil {
			t.Fatal(e)
		}
		b := acBatch{Through: at, Status: status, Facts: []acFact{{Subject: "A", Through: at, Stamp: at, Hit: hit}}}
		if e = m.acPublish(t.Context(), r, prior, b, at); e != nil {
			t.Fatal(e)
		}
	}
	publish(now, true, "ok")
	publish(now, true, "ok")
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); m.sendDelivery(t.Context(), now) }()
	}
	wg.Wait()
	if sends.Load() != 1 {
		t.Fatal("duplicate or missing notifications", sends.Load())
	}
	publish(now+60, false, "unknown")
	m.sendDelivery(t.Context(), now+60)
	if sends.Load() != 1 {
		t.Fatal("unknown recovery")
	}
	publish(now+120, false, "ok")
	m.sendDelivery(t.Context(), now+120)
	if sends.Load() != 2 {
		t.Fatal("recovery")
	}
	m.acSender = func(_ context.Context, _ AlertConfig, _, _, _ string) error {
		sends.Add(1)
		return errors.New("possible acceptance")
	}
	publish(now+180, true, "ok")
	m.sendDelivery(t.Context(), now+180)
	m.sendDelivery(t.Context(), now+300)
	if sends.Load() != 3 {
		t.Fatal("ambiguous retry")
	}
}
func TestAlertCenterTokenRevisions(t *testing.T) {
	t.Run("ReviewZoneReminderControls", checkReviewZoneReminderControls)
	t.Run("ReviewZoneSharedLimit", checkReviewZoneSharedLimit)
	t.Run("ReviewZoneWaitRestart", checkReviewZoneWaitRestart)
	t.Run("ReviewZoneTokenReminder", checkReviewZoneTokenReminder)
	t.Run("ReviewZoneGapIsolation", checkReviewZoneGapIsolation)
	t.Run("ZoneCandidates", checkZoneCandidates)
	t.Run("ZoneBackpressure", checkZoneBackpressure)
	m, _ := wbFixture(t)
	m.cfg.TokenMeterEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	now := time.Now().Unix()
	if err := m.storeDB.Create(&TokenMeterState{SourceEpoch: "epoch", Task: "assess", Through: now}).Error; err != nil {
		t.Fatal(err)
	}
	r := acTestRule()
	r.Kind = "token"
	r.Notify = true
	r.Receiver = "global"
	f := TokenMeterFinding{SourceEpoch: "epoch", LogID: 123, Revision: 1, Current: true, Risk: true, PublishedAt: now, OccurredAt: now, RulesJSON: "[]"}
	if err := m.storeDB.Create(&f).Error; err != nil {
		t.Fatal(err)
	}
	base := m.acTokens(m.storeDB, r, acCursor{}, now, false)
	if base.Position == 0 || len(base.Facts) > 0 {
		t.Fatal("baseline")
	}
	if err := m.storeDB.Model(&f).Update("current", false).Error; err != nil {
		t.Fatal(err)
	}
	f.Revision++
	f.Risk = false
	f.Current = true
	if err := m.storeDB.Create(&f).Error; err != nil {
		t.Fatal(err)
	}
	b := m.acTokens(m.storeDB, r, acCursor{Epoch: "epoch", Position: base.Position}, now, false)
	if len(b.Facts) != 1 || !b.Facts[0].Revised {
		t.Fatal("revision missing", b)
	}
}
func TestWorkbenchMigrationAtomic(t *testing.T) {
	m, _ := wbFixture(t)
	if err := m.storeDB.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("DROP TABLE sd_evidence").Error; err != nil {
			return err
		}
		if err := tx.Exec("DROP TABLE ac_event").Error; err != nil {
			return err
		}
		if err := tx.Exec("CREATE VIEW ac_event AS SELECT 1").Error; err != nil {
			return err
		}
		if migrateWorkbenches(tx) == nil || tx.Migrator().HasTable("sd_evidence") {
			t.Fatal("partial migration")
		}
		return errWBConflict
	}); !errors.Is(err, errWBConflict) {
		t.Fatal(err)
	}
	if err := migrateWorkbenches(m.storeDB); err != nil {
		t.Fatal(err)
	}
}
func TestAlertCenterAdminRedaction(t *testing.T) {
	t.Run("ZoneAPI", checkZoneAPI)
	t.Run("ZoneUpgrade", checkZoneUpgrade)
	m, r := wbFixture(t)
	var receiver gin.H
	wbCall(t, m, r, "/alert-center/receivers", acReceiver{Name: "restricted", Recipients: "private@example.invalid", Active: true}, &receiver, 200)
	draft := acTestRule()
	draft.Name = "private"
	draft.Receiver = receiver["id"].(string)
	wbCall(t, m, r, "/alert-center/rules", draft, nil, 200)
	w := wbRequest(m, r, "/alert-center/overview", nil, "support", roleAdmin)
	if w.Code != 200 || !json.Valid(w.Body.Bytes()) || strings.Contains(w.Body.String(), "private") {
		t.Fatal("unsafe overview")
	}
}
