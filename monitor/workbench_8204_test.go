package monitor

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// dev/verify-8204-simulation.mjs supplies only the in-memory overlay to this
// offline test. No local deployment env or real account is read.
func checkWorkbench8204Simulation(t *testing.T) {
	if os.Getenv("MONITOR_TEST_8204_SIMULATION") != "1" {
		t.Skip("requires rendered isolated overlay on stdin")
	}
	var cfg map[string]string
	rvCheck(t, json.NewDecoder(os.Stdin).Decode(&cfg))
	for name, v := range cfg {
		if !strings.HasPrefix(name, "MONITOR_SEEDANCE_") && !strings.HasPrefix(name, "MONITOR_ALERT_CENTER_") && name != "MONITOR_ALERTS_DISABLED" && name != "MONITOR_TOKEN_METER_EMAIL_ENABLED" {
			t.Fatal("unrelated override")
		}
		t.Setenv(name, v)
	}
	settings := LoadSettings()
	m := newTestMonitor(t)
	m.cfg.Seedance, m.cfg.AlertCenter = settings.Seedance, settings.AlertCenter
	m.cfg.SessionSecret = randomSecret()
	m.cfg.AlertsDisabled = settings.AlertsDisabled
	m.cfg.UsageFactsHistorySourceEpoch = "source-test"
	m.cfg.GroupGovernanceEnabled = true
	s := m.cfg.Seedance
	if !m.sdSecure() || !m.sdSimulation() || m.sdLive() || s.Ark || s.Probe || s.Acceptance || s.Notify || s.Schedule || s.BillingSync || s.ExecutionRole != "" || s.Egress != "" || s.Contract != "" || len(s.IdentifierSecret) < 32 || s.Secret == s.IdentifierSecret || s.Budget != 100 || !s.Create || !s.Query {
		t.Fatal("simulation configuration boundary")
	}
	if !m.acEvaluating() || m.acNotifyAllowed() || m.acTestNotifyAllowed() || m.cfg.AlertCenter.Notify || m.cfg.AlertCenter.TestNotify || m.cfg.AlertCenter.Environment != "acceptance-8204" || !settings.AlertsDisabled || settings.TokenMeterEmailEnabled || settings.TokenMeterMaxObservations != tokenMeterDefaultObservationLimit {
		t.Fatal("alert or capacity configuration boundary")
	}
	page := m.workbenchPage(pageHTML)
	for _, k := range []string{"alert-center", "seedance", "alerts"} {
		if strings.Count(page, "data-tab=\""+k+"\"") != 2 {
			t.Fatal("navigation missing", k)
		}
	}
	if !strings.Contains(page, "<h2>前置错误</h2>") {
		t.Fatal("legacy route lost")
	}
	r := gin.New()
	m.registerWorkbenches(r)
	t.Run("rules", func(t *testing.T) { check8204Rules(t, m, r) })
	t.Run("simulation", func(t *testing.T) { check8204Simulation(t, m, r) })
}

func check8204Rules(t *testing.T, m *Monitor, r *gin.Engine) {
	for _, k := range acKinds() {
		rule := acTestRule()
		rule.Kind, rule.Name = k, k
		var saved acRule
		wbCall(t, m, r, "/alert-center/rules/preview", rule, nil, 200)
		wbCall(t, m, r, "/alert-center/rules", rule, &saved, 200)
		saved.Name = k + "2"
		wbCall(t, m, r, "/alert-center/rules/"+saved.ID+"/revisions", saved, nil, 200)
	}
	now := time.Now().Add(20 * time.Minute).Truncate(time.Minute)
	in := acLoadSamples(now.Unix())
	in.Money[0].MonthlyCard = true
	m.acEvaluateInputs(t.Context(), now, in)
	var out struct{ Items []acEvent }
	wbCall(t, m, r, "/alert-center/events", nil, &out, 200)
	found := map[string]bool{}
	for _, e := range out.Items {
		found[e.Kind] = true
	}
	if !found["spend"] || !found["pause"] || found["balance"] || m.acFailures.Load() != 0 {
		t.Fatal("unexpected monthly evaluation", found)
	}
	var deliveries int64
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("state<>'suppressed' OR attempts<>0 OR lease<>''").Count(&deliveries).Error)
	if deliveries != 0 {
		t.Fatal("simulation attempted delivery")
	}
	var audited int64
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("state='suppressed' AND attempts=0").Count(&audited).Error)
	if audited < 2 {
		t.Fatal("missing suppression audit")
	}
	t.Log("four zones / five rules preview, save and revise; monthly spend retained, no balance or external delivery")
}

func check8204Simulation(t *testing.T, m *Monitor, r *gin.Engine) {
	const customer = "demo-8204"
	u := sdUser{Actor: "support", Env: "simulation", Root: true}
	for _, action := range []string{"credential", "grant", "network_manage", "network_confirm"} {
		if m.authorizeSeedance(m.storeDB, u, customer, action) == nil {
			t.Fatal("excessive grant", action)
		}
	}
	in := sdDeliveryInput{Customer: customer, Alias: "demo", Provider: "simulation", Account: "test", Model: "demo", Project: "demo", Identifier: "server"}
	var d sdDelivery
	wbCall(t, m, r, "/seedance/deliveries", in, &d, 200)
	if d.Protocol != "mock-v1" || d.Customer != customer {
		t.Fatal("wrong delivery")
	}
	if wbRequest(m, r, "/seedance/deliveries", in, "different", roleRoot).Code == 200 {
		t.Fatal("another identity was allowed")
	}
	var out struct{ ID string }
	wbCall(t, m, r, "/seedance/cases", gin.H{"Delivery": d.ID, "Version": 1, "Occurred": time.Now().Unix(), "Zone": "Asia/Shanghai", "Operation": "create", "Impact": "单次", "Expected": "正常生成"}, &out, 200)
	path, confirm := sdPrepare(t, m, r, "/seedance/cases/"+out.ID, "success", "", true)
	wbCall(t, m, r, path+"/confirm", confirm, nil, 202)
	for range 3 {
		rvCheck(t, m.sdPoll(t.Context(), strings.TrimPrefix(path, "/seedance/runs/"), time.Now().Unix()+40))
	}
	var detail struct {
		Run   sdRun
		Steps []sdStep
	}
	wbCall(t, m, r, path, nil, &detail, 200)
	if detail.Run.State != "succeeded" || len(detail.Steps) != 4 || !detail.Run.Artifact {
		t.Fatal("simulation failed", detail.Run.State)
	}
	t.Log("mock-v1 create, confirmation, query and artifact succeeded; customer isolation and restricted actions enforced")
}
