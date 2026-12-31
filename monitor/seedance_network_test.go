package monitor

import (
	"encoding/json"
	"fmt"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"net/http"
	"strings"
	"testing"
	"time"
)

func sdTestRoutes(t *testing.T, m *Monitor, d sdDelivery) sdContract {
	t.Helper()
	s := &m.cfg.Seedance
	var ps []sdContract
	rvCheck(t, json.Unmarshal([]byte(s.Contract), &ps))
	s.ExecutionRole = "fixture-worker"
	p := &ps[0]
	p.Role = s.ExecutionRole
	p.Routes = map[string]string{}
	var routes []sdEgress
	now := time.Now().Unix()
	for _, a := range []string{"lookup", "create", "probe"} {
		host := "ark.cn-beijing.volces.com"
		if a == "probe" {
			host = p.ArtifactHost
			if host == "" {
				continue
			}
		}
		p.Routes[a] = "r1"
		routes = append(routes, sdEgress{Environment: s.Environment, Role: s.ExecutionRole, Provider: d.Provider, Revision: "r1", Route: "direct", Target: host, Action: a, Checkpoint: "provider", Observed: now - 100, Expires: now + 1200, Actor: "fixture", Proof: "fixed_binding", Addresses: []string{"8.8.8.8", "1.1.1.1"}})
	}
	s.Contract = wbJSON(ps)
	s.Egress = wbJSON(routes)
	return *p
}
func sdTestAllow(t *testing.T, m *Monitor, r http.Handler, d sdDelivery, action string, prev int64, partial bool) {
	t.Helper()
	path := "/seedance/deliveries/" + d.ID + "/ip-policies"
	in := sdIPInput{Version: d.Version, Action: action, Expected: prev, Expires: time.Now().Unix() + 600, Addresses: []sdAddress{{"monitor", "8.8.8.8"}, {"customer", "1.1.1.1"}, {"monitor", "8.8.8.8"}}}
	if !partial {
		if prev > 0 {
			in.Addresses = []sdAddress{{"monitor", "8.8.8.8"}}
		}
		in.Addresses = append(in.Addresses, sdAddress{"monitor", "1.1.1.1"})
	}
	wbCall(t, m, r, path, in, nil, 200)
	x := sdIPInput{Version: d.Version, Action: action, Expected: prev + 1, Outcome: "confirmed", Receipt: "receipt-test"}
	path += fmt.Sprintf("/%d/confirm", prev+1)
	wbCall(t, m, r, path, x, nil, 200)
	wbCall(t, m, r, path, x, nil, 409)
}
func sdTestNetwork(t *testing.T, m *Monitor, r http.Handler, d sdDelivery) sdContract {
	t.Helper()
	p := sdTestRoutes(t, m, d)
	for a := range p.Routes {
		sdTestAllow(t, m, r, d, a, 0, false)
	}
	return p
}

func checkSeedanceNetworkIsolation(t *testing.T) {
	m, r := wbFixture(t)
	s := &m.cfg.Seedance
	s.Simulation = false
	s.Environment = "fixture"
	s.Ark = true
	var d sdDelivery
	wbCall(t, m, r, "/seedance/deliveries", sdDeliveryInput{Customer: "A", Alias: "isolated", Provider: "ark", Account: "test", Model: "sample", Project: "proj", Subject: "subject", Pool: "pool", ExternalRef: "r", Verified: true, Concurrency: 1, Key: wbID(), Identifier: "server"}, &d, 200)
	now := time.Now().Unix()
	var k struct{ ID string }
	wbCall(t, m, r, "/seedance/cases", gin.H{"Delivery": d.ID, "Version": 1, "Occurred": now, "Zone": "Asia/Shanghai", "Operation": "create", "Impact": "测试", "Expected": "完成"}, &k, 200)
	s.Contract = wbJSON([]sdContract{{Environment: s.Environment, Owner: "test", Delivery: d.ID, Account: d.Account, Project: d.Project, Customer: d.Customer, Version: 1, Identifier: d.Identifier, KeyVersion: "1", Expires: now + 900, Model: d.Model, Tasks: map[string]sdTaskPermit{"item": {"task", k.ID, now + 800}}}})
	sdTestRoutes(t, m, d)
	count := 0
	m.sdProvider = sdArk{client: &http.Client{Transport: sdWire(func(req *http.Request) (*http.Response, error) {
		count++
		return sdResponse(200, `{"id":"task","status":"running"}`), nil
	})}}
	endpoint := "/seedance/deliveries/" + d.ID
	lookup := "/seedance/cases/" + k.ID + "/lookup"
	payload := gin.H{"External": "item", "Delivery": d.ID, "Version": 1}
	wbCall(t, m, r, lookup, payload, nil, 403)
	sdTestAllow(t, m, r, d, "lookup", 0, true)
	wbCall(t, m, r, lookup, payload, nil, 403)
	sdTestAllow(t, m, r, d, "lookup", 1, false)
	view := wbRequest(m, r, endpoint+"/network", nil, "support", roleAdmin)
	if !strings.Contains(view.Body.String(), "customer") || strings.Contains(view.Body.String(), "1.1.1.1") {
		t.Fatal("missing or unmasked prior owner")
	}
	if view.Code != 200 || strings.Contains(view.Body.String(), "8.8.8.8") || !strings.Contains(view.Body.String(), "8.*.*.8") {
		t.Fatal("mask")
	}
	if wbRequest(m, r, endpoint+"/network", nil, "second", roleRoot).Code != 404 || wbRequest(m, r, endpoint+"/ip-policies", sdIPInput{Version: 1}, "support", roleAdmin).Code != 403 {
		t.Fatal("authorization")
	}
	saved := s.Egress
	s.Egress = strings.ReplaceAll(saved, "direct", "other")
	wbCall(t, m, r, lookup, payload, nil, 403)
	s.Egress = saved
	var run struct{ ID string }
	wbCall(t, m, r, lookup, payload, &run, 202)
	rvCheck(t, m.sdPoll(t.Context(), run.ID, now+10))
	if count != 1 {
		t.Fatal(count)
	}
	wbCall(t, m, r, endpoint+"/ip-policies/2/revoke", sdIPInput{Version: 1, Action: "lookup", Expected: 2}, nil, 200)
	rvCheck(t, m.sdPoll(t.Context(), run.ID, now+30))
	var row sdRun
	rvCheck(t, m.storeDB.Table("sd_run").Where("id=?", run.ID).Take(&row).Error)
	if row.State != "paused" || row.Task == "" || count != 1 {
		t.Fatal("failed to pause")
	}
	path := "/seedance/runs/" + run.ID + "/resume"
	data := gin.H{"Seq": row.Seq, "Version": 1}
	wbCall(t, m, r, path, data, nil, 403)
	sdTestAllow(t, m, r, d, "lookup", 2, false)
	wbCall(t, m, r, path, data, nil, 200)
	rvCheck(t, m.sdPoll(t.Context(), run.ID, now+60))
	if count != 2 {
		t.Fatal(count)
	}
	// Recovery after the process stops between admission and saving a read.
	rvCheck(t, m.storeDB.Table("sd_run").Where("id=?", run.ID).Take(&row).Error)
	check, e := m.sdCheckNetwork(m.storeDB, d, "lookup")
	rvCheck(t, e)
	rvCheck(t, sdSaveNetworkEvidence(m.storeDB, run.ID, row.Seq+1, check, "dispatch_unknown"))
	rvCheck(t, m.storeDB.Exec("UPDATE sd_run SET lease='lost' WHERE id=?", run.ID).Error)
	rvCheck(t, m.sdPoll(t.Context(), run.ID, now+100))
	if count != 2 {
		t.Fatal("duplicate read while closing lost step")
	}
	rvCheck(t, m.sdPoll(t.Context(), run.ID, now+110))
	if count != 3 {
		t.Fatal("read remained stuck after lease expiry")
	}
	restarted := &Monitor{storeDB: m.storeDB, cfg: m.cfg}
	if _, err := restarted.sdCheckNetwork(m.storeDB, d, "lookup"); err == nil {
		t.Fatal("snapshot enabled network")
	}
	for _, v := range []string{"0.0.0.0", "*", "8.8.8.8/8", "10.0.0.1", "::ffff:8.8.8.8", "192.0.2.3", "localhost"} {
		if _, err := sdNormalizeAddresses([]sdAddress{{"monitor", v}}); err == nil {
			t.Fatal("non-public", v)
		}
	}
}

func checkSeedanceNetworkBeforeDispatch(t *testing.T) {
	m, r := wbFixture(t)
	cfg := &m.cfg.Seedance
	cfg.Simulation = false
	cfg.Environment = "fixture"
	cfg.Ark = true
	var d sdDelivery
	wbCall(t, m, r, "/seedance/deliveries", sdDeliveryInput{Customer: "A", Alias: "before", Provider: "ark", Model: "fixture", Project: "demo", Account: "acct", Subject: "subject", Pool: "pool", ExternalRef: "ref", Verified: true, Concurrency: 2, Key: wbID(), Identifier: "server"}, &d, 200)
	now := time.Now().Unix()
	var k struct{ ID string }
	wbCall(t, m, r, "/seedance/cases", gin.H{"Delivery": d.ID, "Version": 1, "Occurred": now, "Zone": "Asia/Shanghai", "Operation": "create", "Impact": "单次", "Expected": "正常生成"}, &k, 200)
	spec := sdSpec{Mode: "standard", Scenario: "live", Kind: "text", Duration: 4, Payer: "support", Resolution: "480p"}
	rate := sdRate{Actor: "support", Payer: spec.Payer, Kind: spec.Kind, Duration: 4, Resolution: "480p", Proof: "price-v1", Currency: "CNY", Upper: 35, Single: 40, Daily: 50, Expires: now + 600}
	cfg.Contract = wbJSON([]sdContract{{Owner: "operator", Environment: cfg.Environment, Customer: "A", Delivery: d.ID, Version: 1, Account: d.Account, Project: d.Project, Model: d.Model, Identifier: d.Identifier, KeyVersion: "1", Expires: now + 900, Prices: []sdRate{rate}}})
	sdTestNetwork(t, m, r, d)
	m.sdProvider = sdArk{client: &http.Client{Transport: sdWire(func(req *http.Request) (*http.Response, error) {
		t.Fatal("dispatched after revocation")
		return nil, nil
	})}}
	var p struct {
		Run           sdRun
		Digest, Nonce string
	}
	wbCall(t, m, r, "/seedance/cases/"+k.ID+"/preview", gin.H{"Delivery": d.ID, "Version": 1, "Spec": spec}, &p, 200)
	ctx := t.Context()
	var a seedanceProvider
	var run sdRun
	rvCheck(t, m.wbWrite(ctx, func(tx *gorm.DB) error {
		var err error
		run, _, err = m.sdRunByID(tx, mockNetworkUser(m), p.Run.ID, "create")
		if err != nil {
			return err
		}
		q, e := m.sdQuoteFor(tx, d, spec, "support", now)
		if e != nil {
			return e
		}
		a, e = m.sdExecution(tx, d, run, "", false)
		if e != nil {
			return e
		}
		expired := run
		expired.Expires = now - 1
		if e = m.reserveBudget(tx, expired, d, q, now); e == nil {
			return errWBConflict
		}
		invalid := q
		invalid.Upper--
		if e = m.reserveBudget(tx, run, d, invalid, now); e == nil {
			return errWBConflict
		}
		if e = m.reserveBudget(tx, run, d, q, now); e != nil {
			return e
		}
		return tx.Exec("UPDATE sd_run SET state='dispatching' WHERE id=?", run.ID).Error
	}))
	wbCall(t, m, r, "/seedance/deliveries/"+d.ID+"/ip-policies/1/revoke", sdIPInput{Version: 1, Action: "lookup", Expected: 1}, nil, 200)
	result := a.CreateOnce(ctx, d, spec, m.sdIdentifier(d))
	if result.Status != "network_blocked" || result.HTTP != 0 {
		t.Fatal(result)
	}
	run.State = "dispatching"
	rvCheck(t, m.sdFinish(run, d, "create", result, time.Now()))
	var state string
	rvCheck(t, m.storeDB.Raw("SELECT state FROM sd_budget_hold WHERE run=?", run.ID).Scan(&state).Error)
	if state != "released" {
		t.Fatal(state)
	}
}
func mockNetworkUser(m *Monitor) sdUser {
	return sdUser{Actor: "support", Env: m.cfg.Seedance.Environment, Root: true}
}
func checkSeedanceNetworkDiagnosticMatrix(t *testing.T) {
	for _, tc := range []struct{ code, msg, want string }{
		{"NetworkAuthorizationPending", "", "其他错误"}, {"AccessDenied", "", "AccessDenied"}, {"PermissionDenied", "", "PermissionDenied"}, {"PermissionDenied", "source ip is not allowed", "IPRestriction"}, {"AuthenticationError", "The API key status is not active", "KeyInactive"}, {"AccountOverdueError", "", "AccountOverdueError"}, {"OperationDenied.ServiceOverdue", "", "OperationDenied.ServiceOverdue"}, {"ModelNotOpen", "", "ModelNotOpen"}, {"arbitrary", "", "其他错误"},
	} {
		resp := sdResponse(403, wbJSON(gin.H{"error": gin.H{"code": tc.code, "message": tc.msg}}))
		got := sdArkResponse(resp, false, "task", "")
		rvCheck(t, resp.Body.Close())
		if got.Code != tc.want || got.Status != "query_error" {
			t.Fatal(tc, got)
		}
	}
}

func checkSeedanceNetworkKeyScope(t *testing.T) {
	m, r := wbFixture(t)
	s := &m.cfg.Seedance
	s.Simulation = false
	s.Ark = true
	for _, env := range []string{"test-fixture", "prod-fixture"} {
		s.Environment = env
		for _, customer := range []string{"A", "B"} {
			user := "support"
			if customer == "B" {
				user = "second"
			}
			for i, project := range []string{"one", "two"} {
				in := sdDeliveryInput{Customer: customer, Alias: "key-" + project, Provider: "ark", Model: "same", Project: project, Account: "acct", Subject: "subject", Pool: "pool", ExternalRef: customer, Verified: true, Concurrency: 1, Key: wbID(), Identifier: "server"}
				var d sdDelivery
				save := func(path string) {
					t.Helper()
					w := wbRequest(m, r, path, in, user, roleRoot)
					if w.Code != 200 {
						t.Fatal(env, customer, project, w.Code)
					}
					rvCheck(t, json.Unmarshal(w.Body.Bytes(), &d))
					s.Contract = wbJSON([]sdContract{{Owner: "op", Environment: env, Customer: customer, Delivery: d.ID, Version: d.Version, Account: d.Account, Project: d.Project, Model: d.Model, Identifier: d.Identifier, KeyVersion: "1", Expires: time.Now().Unix() + 1200}})
					sdTestRoutes(t, m, d)
				}
				save("/seedance/deliveries")
				blocked := func() {
					t.Helper()
					c, e := m.sdCheckNetwork(m.storeDB, d, "lookup")
					if e == nil || c.Allowed {
						t.Fatal("policy crossed scope", env, customer, project)
					}
				}
				blocked()
				if i == 0 && customer == "A" {
					sdTestAllow(t, m, r, d, "lookup", 0, false)
					c, e := m.sdCheckNetwork(m.storeDB, d, "lookup")
					if e != nil || !c.Allowed {
						t.Fatal(e)
					}
					for _, op := range []string{"create", "probe", "balance", "billing", "concurrency", "schedule"} {
						if _, e = m.sdCheckNetwork(m.storeDB, d, op); e == nil {
							t.Fatal("inherited model lookup", op)
						}
					}
					orig := s.Environment
					for _, network := range []string{"test-fixture", "prod-fixture"} {
						if network != orig {
							s.Environment = network
							s.Contract = strings.ReplaceAll(s.Contract, orig, network)
							prior := s.Egress
							s.Egress = strings.ReplaceAll(prior, orig, network)
							blocked()
							s.Egress = strings.ReplaceAll(s.Egress, "1.1.1.1", "9.9.9.9")
							blocked()
							s.Contract = strings.ReplaceAll(s.Contract, network, orig)
							s.Environment = orig
							s.Egress = prior
						}
					}
					rvCheck(t, m.storeDB.Exec("UPDATE sd_ip_policy SET expires=? WHERE delivery=?", time.Now().Unix()-1, d.ID).Error)
					blocked()
					sdTestAllow(t, m, r, d, "lookup", 1, false)
					in.Version = 1
					in.Key = wbID()
					save("/seedance/deliveries/" + d.ID + "/versions")
					blocked()
				}
			}
		}
	}
	var holds int64
	rvCheck(t, m.storeDB.Table("sd_budget_hold").Count(&holds).Error)
	if holds != 0 {
		t.Fatal("management reserved budget")
	}
}

func TestSeedanceNetwork(t *testing.T) {
	t.Run("SingleRead", checkSeedanceOnceNetwork)
	t.Run("OneShotVerdict", checkSeedanceOneShotVerdict)
	t.Run("DirectTLS", checkSeedanceDirectTLS)
	t.Run("Isolation", checkSeedanceNetworkIsolation)
	t.Run("BeforeDispatch", checkSeedanceNetworkBeforeDispatch)
	t.Run("DiagnosticMatrix", checkSeedanceNetworkDiagnosticMatrix)
	t.Run("KeyScope", checkSeedanceNetworkKeyScope)
	t.Run("N07_shared_egress", checkSDSharedEgress)
	t.Run("N08_billing", checkSDSeparateLedger)
	t.Run("N09_inflight", checkSDInflight)
	t.Run("v80", checkSDUpgrade)
}

func checkSDUpgrade(t *testing.T) {
	m, r := wbFixture(t)
	d, path := sdFixtureCase(t, m, r)
	run, auth := sdPrepare(t, m, r, path, "success", "", true)
	wbCall(t, m, r, run+"/confirm", auth, nil, 202)
	// v80 had task and hold data, no deployment grant.
	for _, table := range []string{"sd_probe_lookup", "sd_ip_address", "sd_ip_policy", "sd_egress_revision", "sd_network_evidence"} {
		rvCheck(t, m.storeDB.Migrator().DropTable(table))
	}
	for range 2 {
		rvCheck(t, migrateWorkbenches(m.storeDB))
	}
	var grants, holds int64
	rvCheck(t, m.storeDB.Table("sd_ip_policy").Count(&grants).Error)
	rvCheck(t, m.storeDB.Table("sd_budget_hold").Where("state='held'").Count(&holds).Error)
	if grants != 0 || holds != 1 {
		t.Fatal(grants, holds)
	}
	wbCall(t, m, r, run, nil, nil, 200)
	if c, err := m.sdCheckNetwork(m.storeDB, d, "lookup"); err == nil || c.Allowed {
		t.Fatal("upgraded grant")
	}
}

// Phase two contract simulations. These use the same action/checkpoint gate
// as the wire guard. No real financial adapters, workers or senders exist here.
func sdOfflineProof(action, host, route string) sdNetCheck {
	return sdNetCheck{Environment: "isolated", Action: action, Target: host, Route: route, Checkpoint: "vendor", Revision: "r1", Policy: 1, Proof: true, Allowed: true, State: "confirmed", Confirmed: 20, Observed: 10, Expires: 100}
}
func checkSDSharedEgress(t *testing.T) {
	denied := sdOfflineProof("lookup", "video.invalid", "west")
	denied.Allowed = false
	other := sdOfflineProof("lookup", "video.invalid", "east")
	incidents := map[string]int{}
	calls, keyFailures := 0, 0
	for i, c := range []sdNetCheck{denied, denied, other, other} {
		if !c.applies("isolated", "lookup", "video.invalid", "vendor", "r1", 50) {
			incidents[wbJSON([]string{c.Environment, c.Checkpoint, c.Route, c.Revision, c.Action, "slot-1"})]++
			continue
		}
		calls++
		if i == 3 {
			resp := sdResponse(403, `{"error":{"code":"AuthenticationError","message":"The API key status is not active"}}`)
			out := sdArkResponse(resp, false, "task", "")
			rvCheck(t, resp.Body.Close())
			if out.Code == "KeyInactive" {
				keyFailures++
			}
		}
	}
	if len(incidents) != 1 || calls != 2 || keyFailures != 1 {
		t.Fatal(incidents, calls, keyFailures)
	}
	t.Log("isolated coverage 2/4, one exit incident, one independent authentication failure")
}

func checkSDSeparateLedger(t *testing.T) {
	model := sdOfflineProof("create", "video.invalid", "east")
	ledger := sdOfflineProof("billing", "ledger.invalid", "east")
	if model.applies("isolated", "billing", "ledger.invalid", "vendor", "r1", 30) || ledger.applies("isolated", "create", "video.invalid", "vendor", "r1", 30) {
		t.Fatal("cross-purpose reuse")
	}
	type snapshot struct {
		Balance, AsOf, Cursor, Net, Tests int
		Complete                          bool
		Entries                           map[string]int
	}
	v := snapshot{Balance: 100, AsOf: 20, Entries: map[string]int{}}
	page := func(c sdNetCheck, seq int, id string, amount int, last bool) {
		if seq != v.Cursor+1 || !c.applies("isolated", "billing", "ledger.invalid", "vendor", "r1", 30) {
			return
		}
		v.Cursor = seq
		v.Entries[id] = amount
		if !last {
			return
		}
		v.Net = v.Entries["a"] + v.Entries["b"] - v.Entries["refund"]
		v.Tests = v.Entries["included"]
		v.Complete = true
	}
	page(ledger, 1, "a", 12, false)
	page(model, 2, "b", 8, true)
	if v.Balance != 100 || v.AsOf != 20 || v.Complete || v.Cursor != 1 {
		t.Fatal(v)
	}
	raw := wbJSON(v)
	v = snapshot{}
	rvCheck(t, json.Unmarshal([]byte(raw), &v))
	page(ledger, 2, "b", 8, false)
	page(ledger, 2, "b", 8, false)
	page(ledger, 3, "refund", 1, false)
	page(ledger, 4, "refund", 3, false)
	page(ledger, 5, "included", 2, false)
	page(ledger, 6, "deposit", 50, true)
	if v.Cursor != 6 || !v.Complete || v.Net != 17 || v.Net-v.Tests != 15 || v.Balance != 100 {
		t.Fatal(v)
	}
	t.Logf("isolated ledger cursor=%d net=%d test=%d business=%d", v.Cursor, v.Net, v.Tests, v.Net-v.Tests)
	v = snapshot{Entries: map[string]int{}}
	page(model, 1, "zero", 0, true)
	if v.Complete {
		t.Fatal("published missing day")
	}
	page(ledger, 1, "zero", 0, true)
	if !v.Complete || v.Net != 0 {
		t.Fatal("lost complete zero")
	}
}

func checkSDInflight(t *testing.T) {
	create := sdOfflineProof("create", "video.invalid", "east")
	lookup := sdOfflineProof("lookup", "video.invalid", "east")
	accepted := map[int]int{}
	for i, version := range []string{"r1", "r1", "r2", "r1"} {
		if !create.applies("isolated", "create", "video.invalid", "vendor", version, 30) {
			break
		}
		accepted[i] = 10 + i
	}
	if len(accepted) != 2 || create.applies("production", "create", "video.invalid", "vendor", "r1", 30) {
		t.Fatal("send after route change")
	}
	var done, cost int
	for _, at := range []int64{100, 110} {
		if at == 110 {
			lookup.Expires = 200
			lookup.Confirmed = 105
			lookup.Policy++
		}
		for _, fee := range accepted {
			if lookup.applies("isolated", "lookup", "video.invalid", "vendor", "r1", at) {
				done++
				cost += fee
			}
		}
		if at == 100 && (done != 0 || cost != 0 || len(accepted) != 2) {
			t.Fatal("lost acceptance")
		}
	}
	if done != 2 || cost != 21 {
		t.Fatal(done, cost)
	}
	t.Log("isolated batch 2/4 sent, 2 accepted, 2 resolved after recheck, simulated cost 21")
}
