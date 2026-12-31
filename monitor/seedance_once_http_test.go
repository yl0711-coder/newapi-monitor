package monitor

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func checkSeedanceOneShotVerdict(t *testing.T) {
	for _, tc := range []struct {
		name string
		http int
		body string
		ok   bool
	}{
		{"normal", 200, `{"id":"task","status":"running"}`, true},
		{"valid_failed_generation", 200, `{"id":"task","status":"failed"}`, true},
		{"task_error", 200, `{"id":"task","status":"failed","error":{"code":"TaskFailed"}}`, true},
		{"message_only", 200, `{"id":"task","status":"running","error":{"message":"denied"}}`, false},
		{"unknown_status", 200, `{"id":"task","status":"other"}`, false},
		{"mismatch", 200, `{"id":"task","status":"succeeded","safety_identifier":"wrong"}`, false},
		{"accepted_noncontract", 202, `{"id":"task","status":"running"}`, false},
		{"partial_noncontract", 206, `{"id":"task","status":"succeeded"}`, false},
		{"wrong_id", 200, `{"id":"other","status":"succeeded"}`, false},
		{"denied", 403, `{"error":{"code":"AccessDenied"}}`, false},
		{"plain_error", 200, `{"id":"task","status":"succeeded","error":{"code":"AuthenticationError"}}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
			s.Contract = wbJSON([]sdContract{{Environment: s.Environment, Owner: "support", VerifyOnce: "item", Delivery: d.ID, Account: d.Account, Project: d.Project, Customer: d.Customer, Version: 1, Identifier: d.Identifier, KeyVersion: "1", Expires: now + 900, Model: d.Model, Tasks: map[string]sdTaskPermit{"item": {"task", k.ID, now + 800}}}})
			sdTestRoutes(t, m, d)
			sdTestAllow(t, m, r, d, "lookup", 0, false)
			calls := 0
			m.sdProvider = sdArk{client: &http.Client{Transport: sdWire(func(req *http.Request) (*http.Response, error) {
				calls++
				if req.Method != "GET" || req.URL.String() != sdArkPath+"/task" {
					t.Fatal("unexpected call")
				}
				return sdResponse(tc.http, tc.body), nil
			})}}
			path := "/seedance/cases/" + k.ID + "/lookup"
			in := gin.H{"External": "item", "Delivery": d.ID, "Version": 1, "VerifyOnce": true}
			var first, dup struct{ ID string }
			wbCall(t, m, r, path, in, &first, 202)
			wbCall(t, m, r, path, in, &dup, 202)
			m.sdPollDue(t.Context(), now+90)
			var net struct{ Items []sdNetCheck }
			wbCall(t, m, r, "/seedance/deliveries/"+d.ID+"/network", nil, &net, 200)
			var run sdRun
			rvCheck(t, m.storeDB.Table("sd_run").Where("id=?", first.ID).Take(&run).Error)
			var dec string
			rvCheck(t, m.storeDB.Raw("SELECT decision FROM sd_network_evidence WHERE run=? AND seq=1 AND action='lookup'", first.ID).Scan(&dec).Error)
			if calls != 1 || dup.ID != first.ID || run.NextPoll != 0 {
				t.Fatal("wrong call count or schedule")
			}
			var step sdStep
			rvCheck(t, m.storeDB.Table("sd_step").Where("run=? AND seq=1", first.ID).Take(&step).Error)
			if step.HTTP != tc.http || tc.ok && strings.Contains(tc.body, "failed") && run.State != "failed" || (tc.http == 202 || tc.http == 206) && (run.State != "query_unknown" || sdStepReason(step) == "") {
				t.Fatalf("contract outcome %s %v", run.State, step)
			}
			if tc.http == 202 || tc.http == 206 {
				rvCheck(t, m.storeDB.Exec("UPDATE sd_network_evidence SET decision='verified' WHERE run=? AND seq=1", first.ID).Error)
				net.Items = nil
				wbCall(t, m, r, "/seedance/deliveries/"+d.ID+"/network", nil, &net, 200)
			}
			for _, internal := range []bool{true, false} {
				note, e := sdNetworkReport(m.storeDB, run, internal)
				rvCheck(t, e)
				if !strings.Contains(note, "出口 IPv4 待核实") || strings.Contains(note, "已收到有效响应") != tc.ok {
					t.Fatalf("inconsistent report %s", note)
				}
			}
			fake := m.sdProvider
			m = verify17Restart(t, m)
			m.sdProvider = fake
			m.sdPollDue(t.Context(), now+300)
			var n int64
			rvCheck(t, m.storeDB.Table("sd_budget_hold").Count(&n).Error)
			if calls != 1 || n != 0 {
				t.Fatal("repeat call or created budget hold")
			}
			for _, x := range net.Items {
				if x.Action == "lookup" {
					t.Logf("HTTP=%d GET=%d next=%d state=%s decision=%s network.Verified=%v", tc.http, calls, run.NextPoll, run.State, dec, x.Verified)
					if (dec == "verified") != tc.ok || x.Verified != tc.ok || x.UpstreamIPVerified {
						t.Errorf("one-shot result should have verified=%v", tc.ok)
					}
					return
				}
			}
			t.Fatal("missing lookup")
		})
	}
}
