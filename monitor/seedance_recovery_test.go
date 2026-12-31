package monitor

import (
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestSeedanceReplaysAndRevocation(t *testing.T) {
	m, r := wbFixture(t)
	d, path := sdFixtureCase(t, m, r)
	in := sdEvidenceInput{Observed: time.Now().Unix(), Version: 1, Stage: "create", Source: "upstream", Identifier: "configured", RequestID: "test-hidden-123"}
	for range 2 {
		wbCall(t, m, r, path+"/evidence", in, nil, 200)
	}
	var got struct{ Evidence []sdEvidence }
	wbCall(t, m, r, path, nil, &got, 200)
	if len(got.Evidence) != 1 {
		t.Fatal("replayed proof")
	}
	trace := gin.H{"Version": 1, "Evidence": got.Evidence[0].ID, "Reason": "复核"}
	if w := wbRequest(m, r, path+"/trace", trace, "support", roleAdmin); w.Code != 403 {
		t.Fatal("trace role")
	}
	var refs struct{ References []string }
	wbCall(t, m, r, path+"/trace", trace, &refs, 200)
	if len(refs.References) != 4 || refs.References[2] != in.RequestID {
		t.Fatal("missing evidence")
	}
	if w := wbRequest(m, r, path+"/report", gin.H{"Audience": "upstream", "Export": true}, "support", roleRoot); w.Code != 200 || strings.Contains(w.Body.String(), in.RequestID) {
		t.Fatal("export leak")
	}
	grant := sdGrant{Actor: "other", Customer: d.Customer, Actions: []string{"view"}, Expires: time.Now().Unix() + 60}
	wbCall(t, m, r, "/seedance/grants", grant, nil, 200)
	if wbRequest(m, r, path, nil, "other", roleAdmin).Code != 200 {
		t.Fatal("grant missing")
	}
	grant.Version = 1
	grant.Actions = nil
	wbCall(t, m, r, "/seedance/grants", grant, nil, 200)
	wbCall(t, m, r, "/seedance/grants", grant, nil, 409)
	if wbRequest(m, r, path, nil, "other", roleRoot).Code != 404 {
		t.Fatal("revoked role")
	}
	p, a := sdPrepare(t, m, r, path, "success", "", true)
	next, b := sdPrepare(t, m, r, path, "failure", strings.TrimPrefix(p, "/seedance/runs/"), true)
	wbCall(t, m, r, p+"/confirm", a, nil, 409)
	var state struct{ Run sdRun }
	wbCall(t, m, r, p, nil, &state, 200)
	if state.Run.State != "superseded" {
		t.Fatal("stale preview executed")
	}
	wbCall(t, m, r, "/seedance/deliveries/"+d.ID+"/pause", gin.H{"Version": 1, "Reason": "暂停"}, nil, 200)
	wbCall(t, m, r, next+"/confirm", b, nil, 403)
}
func TestSeedanceDiagnosisAndVersions(t *testing.T) {
	code := 429
	for _, stage := range []string{"lookup", "create"} {
		out, err := sdDiagnose(sdEvidenceInput{Observed: 1, Source: "customer", Identifier: "unknown", Stage: stage, HTTP: &code})
		if err != nil || !strings.Contains(out, map[string]string{"lookup": "查询", "create": "创建"}[stage]) {
			t.Fatal(out, err)
		}
	}
	m, r := wbFixture(t)
	d, path := sdFixtureCase(t, m, r)
	p, a := sdPrepare(t, m, r, path, "success", "", true)
	wbCall(t, m, r, p+"/confirm", a, nil, 202)
	id := strings.TrimPrefix(p, "/seedance/runs/")
	wbCall(t, m, r, p+"/stop-wait", gin.H{"Version": 1, "Seq": 1}, nil, 200)
	wbCall(t, m, r, p+"/resume", gin.H{"Version": 1, "Seq": 1}, nil, 409)
	wbCall(t, m, r, path+"/lookup", gin.H{"Version": 1, "Seq": 2, "Run": id}, nil, 200)
	if err := m.sdPoll(t.Context(), id, time.Now().Unix()+5); err != nil {
		t.Fatal(err)
	}
	v := sdDeliveryInput{Customer: "A", Alias: d.Alias, Account: "pool", Provider: "simulation", Identifier: "server", Model: "mock", Project: "demo", Version: 1, Key: wbID()}
	replace := "/seedance/deliveries/" + d.ID + "/versions"
	wbCall(t, m, r, replace, v, nil, 200)
	wbCall(t, m, r, replace, v, nil, 409)
	wbCall(t, m, r, p+"/probe", gin.H{"Version": 1, "Seq": 4}, nil, 403)
	if res := wbRequest(m, r, p, nil, "support", roleRoot); res.Code != 200 || strings.Contains(res.Body.String(), v.Key) {
		t.Fatal("history")
	}
}
func TestSeedanceNoCredentialStorage(t *testing.T) {
	m, r := wbFixture(t)
	m.cfg.Seedance.Secret = ""
	_, path := sdFixtureCase(t, m, r)
	in := sdEvidenceInput{Observed: 1, Version: 1, Source: "customer", Stage: "auth", Identifier: "unknown"}
	wbCall(t, m, r, path+"/evidence", in, nil, 200)
	in.RequestID = "private"
	wbCall(t, m, r, path+"/evidence", in, nil, 403)
	sdPrepare(t, m, r, path, "success", "", false)
}
