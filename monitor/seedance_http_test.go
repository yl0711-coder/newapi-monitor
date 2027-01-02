package monitor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/gin-gonic/gin"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func wbFixture(t *testing.T) (*Monitor, *gin.Engine) {
	t.Helper()
	m := newTestMonitor(t)
	m.cfg.SessionSecret = randomSecret()
	actions := []string{"view", "case", "create", "query", "probe", "manage", "credential", "trace", "network_manage", "network_confirm", "export", "grant"}
	grants := []sdGrant{{"support", "A", actions, time.Now().Unix() + 3600, 1}, {"second", "B", actions, time.Now().Unix() + 3600, 1}}
	m.cfg.Seedance = SeedanceSettings{Environment: "simulation", Enabled: true, Query: true, Create: true, Simulation: true, Budget: 10, Secret: randomSecret(), IdentifierSecret: randomSecret(), KeyVersion: "1", Grants: wbJSON(grants)}
	m.cfg.AlertCenter = AlertCenterSettings{Environment: "test", Enabled: true, Evaluate: true}
	r := gin.New()
	m.registerWorkbenches(r)
	return m, r
}
func wbRequest(m *Monitor, r http.Handler, path string, payload any, user string, role int) *httptest.ResponseRecorder {
	method := "GET"
	if payload != nil {
		method = "POST"
	}
	req := httptest.NewRequest(method, "https://unit.invalid"+path, bytes.NewBufferString(wbJSON(payload)))
	ck := m.signSession(user, role, time.Now().Unix())
	req.AddCookie(&http.Cookie{Name: sessionCookie, Value: ck})
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", "https://unit.invalid")
	req.Header.Set("X-Monitor-CSRF", wbDigest(m.cfg.SessionSecret, strings.Split(path, "/")[1], ck, user))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}
func wbCall(t *testing.T, m *Monitor, r http.Handler, path string, in, out any, want int) {
	t.Helper()
	w := wbRequest(m, r, path, in, "support", roleRoot)
	if w.Code != want || !strings.Contains(w.Header().Get("Cache-Control"), "no-store") {
		t.Fatalf("%s response %d want %d", path, w.Code, want)
	}
	if out != nil {
		if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
			t.Fatal(err)
		}
	}
}
func sdFixtureCase(t *testing.T, m *Monitor, r http.Handler) (sdDelivery, string) {
	return sdFixtureCaseWithAlias(t, m, r, "primary")
}
func sdFixtureCaseWithAlias(t *testing.T, m *Monitor, r http.Handler, alias string) (sdDelivery, string) {
	t.Helper()
	var d sdDelivery
	wbCall(t, m, r, "/seedance/deliveries", sdDeliveryInput{Customer: "A", Alias: alias, Model: "demo", Identifier: "server", Project: "demo", Provider: "simulation", Account: "pool"}, &d, 200)
	var out struct{ ID string }
	wbCall(t, m, r, "/seedance/cases", gin.H{"Delivery": d.ID, "Version": 1, "Occurred": time.Now().Unix(), "Zone": "Asia/Shanghai", "Operation": "create", "Impact": "单次", "Expected": "正常生成"}, &out, 200)
	return d, "/seedance/cases/" + out.ID
}
func TestSeedanceOfflineAccess(t *testing.T) {
	m, r := wbFixture(t)
	d, path := sdFixtureCase(t, m, r)
	for i := 1; i < 3; i++ {
		in := sdEvidenceInput{Version: 1, Observed: time.Now().Unix(), Source: "customer", Stage: "create", Code: "AuthenticationError", Text: "The API key status is not active private-paste", Identifier: "claimed", RequestID: fmt.Sprintf("ref-private-%d", i)}
		wbCall(t, m, r, path+"/evidence", in, nil, 200)
	}
	w := wbRequest(m, r, path, nil, "support", roleAdmin)
	if w.Code != 200 || strings.Count(w.Body.String(), "未激活") != 2 || strings.Contains(w.Body.String(), "private") || strings.Contains(w.Body.String(), "\"HTTP\":401") {
		t.Fatal("offline evidence lost or unsafe")
	}
	for _, role := range []int{roleAdmin, roleRoot} {
		if a := wbRequest(m, r, path, nil, "second", role); a.Code != 404 {
			t.Fatal("cross scope", a.Code)
		}
	}
	if a := wbRequest(m, r, path, nil, "support", 1); a.Code != 403 {
		t.Fatal("portal role", a.Code)
	}
	if a := wbRequest(m, r, "/seedance/deliveries/"+d.ID+"/pause", gin.H{"Version": 1, "Reason": "test"}, "support", roleAdmin); a.Code != 403 {
		t.Fatal("admin write", a.Code)
	}
	var rows struct{ Items []SDDelivery }
	wbCall(t, m, r, "/seedance/deliveries?customer=A", nil, &rows, 200)
	if len(rows.Items) != 1 || rows.Items[0].ID != d.ID {
		t.Fatal("delivery page")
	}
	wbCall(t, m, r, path+"/report", gin.H{"Audience": "customer", "Export": true}, nil, 200)
	wbCall(t, m, r, "/seedance/deliveries/"+d.ID+"/pause", gin.H{"Version": 2, "Reason": "test"}, nil, 409)
	v, err := m.sdSeal(d, "model", "private-paste")
	if err != nil || strings.Contains(v, "private-paste") {
		t.Fatal("encryption")
	}
	d.Version++
	if _, err = m.sdOpen(d, "model", v); err == nil {
		t.Fatal("AAD version bypass")
	}
}

type sdCountSim struct {
	sdSimulator
	calls atomic.Int64
}

func (s *sdCountSim) CreateOnce(ctx context.Context, d sdDelivery, x sdSpec, id string) sdResult {
	s.calls.Add(1)
	return s.sdSimulator.CreateOnce(ctx, d, x, id)
}
func sdPrepare(t *testing.T, m *Monitor, r http.Handler, path, scenario, after string, can bool) (string, gin.H) {
	t.Helper()
	var out struct {
		Run           sdRun
		Digest, Nonce string
		Can           bool `json:"can_confirm"`
	}
	in := gin.H{"Version": 1, "After": after, "Spec": sdSpec{Kind: "text", Mode: "standard", Scenario: scenario, Duration: 4, Resolution: "480p", Payer: "support"}}
	wbCall(t, m, r, path+"/preview", in, &out, 200)
	if out.Can != can {
		t.Fatal("unexpected preview refusal")
	}
	return "/seedance/runs/" + out.Run.ID, gin.H{"Consent": true, "Version": 1, "Nonce": out.Nonce, "Digest": out.Digest}
}
func TestSeedanceCreateOnceAndRestart(t *testing.T) {
	m, r := wbFixture(t)
	_, path := sdFixtureCase(t, m, r)
	sim := &sdCountSim{}
	m.sdProvider = sim
	p, in := sdPrepare(t, m, r, path, "success", "", true)
	other, _ := sdPrepare(t, m, r, path, "success", "", true)
	if p != other {
		t.Fatal("parallel pages created separate intents")
	}
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if w := wbRequest(m, r, p+"/confirm", in, "support", roleRoot); w.Code != 202 {
				t.Errorf("confirm %d", w.Code)
			}
		}()
	}
	wg.Wait()
	if sim.calls.Load() != 1 {
		t.Fatal("duplicate creates")
	}
	id := strings.TrimPrefix(p, "/seedance/runs/")
	for range 3 {
		if err := m.sdPoll(t.Context(), id, time.Now().Unix()+40); err != nil {
			t.Fatal(err)
		}
	}
	var detail struct {
		Run   sdRun
		Steps []sdStep
	}
	wbCall(t, m, r, p, nil, &detail, 200)
	if detail.Run.State != "succeeded" || len(detail.Steps) != 4 || !detail.Run.Artifact {
		t.Fatalf("timeline %s %d", detail.Run.State, len(detail.Steps))
	}
	wbCall(t, m, r, p+"/probe", gin.H{"Version": 1, "Seq": detail.Run.Seq}, nil, 200)
	p, in = sdPrepare(t, m, r, path, "unknown", id, true)
	wbCall(t, m, r, p+"/confirm", in, nil, 202)
	wbCall(t, m, r, p+"/confirm", in, nil, 202)
	wbCall(t, m, r, p, nil, &detail, 200)
	if detail.Run.State != "unknown" || sim.calls.Load() != 2 {
		t.Fatal("lost uncertain create")
	}
	_, otherPath := sdFixtureCaseWithAlias(t, m, r, "Budget")
	p, in = sdPrepare(t, m, r, otherPath, "success", "", false)
	wbCall(t, m, r, p+"/confirm", in, nil, 429)
}
func TestSeedanceProtocolBoundary(t *testing.T) {
	for _, s := range []string{"127.0.0.1", "10.0.0.1", "169.254.169.254", "::1", "::ffff:127.0.0.1"} {
		if sdPublicTarget(netip.MustParseAddr(s)) {
			t.Fatal("internal address")
		}
	}
	if sdArkClient().Timeout > 10*time.Second {
		t.Fatal("timeout")
	}
	for _, s := range []string{"queued", "running", "failed", "expired", "cancelled", "succeeded"} {
		resp := &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(wbJSON(gin.H{"id": "demo", "status": s, "safety_identifier": "different"})))}
		out := sdArkResponse(resp, false, "demo", "expected")
		if out.Status != s || out.Identifier != "mismatch" {
			t.Fatal(s)
		}
	}
	bad := &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", 65537)))}
	if sdArkResponse(bad, true, "", "").Status != "unknown" {
		t.Fatal("oversize response")
	}
}
