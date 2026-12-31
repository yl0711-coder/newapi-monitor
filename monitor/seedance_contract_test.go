package monitor

import (
	"encoding/json"
	"github.com/gin-gonic/gin"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type sdWire func(*http.Request) (*http.Response, error)

func (f sdWire) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func sdResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"X-Request-Id": {"trace-fixture"}}, Body: io.NopCloser(strings.NewReader(body))}
}
func TestSeedanceContractChain(t *testing.T) {
	m, r := wbFixture(t)
	cfg := &m.cfg.Seedance
	cfg.Simulation = false
	cfg.Environment = "fixture"
	cfg.Ark = true
	cfg.Probe = true
	var d sdDelivery
	key := wbID()
	wbCall(t, m, r, "/seedance/deliveries", sdDeliveryInput{Customer: "A", Alias: "approved", Provider: "ark", Model: "fixture", Project: "demo", Account: "acct", Subject: "subject", Pool: "pool", ExternalRef: "ref", Verified: true, Concurrency: 2, Key: key, Identifier: "server"}, &d, 200)
	now := time.Now().Unix()
	var k struct{ ID string }
	wbCall(t, m, r, "/seedance/cases", gin.H{"Delivery": d.ID, "Version": 1, "Occurred": now, "Zone": "Asia/Shanghai", "Operation": "create", "Impact": "单次", "Expected": "正常生成"}, &k, 200)
	path := "/seedance/cases/" + k.ID
	spec := sdSpec{Mode: "standard", Scenario: "live", Kind: "frames", Duration: 4, Payer: "support", Asset: "pair", Authorized: true, Resolution: "480p"}
	preview := gin.H{"Delivery": d.ID, "Version": 1, "Spec": spec}
	wbCall(t, m, r, path+"/preview", preview, nil, 403)
	rate := sdRate{Actor: "support", Payer: spec.Payer, Asset: spec.Asset, Kind: spec.Kind, Duration: 4, Resolution: "480p", Proof: "price-v1", Currency: "CNY", Upper: 35, Single: 40, Daily: 50, Expires: now + 600}
	p := sdContract{Owner: "operator", Environment: cfg.Environment, Customer: "A", Delivery: d.ID, Version: 1, Account: d.Account, Project: d.Project, Model: d.Model, Identifier: d.Identifier, KeyVersion: "1", Expires: now + 900, Prices: []sdRate{rate}, Assets: map[string][]sdAsset{"pair": {{"a1", "first_frame"}, {"a2", "last_frame"}}}, Tasks: map[string]sdTaskPermit{"approved": {"external-1", k.ID, now + 500}}, ArtifactHost: "fixture.invalid", MaxBytes: 2000}
	cfg.Contract = wbJSON([]sdContract{p})
	p = sdTestNetwork(t, m, r, d)
	creates, lookups, probes := 0, 0, 0
	transport := sdWire(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == "fixture.invalid" {
			probes++
			if req.Method != "HEAD" || req.Header.Get("Authorization") != "" || req.Header.Get("Cookie") != "" {
				t.Fatal("artifact credential boundary")
			}
			resp := sdResponse(200, "")
			resp.ContentLength = 12
			resp.Header.Set("Content-Type", "video/mp4")
			return resp, nil
		}
		if req.URL.Host != "ark.cn-beijing.volces.com" || req.Header.Get("Authorization") != "Bearer "+key {
			t.Fatal("unauthorized route")
		}
		if req.Method == "POST" {
			creates++
			var x struct {
				Content []map[string]any
				Model   string
			}
			if json.NewDecoder(req.Body).Decode(&x) != nil || len(x.Content) != 3 || x.Content[2]["role"] != "last_frame" || x.Model != d.Model {
				t.Fatal("bad multimodal payload")
			}
			return sdResponse(200, `{"id":"private-task"}`), nil
		}
		lookups++
		if strings.HasSuffix(req.URL.Path, "/external-1") {
			return sdResponse(429, `{"error":{"code":"RateLimitExceeded"}}`), nil
		}
		return sdResponse(200, wbJSON(gin.H{"id": "private-task", "status": "succeeded", "safety_identifier": m.sdIdentifier(d), "content": gin.H{"video_url": "https://fixture.invalid/file?signature=hidden"}})), nil
	})
	m.sdProvider = sdArk{client: &http.Client{Transport: transport}, output: &http.Client{Transport: transport}}
	var o struct {
		Run              sdRun
		Digest, Nonce    string
		Upper, Remaining int64
	}
	wbCall(t, m, r, path+"/preview", preview, &o, 200)
	if o.Remaining != 50 || o.Upper != 35 {
		t.Fatal("contract ceiling")
	}
	run := "/seedance/runs/" + o.Run.ID
	confirm := gin.H{"Consent": true, "Version": 1, "Digest": o.Digest, "Nonce": o.Nonce, "CaseID": k.ID, "Delivery": d.ID}
	p.Prices[0].Upper = 39
	cfg.Contract = wbJSON([]sdContract{p})
	wbCall(t, m, r, run+"/confirm", confirm, nil, 409)
	p.Prices[0] = rate
	cfg.Contract = wbJSON([]sdContract{p})
	for range 2 {
		wbCall(t, m, r, run+"/confirm", confirm, nil, 202)
	}
	rvCheck(t, m.sdPoll(t.Context(), o.Run.ID, now+20))
	wbCall(t, m, r, run+"/probe", gin.H{"Version": 1, "Seq": 2}, nil, 200)
	var verified int
	rvCheck(t, m.storeDB.Raw("SELECT COUNT(*) FROM sd_network_evidence WHERE run=? AND seq=3 AND action IN ('lookup','probe') AND decision='verified'", o.Run.ID).Scan(&verified).Error)
	if verified != 2 {
		t.Fatal("probe GET and HEAD must resolve separately", verified)
	}
	w := wbRequest(m, r, run, nil, "support", roleRoot)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "available") || strings.Contains(w.Body.String(), "private-task") || strings.Contains(w.Body.String(), "signature") || strings.Contains(w.Body.String(), key) {
		t.Fatal("unsafe or missing result")
	}
	var next struct {
		Run           sdRun
		Digest, Nonce string
		Remaining     int64
	}
	preview["After"] = o.Run.ID
	wbCall(t, m, r, path+"/preview", preview, &next, 200)
	if next.Remaining != 15 {
		t.Fatal("reservation")
	}
	confirm["Digest"], confirm["Nonce"] = next.Digest, next.Nonce
	if got := wbRequest(m, r, "/seedance/runs/"+next.Run.ID+"/confirm", confirm, "support", roleRoot); got.Code < 400 {
		t.Fatal("exceeded daily budget")
	}
	cfg.Create = false
	lookup := gin.H{"Version": 1, "Delivery": d.ID, "External": "unknown"}
	wbCall(t, m, r, path+"/lookup", lookup, nil, 403)
	lookup["External"] = "approved"
	var ex struct{ ID string }
	wbCall(t, m, r, path+"/lookup", lookup, &ex, 202)
	rvCheck(t, m.sdPoll(t.Context(), ex.ID, now+30))
	var step struct {
		Status, Code, Trace string
		HTTP                int
	}
	rvCheck(t, m.storeDB.Table("sd_step").Where("run=?", ex.ID).Take(&step).Error)
	if step.HTTP != 429 || step.Status != "limited" || step.Code != "RateLimitExceeded" || step.Trace == "" || step.Trace == "trace-fixture" {
		t.Fatal("rate limit or trace lost")
	}
	if creates != 1 || probes != 1 || lookups != 3 {
		t.Fatal("unexpected calls", creates, lookups, probes)
	}
	cfg.Ark = false
	rvCheck(t, m.sdPoll(t.Context(), ex.ID, now+60))
	if lookups != 3 {
		t.Fatal("gate ignored")
	}
}
func TestSeedanceEvidenceMatrix(t *testing.T) {
	for _, s := range []string{"Task not queued", "unqueued", "not in queued state", "queued was rejected", "no longer queued"} {
		v, err := sdDiagnose(sdEvidenceInput{Source: "upstream", Stage: "lookup", Identifier: "unknown", Observed: 1, Text: s})
		if err != nil || strings.Contains(v, "已排队") {
			t.Fatal(s)
		}
	}
	for _, body := range []string{`{"id":"other","status":"succeeded"}`, `{"status":"succeeded"}`, `{"id":"job","status":"queued","error":{"code":"InvalidParameter"}}`} {
		resp := sdResponse(200, body)
		r := sdArkResponse(resp, false, "job", "")
		rvCheck(t, resp.Body.Close())
		if r.Status == "succeeded" || r.Status == "queued" {
			t.Fatal(r)
		}
	}
	for _, tc := range []struct{ id, code, want string }{
		{"job", "TaskFailed", "failed"}, {"job", "", "failed"}, {"job", "PermissionDenied", "query_error"},
		{"other", "TaskFailed", "query_unknown"}, {"", "TaskFailed", "query_error"},
	} {
		resp := sdResponse(200, wbJSON(map[string]any{"id": tc.id, "status": "failed", "error": map[string]string{"code": tc.code}}))
		res := sdArkResponse(resp, false, "job", "")
		rvCheck(t, resp.Body.Close())
		if res.Status != tc.want || res.Artifact {
			t.Fatal(tc, res)
		}
	}
	denied := sdResponse(403, `{"error":{"code":"PermissionDenied"}}`)
	a := sdArkResponse(denied, false, "job", "")
	rvCheck(t, denied.Body.Close())
	if a.Code != "PermissionDenied" || a.Status != "query_error" || a.HTTP != 403 {
		t.Fatal(a)
	}
	p := sdContract{Assets: map[string][]sdAsset{"mix": {{"m1", "reference_video"}, {"m2", "reference_image"}, {"m3", "reference_audio"}}}}
	s := sdSpec{Kind: "multimodal", Asset: "mix", Authorized: true}
	if _, e := sdContent(p, s); e != nil {
		t.Fatal(e)
	}
	for _, bad := range [][]sdAsset{{{"a1", "reference_audio"}}, {{"../a", "reference_image"}}, {{"m1", "first_frame"}, {"m2", "reference_audio"}}, {{"m1", "reference_image"}, {"m1", "reference_image"}}} {
		p.Assets["mix"] = bad
		if _, e := sdContent(p, s); e == nil {
			t.Fatal("invalid asset accepted")
		}
	}
}
