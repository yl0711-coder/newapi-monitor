package monitor

import (
	"encoding/json"
	"fmt"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"net/http"
	"strings"
	"testing"
)

const termPeriodJSON = `[{"from":"2026-11-01","until":"","method":"paid","rate_bps":"800","policy_ref":"synthetic-policy","agreement_ref":"synthetic-contract"}]`

func defaultTermBody(t *testing.T, base, periods string) string {
	t.Helper()
	b, e := json.Marshal(map[string]string{"expected_revision": base, "evidence_ref": "synthetic-contract-evidence", "reason": "synthetic default terms", "intervals": periods})
	if e != nil {
		t.Fatal(e)
	}
	return string(b)
}
func TestReferralTermsHTTPWorkflow(t *testing.T) {
	caps := ident.Read | ident.Manage | ident.Approve
	f := referralHTTP(t, caps, caps)
	one, two := f.login(t, "one", nil), f.login(t, "two", nil)
	path := "/api/referral/v1/agencies/" + strings.Repeat("b", 32) + "/default-terms"
	w := f.request("GET", path, "", one, nil)
	if w.Code != 200 || jsonBody(t, w)["head_revision"] != "0" {
		t.Fatal(w.Code, w.Body.String())
	}
	body := defaultTermBody(t, "0", termPeriodJSON)
	w = adminRequest(f, path, body, "default-one", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	id := jsonBody(t, w)["resource_id"].(string)
	revision := "/api/referral/v1/term-revisions/" + id
	w = adminRequest(f, revision+"/approve", `{"reason":"self approval","evidence_ref":"evidence"}`, "self", one, nil)
	if w.Code != 404 {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, c := range []struct {
		op, body string
		cookies  map[string]*http.Cookie
	}{{"approve", `{"reason":"independent decision","evidence_ref":"approved-terms"}`, two}, {"activate", `{"reason":"activate exact version"}`, one}} {
		w = adminRequest(f, revision+"/"+c.op, c.body, c.op, c.cookies, nil)
		if w.Code != 201 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	w = f.request("GET", path, "", one, nil)
	v := jsonBody(t, w)
	if w.Code != 200 || v["head_revision"] != "1" || v["head_id"] != id {
		t.Fatal(w.Code, w.Body.String())
	}
	w = f.request("GET", revision, "", one, nil)
	v = jsonBody(t, w)
	period := v["intervals"].([]any)[0].(map[string]any)
	if w.Code != 200 || period["from"] != "2026-11-01" || period["until"] != "" || period["rate_bps"] != "800" || v["approval"].(map[string]any)["state"] != "used" {
		t.Fatal(w.Code, w.Body.String())
	}
	w = adminRequest(f, revision+"/activate", `{"reason":"activate exact version"}`, "activate", one, nil)
	if w.Code != 200 || jsonBody(t, w)["replayed"] != true {
		t.Fatal(w.Code, w.Body.String())
	}
	w = adminRequest(f, path, defaultTermBody(t, "1", "[]"), "empty-new-version", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	emptyID := jsonBody(t, w)["resource_id"].(string)
	w = f.request("GET", "/api/referral/v1/term-revisions/"+emptyID, "", one, nil)
	if w.Code != 200 || len(jsonBody(t, w)["intervals"].([]any)) != 0 {
		t.Fatal(w.Code, w.Body.String())
	}
	w = f.request("GET", path, "", one, nil)
	if jsonBody(t, w)["head_id"] != id {
		t.Fatal("draft changed current head")
	}
	w = f.request("GET", "/referral/terms", "", one, nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "默认分成") || w.Header().Get("Content-Security-Policy") == "" {
		t.Fatal(w.Code)
	}
	f.authority.fail.Store(true)
	w = f.request("GET", revision, "", one, nil)
	if w.Code != 503 || strings.Contains(w.Body.String(), "synthetic-contract") {
		t.Fatal(w.Code, w.Body.String())
	}
}
func TestReferralTermsHTTPRejectsMalformedPeriodsAndTransport(t *testing.T) {
	f := referralHTTP(t, ident.Read|ident.Manage)
	one, two := f.login(t, "one", nil), f.login(t, "two", nil)
	path := "/api/referral/v1/agencies/" + strings.Repeat("b", 32) + "/default-terms"
	tests := []string{"null", `{}`, `[null]`, strings.Replace(termPeriodJSON, `"800"`, `800`, 1), strings.Replace(termPeriodJSON, `"rate_bps":"800"`, `"rate_bps":"800","rate_bps":"900"`, 1), strings.Replace(termPeriodJSON, `"800"`, `"0800"`, 1), strings.Replace(termPeriodJSON, "2026-11-01", "2026-02-29", 1), strings.Replace(termPeriodJSON, `"paid"`, `"unknown"`, 1), strings.Replace(termPeriodJSON, `"800"`, `"10001"`, 1), strings.Replace(termPeriodJSON, `"policy_ref":"synthetic-policy",`, "", 1), strings.Replace(termPeriodJSON, `"policy_ref":"synthetic-policy"`, `"policy_ref":"synthetic-policy","extra":"not accepted"`, 1), "[" + strings.Repeat(termPeriodJSON[1:len(termPeriodJSON)-1]+",", 100) + termPeriodJSON[1:len(termPeriodJSON)-1] + "]"}
	for i, periods := range tests {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			w := adminRequest(f, path, defaultTermBody(t, "0", periods), fmt.Sprintf("invalid-%d", i), one, nil)
			if w.Code != 400 {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
	for _, q := range []string{"?before=0", "?before=01", "?before=1&before=2", "?unexpected=1", "?before=%ZZ", "?"} {
		w := f.request("GET", path+q, "", one, nil)
		if w.Code != 400 {
			t.Fatal(q, w.Code, w.Body.String())
		}
	}
	body := defaultTermBody(t, "0", termPeriodJSON)
	for _, change := range []func(*http.Request){func(r *http.Request) { r.Header.Del("X-Referral-CSRF") }, func(r *http.Request) { r.Header.Set("Origin", "https://other.invalid") }, func(r *http.Request) { r.Host = "other.invalid" }, func(r *http.Request) { r.Header.Add("Idempotency-Key", "second-key") }} {
		w := adminRequest(f, path, body, "transport", one, change)
		if w.Code < 400 {
			t.Fatal(w.Code)
		}
	}
	if w := adminRequest(f, path, body, "readonly", two, nil); w.Code < 400 {
		t.Fatal(w.Code)
	}
	if w := f.request("GET", strings.Replace(path, strings.Repeat("b", 32), strings.Repeat("d", 32), 1), "", one, nil); w.Code != 404 {
		t.Fatal(w.Code, w.Body.String())
	}
	// Large but bounded full schedules are accepted, rather than silently sliced.
	var periods []map[string]string
	for i := 0; i < 30; i++ {
		periods = append(periods, map[string]string{"from": fmt.Sprintf("2026-11-%02d", i+1), "until": fmt.Sprintf("2026-11-%02d", i+2), "method": "paid", "rate_bps": "0", "policy_ref": "synthetic-policy", "agreement_ref": "synthetic-contract"})
	}
	periods[29]["until"] = "2026-12-01"
	b, e := json.Marshal(periods)
	if e != nil {
		t.Fatal(e)
	}
	w := adminRequest(f, path, defaultTermBody(t, "0", string(b)), "thirty-periods", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
}
