package monitor

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func setupHTTP(t *testing.T) *referralHTTPFixture {
	t.Helper()
	caps := ident.Read | ident.Manage | ident.Approve | ident.Grant
	return referralHTTPWithSetup(t, true, caps, caps, caps)
}
func setupHTTPCommand(t *testing.T, f *referralHTTPFixture, path, key string, body map[string]string, cookies map[string]*http.Cookie) string {
	t.Helper()
	b, e := json.Marshal(body)
	if e != nil {
		t.Fatal(e)
	}
	w := adminRequest(f, path, string(b), key, cookies, nil)
	if w.Code != 201 && w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	id, ok := jsonBody(t, w)["resource_id"].(string)
	if !ok {
		t.Fatal(w.Body.String())
	}
	return id
}
func TestReferralSetupHTTPStartsEmptyAndSeparatesFirstScope(t *testing.T) {
	f := setupHTTP(t)
	one, two, three := f.login(t, "one", nil), f.login(t, "two", nil), f.login(t, "three", nil)
	w := f.request("GET", "/api/referral/v1/agencies", "", one, nil)
	if w.Code != 200 || len(jsonBody(t, w)["items"].([]any)) != 0 {
		t.Fatal("preseeded agency", w.Body.String())
	}
	w = f.request("GET", "/api/referral/v1/setup-mandates", "", one, nil)
	if w.Code != 200 || len(jsonBody(t, w)["items"].([]any)) != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	var firstCase, firstAgency string
	for _, business := range []string{"A", "B"} {
		c := setupHTTPCommand(t, f, "/api/referral/v1/setup-mandates/"+f.setupMandate+"/cases", "propose-"+business, map[string]string{"business_ref": business, "name": "synthetic " + business, "evidence_ref": "intro-proof", "reason": "verified introduction", "expected_revision": "0"}, one)
		a := setupHTTPCommand(t, f, "/api/referral/v1/setup-cases/"+c+"/approve", "approve-"+business, map[string]string{"kind": "agency", "target_id": "", "expected_case_revision": "1", "expected_grant": "0", "expected_credential": "0", "evidence_ref": "approved-introduction", "reason": "independent approval"}, two)
		agency := setupHTTPCommand(t, f, "/api/referral/v1/setup-approvals/"+a+"/execute", "execute-"+business, map[string]string{"reason": "independent execution"}, three)
		if business == "A" {
			firstCase, firstAgency = c, agency
		}
	}
	w = f.request("GET", "/api/referral/v1/agencies", "", one, nil)
	if w.Code != 200 || len(jsonBody(t, w)["items"].([]any)) != 0 {
		t.Fatal("build auto-granted access", w.Body.String())
	}
	w = f.request("GET", "/api/referral/v1/setup-cases/"+firstCase, "", two, nil)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	v := jsonBody(t, w)
	target := ""
	for _, raw := range v["members"].([]any) {
		p := raw.(map[string]any)
		if p["user_id"] == "101" {
			target = p["id"].(string)
		}
	}
	if target == "" {
		t.Fatal("missing approved beneficiary")
	}
	a := setupHTTPCommand(t, f, "/api/referral/v1/setup-cases/"+firstCase+"/approve", "first-scope", map[string]string{"kind": "scope", "target_id": target, "expected_case_revision": "3", "expected_grant": "1", "expected_credential": "1", "evidence_ref": "first-range-proof", "reason": "explicit first range"}, two)
	setupHTTPCommand(t, f, "/api/referral/v1/setup-approvals/"+a+"/execute", "apply-first-scope", map[string]string{"reason": "independent grant execution"}, three)
	w = f.request("GET", "/api/referral/v1/agencies", "", one, nil)
	if w.Code == 200 {
		t.Fatal("old financial session survived")
	}
	one = f.login(t, "one", nil)
	w = f.request("GET", "/api/referral/v1/agencies", "", one, nil)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	items := jsonBody(t, w)["items"].([]any)
	if len(items) != 1 || items[0].(map[string]any)["id"] != firstAgency {
		t.Fatal(w.Body.String())
	}
	w = adminRequest(f, "/api/referral/v1/agencies/"+firstAgency+"/accounts", createAccountBody, "real-route-account", one, nil)
	if w.Code != 201 {
		t.Fatal("cannot open account after explicit first scope", w.Code, w.Body.String())
	}
	if f.request("GET", "/referral/setup", "", one, nil).Code != 200 {
		t.Fatal("setup page unavailable")
	}
}
func TestReferralSetupHTTPNoMandateCannotInferFromEmptyScope(t *testing.T) {
	f := referralHTTP(t)
	one := f.login(t, "one", nil)
	w := f.request("GET", "/api/referral/v1/setup-mandates", "", one, nil)
	if w.Code != 200 || len(jsonBody(t, w)["items"].([]any)) != 0 {
		t.Fatal(w.Code, w.Body.String())
	}
	w = adminRequest(f, "/api/referral/v1/setup-mandates/"+strings.Repeat("b", 32)+"/cases", `{"business_ref":"A","name":"synthetic","evidence_ref":"proof","reason":"attempt","expected_revision":"0"}`, "no-mandate", one, nil)
	if w.Code != 404 {
		t.Fatal(w.Code, w.Body.String())
	}
}
func TestReferralSetupHTTPRejectsAmbiguityAndSelfApproval(t *testing.T) {
	f := setupHTTP(t)
	one := f.login(t, "one", nil)
	body := `{"business_ref":"A","name":"synthetic","evidence_ref":"proof","reason":"proposal","expected_revision":"0"}`
	path := "/api/referral/v1/setup-mandates/" + f.setupMandate + "/cases"
	for _, c := range []struct {
		name, body string
		edit       func(*http.Request)
		status     int
	}{
		{"csrf", body, func(r *http.Request) { r.Header.Del("X-Referral-CSRF") }, 403},
		{"duplicate", strings.TrimSuffix(body, "}") + `,"name":"other"}`, nil, 400},
		{"folded", strings.Replace(body, `"name"`, `"Name"`, 1), nil, 400},
		{"nonzero", strings.Replace(body, `"0"`, `"1"`, 1), nil, 400},
		{"unknown", strings.TrimSuffix(body, "}") + `,"agency_id":"other"}`, nil, 400},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := adminRequest(f, path, c.body, "bad-"+c.name, one, c.edit)
			if w.Code != c.status {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
	w := f.request("GET", path, "", one, nil)
	if w.Code != 200 || len(jsonBody(t, w)["items"].([]any)) != 0 {
		t.Fatal("rejected proposal persisted")
	}
	c := setupHTTPCommand(t, f, path, "valid-proposal", map[string]string{"business_ref": "A", "name": "synthetic", "evidence_ref": "proof", "reason": "proposal", "expected_revision": "0"}, one)
	w = adminRequest(f, "/api/referral/v1/setup-cases/"+c+"/approve", `{"kind":"agency","target_id":"","expected_case_revision":"1","expected_grant":"0","expected_credential":"0","evidence_ref":"proof","reason":"self"}`, "self-approve", one, nil)
	if w.Code != 404 {
		t.Fatal(w.Code, w.Body.String())
	}
	f.authority.fail.Store(true)
	w = f.request("GET", "/api/referral/v1/setup-mandates", "", one, nil)
	if w.Code != 503 {
		t.Fatal(w.Code, w.Body.String())
	}
}
