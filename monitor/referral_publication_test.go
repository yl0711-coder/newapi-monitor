package monitor

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func testPublicationHTTP(t *testing.T, f *referralHTTPFixture, one, two map[string]*http.Cookie, org, trialID string) {
	t.Helper()
	agency := strings.Repeat("b", 32)
	for _, path := range []string{"/referral/publication", "/referral/publication.js"} {
		if w := f.request("GET", path, "", one, nil); w.Code != 200 {
			t.Fatal("publication page", w.Code)
		}
	}
	w := adminRequest(f, "/api/referral/v1/agencies/"+agency+"/accounts", `{"login":"portal-business","recipient_proof":"verified-synthetic","reason":"synthetic account","expected_agency_revision":"1"}`, "pub-account", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	account := jsonBody(t, w)
	principal := account["principal_id"].(string)
	base := map[string]string{"source_ref": "approved-source", "organization_id": org, "principal_id": principal, "purpose": "usage", "alias": "获准短名称", "consent_ref": "explicit synthetic recipient / fields / period", "valid_from": stringNow(-60), "valid_until": stringNow(1800), "expected_revision": "0", "reason": "synthetic public usage", "preview_ref": ""}
	post := func(path string, in map[string]string, key string, cookies map[string]*http.Cookie) (int, map[string]any) {
		t.Helper()
		b, e := json.Marshal(in)
		if e != nil {
			t.Fatal(e)
		}
		response := adminRequest(f, "/api/referral/v1"+path, string(b), key, cookies, nil)
		if response.Code >= 500 {
			t.Fatal(response.Code, response.Body.String())
		}
		return response.Code, jsonBody(t, response)
	}
	code, preview := post("/editions/preview", base, "preview", one)
	if code != 200 || preview["published"] != false {
		t.Fatal(code, preview)
	}
	base["preview_ref"] = preview["preview_ref"].(string)
	code, out := post("/reviews", base, "pub-review", one)
	if code != 201 {
		t.Fatal(code, out)
	}
	id := out["review_id"].(string)
	if code, _ = post("/reviews/"+id+"/approve", map[string]string{"reason": "self", "evidence_ref": "self"}, "self", one); code != 404 {
		t.Fatal("self approve", code)
	}
	if code, _ = post("/editions/publish", map[string]string{"review_id": id, "reason": "unverified"}, "early-publish", one); code != 409 {
		t.Fatal("unverified publish", code)
	}
	for _, step := range []string{"verify", "approve"} {
		if code, out = post("/reviews/"+id+"/"+step, map[string]string{"reason": "independent synthetic review", "evidence_ref": "verified-synthetic-recipient-fields"}, "pub-"+step, two); code != 200 {
			t.Fatal(code, out)
		}
	}
	if code, out = post("/editions/publish", map[string]string{"review_id": id, "reason": "approved synthetic usage"}, "pub-publish", one); code != 201 {
		t.Fatal(code, out)
	}
	w = f.request("GET", "/api/referral/v1/reviews/"+id, "", two, nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "获准短名称") || strings.Contains(w.Body.String(), "private-upstream") || strings.Contains(w.Body.String(), "Dependency") {
		t.Fatal(w.Code, w.Body.String())
	}
	context := jsonBody(t, w)["review_context"].(map[string]any)
	if context["recipient_login"] != "portal-business" || context["agency_name"] != "synthetic agency" || context["valid_from"] != base["valid_from"] || context["valid_until"] != base["valid_until"] || context["valid"] != true {
		t.Fatal("review must identify its own recipient and frozen period", context)
	}
	statusPath := "/api/referral/v1/import-sources/approved-source/agencies/" + agency + "/organizations/" + org + "/publications?purpose=usage"
	w = f.request("GET", statusPath, "", one, nil)
	if w.Code != 200 || jsonBody(t, w)["revision"] != "1" {
		t.Fatal(w.Code, w.Body.String())
	}
	withdraw := func() {
		code, out := post("/editions/withdraw", map[string]string{"agency_id": agency, "organization_id": org, "month": "2026-11", "purpose": "usage", "expected_revision": "1", "reason": "withdraw synthetic external amount"}, "pub-withdraw", one)
		if code != 200 {
			t.Fatal(code, out)
		}
	}
	// Same reviewed publication workflow, but distinct purpose and mandatory
	// cost/policy/inference evidence, never a client-provided amount or ratio.
	estimate := map[string]string{}
	for k, v := range base {
		estimate[k] = v
	}
	estimate["purpose"], estimate["preview_ref"] = "estimate", ""
	estimate["trial_id"], estimate["cost_evidence_ref"], estimate["policy_acceptance_ref"], estimate["inference_consent_ref"] = trialID, "synthetic-complete-cost", "synthetic-approved-policy", "synthetic-inference-combination-consent"
	missing := map[string]string{}
	for k, v := range estimate {
		if k != "inference_consent_ref" {
			missing[k] = v
		}
	}
	if code, _ = post("/editions/preview", missing, "missing-inference", one); code != 400 {
		t.Fatal("estimate evidence omitted", code)
	}
	amount := map[string]string{}
	for k, v := range estimate {
		amount[k] = v
	}
	amount["estimate_fen"] = "999999"
	if code, _ = post("/editions/preview", amount, "client-money", one); code != 400 {
		t.Fatal("client selected earnings", code)
	}
	code, preview = post("/editions/preview", estimate, "estimate-preview", one)
	if code != 200 {
		t.Fatal(code, preview)
	}
	item := preview["item"].(map[string]any)
	if item["estimate_fen"] != "12513" || item["estimate_status"] != "estimate_not_payable" || item["usage_micro"] != nil {
		t.Fatal(item)
	}
	estimate["preview_ref"] = preview["preview_ref"].(string)
	code, out = post("/reviews", estimate, "estimate-review", one)
	if code != 201 {
		t.Fatal(code, out)
	}
	estimateReview := out["review_id"].(string)
	for _, step := range []string{"verify", "approve"} {
		if code, out = post("/reviews/"+estimateReview+"/"+step, map[string]string{"reason": "independent synthetic estimate", "evidence_ref": "reviewed source/policy/inference"}, "estimate-"+step, two); code != 200 {
			t.Fatal(code, out)
		}
	}
	if code, out = post("/editions/publish", map[string]string{"review_id": estimateReview, "reason": "approved synthetic estimate"}, "estimate-publish", one); code != 201 {
		t.Fatal(code, out)
	}
	t.Run("LinuxTwoUIDBusiness", func(t *testing.T) { testPublicationPortal(t, f, account["activation_token"].(string), withdraw) })
	w = f.request("GET", statusPath, "", one, nil)
	if jsonBody(t, w)["revision"] == "1" {
		withdraw()
	}
	if code, _ = post("/editions/publish", map[string]string{"review_id": id, "reason": "old approval cannot revive"}, "pub-old-republish", one); code != 409 {
		t.Fatal("old approval revived", code)
	}
}
func stringNow(delta int64) string { b, _ := json.Marshal(time.Now().Unix() + delta); return string(b) }
