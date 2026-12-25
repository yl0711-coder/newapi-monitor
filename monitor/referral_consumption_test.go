package monitor

import (
	"encoding/json"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
)

func TestReferralConsumptionHTTPFromImportedFactsAndApprovedHistory(t *testing.T) {
	f := importHTTPWithCaps(t, ident.StaffAll, ident.StaffAll)
	directory := &localDirectoryFixture{source.DirectorySnapshot{DirectoryEpoch: "directory-e1", SiteID: "main", SourceEpoch: "e1", GroupID: 17, Name: "Synthetic customer", Members: []int64{101}, ObservedAt: time.Now().Unix()}}
	if e := f.runtime.ConfigureDirectory(directory); e != nil {
		t.Fatal(e)
	}
	one, two := f.login(t, "one", nil), f.login(t, "two", nil)
	if w := f.request("GET", "/referral/consumption", "", one, nil); w.Code != 200 || !strings.Contains(w.Body.String(), "consumption-result") {
		t.Fatal("missing review page", w.Code)
	}
	agency := strings.Repeat("b", 32)
	org, version := observeHTTP(t, f, one)
	w := adminRequest(f, "/api/referral/v1/imports", `{"source_ref":"approved-source","reason":"import for internal review"}`, "import-review", one, nil)
	if w.Code != 202 {
		t.Fatal(w.Code, w.Body.String())
	}
	path := "/api/referral/v1/import-sources/approved-source/agencies/" + agency + "/organizations/" + org + "/consumption"
	until := time.Now().Add(6 * time.Second)
	for {
		w = f.request("GET", path, "", one, nil)
		if w.Code == 200 {
			break
		}
		if w.Code != 404 || time.Now().After(until) {
			t.Fatal(w.Code, w.Body.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	pending := jsonBody(t, w)
	if pending["status"] != "pending" || pending["usage_micro"] != nil {
		t.Fatal("observation adopted history", pending)
	}
	refs, _ := json.Marshal(map[string]string{org: version})
	for _, v := range []struct{ kind, organization, user, periods string }{
		{"assignment", org, "0", `[{"from":"2026-11-01","until":"2026-12-01","agency_id":"` + agency + `","agreement_ref":"synthetic","renumber_ref":"explicit","renewal_ref":"explicit"}]`},
		{"membership", "", "101", `[{"from":"2026-11-01","until":"2026-12-01","organization_id":"` + org + `"}]`},
	} {
		body, _ := json.Marshal(map[string]string{"kind": v.kind, "organization_id": v.organization, "agency_id": "", "user_id": v.user, "expected_revision": "0", "directory_versions": string(refs), "intervals": v.periods, "evidence_ref": "independent synthetic history", "reason": "reviewed responsibility"})
		w = adminRequest(f, "/api/referral/v1/timelines", string(body), "create-"+v.kind, one, nil)
		if w.Code != 201 {
			t.Fatal(w.Code, w.Body.String())
		}
		id := jsonBody(t, w)["resource_id"].(string)
		w = adminRequest(f, "/api/referral/v1/term-revisions/"+id+"/approve", `{"reason":"independent approval","evidence_ref":"proof"}`, "approve-"+v.kind, two, nil)
		if w.Code != 201 {
			t.Fatal(w.Code, w.Body.String())
		}
		w = adminRequest(f, "/api/referral/v1/term-revisions/"+id+"/activate", `{"reason":"activate approved history"}`, "activate-"+v.kind, one, nil)
		if w.Code != 201 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	w = f.request("GET", path, "", one, nil)
	got := jsonBody(t, w)
	if w.Code != 200 || got["status"] != "ready" || got["usage_micro"] != "1001000000" || got["subscription_micro"] != "0" || got["commission_status"] != "not_calculated" {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, name := range []string{"private-upstream", "private-group", "BatchID", "HistoryVersions", "cost_micro", "revenue_cny"} {
		if strings.Contains(w.Body.String(), name) {
			t.Fatal("internal evidence leaked")
		}
	}
	if w = f.request("GET", path, "", two, nil); w.Code != 404 {
		t.Fatal("unapproved recipient", w.Code)
	}
	if w = f.request("GET", path+"?agency=another", "", one, nil); w.Code != 400 {
		t.Fatal("arbitrary filter", w.Code)
	}
	_, pendingTrial := trialHTTPResult(t, f, one, "approved-source", org, "no-rule-trial")
	if pendingTrial["status"] != "pending" || pendingTrial["reason"] != "terms_unconfigured" || pendingTrial["commission_fen"] != nil {
		t.Fatal(pendingTrial)
	}
	defaultPath := "/api/referral/v1/agencies/" + agency + "/default-terms"
	profitPeriods := `[{"from":"2026-11-01","until":"2026-12-01","method":"profit","rate_bps":"2500","policy_ref":"synthetic-policy","agreement_ref":"synthetic"}]`
	w = adminRequest(f, defaultPath, defaultTermBody(t, "0", profitPeriods), "trial-default", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	ruleID := jsonBody(t, w)["resource_id"].(string)
	w = adminRequest(f, "/api/referral/v1/term-revisions/"+ruleID+"/approve", `{"reason":"review","evidence_ref":"synthetic-proof"}`, "trial-rule-approve", two, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	w = adminRequest(f, "/api/referral/v1/term-revisions/"+ruleID+"/activate", `{"reason":"activate reviewed rule"}`, "trial-rule-activate", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	trial, calculated := trialHTTPResult(t, f, one, "approved-source", org, "profit-trial")
	if calculated["status"] != "reference_only" || calculated["commission_fen"] != "12513" || calculated["not_payable"] != true {
		t.Fatal(calculated)
	}
	replayed, _ := trialHTTPResult(t, f, one, "approved-source", org, "profit-trial")
	if replayed != trial {
		t.Fatal("duplicate calculation")
	}
	trialPath := "/api/referral/v1/import-sources/approved-source/agencies/" + agency + "/organizations/" + org + "/calculations/" + trial
	if w = f.request("GET", trialPath, "", two, nil); w.Code != 404 {
		t.Fatal("unapproved trial recipient", w.Code)
	}
	for _, blocked := range []struct{ method, path, body string }{
		{"GET", trialPath + "?month=2026-12", ""},
		{"GET", strings.Replace(trialPath, "/agencies/"+agency, "/agencies/"+strings.Repeat("c", 32), 1), ""},
		{"GET", strings.Replace(trialPath, "/organizations/"+org, "/organizations/"+strings.Repeat("d", 32), 1), ""},
		{"POST", "/api/referral/v1/calculations", `{"source_ref":"approved-source","organization_id":"` + org + `","cost_basis":"after_company_adjustments","reason":"blocked","rate_bps":"9000"}`},
		{"POST", "/api/referral/v1/calculations", `{"source_ref":"https://unexpected.invalid","organization_id":"` + org + `","cost_basis":"after_company_adjustments","reason":"blocked"}`},
		{"POST", "/api/referral/v1/calculations", `{"source_ref":"approved-source","organization_id":"` + org + `","cost_basis":"automatic","reason":"blocked"}`},
	} {
		w = f.request(blocked.method, blocked.path, blocked.body, one, importHeaders(one, "blocked-trial"))
		if w.Code < 400 {
			t.Fatal("invalid trial request accepted", blocked, w.Code)
		}
	}
	testPublicationHTTP(t, f, one, two, org, calculated["trial_id"].(string))
	f.authority.version.Store(8)
	if w = f.request("GET", trialPath, "", one, nil); w.Code == 200 {
		t.Fatal("revoked credential read old trial")
	}
}

func TestReferralTrialReadOnlyStaffCannotQueue(t *testing.T) {
	f := importHTTP(t, true)
	one := f.login(t, "one", nil)
	w := f.request("POST", "/api/referral/v1/calculations", `{"source_ref":"approved-source","organization_id":"`+strings.Repeat("d", 32)+`","cost_basis":"after_company_adjustments","reason":"not permitted"}`, one, importHeaders(one, "readonly-trial"))
	if w.Code != 403 {
		t.Fatal("readonly queued trial", w.Code)
	}
}

func trialHTTPResult(t *testing.T, f *referralHTTPFixture, one map[string]*http.Cookie, source, org, key string) (string, map[string]any) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"source_ref": source, "organization_id": org, "cost_basis": "after_company_adjustments", "reason": "explicit internal comparison"})
	w := adminRequest(f, "/api/referral/v1/calculations", string(body), key, one, nil)
	if w.Code != 202 {
		t.Fatal(w.Code, w.Body.String())
	}
	id := jsonBody(t, w)["job_id"].(string)
	path := "/api/referral/v1/import-sources/" + source + "/agencies/" + strings.Repeat("b", 32) + "/organizations/" + org + "/calculations/" + id
	until := time.Now().Add(6 * time.Second)
	for {
		w = f.request("GET", path, "", one, nil)
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		out := jsonBody(t, w)
		if out["state"] == "accepted" {
			return id, out
		}
		if time.Now().After(until) {
			t.Fatal("trial not completed", w.Body.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
