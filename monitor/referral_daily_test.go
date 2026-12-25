package monitor

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

func dailyImportHTTP(t *testing.T, readOnly bool) *referralHTTPFixture {
	t.Helper()
	caps := ident.StaffAll
	if readOnly {
		caps = ident.Read
	}
	f := referralHTTP(t, caps, ident.StaffAll)
	path := os.Getenv("FINANCE_DAILY_FIXTURE")
	if path == "" {
		path = filepath.Join("..", "internal", "finance", "referral", "source", "recon", "testdata", "daily-provider-v1.json")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	original := sha256.Sum256(raw)
	if hex.EncodeToString(original[:]) != "b626f876048d2bdff51995767253fd0593ea04fdea7a5e4a40bb0784b202ee2a" {
		t.Fatal("provider fixture changed")
	}
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil {
		t.Fatal("bad fixture")
	}
	doc["site_id"], doc["source_epoch"] = "main", "e1"
	raw, err = json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(raw)
	dir := filepath.Join(t.TempDir(), "originals")
	if err = os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	archive, err := recon.OpenArchive(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = archive.Close() })
	t.Cleanup(func() { _ = f.runtime.Close() })
	permit := recon.Permit{SiteID: "main", SourceEpoch: "e1", NamespaceProof: "independent-synthetic-daily", Month: "2026-11", ProducerBuild: "synthetic-v1", ManifestSHA256: strings.Repeat("a", 64), FactsSHA256: doc["facts_sha256"].(string)}
	receipt, _, err := archive.ReceiveDaily(t.Context(), permit, hex.EncodeToString(h[:]), recon.Artifact{Body: bytes.NewReader(raw), Header: http.Header{"Content-Type": {"application/json"}}})
	if err != nil {
		t.Fatal(err)
	}
	err = f.runtime.ConfigureReconImports(archive, []referral.ReconImportSource{{Ref: "daily-source", PersonID: "person-one", AgencyID: strings.Repeat("b", 32), ApprovalRef: "synthetic-daily-adoption", ReceiptID: receipt.ID, ValidUntil: time.Now().Add(time.Hour).Unix(), Permit: permit, Daily: true}})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func dailyWaitHTTP(t *testing.T, f *referralHTTPFixture, cookies map[string]*http.Cookie, path string) map[string]any {
	t.Helper()
	until := time.Now().Add(6 * time.Second)
	for {
		w := f.request("GET", path, "", cookies, nil)
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		out := jsonBody(t, w)
		if out["state"] == "accepted" {
			return out
		}
		if time.Now().After(until) {
			t.Fatal("daily worker not completed", out)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReferralDailyHTTPImportedOrganizationReviewedAndPortal(t *testing.T) {
	f := dailyImportHTTP(t, false)
	directory := &localDirectoryFixture{source.DirectorySnapshot{DirectoryEpoch: "directory-e1", SiteID: "main", SourceEpoch: "e1", GroupID: 17, Name: "示例客户", Members: []int64{1, 2}, ObservedAt: time.Now().Unix()}}
	if err := f.runtime.ConfigureDirectory(directory); err != nil {
		t.Fatal(err)
	}
	one, two := f.login(t, "one", nil), f.login(t, "two", nil)
	agency := strings.Repeat("b", 32)
	org, version := observeHTTP(t, f, one)
	catalog := f.request("GET", "/api/referral/v1/import-sources", "", one, nil)
	if catalog.Code != 200 || !strings.Contains(catalog.Body.String(), `"daily":true`) {
		t.Fatal("daily source not identifiable", catalog.Code, catalog.Body.String())
	}
	w := adminRequest(f, "/api/referral/v1/imports", `{"source_ref":"daily-source","reason":"synthetic authorized daily"}`, "daily-import", one, nil)
	if w.Code != 202 {
		t.Fatal(w.Code, w.Body.String())
	}
	job := jsonBody(t, w)["job_id"].(string)
	dailyWaitHTTP(t, f, one, "/api/referral/v1/import-sources/daily-source/jobs/"+job)
	refs, _ := json.Marshal(map[string]string{org: version})
	for _, v := range []struct{ kind, organization, user, periods string }{
		{"assignment", org, "0", `[{"from":"2026-11-01","until":"2026-12-01","agency_id":"` + agency + `","agreement_ref":"synthetic","renumber_ref":"explicit","renewal_ref":"explicit"}]`},
		{"membership", "", "1", `[{"from":"2026-11-01","until":"2026-12-01","organization_id":"` + org + `"}]`},
		{"membership", "", "2", `[{"from":"2026-11-01","until":"2026-12-01","organization_id":"` + org + `"}]`},
	} {
		body, _ := json.Marshal(map[string]string{"kind": v.kind, "organization_id": v.organization, "agency_id": "", "user_id": v.user, "expected_revision": "0", "directory_versions": string(refs), "intervals": v.periods, "evidence_ref": "synthetic historical membership", "reason": "review"})
		key := v.kind + v.user
		w = adminRequest(f, "/api/referral/v1/timelines", string(body), "daily-"+key, one, nil)
		if w.Code != 201 {
			t.Fatal(w.Code, w.Body.String())
		}
		id := jsonBody(t, w)["resource_id"].(string)
		for _, step := range []struct {
			action  string
			cookies map[string]*http.Cookie
		}{{"approve", two}, {"activate", one}} {
			payload := `{"reason":"independent daily history","evidence_ref":"synthetic"}`
			if step.action == "activate" {
				payload = `{"reason":"activate reviewed daily history"}`
			}
			w = adminRequest(f, "/api/referral/v1/term-revisions/"+id+"/"+step.action, payload, step.action+key, step.cookies, nil)
			if w.Code != 201 {
				t.Fatal(w.Code, w.Body.String())
			}
		}
	}
	calcBody := `{"source_ref":"daily-source","organization_id":"` + org + `","cost_basis":"after_company_adjustments","reason":"synthetic organization day"}`
	w = adminRequest(f, "/api/referral/v1/daily-calculations", calcBody, "daily-calc", one, nil)
	if w.Code != 202 {
		t.Fatal(w.Code, w.Body.String())
	}
	calc := jsonBody(t, w)["job_id"].(string)
	calcPath := "/api/referral/v1/import-sources/daily-source/agencies/" + agency + "/organizations/" + org + "/daily-calculations/" + calc
	result := dailyWaitHTTP(t, f, one, calcPath)
	if result["status"] != "ready" || result["organization_name"] != "示例客户" {
		t.Fatal(result)
	}
	rows := result["rows"].([]any)
	first := rows[0].(map[string]any)
	if len(rows) != 2 || first["revenue_micro"] != "1100000" || first["cost_micro"] != nil || first["cost_status"] != "pending" {
		t.Fatal(result)
	}
	if bad := f.request("GET", calcPath, "", two, nil); bad.Code != 404 {
		t.Fatal("other person read catalog job", bad.Code)
	}
	if bad := adminRequest(f, "/api/referral/v1/calculations", calcBody, "wrong-monthly-kind", one, nil); bad.Code != 400 {
		t.Fatal("daily used as monthly trial", bad.Code)
	}
	w = adminRequest(f, "/api/referral/v1/agencies/"+agency+"/accounts", `{"login":"portal-business","recipient_proof":"verified-synthetic","reason":"daily portal account","expected_agency_revision":"1"}`, "daily-account", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	account := jsonBody(t, w)
	body := map[string]string{"source_ref": "daily-source", "organization_id": org, "principal_id": account["principal_id"].(string), "purpose": "daily", "alias": "示例客户", "consent_ref": "synthetic named daily audience", "valid_from": stringNow(-60), "valid_until": stringNow(1800), "expected_revision": "0", "reason": "daily disclosure", "preview_ref": "", "daily_snapshot_id": result["snapshot_id"].(string), "daily_cost_consent_ref": "synthetic cost and inference consent", "daily_basis_consent_ref": "synthetic post-adjustment basis"}
	post := func(path, key string, in map[string]string, cookies map[string]*http.Cookie) map[string]any {
		t.Helper()
		raw, _ := json.Marshal(in)
		response := adminRequest(f, "/api/referral/v1"+path, string(raw), key, cookies, nil)
		if response.Code >= 400 {
			t.Fatal(response.Code, response.Body.String())
		}
		return jsonBody(t, response)
	}
	preview := post("/editions/preview", "daily-preview", body, one)
	body["preview_ref"] = preview["preview_ref"].(string)
	review := post("/reviews", "daily-review", body, one)["review_id"].(string)
	for _, action := range []string{"verify", "approve"} {
		post("/reviews/"+review+"/"+action, "daily-"+action, map[string]string{"reason": "independent daily check", "evidence_ref": "synthetic exact cost fields"}, two)
	}
	post("/editions/publish", "daily-publish", map[string]string{"review_id": review, "reason": "publish approved daily"}, one)
	withdraw := func() {
		post("/editions/withdraw", "daily-withdraw", map[string]string{"agency_id": agency, "organization_id": org, "month": "2026-11", "purpose": "daily", "expected_revision": "1", "reason": "withdraw daily"}, one)
	}
	t.Run("LinuxTwoUIDDaily", func(t *testing.T) { testPublicationPortal(t, f, account["activation_token"].(string), withdraw, true) })
	f.authority.version.Store(8)
	if bad := f.request("GET", calcPath, "", one, nil); bad.Code == 200 {
		t.Fatal("revoked staff read daily")
	}
}

func TestReferralDailyReadOnlyCannotImportOrCalculate(t *testing.T) {
	f := dailyImportHTTP(t, true)
	one := f.login(t, "one", nil)
	for i, request := range []struct{ path, body string }{{"/imports", `{"source_ref":"daily-source","reason":"forbidden"}`}, {"/daily-calculations", `{"source_ref":"daily-source","organization_id":"` + strings.Repeat("a", 32) + `","cost_basis":"after_company_adjustments","reason":"forbidden"}`}} {
		w := adminRequest(f, "/api/referral/v1"+request.path, request.body, string(rune('a'+i))+"readonly-daily", one, nil)
		if w.Code != 403 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}
