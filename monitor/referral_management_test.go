package monitor

import (
	"encoding/json"
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func TestReferralManagementEmbeddedCreateOptionalAccountAndSingleAssociation(t *testing.T) {
	f, d, one, _ := organizationHTTP(t)
	root := f.request("GET", "/", "", one, nil)
	if root.Code != 200 || !strings.Contains(root.Body.String(), `id="tab-referral"`) || !strings.Contains(root.Body.String(), `data-tab="referral"`) || strings.Contains(root.Body.String(), `class="tab" href="/referral"`) {
		t.Fatal("management is not embedded in Monitor", root.Code)
	}
	body := `{"id":"","name":"合作代理","newapi_account":"","method":"profit","rate_bps":"2500","expected_revision":"0"}`
	w := adminRequest(f, "/api/referral/v1/management/agencies", body, "create-profile", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	agency := jsonBody(t, w)["resource_id"].(string)
	for _, path := range []string{"/referral/management.js", "/referral/management.css"} {
		w = f.request("GET", path, "", one, nil)
		if w.Code != 200 {
			t.Fatal(path, w.Code)
		}
	}
	link := `{"group_id":"17","agency_id":"` + agency + `","expected_revision":"0"}`
	w = adminRequest(f, "/api/referral/v1/management/associations", link, "assign-profile", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	w = f.request("GET", "/api/referral/v1/management/agencies?month=2026-12", "", one, nil)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	data := jsonBody(t, w)
	if data["can_manage"] != true || len(data["customers"].([]any)) != 1 {
		t.Fatal(data)
	}
	customer := data["customers"].([]any)[0].(map[string]any)
	if customer["agency_id"] != agency || customer["name"] != "Synthetic Company" || customer["revenue_micro"] != nil {
		t.Fatal("client association missing or unknown money replaced by zero", customer)
	}
	w = adminRequest(f, "/api/referral/v1/management/associations", link, "stale-binding", one, nil)
	if w.Code != 409 {
		t.Fatal("stale binding accepted", w.Code)
	}
	w = adminRequest(f, "/api/referral/v1/management/associations", `{"group_id":"17","agency_id":"","expected_revision":"1"}`, "unlink-profile", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	w = f.request("GET", "/api/referral/v1/management/agencies?month=2026-12", "", one, nil)
	if w.Code != 200 || len(jsonBody(t, w)["customers"].([]any)) != 0 {
		t.Fatal("unlink did not persist", w.Code)
	}
	d.value.Deleted = true
	d.value.Name = ""
	d.value.Members = nil
	w = adminRequest(f, "/api/referral/v1/management/associations", `{"group_id":"17","agency_id":"`+agency+`","expected_revision":"2"}`, "deleted-group", one, nil)
	if w.Code != 404 {
		t.Fatal("deleted Monitor group linked", w.Code, w.Body.String())
	}
}

func TestReferralManagementWritePermissionsAndStrictFields(t *testing.T) {
	f := referralHTTP(t, ident.Read)
	one := f.login(t, "one", nil)
	w := f.request("GET", "/api/referral/v1/management/agencies?month=2026-12", "", one, nil)
	if w.Code != 200 || jsonBody(t, w)["can_manage"] != false {
		t.Fatal(w.Code, w.Body.String())
	}
	body := `{"id":"","name":"no-right","newapi_account":"","method":"revenue","rate_bps":"800","expected_revision":"0"}`
	w = adminRequest(f, "/api/referral/v1/management/agencies", body, "cannot-create", one, nil)
	if w.Code != 403 {
		t.Fatal("read-only created agency", w.Code)
	}
	full, _, writer, _ := organizationHTTP(t)
	for _, bad := range []string{`{"id":"","name":"A","newapi_account":"","method":"profit","rate_bps":2500,"expected_revision":"0"}`, `{"id":"","name":"A","newapi_account":"","method":"profit","rate_bps":"2500","expected_revision":"0","role":"root"}`, `{"id":"","name":"A","newapi_account":"","method":"profit","rate_bps":"10001","expected_revision":"0"}`} {
		w = adminRequest(full, "/api/referral/v1/management/agencies", bad, "bad-payload", writer, nil)
		if w.Code != 400 {
			t.Fatal("invalid payload accepted", w.Code, w.Body.String())
		}
	}
	for _, query := range []string{"", "?month=2026-13", "?month=2026-12&month=2026-11", "?month=2026-12&site=foreign"} {
		w = full.request("GET", "/api/referral/v1/management/agencies"+query, "", writer, nil)
		if w.Code != 400 {
			t.Fatal(query, w.Code)
		}
	}
	var input map[string]string
	_ = json.Unmarshal([]byte(body), &input)
	full.authority.fail.Store(true)
	w = adminRequest(full, "/api/referral/v1/management/agencies", body, "source-down", writer, nil)
	if w.Code != 503 || strings.Contains(w.Body.String(), "synthetic authority") {
		t.Fatal("source failure not closed/redacted", w.Code)
	}
}
