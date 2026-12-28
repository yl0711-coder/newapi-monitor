package monitor

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
	body := `{"id":"","name":"合作代理","newapi_account":"","method":"profit","rate_bps":"2500","expected_revision":"0","login":"","expected_login_state":"","password":""}`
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
	body := `{"id":"","name":"no-right","newapi_account":"","method":"revenue","rate_bps":"800","expected_revision":"0","login":"","expected_login_state":"","password":""}`
	w = adminRequest(f, "/api/referral/v1/management/agencies", body, "cannot-create", one, nil)
	if w.Code != 403 {
		t.Fatal("read-only created agency", w.Code)
	}
	full, _, writer, _ := organizationHTTP(t)
	for _, bad := range []string{`{"id":"","name":"A","newapi_account":"","method":"profit","rate_bps":2500,"expected_revision":"0","login":"","expected_login_state":"","password":""}`, `{"id":"","name":"A","newapi_account":"","method":"profit","rate_bps":"2500","expected_revision":"0","login":"","expected_login_state":"","password":"","role":"root"}`, `{"id":"","name":"A","newapi_account":"","method":"profit","rate_bps":"2550","expected_revision":"0","login":"","expected_login_state":"","password":""}`} {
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

func TestReferralManagementPartnerLoginPasswordAndStop(t *testing.T) {
	f := referralHTTP(t, ident.Read|ident.Manage|ident.Grant, ident.Read|ident.Manage)
	one, two := f.login(t, "one", nil), f.login(t, "two", nil)
	const api = "/api/referral/v1/management"
	create := func(name, login, password, key string, cookies map[string]*http.Cookie) *httptest.ResponseRecorder {
		b, _ := json.Marshal(map[string]string{"id": "", "name": name, "newapi_account": "", "method": "profit", "rate_bps": "2500", "expected_revision": "0", "login": login, "expected_login_state": "", "password": password})
		return adminRequest(f, api+"/agencies", string(b), key, cookies, nil)
	}
	const password = "synthetic-original-password"
	if w := create("合作代理", "partner-east", "short", "short", one); w.Code != 400 {
		t.Fatal(w.Code, w.Body.String())
	}
	w := create("合作代理", "partner-east", password, "create", one)
	if w.Code != 201 || strings.Contains(w.Body.String(), password) {
		t.Fatal(w.Code, w.Body.String())
	}
	id := jsonBody(t, w)["resource_id"].(string)
	if w = create("合作代理", "partner-west", password, "name", one); w.Code != 409 || jsonBody(t, w)["code"] != "NAME_TAKEN" {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = create("另一代理", "partner-east", password, "login", one); w.Code != 409 || jsonBody(t, w)["code"] != "LOGIN_TAKEN" {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = create("无权代理", "partner-south", password, "right", two); w.Code != 403 {
		t.Fatal("manager without the account right opened a login", w.Code)
	}
	agency := func() map[string]any {
		t.Helper()
		w := f.request("GET", api+"/agencies?month=2026-12", "", one, nil)
		for _, raw := range jsonBody(t, w)["agencies"].([]any) {
			if v := raw.(map[string]any); v["id"] == id {
				return v
			}
		}
		t.Fatal(w.Body.String())
		return nil
	}
	if v := agency(); v["logins"] != "partner-east" || v["enabled"] != true {
		t.Fatal(v)
	}
	state := agency()["login_state"].(string)
	edit := func(name, login, password, revision, key string) *httptest.ResponseRecorder {
		b, _ := json.Marshal(map[string]string{"id": id, "name": name, "newapi_account": "", "method": "profit", "rate_bps": "2500", "expected_revision": revision, "login": login, "expected_login_state": state, "password": password})
		return adminRequest(f, api+"/agencies", string(b), key, one, nil)
	}
	if w = create("另一代理", "partner-west", password, "second", one); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = edit("另一 代理", "partner-east", "", "1", "edit-name"); w.Code != 409 || jsonBody(t, w)["code"] != "NAME_TAKEN" {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = edit("合作代理", "Partner-West", "", "1", "edit-login"); w.Code != 409 || jsonBody(t, w)["code"] != "LOGIN_TAKEN" {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = edit("合作代理", "partner-new", "short", "1", "edit-short"); w.Code != 400 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = edit("合作代理", "partner-new", "", "1", "edit"); w.Code != 201 || agency()["logins"] != "partner-new" {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = edit("合作代理", "partner-east", "", "1", "edit-stale"); w.Code != 409 || jsonBody(t, w)["code"] != "STALE" {
		t.Fatal(w.Code, w.Body.String())
	}
	account := func() map[string]any {
		t.Helper()
		w := f.request("GET", "/api/referral/v1/agencies/"+id+"/accounts?limit=100", "", one, nil)
		if strings.Contains(w.Body.String(), "argon2") {
			t.Fatal("password record exposed")
		}
		return jsonBody(t, w)["items"].([]any)[0].(map[string]any)
	}
	v := account()
	if v["own_password"] != false || v["original_password"] != true || v["last_login_at"] != "0" {
		t.Fatal(v)
	}
	path := api + "/accounts/" + v["id"].(string) + "/password"
	if w = adminRequest(f, path, `{"password":"synthetic-original-second","clear_own":"false","expected_credential_revision":"2"}`, "password", one, nil); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	for key, body := range map[string]string{"flag": `{"password":"","clear_own":"yes","expected_credential_revision":"3"}`, "none": `{"password":"","clear_own":"false","expected_credential_revision":"3"}`, "short": `{"password":"short","clear_own":"false","expected_credential_revision":"3"}`} {
		if w = adminRequest(f, path, body, "bad-"+key, one, nil); w.Code != 400 {
			t.Fatal(key, w.Code, w.Body.String())
		}
	}
	stop := `{"enabled":"false","expected_agency_revision":"` + agency()["agency_revision"].(string) + `"}`
	if w = adminRequest(f, api+"/agencies/"+id+"/enabled", stop, "stop", one, nil); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = adminRequest(f, api+"/agencies/"+id+"/enabled", stop, "stop-stale", one, nil); w.Code != 409 {
		t.Fatal(w.Code)
	}
	if v = agency(); v["enabled"] != false || v["name"] != "合作代理" {
		t.Fatal("stopped agency must stay visible", v)
	}
	// Another login can only be added while the agency is active.
	if w = adminRequest(f, api+"/agencies/"+id+"/accounts", `{"login":"partner-two","password":"`+password+`","expected_agency_revision":"2"}`, "stopped", one, nil); w.Code != 404 {
		t.Fatal(w.Code, w.Body.String())
	}
}

// The commission rule may be left open, and a share without a rule is refused.
func TestReferralManagementAgencyWithoutCommissionRule(t *testing.T) {
	f, _, writer, _ := organizationHTTP(t)
	const api = "/api/referral/v1/management/agencies"
	save := func(id, method, rate, revision, key string) *httptest.ResponseRecorder {
		b, _ := json.Marshal(map[string]string{"id": id, "name": "待定代理", "newapi_account": "", "method": method, "rate_bps": rate, "expected_revision": revision, "login": "", "expected_login_state": "", "password": ""})
		return adminRequest(f, api, string(b), key, writer, nil)
	}
	for i, bad := range [][2]string{{"", "2500"}, {"", ""}, {"none", "0"}} {
		if w := save("", bad[0], bad[1], "0", "bad-"+string(rune('a'+i))); w.Code != 400 {
			t.Fatal(bad, w.Code, w.Body.String())
		}
	}
	w := save("", "", "0", "0", "open")
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	id := jsonBody(t, w)["resource_id"].(string)
	expect := func(method string, rate any) {
		t.Helper()
		w := f.request("GET", api+"?month=2026-12", "", writer, nil)
		for _, raw := range jsonBody(t, w)["agencies"].([]any) {
			if v := raw.(map[string]any); v["id"] == id {
				if v["method"] != method || v["rate_bps"] != rate {
					t.Fatal(v)
				}
				return
			}
		}
		t.Fatal("agency missing", w.Body.String())
	}
	expect("", nil)
	if w = save(id, "revenue", "800", "1", "set"); w.Code != 200 && w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	expect("revenue", "800")
	if w = save(id, "", "0", "2", "clear"); w.Code != 200 && w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	expect("", nil)
}
