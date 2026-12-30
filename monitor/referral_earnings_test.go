package monitor

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
)

func fixtureAccessToken(change func(map[string]any)) string {
	claims := map[string]any{"token_use": "access", "sid": "sid-1", "uv": 7, "iss": "new-api", "sub": "101", "aud": []string{"new-api-dashboard"}}
	if change != nil {
		change(claims)
	}
	b, _ := json.Marshal(claims)
	return "e30." + base64.RawURLEncoding.EncodeToString(b) + ".c2ln"
}

func TestAccessTokenAuthVersionRequiresMatchingLogin(t *testing.T) {
	if v := accessTokenAuthVersion(fixtureAccessToken(nil), "sid-1", 101); v != 7 {
		t.Fatal(v)
	}
	if v := accessTokenAuthVersion(fixtureAccessToken(func(c map[string]any) { c["aud"] = "new-api-dashboard" }), "sid-1", 101); v != 7 {
		t.Fatal("single audience", v)
	}
	for key, value := range map[string]any{"token_use": "refresh", "sid": "other", "uv": "x", "iss": "else", "sub": "102", "aud": "else"} {
		if v := accessTokenAuthVersion(fixtureAccessToken(func(c map[string]any) { c[key] = value }), "sid-1", 101); v != 0 {
			t.Fatal("mismatched claim accepted", key, v)
		}
	}
	for _, raw := range []string{"", "a.b", "a.%%%.c", "a." + strings.Repeat("x", 9000) + ".c"} {
		if accessTokenAuthVersion(raw, "sid-1", 101) != 0 {
			t.Fatal("malformed token accepted")
		}
	}
}

// The login body of current New API releases has no auth_version field.
func TestReferralLoginUsesVersionFromAccessToken(t *testing.T) {
	f := referralHTTP(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/user/login" {
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]any{"access_token": fixtureAccessToken(nil), "session": map[string]any{"sid": "sid-1"},
			"user": map[string]any{"id": 101, "role": 100, "username": "one"}}})
	}))
	defer upstream.Close()
	f.m.cfg.NewAPIBaseURL = upstream.URL
	cookies := f.login(t, "one", nil)
	if cookies[referralStaffCookie] == nil {
		t.Fatal("no agency session issued")
	}
	if w := f.request("GET", "/api/referral/v1/session", "", cookies, nil); w.Code != 200 {
		t.Fatal(w.Code)
	}
}

func TestReferralFailureNeverBlocksMonitorLogin(t *testing.T) {
	f := referralHTTP(t)
	old := f.login(t, "one", nil)
	if e := f.runtime.Close(); e != nil {
		t.Fatal(e)
	}
	again := f.login(t, "one", old)
	if again[sessionCookie] == nil || again[referralStaffCookie] != nil {
		t.Fatal("Monitor login depends on the agency database")
	}
	if w := f.request("GET", "/legacy-protected", "", again, nil); w.Code != 200 {
		t.Fatal(w.Code)
	}
}

func TestReferralAccountAndEarningsFromManagementPage(t *testing.T) {
	caps := ident.Read | ident.Manage | ident.Grant
	f := referralHTTP(t, caps, ident.Read)
	d := &localDirectoryFixture{source.DirectorySnapshot{DirectoryEpoch: "directory-e1", SiteID: "main", SourceEpoch: "e1", GroupID: 17, Name: "Synthetic Company", Members: []int64{1, 2}, ObservedAt: time.Now().Unix()}}
	if e := f.runtime.ConfigureDirectory(d); e != nil {
		t.Fatal(e)
	}
	one, two := f.login(t, "one", nil), f.login(t, "two", nil)
	const api = "/api/referral/v1"
	w := adminRequest(f, api+"/management/agencies", `{"id":"","name":"合作代理","newapi_account":"","method":"profit","rate_bps":"2500","expected_revision":"0","login":"","expected_login_state":"","password":""}`, "create", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	id := jsonBody(t, w)["resource_id"].(string)
	month := time.Now().In(time.FixedZone("CST", 8*3600)).Format("2006-01")
	w = f.request("GET", api+"/management/agencies?month="+month, "", one, nil)
	list := jsonBody(t, w)
	if w.Code != 200 || list["can_grant"] != true || list["automatic"].(map[string]any)["enabled"] != false {
		t.Fatal(w.Code, w.Body.String())
	}
	var revision string
	for _, raw := range list["agencies"].([]any) {
		if v := raw.(map[string]any); v["id"] == id {
			revision = v["agency_revision"].(string)
			if v["earnings"].(map[string]any)["state"] != "not_closed" {
				t.Fatal(v)
			}
		}
	}
	// Opening the Finance account works right after creating the agency.
	w = adminRequest(f, api+"/agencies/"+id+"/accounts", `{"login":"partner-east","recipient_proof":"电话核对","reason":"开通 Finance 账号","expected_agency_revision":"`+revision+`"}`, "open", one, nil)
	if w.Code != 201 || jsonBody(t, w)["activation_token"] == nil {
		t.Fatal(w.Code, w.Body.String())
	}
	w = f.request("GET", api+"/agencies/"+id+"/accounts?limit=100", "", one, nil)
	if w.Code != 200 || len(jsonBody(t, w)["items"].([]any)) != 1 || strings.Contains(w.Body.String(), "activation_token") {
		t.Fatal(w.Code, w.Body.String())
	}
	w = f.request("GET", api+"/management/months", "", one, nil)
	all := jsonBody(t, w)
	if w.Code != 200 || all["months"].([]any)[0] != month || all["agencies"].(map[string]any)[id].([]any)[0].(map[string]any)["state"] != "not_closed" {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = f.request("GET", api+"/management/months", "", two, nil); w.Code != 200 || strings.Contains(w.Body.String(), id) {
		t.Fatal("another manager's agency listed", w.Code, w.Body.String())
	}
	if w = f.request("GET", api+"/management/months?month="+month, "", one, nil); w.Code != 400 {
		t.Fatal(w.Code)
	}
	path := api + "/management/agencies/" + id + "/earnings"
	w = f.request("GET", path+"?month="+month, "", one, nil)
	if w.Code != 200 || jsonBody(t, w)["latest_sequence"] != "0" {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, tc := range []struct {
		action, body string
		cookies      map[string]*http.Cookie
		code         int
	}{
		{"recalculate", `{"month":"` + month + `","expected_version":"0"}`, one, 409},
		{"recalculate", `{"month":"` + month + `"}`, one, 400},
		{"pause", `{"month":"` + month + `"}`, one, 404},
		{"publish", `{"month":"` + month + `"}`, one, 404},
		{"pause", `{"month":"` + month + `"}`, two, 403},
	} {
		if w = adminRequest(f, path+"/"+tc.action, tc.body, "earnings-"+tc.action, tc.cookies, nil); w.Code != tc.code {
			t.Fatal(tc.action, w.Code, w.Body.String())
		}
	}
}
