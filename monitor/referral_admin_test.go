package monitor

import (
	"encoding/json"
	"errors"
	"github.com/gin-gonic/gin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func adminRequest(f *referralHTTPFixture, path, body, key string, cookies map[string]*http.Cookie, modify func(*http.Request)) *httptest.ResponseRecorder {
	return f.request("POST", path, body, cookies, func(r *http.Request) {
		r.Header.Set("Idempotency-Key", key)
		if cookies[referralCSRFCookie] != nil {
			r.Header.Set("X-Referral-CSRF", cookies[referralCSRFCookie].Value)
		}
		if modify != nil {
			modify(r)
		}
	})
}
func jsonBody(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var v map[string]any
	if e := json.Unmarshal(w.Body.Bytes(), &v); e != nil {
		t.Fatal(w.Code, w.Body.String())
	}
	return v
}

const createAccountBody = `{"login":"partner-one","recipient_proof":"verified-recipient-ref","reason":"approved account opening","expected_agency_revision":"1"}`

func TestReferralAdminAccountLifecycleHTTP(t *testing.T) {
	f := referralHTTP(t, ident.Read|ident.Grant)
	cookies := f.login(t, "one", nil)
	agency := strings.Repeat("b", 32)
	w := f.request("GET", "/api/referral/v1/agencies", "", cookies, nil)
	v := jsonBody(t, w)
	items := v["items"].([]any)
	if w.Code != 200 || len(items) != 1 || items[0].(map[string]any)["id"] != agency {
		t.Fatal(w.Code, w.Body.String())
	}
	path := "/api/referral/v1/agencies/" + agency + "/accounts"
	w = adminRequest(f, path, createAccountBody, "create-account", cookies, nil)
	created := jsonBody(t, w)
	activation, _ := created["activation_token"].(string)
	principal, _ := created["principal_id"].(string)
	if w.Code != 201 || !validReferralSecret(activation) || len(principal) != 32 {
		t.Fatal(w.Code, w.Body.String())
	}
	w = adminRequest(f, path, createAccountBody, "create-account", cookies, nil)
	replay := jsonBody(t, w)
	if w.Code != 200 || replay["replayed"] != true || replay["activation_token"] != nil || replay["expires_at"] != nil {
		t.Fatal("secret replay", w.Code, w.Body.String())
	}
	w = f.request("GET", path, "", cookies, nil)
	v = jsonBody(t, w)
	items = v["items"].([]any)
	if w.Code != 200 || len(items) != 1 || items[0].(map[string]any)["credential_revision"] != "1" || strings.Contains(w.Body.String(), activation) || strings.Contains(w.Body.String(), "password_record") {
		t.Fatal(w.Code, w.Body.String())
	}
	w = adminRequest(f, "/api/referral/v1/accounts/"+principal+"/reset", `{"recipient_proof":"verified-again","reason":"lost activation","expected_agency_revision":"1","expected_credential_revision":"1"}`, "reset-account", cookies, nil)
	reset := jsonBody(t, w)
	if w.Code != 201 || reset["activation_token"] == activation || !validReferralSecret(reset["activation_token"].(string)) {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, step := range []struct{ action, revision string }{{"disable", "2"}, {"enable", "3"}} {
		w = adminRequest(f, "/api/referral/v1/accounts/"+principal+"/"+step.action, `{"reason":"fixture state change","expected_credential_revision":"`+step.revision+`"}`, step.action+"-account", cookies, nil)
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	w = adminRequest(f, "/api/referral/v1/accounts/"+principal+"/disable", `{"reason":"stale update","expected_credential_revision":"1"}`, "stale", cookies, nil)
	if w.Code != 409 {
		t.Fatal("lost CAS", w.Code)
	}
	w = f.request("GET", path, "", cookies, nil)
	items = jsonBody(t, w)["items"].([]any)
	if items[0].(map[string]any)["credential_revision"] != "4" || items[0].(map[string]any)["enabled"] != true {
		t.Fatal(w.Body.String())
	}
	w = f.request("GET", "/referral", "", cookies, nil)
	if w.Code != 302 || w.Header().Get("Location") != "/#tab=referral" || w.Header().Get("Cache-Control") == "" || strings.Contains(w.Body.String(), activation) {
		t.Fatal(w.Code)
	}
}
func TestReferralAdminDeniesCrossScopeRolesAndSourceFailure(t *testing.T) {
	f := referralHTTP(t, ident.Read|ident.Grant)
	one, two := f.login(t, "one", nil), f.login(t, "two", nil)
	for _, operation := range []string{"list", "create"} {
		t.Run(operation, func(t *testing.T) {
			path := "/api/referral/v1/agencies/" + strings.Repeat("d", 32) + "/accounts"
			var w *httptest.ResponseRecorder
			if operation == "list" {
				w = f.request("GET", path, "", one, nil)
			} else {
				w = adminRequest(f, path, createAccountBody, "outside-scope", one, nil)
			}
			if w.Code != 404 || strings.Contains(w.Body.String(), "synthetic agency") {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
	path := "/api/referral/v1/agencies/" + strings.Repeat("b", 32) + "/accounts"
	w := adminRequest(f, path, createAccountBody, "read-cannot-grant", two, nil)
	if w.Code != 403 {
		t.Fatal(w.Code)
	}
	f.authority.fail.Store(true)
	w = adminRequest(f, path, createAccountBody, "source-down", one, nil)
	if w.Code != 503 || strings.Contains(w.Body.String(), "synthetic authority") {
		t.Fatal(w.Code, w.Body.String())
	}
}
func TestReferralAdminRejectsInputAndTransportBeforeMutation(t *testing.T) {
	f := referralHTTP(t, ident.Read|ident.Grant)
	cookies := f.login(t, "one", nil)
	path := "/api/referral/v1/agencies/" + strings.Repeat("b", 32) + "/accounts"
	for _, c := range []struct {
		name, body string
		edit       func(*http.Request)
		status     int
	}{
		{"csrf", createAccountBody, func(r *http.Request) { r.Header.Del("X-Referral-CSRF") }, 403},
		{"origin", createAccountBody, func(r *http.Request) { r.Header.Set("Origin", "https://wrong.fixture") }, 403},
		{"duplicate-origin", createAccountBody, func(r *http.Request) { r.Header.Add("Origin", referralFixtureOrigin) }, 403},
		{"duplicate-cookie", createAccountBody, func(r *http.Request) { r.AddCookie(cookies[referralCSRFCookie]) }, 403},
		{"no-key", createAccountBody, func(r *http.Request) { r.Header.Del("Idempotency-Key") }, 400},
		{"extra-field", strings.TrimSuffix(createAccountBody, "}") + `,"role":"admin"}`, nil, 400},
		{"duplicate-key", strings.TrimSuffix(createAccountBody, "}") + `,"login":"other"}`, nil, 400},
		{"folded-field", strings.Replace(createAccountBody, `"login"`, `"Login"`, 1), nil, 400},
		{"null-field", strings.Replace(createAccountBody, `"partner-one"`, `null`, 1), nil, 400},
		{"float-revision", strings.Replace(createAccountBody, `"1"`, `1.0`, 1), nil, 400},
		{"noncanonical-revision", strings.Replace(createAccountBody, `"1"`, `"01"`, 1), nil, 400},
		{"trailing-json", createAccountBody + `{}`, nil, 400},
		{"large", strings.Repeat("x", 4097), nil, 400},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := adminRequest(f, path, c.body, "bad-"+c.name, cookies, c.edit)
			if w.Code != c.status {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
	for _, query := range []string{"?limit=0", "?limit=101", "?limit=01", "?limit=", "?limit=1&limit=2", "?agency_id=other", "?after=not-a-key", "?x=%ZZ"} {
		t.Run(query, func(t *testing.T) {
			w := f.request("GET", path+query, "", cookies, nil)
			if w.Code != 400 {
				t.Fatal(w.Code)
			}
		})
	}
	w := f.request("GET", path, "", cookies, nil)
	if w.Code != 200 || len(jsonBody(t, w)["items"].([]any)) != 0 {
		t.Fatal("invalid request mutated accounts", w.Code, w.Body.String())
	}
}
func TestReferralAdminErrorRedactionAndOffMenu(t *testing.T) {
	for _, e := range []error{store.ErrCommitUnknown, errors.New("secret password SQL and file path")} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		referralFailure(c, e)
		if w.Code != 503 || strings.Contains(w.Body.String(), "secret password") {
			t.Fatal(w.Body.String())
		}
	}
	for _, enabled := range []bool{false, true} {
		m := &Monitor{}
		if enabled {
			m.referralAuth = &referralAuth{}
		}
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		m.servePage(c)
		if strings.Contains(w.Body.String(), `data-tab="referral"`) != enabled {
			t.Fatal("menu default changed")
		}
		if enabled {
			body := w.Body.String()
			if strings.Count(body, `data-tab="referral"`) != 2 || !strings.Contains(body, `id="tab-referral"`) || !strings.Contains(body, `src="/referral/management.js"`) {
				t.Fatal("desktop/mobile referral navigation missing")
			}
			for _, nav := range []string{`<nav class="tabs monitor-nav">`, `<nav class="tabs monitor-mobile-tabs"`} {
				start := strings.Index(body, nav)
				end := strings.Index(body[start:], `</nav>`)
				section := body[start : start+end]
				usage, link, channels := strings.Index(section, `data-tab="usage"`), strings.Index(section, `data-tab="referral"`), strings.Index(section, `data-tab="channels"`)
				if usage < 0 || link < usage || channels < link {
					t.Fatal("referral must follow usage and precede channels")
				}
			}
		}
	}
}
