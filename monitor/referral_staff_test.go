package monitor

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func staffRows(t *testing.T, f *referralHTTPFixture, cookies map[string]*http.Cookie, mode string) []any {
	t.Helper()
	w := f.request("GET", "/api/referral/v1/staff-directory/"+mode, "", cookies, nil)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	return jsonBody(t, w)["items"].([]any)
}
func staffID(t *testing.T, rows []any, uid string) string {
	t.Helper()
	for _, row := range rows {
		p := row.(map[string]any)
		if p["user_id"] == uid {
			return p["id"].(string)
		}
	}
	t.Fatal("missing staff", uid)
	return ""
}
func staffGrantBody(t *testing.T) string {
	t.Helper()
	now := time.Now().Unix()
	body := map[string]string{"reason": "approved synthetic grant", "evidence_ref": "signed-synthetic-decision", "expected_grant": "1", "expected_credential": "1", "enabled": "true", "capabilities": strconv.FormatUint(uint64(ident.Read|ident.Prepare), 10), "agency_ids": strings.Repeat("b", 32), "valid_from": strconv.FormatInt(now-1, 10), "valid_until": strconv.FormatInt(now+3600, 10)}
	b, e := json.Marshal(body)
	if e != nil {
		t.Fatal(e)
	}
	return string(b)
}
func TestReferralStaffHTTPApproveSeparateApplyAndRevoke(t *testing.T) {
	f := referralHTTP(t, ident.Read|ident.Approve|ident.Grant, ident.Read|ident.Grant, ident.Read|ident.Manage)
	one, two, three := f.login(t, "one", nil), f.login(t, "two", nil), f.login(t, "three", nil)
	target := staffID(t, staffRows(t, f, one, "approve"), "103")
	path := "/api/referral/v1/staff/" + target + "/grants"
	body := staffGrantBody(t)
	w := adminRequest(f, path, body, "approve-third", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	approval := jsonBody(t, w)["approval_id"].(string)
	w = adminRequest(f, path, body, "approve-third", one, nil)
	if w.Code != 200 || jsonBody(t, w)["approval_id"] != approval {
		t.Fatal("replay", w.Body.String())
	}
	if _, e := f.runtime.CheckStaff(t.Context(), three[referralStaffCookie].Value, three[sessionCookie].Value, ident.Manage); e != nil {
		t.Fatal("approval must not apply", e)
	}
	w = f.request("GET", "/api/referral/v1/staff-grants/"+approval+"/grant", "", two, nil)
	v := jsonBody(t, w)
	if w.Code != 200 || v["target_id"] != target || v["state"] != "approved" || v["capabilities"] != "5" {
		t.Fatal(w.Code, w.Body.String())
	}
	apply := "/api/referral/v1/staff-grants/" + approval + "/apply"
	w = adminRequest(f, apply, `{"reason":"cannot execute own approval"}`, "self-apply", one, nil)
	if w.Code != 404 {
		t.Fatal("approver executed own", w.Code, w.Body.String())
	}
	w = adminRequest(f, apply, `{"reason":"independent execution"}`, "apply-third", two, nil)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	if _, e := f.runtime.CheckStaff(t.Context(), three[referralStaffCookie].Value, three[sessionCookie].Value, ident.Read); e == nil {
		t.Fatal("old session survived grant")
	}
	w = adminRequest(f, apply, `{"reason":"independent execution"}`, "apply-third", two, nil)
	if w.Code != 200 || jsonBody(t, w)["replayed"] != true {
		t.Fatal(w.Code, w.Body.String())
	}
	w = adminRequest(f, apply, `{"reason":"new key cannot double execute"}`, "second-apply-third", two, nil)
	if w.Code != 409 {
		t.Fatal(w.Code, w.Body.String())
	}
	three = f.login(t, "three", nil)
	if _, e := f.runtime.CheckStaff(t.Context(), three[referralStaffCookie].Value, three[sessionCookie].Value, ident.Prepare); e != nil {
		t.Fatal(e)
	}
	rows := staffRows(t, f, one, "approve")
	for _, raw := range rows {
		p := raw.(map[string]any)
		if p["id"] == target && (p["grant_revision"] != "2" || p["credential_revision"] != "2") {
			t.Fatal(p)
		}
	}
	body = strings.ReplaceAll(body, `"expected_grant":"1"`, `"expected_grant":"2"`)
	body = strings.ReplaceAll(body, `"expected_credential":"1"`, `"expected_credential":"2"`)
	w = adminRequest(f, path, body, "approve-revoke", one, nil)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	second := jsonBody(t, w)["approval_id"].(string)
	w = adminRequest(f, "/api/referral/v1/staff-grants/"+second+"/revoke", `{"reason":"withdrawn"}`, "revoke", one, nil)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	w = adminRequest(f, "/api/referral/v1/staff-grants/"+second+"/apply", `{"reason":"revoked must reject"}`, "apply-revoked", two, nil)
	if w.Code != 409 {
		t.Fatal(w.Code, w.Body.String())
	}
}
func TestReferralStaffHTTPRejectsScopeRolesInputAndSourceFailure(t *testing.T) {
	f := referralHTTP(t, ident.Read|ident.Approve|ident.Grant)
	one, two := f.login(t, "one", nil), f.login(t, "two", nil)
	rows := staffRows(t, f, one, "approve")
	if len(rows) != 1 {
		t.Fatal("empty scope staff exposed", rows)
	}
	target := rows[0].(map[string]any)["id"].(string)
	body := staffGrantBody(t)
	path := "/api/referral/v1/staff/" + target + "/grants"
	for _, c := range []struct {
		name, body string
		cookies    map[string]*http.Cookie
		edit       func(*http.Request)
		status     int
	}{
		{"self-grant", body, one, nil, 404}, {"reader", body, two, nil, 403},
		{"csrf", body, one, func(r *http.Request) { r.Header.Del("X-Referral-CSRF") }, 403},
		{"duplicate", strings.TrimSuffix(body, "}") + `,"reason":"other"}`, one, nil, 400},
		{"folded", strings.Replace(body, `"enabled"`, `"Enabled"`, 1), one, nil, 400},
		{"number", strings.Replace(body, `"true"`, `true`, 1), one, nil, 400},
		{"scope", strings.Replace(body, strings.Repeat("b", 32), strings.Repeat("d", 32), 1), one, nil, 404},
		{"unknown-field", strings.TrimSuffix(body, "}") + `,"role":"root"}`, one, nil, 400},
		{"exponent", strings.Replace(body, `"expected_grant":"1"`, `"expected_grant":"1e0"`, 1), one, nil, 400},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := adminRequest(f, path, c.body, "bad-"+c.name, c.cookies, c.edit)
			if w.Code != c.status {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
	for _, query := range []string{"?limit=0", "?limit=1&limit=2", "?scope=all", "?after=not-an-id"} {
		w := f.request("GET", "/api/referral/v1/staff-directory/approve"+query, "", one, nil)
		if w.Code != 400 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	w := f.request("GET", "/api/referral/v1/staff-directory/approve", "", two, nil)
	if w.Code != 403 {
		t.Fatal(w.Code, w.Body.String())
	}
	f.authority.fail.Store(true)
	w = f.request("GET", "/api/referral/v1/staff-directory/approve", "", one, nil)
	if w.Code != 503 {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestReferralStaffHTTPRejectsUncoveredScopeBeforeCreatingApproval(t *testing.T) {
	f := referralHTTP(t, ident.Read|ident.Approve|ident.Grant, ident.Read|ident.Grant, ident.Read|ident.Manage)
	one := f.login(t, "one", nil)
	target := staffID(t, staffRows(t, f, one, "approve"), "103")
	body := strings.Replace(staffGrantBody(t), strings.Repeat("b", 32), strings.Repeat("d", 32), 1)
	w := adminRequest(f, "/api/referral/v1/staff/"+target+"/grants", body, "uncovered-new-scope", one, nil)
	if w.Code != 404 {
		t.Fatal(w.Code, w.Body.String())
	}
	body = staffGrantBody(t)
	w = adminRequest(f, "/api/referral/v1/staff/"+target+"/grants", body, "uncovered-new-scope", one, nil)
	if w.Code != 201 {
		t.Fatal("denied attempt left a partial dedup/approval", w.Code, w.Body.String())
	}
}
