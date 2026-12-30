package monitor

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

const managementPath = "/api/referral/v1/management/agencies?month=2026-12"

func pageScript(r *http.Request) { r.Header.Set("Sec-Fetch-Dest", "empty") }

func only(in map[string]*http.Cookie, names ...string) map[string]*http.Cookie {
	out := map[string]*http.Cookie{}
	for _, n := range names {
		out[n] = in[n]
	}
	return out
}

func TestReferralAccessLastsAsLongAsMonitorLogin(t *testing.T) {
	f := referralHTTP(t)
	cookies := f.login(t, "one", nil)
	if w := f.request("GET", managementPath, "", cookies, pageScript); w.Code != 200 || len(w.Result().Cookies()) != 0 {
		t.Fatal("running session was replaced", w.Code, w.Body.String())
	}
	f.endAgencySessions(t)
	// The browser drops both agency cookies when they end.
	w := f.request("GET", managementPath, "", only(cookies, sessionCookie), pageScript)
	if w.Code != 200 {
		t.Fatal("valid Monitor login lost agency management", w.Code, w.Body.String())
	}
	renewed := only(cookies, sessionCookie)
	for _, c := range w.Result().Cookies() {
		renewed[c.Name] = c
	}
	if renewed[referralStaffCookie] == nil || renewed[referralCSRFCookie] == nil || !renewed[referralStaffCookie].HttpOnly {
		t.Fatal("renewed cookies missing")
	}
	monitorEnd := time.Now().Add(sessionTTL).Add(time.Minute)
	if renewed[referralStaffCookie].Expires.After(monitorEnd) {
		t.Fatal("agency access outlives the Monitor login")
	}
	if w = f.request("GET", managementPath, "", renewed, pageScript); w.Code != 200 || len(w.Result().Cookies()) != 0 {
		t.Fatal("renewed session unusable", w.Code)
	}
	// The renewed CSRF value belongs to the renewed session.
	if w = f.request("POST", "/logout", "", renewed, func(r *http.Request) { r.Header.Set("X-Referral-CSRF", renewed[referralCSRFCookie].Value) }); w.Code != 200 {
		t.Fatal("renewed CSRF refused", w.Code)
	}
	if w = f.request("GET", managementPath, "", only(cookies, sessionCookie), pageScript); w.Code != 403 {
		t.Fatal("signed-out login was renewed", w.Code)
	}
}

func TestReferralRenewalNeverWidensAccess(t *testing.T) {
	t.Run("not on the roster", func(t *testing.T) {
		f := referralHTTP(t)
		cookies := f.login(t, "three", nil)
		w := f.request("GET", managementPath, "", cookies, pageScript)
		if w.Code != 403 || !strings.Contains(w.Body.String(), "AUTH_REQUIRED") || len(w.Result().Cookies()) != 0 {
			t.Fatal("refused person", w.Code, w.Body.String())
		}
	})
	t.Run("signed out after the agency session ended", func(t *testing.T) {
		f := referralHTTP(t)
		cookies := f.login(t, "one", nil)
		f.endAgencySessions(t)
		monitorOnly := only(cookies, sessionCookie)
		if w := f.request("GET", "/logout", "", monitorOnly, nil); w.Code != 200 {
			t.Fatal(w.Code)
		}
		if w := f.request("GET", managementPath, "", monitorOnly, pageScript); w.Code != 403 {
			t.Fatal("signed-out login was renewed", w.Code)
		}
	})
	t.Run("new sign-in ends the previous login", func(t *testing.T) {
		f := referralHTTP(t)
		cookies := f.login(t, "one", nil)
		f.endAgencySessions(t)
		f.login(t, "one", only(cookies, sessionCookie))
		if w := f.request("GET", managementPath, "", only(cookies, sessionCookie), pageScript); w.Code != 403 {
			t.Fatal("replaced login was renewed", w.Code)
		}
	})
	t.Run("password or account changed", func(t *testing.T) {
		f := referralHTTP(t)
		cookies := f.login(t, "one", nil)
		f.endAgencySessions(t)
		f.authority.version.Store(8)
		for _, version := range []int64{8, 7} { // a later stale answer must not revive it
			f.authority.version.Store(version)
			if w := f.request("GET", managementPath, "", only(cookies, sessionCookie), pageScript); w.Code != 403 {
				t.Fatal("changed account was renewed", version, w.Code)
			}
		}
	})
	t.Run("grant changed", func(t *testing.T) {
		f := referralHTTP(t)
		cookies := f.login(t, "one", nil)
		f.endAgencySessions(t)
		if _, e := f.referralDB(t).Exec("UPDATE ref_staff SET credential_revision=credential_revision+1,enabled=0 WHERE user_id=101"); e != nil {
			t.Fatal(e)
		}
		if w := f.request("GET", managementPath, "", only(cookies, sessionCookie), pageScript); w.Code != 403 {
			t.Fatal("revoked grant was renewed", w.Code)
		}
	})
	t.Run("source unavailable is temporary", func(t *testing.T) {
		f := referralHTTP(t)
		cookies := f.login(t, "one", nil)
		f.endAgencySessions(t)
		f.authority.fail.Store(true)
		if w := f.request("GET", managementPath, "", only(cookies, sessionCookie), pageScript); w.Code != 503 {
			t.Fatal("outage classification", w.Code)
		}
		f.authority.fail.Store(false)
		if w := f.request("GET", managementPath, "", only(cookies, sessionCookie), pageScript); w.Code != 200 {
			t.Fatal("outage ended the access", w.Code)
		}
	})
	t.Run("write needs an existing session", func(t *testing.T) {
		f := referralHTTP(t)
		cookies := f.login(t, "one", nil)
		f.endAgencySessions(t)
		w := f.request("POST", "/api/referral/v1/management/agencies", `{}`, only(cookies, sessionCookie, referralCSRFCookie), func(r *http.Request) {
			r.Header.Set("X-Referral-CSRF", cookies[referralCSRFCookie].Value)
		})
		if w.Code == 200 || len(w.Result().Cookies()) != 0 {
			t.Fatal("write renewed a session", w.Code)
		}
	})
	t.Run("another login's cookie", func(t *testing.T) {
		f := referralHTTP(t)
		one, two := f.login(t, "one", nil), f.login(t, "two", nil)
		w := f.request("GET", managementPath, "", map[string]*http.Cookie{sessionCookie: one[sessionCookie], referralStaffCookie: two[referralStaffCookie]}, pageScript)
		if w.Code != 403 || len(w.Result().Cookies()) != 0 {
			t.Fatal("mixed cookies accepted", w.Code)
		}
	})
}

// A 401 reaching the browser makes it forget the access password of the site.
func TestPageScriptsNeverReceive401FromMonitorLogin(t *testing.T) {
	f := referralHTTP(t)
	w := f.request("GET", "/legacy-protected", "", nil, pageScript)
	if w.Code != 403 || w.Header().Get(loginRequiredHeader) != "required" || !strings.Contains(w.Body.String(), `"login_required":true`) {
		t.Fatal("expired login", w.Code, w.Header())
	}
	if w = f.request("GET", "/legacy-protected", "", nil, nil); w.Code != 401 {
		t.Fatal("other clients keep 401", w.Code)
	}
	if w = f.request("POST", "/login", `{"username":"one","password":"wrong"}`, nil, pageScript); w.Code != 403 {
		t.Fatal("wrong login password", w.Code)
	}
	for name, page := range map[string]string{"page": pageHTML, "alert": alertPageHTML} {
		wrap := strings.Index(page, "'X-Monitor-Login'")
		if first := strings.Index(page, "fetch('"); wrap < 0 || first >= 0 && first < wrap {
			t.Fatal(name, "does not restore the status before its first request")
		}
	}
}
