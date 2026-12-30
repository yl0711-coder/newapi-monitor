package portal

import (
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"
)

func webFixture(t *testing.T) (http.Handler, *fakeAuth) {
	t.Helper()
	f := &fakeAuth{}
	h, e := NewWeb(f, WebConfig{Origin: "https://finance.example"})
	if e != nil {
		t.Fatal(e)
	}
	return h, f
}
func webRequest(h http.Handler, method, path, body string, edit func(*http.Request)) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "https://finance.example"+path, strings.NewReader(body))
	r.RemoteAddr = "192.0.2.2:1234"
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", "https://finance.example")
	r.Header.Set("X-CSRF-Token", sampleCSRF)
	r.AddCookie(&http.Cookie{Name: CSRFCookie, Value: sampleCSRF})
	if edit != nil {
		edit(r)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}
func TestWebOriginConfiguration(t *testing.T) {
	for _, o := range []string{"", "http://finance.example", "https://user@finance.example", "https://finance.example/", "https://finance.example?x=1", "https://finance.example?", "https://finance.example#x", "https://FINANCE.example"} {
		t.Run(o, func(t *testing.T) {
			if _, e := NewWeb(&fakeAuth{}, WebConfig{Origin: o}); e == nil {
				t.Fatal("invalid origin")
			}
		})
	}
	if _, e := NewWeb(&fakeAuth{}, WebConfig{Origin: "https://finance.example", TrustedProxies: []netip.Prefix{netip.MustParsePrefix("0.0.0.0/0")}}); e == nil {
		t.Fatal("trust all")
	}
}
func TestWebHostOriginCookieAndCSRFBoundaries(t *testing.T) {
	cases := []struct {
		name   string
		edit   func(*http.Request)
		status int
	}{
		{"wrong-host", func(r *http.Request) { r.Host = "monitor.example" }, 403},
		{"no-tls", func(r *http.Request) { r.TLS = nil }, 403},
		{"spoof-https", func(r *http.Request) { r.TLS = nil; r.Header.Set("X-Forwarded-Proto", "https") }, 403},
		{"no-origin", func(r *http.Request) { r.Header.Del("Origin") }, 403},
		{"cross-origin", func(r *http.Request) { r.Header.Set("Origin", "https://monitor.example") }, 403},
		{"double-origin", func(r *http.Request) { r.Header.Add("Origin", "https://finance.example") }, 403},
		{"no-csrf-header", func(r *http.Request) { r.Header.Del("X-CSRF-Token") }, 403},
		{"wrong-csrf-header", func(r *http.Request) { r.Header.Set("X-CSRF-Token", sampleToken) }, 403},
		{"double-csrf", func(r *http.Request) { r.Header.Add("X-CSRF-Token", sampleCSRF) }, 403},
		{"double-cookie", func(r *http.Request) { r.AddCookie(&http.Cookie{Name: CSRFCookie, Value: sampleCSRF}) }, 403},
		{"no-cookie", func(r *http.Request) { r.Header.Del("Cookie") }, 403},
		{"wrong-content-type", func(r *http.Request) { r.Header.Set("Content-Type", "text/plain") }, 400},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h, f := webFixture(t)
			w := webRequest(h, "POST", Prefix+"/auth/login", `{"login":"agent","password":"secret"}`, c.edit)
			if w.Code != c.status || f.calls != 0 || len(w.Result().Cookies()) != 0 {
				t.Fatal(w.Code, f.calls)
			}
		})
	}
}
func TestWebLoginCookiesNotResponseSecrets(t *testing.T) {
	h, f := webFixture(t)
	w := webRequest(h, "POST", Prefix+"/auth/login", `{"login":"agent","password":"secret"}`, nil)
	if w.Code != 200 || f.calls != 1 || w.Body.String() != `{"authenticated":true}`+"\n" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal(w.Code, w.Body.String())
	}
	jar := map[string]*http.Cookie{}
	for _, c := range w.Result().Cookies() {
		jar[c.Name] = c
		if !c.Secure || c.SameSite != http.SameSiteStrictMode || c.Path != "/" || c.Domain != "" || c.Expires.After(time.Now().Add(8*time.Hour)) {
			t.Fatal("unsafe cookie")
		}
	}
	if len(jar) != 2 || jar[SessionCookie] == nil || jar[SessionCookie].Value != sampleToken || !jar[SessionCookie].HttpOnly || jar[CSRFCookie].Value != sampleCSRF || jar[CSRFCookie].HttpOnly {
		t.Fatal("cookie contract")
	}
	w = webRequest(h, "GET", Prefix+"/me", "", func(r *http.Request) { r.AddCookie(jar[SessionCookie]) })
	if w.Code != 200 || f.lastToken != sampleToken {
		t.Fatal(w.Code)
	}
}
func TestWebStaleSessionClearButUnavailableRetained(t *testing.T) {
	for _, e := range []error{ErrUnauthenticated, ErrForbidden, ErrUnavailable, ErrUncertain} {
		t.Run(e.Error(), func(t *testing.T) {
			h, f := webFixture(t)
			f.err = e
			w := webRequest(h, "GET", Prefix+"/me", "", func(r *http.Request) { r.AddCookie(&http.Cookie{Name: SessionCookie, Value: sampleToken}) })
			cookies := w.Result().Cookies()
			if errors.Is(e, ErrUnauthenticated) || errors.Is(e, ErrForbidden) {
				if len(cookies) != 3 || cookies[0].Name != SessionCookie || cookies[0].MaxAge != -1 || !token(cookies[2].Value) {
					t.Fatal("stale login not repairable")
				}
			} else if len(cookies) != 0 {
				t.Fatal("outage destroyed session")
			}
		})
	}
}
func TestWebMutationsForwardOnlyOwnIdentity(t *testing.T) {
	for _, path := range []string{"/auth/logout", "/auth/password"} {
		t.Run(path, func(t *testing.T) {
			h, f := webFixture(t)
			body := `{}`
			if strings.HasSuffix(path, "password") {
				body = `{"old_password":"old","new_password":"new"}`
			}
			w := webRequest(h, "POST", Prefix+path, body, func(r *http.Request) {
				r.AddCookie(&http.Cookie{Name: SessionCookie, Value: sampleToken})
				r.Header.Set("X-Agency-ID", "other")
				r.Header.Set("Authorization", "Bearer other")
			})
			if w.Code != 200 || f.lastToken != sampleToken || f.lastCSRF != sampleCSRF || len(w.Result().Cookies()) != 2 {
				t.Fatal(w.Code)
			}
			f.err = ErrUncertain
			w = webRequest(h, "POST", Prefix+path, body, func(r *http.Request) { r.AddCookie(&http.Cookie{Name: SessionCookie, Value: sampleToken}) })
			if w.Code != 503 || len(w.Result().Cookies()) != 0 || !strings.Contains(w.Body.String(), "OUTCOME_UNKNOWN") {
				t.Fatal("false logout success", w.Code)
			}
		})
	}
}
func TestWebRoutesBodiesAndBudgets(t *testing.T) {
	cases := []struct {
		name, method, path, body string
		status                   int
	}{
		{"no-admin", "POST", "/api/referral/v1/agencies", `{}`, 404},
		{"no-business-yet", "GET", Prefix + "/me/earnings", "", 404},
		{"no-selector", "GET", Prefix + "/me?site=main", "", 400},
		{"encoded-route", "POST", Prefix + "/auth/%6cogin", `{}`, 400},
		{"no-double-key", "POST", Prefix + "/auth/login", `{"login":"x","login":"y","password":"z"}`, 400},
		{"large", "POST", Prefix + "/auth/login", strings.Repeat("x", 4097), 400},
		{"no-get-login", "GET", Prefix + "/auth/login", "", 405},
		{"no-post-me", "POST", Prefix + "/me", `{}`, 405},
		{"unauth-me", "GET", Prefix + "/me", "", 401},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h, f := webFixture(t)
			w := webRequest(h, c.method, c.path, c.body, nil)
			if w.Code != c.status || f.calls != 0 {
				t.Fatal(w.Code, f.calls)
			}
		})
	}
	h, f := webFixture(t)
	f.err = ErrUnauthenticated
	for i := 0; i < 6; i++ {
		w := webRequest(h, "POST", Prefix+"/auth/login", `{"login":"agent","password":"x"}`, nil)
		if i == 5 && w.Code != 429 {
			t.Fatal(w.Code)
		}
	}
	if f.calls != 5 {
		t.Fatal(f.calls)
	}
	f.err = nil
	w := webRequest(h, "POST", Prefix+"/auth/logout", `{}`, func(r *http.Request) { r.AddCookie(&http.Cookie{Name: SessionCookie, Value: sampleToken}) })
	if w.Code != 200 {
		t.Fatal("logout budget", w.Code)
	}
}
func TestWebStaticAndTrustedProxy(t *testing.T) {
	h, _ := webFixture(t)
	w := webRequest(h, "GET", "/", "", func(r *http.Request) { r.Header.Del("Cookie") })
	if w.Code != 200 || len(w.Result().Cookies()) != 1 || !token(w.Result().Cookies()[0].Value) || strings.Contains(w.Body.String(), "localStorage") || w.Header().Get("Referrer-Policy") != "no-referrer" {
		t.Fatal("static entry")
	}
	w = webRequest(h, "GET", "/portal.js", "", nil)
	if w.Code != 200 || strings.Contains(w.Body.String(), sampleToken) || strings.Contains(w.Body.String(), "setInterval") {
		t.Fatal("script material/retry")
	}
	h, e := NewWeb(&fakeAuth{}, WebConfig{Origin: "https://finance.example", TrustedProxies: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}})
	if e != nil {
		t.Fatal(e)
	}
	w = webRequest(h, "GET", "/", "", func(r *http.Request) {
		r.TLS = nil
		r.RemoteAddr = "127.0.0.1:3000"
		r.Header.Set("X-Forwarded-Proto", "https")
	})
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
	w = webRequest(h, "GET", "/", "", func(r *http.Request) { r.TLS = &tls.ConnectionState{}; r.Host = "finance.example.evil" })
	if w.Code != 403 {
		t.Fatal(w.Code)
	}
}

func TestLoginLimitsCountFailuresPerRealAddress(t *testing.T) {
	f := &fakeAuth{}
	h, e := NewWeb(f, WebConfig{Origin: "https://finance.example", TrustedProxies: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}})
	if e != nil {
		t.Fatal(e)
	}
	login := func(forwarded, account string) int {
		return webRequest(h, "POST", Prefix+"/auth/login", `{"login":"`+account+`","password":"x"}`, func(r *http.Request) {
			r.TLS = nil
			r.RemoteAddr = "127.0.0.1:3000"
			r.Header.Set("X-Forwarded-Proto", "https")
			r.Header.Set("X-Forwarded-For", forwarded)
		}).Code
	}
	for i := 0; i < 30; i++ {
		if code := login("198.51.100.7", "agent"); code != 200 {
			t.Fatal("successful sign-ins consumed the limit", i, code)
		}
	}
	f.err = ErrUnauthenticated
	for i := 0; i < 6; i++ { // The spoofed first hop must not provide fresh limits.
		if code := login("203.0.113."+string(rune('0'+i))+", 198.51.100.8", "agent"); (code == 429) != (i == 5) {
			t.Fatal(i, code)
		}
	}
	f.err = nil
	if code := login("198.51.100.7", "agent"); code != 200 {
		t.Fatal("another address locked the account owner out", code)
	}
	f.err = ErrUnauthenticated
	limited := false
	for i := 1; i <= 101; i++ {
		limited = login("192.0.2."+strconv.Itoa(i), "target") == 429
	}
	if !limited {
		t.Fatal("distributed guessing is unbounded")
	}
}

// A mistyped current password must not look like a sign-out: the session stays,
// while a refused session is cleared so that the browser can sign in again.
func TestWebPasswordMistakeKeepsSession(t *testing.T) {
	session := func(r *http.Request) { r.AddCookie(&http.Cookie{Name: SessionCookie, Value: sampleToken}) }
	body := `{"old_password":"old","new_password":"new"}`
	h, f := webFixture(t)
	f.err = ErrWrongPassword
	w := webRequest(h, "POST", Prefix+"/auth/password", body, session)
	if w.Code != 400 || len(w.Result().Cookies()) != 0 || !strings.Contains(w.Body.String(), "PASSWORD_WRONG") {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, e := range []error{ErrUnauthenticated, ErrForbidden} {
		h, f = webFixture(t)
		f.err = e
		w = webRequest(h, "POST", Prefix+"/auth/password", body, session)
		cookies := w.Result().Cookies()
		if len(cookies) != 3 || cookies[0].Name != SessionCookie || cookies[0].MaxAge != -1 || !token(cookies[2].Value) {
			t.Fatal("refused session traps the browser", w.Code, cookies)
		}
	}
	// Guessing the current password still counts against the limit.
	h, f = webFixture(t)
	f.err = ErrWrongPassword
	for i := 0; i < 20; i++ {
		webRequest(h, "POST", Prefix+"/auth/password", body, session)
	}
	if w = webRequest(h, "POST", Prefix+"/auth/password", body, session); w.Code != 429 {
		t.Fatal("password guessing is unlimited", w.Code)
	}
}
