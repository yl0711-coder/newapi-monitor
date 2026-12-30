package portal

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

var sampleToken = strings.Repeat("a", 64)
var sampleCSRF = strings.Repeat("b", 64)

type fakeAuth struct {
	mu                  sync.Mutex
	calls               int
	err                 error
	lastToken, lastCSRF string
}

func (f *fakeAuth) called(session, csrf string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastToken, f.lastCSRF = session, csrf
	return f.err
}
func (f *fakeAuth) Activate(context.Context, Activation) error { return f.called("", "") }
func (f *fakeAuth) Login(context.Context, Login) (Session, error) {
	e := f.called("", "")
	return Session{sampleToken, sampleCSRF, time.Now().Add(time.Hour).Unix()}, e
}
func (f *fakeAuth) Logout(_ context.Context, s, c string) error               { return f.called(s, c) }
func (f *fakeAuth) Password(_ context.Context, s, c string, _ Password) error { return f.called(s, c) }
func (f *fakeAuth) Me(_ context.Context, s string) (Me, error) {
	e := f.called(s, "")
	return Me{true}, e
}

func TestStrictFlatProtocol(t *testing.T) {
	cases := []struct {
		name, body string
		valid      bool
	}{
		{"valid", `{"login":"agent","password":"secret"}`, true},
		{"duplicate", `{"login":"agent","login":"other","password":"secret"}`, false},
		{"folded", `{"Login":"agent","password":"secret"}`, false},
		{"extra", `{"login":"agent","password":"secret","agency_id":"x"}`, false},
		{"missing", `{"login":"agent"}`, false},
		{"null", `{"login":null,"password":"secret"}`, false},
		{"nested", `{"login":{},"password":"secret"}`, false},
		{"array-field", `{"login":[],"password":"secret"}`, false},
		{"array", `[]`, false}, {"root-null", `null`, false},
		{"trailing", `{"login":"agent","password":"secret"}{}`, false},
		{"number", `{"login":1,"password":"secret"}`, false},
		{"truncated", `{"login":"agent","password":`, false},
		{"whitespace", ` {"password":"secret", "login":"agent"} `, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var in Login
			e := decodeFlat([]byte(c.body), &in, "login", "password")
			if (e == nil) != c.valid {
				t.Fatal(e)
			}
		})
	}
	for _, v := range []string{"", strings.Repeat("a", 63), strings.Repeat("g", 64), strings.Repeat("A", 64), sampleToken + "\n"} {
		if token(v) {
			t.Fatal("accepted invalid token")
		}
	}
	if !token(sampleToken) {
		t.Fatal("valid token rejected")
	}
}

func coreRequest(h http.Handler, method, path, body string, modify func(*http.Request)) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "http://referral.core"+path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if modify != nil {
		modify(r)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}
func TestCoreOnlyFixedTypedRoutes(t *testing.T) {
	cases := []struct {
		name, method, path, body string
		status, calls            int
	}{
		{"login", "POST", Prefix + "/auth/login", `{"login":"agent","password":"secret"}`, 200, 1},
		{"activate", "POST", Prefix + "/auth/activate", `{"token":"` + sampleToken + `","password":"secret"}`, 200, 1},
		{"me-no-auth", "GET", Prefix + "/me", "", 401, 0},
		{"admin", "POST", "/api/referral/v1/agencies", `{}`, 404, 0},
		{"no-proxy", "POST", Prefix + "/proxy", `{"url":"https://unused.invalid"}`, 404, 0},
		{"unimplemented-data", "GET", Prefix + "/me/usage", "", 404, 0},
		{"selector", "GET", Prefix + "/me?agency_id=x", "", 400, 0},
		{"trailing-query", "GET", Prefix + "/me?", "", 400, 0},
		{"encoded-route", "POST", Prefix + "/auth/%6cogin", `{}`, 400, 0},
		{"get-login", "GET", Prefix + "/auth/login", "", 405, 0},
		{"post-me", "POST", Prefix + "/me", `{}`, 405, 0},
		{"body-limit", "POST", Prefix + "/auth/login", strings.Repeat("x", 4097), 400, 0},
		{"unknown-field", "POST", Prefix + "/auth/login", `{"login":"agent","password":"x","role":"admin"}`, 400, 0},
		{"password-no-session", "POST", Prefix + "/auth/password", `{}`, 401, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := &fakeAuth{}
			w := coreRequest(CoreHandler(f), c.method, c.path, c.body, nil)
			if w.Code != c.status || f.calls != c.calls {
				t.Fatal(w.Code, f.calls, w.Body.String())
			}
		})
	}
}
func TestCoreRejectsSpoofedHeadersAndChecksCSRF(t *testing.T) {
	for _, header := range []string{"X-Agency-ID", "X-User-ID", "X-Role", "X-Internal-Role"} {
		t.Run(header, func(t *testing.T) {
			f := &fakeAuth{}
			w := coreRequest(CoreHandler(f), "GET", Prefix+"/me", "", func(r *http.Request) { r.Header.Set(header, "1"); r.Header.Set("Authorization", "Bearer "+sampleToken) })
			if w.Code != 400 || f.calls != 0 {
				t.Fatal(w.Code)
			}
		})
	}
	for _, path := range []string{"/auth/password", "/auth/logout"} {
		t.Run(path, func(t *testing.T) {
			f := &fakeAuth{}
			h := CoreHandler(f)
			body := `{}`
			if strings.HasSuffix(path, "password") {
				body = `{"old_password":"old","new_password":"new"}`
			}
			w := coreRequest(h, "POST", Prefix+path, body, func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+sampleToken) })
			if w.Code != 403 || f.calls != 0 {
				t.Fatal(w.Code)
			}
			w = coreRequest(h, "POST", Prefix+path, body, func(r *http.Request) {
				r.Header.Set("Authorization", "Bearer "+sampleToken)
				r.Header.Set("X-Partner-CSRF", sampleCSRF)
			})
			if w.Code != 200 || f.calls != 1 || f.lastToken != sampleToken || f.lastCSRF != sampleCSRF {
				t.Fatal(w.Code)
			}
		})
	}
}
func TestCoreErrorRedactionAndLogoutBudget(t *testing.T) {
	for _, e := range []error{ErrInvalid, ErrUnauthenticated, ErrForbidden, ErrBusy, ErrUnavailable, ErrUncertain, errors.New("private SQL path and credential")} {
		t.Run(e.Error(), func(t *testing.T) {
			f := &fakeAuth{err: e}
			w := coreRequest(CoreHandler(f), "GET", Prefix+"/me", "", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+sampleToken) })
			status, code := statusError(e)
			if w.Code != status || !strings.Contains(w.Body.String(), code) || strings.Contains(w.Body.String(), "private") || strings.Contains(w.Body.String(), sampleToken) {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
	f := &fakeAuth{}
	h := CoreHandler(f)
	for i := 0; i < 601; i++ {
		w := coreRequest(h, "POST", Prefix+"/auth/login", `{"login":"agent","password":"x"}`, nil)
		if i == 600 && w.Code != 429 {
			t.Fatal(w.Code)
		}
	}
	w := coreRequest(h, "POST", Prefix+"/auth/logout", `{}`, func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer "+sampleToken)
		r.Header.Set("X-Partner-CSRF", sampleCSRF)
	})
	if w.Code != 200 {
		t.Fatal("logout blocked by login traffic", w.Code)
	}
}
func TestLimiterBoundedConcurrentAndExpiry(t *testing.T) {
	l := newLimiter()
	now := time.Now()
	l.now = func() time.Time { return now }
	var wg sync.WaitGroup
	var mu sync.Mutex
	accepted := 0
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if l.allow("same", 5) {
				mu.Lock()
				accepted++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if accepted != 5 {
		t.Fatal(accepted)
	}
	for i := 0; i < maxLimiterEntries; i++ {
		l.allow(string(rune(i+1)), 1)
	}
	if len(l.entries) != maxLimiterEntries || l.allow("extra", 1) {
		t.Fatal("unbounded limiter")
	}
	now = now.Add(6 * time.Minute)
	if !l.allow("extra", 1) || len(l.entries) > maxLimiterEntries {
		t.Fatal("expired slots not reclaimed")
	}
}

func TestMeHasNoUndisclosedFields(t *testing.T) {
	b, e := json.Marshal(Me{true})
	if e != nil || string(b) != `{"authenticated":true}` {
		t.Fatal(string(b), e)
	}
}

func TestNilCoreAndWebFailClosed(t *testing.T) {
	var absent *fakeAuth
	if _, e := NewWeb(absent, WebConfig{Origin: "https://finance.example"}); e == nil {
		t.Fatal("typed nil web auth")
	}
	w := coreRequest(CoreHandler(absent), "GET", Prefix+"/me", "", nil)
	if w.Code != 503 {
		t.Fatal(w.Code)
	}
}
