package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

const referralFixtureOrigin = "https://monitor.fixture.invalid"

type referralAuthorityFixture struct {
	version atomic.Int64
	fail    atomic.Bool
	calls   atomic.Int64
}

func (a *referralAuthorityFixture) Qualify(_ context.Context, subject ident.Subject) (ident.Qualification, error) {
	a.calls.Add(1)
	if a.fail.Load() {
		return ident.Qualification{}, errors.New("synthetic authority unavailable")
	}
	return ident.Qualification{Subject: subject, Enabled: true, Role: 100, AuthVersion: a.version.Load()}, nil
}

type referralHTTPFixture struct {
	m            *Monitor
	router       *gin.Engine
	runtime      *referral.Runtime
	authority    *referralAuthorityFixture
	setupMandate string
	directory    string
}

func referralHTTP(t *testing.T, caps ...ident.Capability) *referralHTTPFixture {
	return referralHTTPWithSetup(t, false, caps...)
}
func referralHTTPWithSetup(t *testing.T, setup bool, caps ...ident.Capability) *referralHTTPFixture {
	t.Helper()
	gin.SetMode(gin.TestMode)
	opts := store.Options{Directory: filepath.Join(t.TempDir(), "referral"), Environment: "synthetic"}
	id, e := store.Initialize(t.Context(), opts)
	if e != nil {
		t.Fatal(e)
	}
	opts.DatabaseID = id.DatabaseID
	s, e := store.Open(t.Context(), opts)
	if e != nil {
		t.Fatal(e)
	}
	now := time.Now().Unix()
	capability := ident.Read | ident.Manage
	var agencies []string
	if len(caps) > 0 {
		capability = caps[0]
	}
	if len(caps) > 0 && !setup {
		agencies = []string{strings.Repeat("b", 32)}
		_, e = s.Execute(t.Context(), store.Command{Actor: "fixture", Action: "fixture.directory", Key: "first", RequestDigest: ident.Digest("synthetic-agencies"), Reason: "local HTTP fixture"}, func(c *sql.Conn) (string, error) {
			for _, id := range []string{strings.Repeat("b", 32), strings.Repeat("d", 32)} {
				if _, e := c.ExecContext(t.Context(), "INSERT INTO ref_agency VALUES(?,'synthetic agency',1,1)", id); e != nil {
					return "", e
				}
			}
			return "agencies", nil
		})
		if e != nil {
			t.Fatal(e)
		}
	}
	entries := []store.StaffBootstrapEntry{
		{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 101}, PersonID: "person-one", Capabilities: capability, Agencies: agencies, ValidFrom: now - 1, ValidUntil: now + 86400},
		{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 102}, PersonID: "person-two", Capabilities: ident.Read, ValidFrom: now - 1, ValidUntil: now + 86400},
	}
	if len(caps) > 1 {
		entries[1].Capabilities = caps[1]
		entries[1].Agencies = agencies
	}
	if len(caps) > 2 {
		entries = append(entries, store.StaffBootstrapEntry{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 103}, PersonID: "person-three", Capabilities: caps[2], Agencies: agencies, ValidFrom: now - 1, ValidUntil: now + 86400})
	}
	_, e = s.BootstrapStaff(t.Context(), "offline-operator", "first", "approved fixture", store.StaffBootstrap{ApprovalRef: "signed-roster", ApprovedBy: "different-owner", Entries: entries})
	if e != nil {
		t.Fatal(e)
	}
	setupMandate := ""
	if setup {
		r, e := s.Recovery(t.Context())
		if e != nil {
			t.Fatal(e)
		}
		members := make([]store.SetupMember, 0, len(entries))
		for _, p := range entries {
			members = append(members, store.SetupMember{Subject: p.Subject, PersonID: p.PersonID, Actions: p.Capabilities})
		}
		out, e := s.InstallSetupMandate(t.Context(), "offline-operator", "setup-mandate", "approved synthetic mandate", store.SetupMandate{DatabaseID: opts.DatabaseID, Environment: "synthetic", RecoveryID: r.Incarnation, ApprovalRef: "setup-approved", ApprovedBy: "different-owner", SiteID: "main", SourceEpoch: "e1", ValidFrom: now - 1, ValidUntil: now + 3600, MaxCases: 4, Members: members})
		if e != nil {
			t.Fatal(e)
		}
		setupMandate = out.Resource
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	runtime, e := referral.Open(t.Context(), referral.Config{Enabled: true, Store: opts})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	authority := &referralAuthorityFixture{}
	authority.version.Store(7)
	if e = runtime.ConfigureStaff(authority, "main", "e1"); e != nil {
		t.Fatal(e)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/user/login" {
			t.Error("unexpected authentication fallback")
			w.WriteHeader(404)
			return
		}
		var in struct{ Username, Password string }
		if e := json.NewDecoder(r.Body).Decode(&in); e != nil || in.Password != "synthetic-good" {
			_ = json.NewEncoder(w).Encode(map[string]any{"success": false, "message": "invalid fixture login"})
			return
		}
		id, version := 101, 7
		if in.Username == "two" {
			id = 102
		}
		if in.Username == "three" {
			id = 103
		}
		if in.Username == "legacy" {
			version = 0
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]any{"user": map[string]any{
			"id": id, "auth_version": version, "role": 100, "display_name": "same display name", "username": in.Username,
		}}})
	}))
	t.Cleanup(upstream.Close)
	m := &Monitor{cfg: Settings{NewAPIBaseURL: upstream.URL, SessionSecret: "synthetic-only-session-key", TrustedProxies: []string{"10.0.0.2/32"}}}
	if e = m.ConfigureReferralAuth(runtime, referralFixtureOrigin); e != nil {
		t.Fatal(e)
	}
	r := gin.New()
	m.RegisterRoutes(r)
	r.GET("/legacy-protected", m.requireRole(roleRoot), func(c *gin.Context) { c.JSON(200, gin.H{"ok": true}) })
	return &referralHTTPFixture{m: m, router: r, runtime: runtime, authority: authority, setupMandate: setupMandate, directory: opts.Directory}
}

func (f *referralHTTPFixture) request(method, path, body string, cookies map[string]*http.Cookie, mutate func(*http.Request)) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, referralFixtureOrigin+path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json")
	if method == http.MethodPost {
		r.Header.Set("Origin", referralFixtureOrigin)
	}
	for _, cookie := range cookies {
		r.AddCookie(cookie)
	}
	if mutate != nil {
		mutate(r)
	}
	w := httptest.NewRecorder()
	f.router.ServeHTTP(w, r)
	return w
}

func (f *referralHTTPFixture) login(t *testing.T, username string, old map[string]*http.Cookie) map[string]*http.Cookie {
	t.Helper()
	w := f.request("POST", "/login", `{"username":"`+username+`","password":"synthetic-good"}`, old, nil)
	if w.Code != 200 {
		t.Fatal("fixture login status", w.Code)
	}
	defer w.Result().Body.Close()
	cookies := map[string]*http.Cookie{}
	for _, cookie := range w.Result().Cookies() {
		if cookie.MaxAge >= 0 {
			cookies[cookie.Name] = cookie
		}
	}
	return cookies
}

func TestReferralHTTPStableIdentityUniqueLoginAndCookieIsolation(t *testing.T) {
	f := referralHTTP(t)
	one, two := f.login(t, "one", nil), f.login(t, "two", nil)
	for _, cookies := range []map[string]*http.Cookie{one, two} {
		if cookies[referralStaffCookie] == nil || cookies[referralCSRFCookie] == nil {
			t.Fatal("financial session not issued")
		}
		cookie := cookies[referralStaffCookie]
		if !cookie.Secure || !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode || cookie.Domain != "" || cookie.Path != "/" {
			t.Fatal("financial cookie isolation")
		}
		if w := f.request("GET", "/api/referral/v1/session", "", cookies, nil); w.Code != 200 || strings.Contains(w.Body.String(), "person-") {
			t.Fatal("authenticated session response", w.Code)
		}
	}
	if one[sessionCookie].Value == two[sessionCookie].Value {
		t.Fatal("same display names shared a login instance")
	}
	swapped := map[string]*http.Cookie{sessionCookie: one[sessionCookie], referralStaffCookie: two[referralStaffCookie]}
	if w := f.request("GET", "/api/referral/v1/session", "", swapped, nil); w.Code != 403 {
		t.Fatal("cross login binding", w.Code)
	}
	old := &http.Cookie{Name: sessionCookie, Value: f.m.signSession("same display name", 100, time.Now().Unix())}
	if w := f.request("GET", "/api/referral/v1/session", "", map[string]*http.Cookie{sessionCookie: old, referralStaffCookie: one[referralStaffCookie]}, nil); w.Code != 403 {
		t.Fatal("legacy cookie bound by display name", w.Code)
	}
	three := f.login(t, "one", one)
	if three[sessionCookie].Value == one[sessionCookie].Value {
		t.Fatal("relogin reused monitor instance")
	}
	if w := f.request("GET", "/api/referral/v1/session", "", one, nil); w.Code != 403 {
		t.Fatal("relogin left previous financial session", w.Code)
	}
}

func TestReferralHTTPCredentialVersionMissingAndSourceFailureDoNotBreakMonitor(t *testing.T) {
	f := referralHTTP(t)
	before := f.authority.calls.Load()
	legacy := f.login(t, "legacy", nil)
	if legacy[sessionCookie] == nil || legacy[referralStaffCookie] != nil || f.authority.calls.Load() != before {
		t.Fatal("missing credential version filled from source")
	}
	if w := f.request("GET", "/legacy-protected", "", legacy, nil); w.Code != 200 {
		t.Fatal("legacy Monitor login changed", w.Code)
	}
	valid := f.login(t, "one", nil)
	f.authority.version.Store(8)
	if w := f.request("GET", "/api/referral/v1/session", "", valid, nil); w.Code != 403 {
		t.Fatal("source revocation ignored", w.Code)
	}
	f.authority.version.Store(7)
	if w := f.request("GET", "/api/referral/v1/session", "", valid, nil); w.Code != 403 {
		t.Fatal("confirmed revocation revived old session", w.Code)
	}
	valid = f.login(t, "one", valid)
	f.authority.fail.Store(true)
	if w := f.request("GET", "/api/referral/v1/session", "", valid, nil); w.Code != 503 || strings.Contains(w.Body.String(), "synthetic") {
		t.Fatal("authority failure classification", w.Code)
	}
	if w := f.request("GET", "/legacy-protected", "", valid, nil); w.Code != 200 {
		t.Fatal("source outage broke original Monitor", w.Code)
	}
	f.authority.fail.Store(false)
	if w := f.request("GET", "/api/referral/v1/session", "", valid, nil); w.Code != 200 {
		t.Fatal("temporary source outage revoked fresh session", w.Code)
	}
}

func TestReferralHTTPOriginProxyAndCSRFGuards(t *testing.T) {
	f := referralHTTP(t)
	body := `{"username":"one","password":"synthetic-good"}`
	if w := f.request("POST", "/login", body, nil, func(r *http.Request) { r.Header.Set("Origin", "https://other.invalid") }); w.Code != 403 {
		t.Fatal("cross-site login accepted", w.Code)
	}
	// Other addresses keep the original Monitor login, but never receive an
	// agency management session.
	for name, mutate := range map[string]func(*http.Request){
		"no origin":  func(r *http.Request) { r.Header.Del("Origin") },
		"other host": func(r *http.Request) { r.Host = "other.invalid"; r.Header.Set("Origin", "https://other.invalid") },
		"untrusted proxy": func(r *http.Request) {
			r.TLS = nil
			r.RemoteAddr = "10.0.0.3:1234"
			r.Header.Set("X-Forwarded-Proto", "https")
		},
	} {
		w := f.request("POST", "/login", body, nil, mutate)
		if w.Code != 200 {
			t.Fatal(name, "blocked ordinary Monitor login", w.Code)
		}
		for _, cookie := range w.Result().Cookies() {
			if cookie.Name == referralStaffCookie && cookie.MaxAge >= 0 {
				t.Fatal(name, "issued an agency session")
			}
		}
	}
	cookies := f.login(t, "one", nil)
	if w := f.request("GET", "/logout", "", cookies, nil); w.Code != 200 || !strings.Contains(w.Body.String(), "确认退出") {
		t.Fatal("logout confirmation", w.Code)
	}
	if w := f.request("GET", "/api/referral/v1/session", "", cookies, nil); w.Code != 200 {
		t.Fatal("GET logout mutated session", w.Code)
	}
	if w := f.request("POST", "/logout", "", cookies, nil); w.Code != 403 {
		t.Fatal("logout without csrf", w.Code)
	}
	if w := f.request("POST", "/logout", "", cookies, func(r *http.Request) { r.Header.Set("X-Referral-CSRF", cookies[referralCSRFCookie].Value) }); w.Code != 200 {
		t.Fatal("logout", w.Code)
	}
	if w := f.request("GET", "/api/referral/v1/session", "", cookies, nil); w.Code != 403 {
		t.Fatal("logout did not revoke persisted session", w.Code)
	}
	if w := f.request("POST", "/logout", "", cookies, func(r *http.Request) { r.Header.Set("X-Referral-CSRF", cookies[referralCSRFCookie].Value) }); w.Code != 200 {
		t.Fatal("completed logout replay", w.Code)
	}
	if w := f.request("POST", "/login", `{"username":"one","password":"synthetic-good"}`, nil, func(r *http.Request) {
		r.TLS = nil
		r.RemoteAddr = "10.0.0.2:1234"
		r.Header.Set("X-Forwarded-Proto", "https")
	}); w.Code != 200 {
		t.Fatal("explicit trusted TLS proxy rejected", w.Code)
	}
}

func TestReferralHTTPRejectsLocalAuthBypass(t *testing.T) {
	f := referralHTTP(t)
	m := &Monitor{cfg: Settings{LocalAuthBypass: true}}
	if e := m.ConfigureReferralAuth(f.runtime, referralFixtureOrigin); e == nil {
		t.Fatal("local bypass admitted to financial auth")
	}
	for _, cfg := range []Settings{{TrustedProxies: []string{"0.0.0.0/0"}}, {TrustedProxies: []string{"::/0"}}} {
		m = &Monitor{cfg: cfg}
		if e := m.ConfigureReferralAuth(f.runtime, referralFixtureOrigin); e == nil {
			t.Fatal("all-network proxy trust accepted")
		}
	}
}

func TestReferralHTTPOptionalMetadataDoesNotBreakLegacyLogin(t *testing.T) {
	for _, sample := range []struct {
		name, id, version string
		accepted          bool
	}{
		{"integer", "101", "7", true},
		{"string", "\"101\"", "\"7\"", true},
		{"object", "[]", "{}", false},
		{"exponent", "1.01e2", "7", false},
		{"overflow", "9223372036854775808", "7", false},
	} {
		t.Run(sample.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"success":true,"data":{"username":"legacy","role":100,"id":` + sample.id + `,"auth_version":` + sample.version + `}}`))
			}))
			defer srv.Close()
			m := &Monitor{cfg: Settings{NewAPIBaseURL: srv.URL}}
			if role, name, e := m.newapiAuth("legacy", "synthetic"); e != nil || role != 100 || name != "legacy" {
				t.Fatal("optional finance fields broke old login", e)
			}
			observed := trustedLoginIdentity{999, 999}
			if role, _, e := m.newapiAuthObserved(t.Context(), "legacy", "synthetic", &observed); e != nil || role != 100 {
				t.Fatal(e)
			}
			if sample.accepted {
				if observed.ID != 101 || observed.Version != 7 {
					t.Fatal("exact credential metadata lost")
				}
			} else if observed != (trustedLoginIdentity{}) {
				t.Fatal("invalid metadata bound a finance identity")
			}
		})
	}
}

// endAgencySessions puts the stored sessions into the past, as if the browser
// had been open for more than eight hours.
func (f *referralHTTPFixture) endAgencySessions(t *testing.T) {
	t.Helper()
	db := f.referralDB(t)
	var trigger string
	if e := db.QueryRow("SELECT sql FROM sqlite_master WHERE name='ref_session_issued_immutable'").Scan(&trigger); e != nil {
		t.Fatal(e)
	}
	now := time.Now().Unix()
	for _, q := range []string{"DROP TRIGGER ref_session_issued_immutable", "UPDATE ref_session SET issued_at=issued_at-30000,expires_at=expires_at-30000", trigger} {
		if _, e := db.Exec(q); e != nil {
			t.Fatal(e)
		}
	}
	var running int
	if e := db.QueryRow("SELECT count(*) FROM ref_session WHERE expires_at>?", now).Scan(&running); e != nil || running != 0 {
		t.Fatal("sessions still running", running, e)
	}
}

func (f *referralHTTPFixture) referralDB(t *testing.T) *sql.DB {
	t.Helper()
	db, e := sql.Open("sqlite", filepath.Join(f.directory, "referral.sqlite")+"?_pragma=busy_timeout(5000)")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}
