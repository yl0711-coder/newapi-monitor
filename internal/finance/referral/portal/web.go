package portal

import (
	"crypto/rand"
	"crypto/subtle"
	_ "embed"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

const SessionCookie = "__Host-finance-session"
const CSRFCookie = "__Host-finance-csrf"

// WebConfig names one HTTPS origin. Forwarded HTTPS is accepted only from an
// explicitly trusted reverse-proxy address. The same rule applies to the client
// address used for limits: a direct browser cannot choose it.
type WebConfig struct {
	Origin         string
	TrustedProxies []netip.Prefix
	// LegacySections serves the earlier multi-section page and its interfaces for
	// local regression only. The formal page shows monthly summaries.
	LegacySections bool
}
type web struct {
	auth   Auth
	config WebConfig
	host   string
	rate   *limiter
}

func NewWeb(auth Auth, c WebConfig) (http.Handler, error) {
	u, e := url.Parse(c.Origin)
	if nilAuth(auth) || e != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" || u.RawPath != "" || u.Host != strings.ToLower(u.Host) || strings.ContainsAny(u.Host, "\r\n\\") {
		return nil, ErrInvalid
	}
	for _, p := range c.TrustedProxies {
		if !p.IsValid() || p.Bits() == 0 {
			return nil, ErrInvalid
		}
	}
	c.TrustedProxies = append([]netip.Prefix(nil), c.TrustedProxies...)
	return &web{auth: auth, config: c, host: u.Host, rate: newLimiter()}, nil
}
func remoteIP(r *http.Request) (netip.Addr, bool) {
	h, _, e := net.SplitHostPort(r.RemoteAddr)
	if e != nil {
		return netip.Addr{}, false
	}
	a, e := netip.ParseAddr(h)
	return a.Unmap(), e == nil
}

// clientIP walks X-Forwarded-For from the nearest hop and stops at the first
// address that is not one of our proxies. IPv6 clients are grouped by /64.
func (s *web) clientIP(r *http.Request) (string, bool) {
	a, ok := remoteIP(r)
	if !ok {
		return "", false
	}
	trusted := func(a netip.Addr) bool {
		for _, p := range s.config.TrustedProxies {
			if p.Contains(a) {
				return true
			}
		}
		return false
	}
	hops := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	for i := len(hops) - 1; i >= 0 && trusted(a); i-- {
		next, e := netip.ParseAddr(strings.TrimSpace(hops[i]))
		if e != nil {
			break
		}
		a = next.Unmap().WithZone("")
	}
	if a.Is6() {
		if p, e := a.Prefix(64); e == nil {
			return p.String(), true
		}
	}
	return a.String(), true
}
func (s *web) secure(r *http.Request) bool {
	if r.Host != s.host {
		return false
	}
	if r.TLS != nil {
		return true
	}
	a, ok := remoteIP(r)
	if !ok || len(r.Header.Values("X-Forwarded-Proto")) != 1 || r.Header.Get("X-Forwarded-Proto") != "https" {
		return false
	}
	for _, p := range s.config.TrustedProxies {
		if p.Contains(a) {
			return true
		}
	}
	return false
}
func cookie(r *http.Request, name string) string {
	var v string
	count := 0
	for _, c := range r.Cookies() {
		if c.Name == name {
			count++
			v = c.Value
		}
	}
	if count != 1 || !token(v) {
		return ""
	}
	return v
}
func setCookie(w http.ResponseWriter, name, value string, expires time.Time, httpOnly bool) {
	http.SetCookie(w, &http.Cookie{Name: name, Value: value, Path: "/", Secure: true, HttpOnly: httpOnly, SameSite: http.SameSiteStrictMode, Expires: expires})
}
func clearCookies(w http.ResponseWriter) {
	for _, name := range []string{SessionCookie, CSRFCookie} {
		http.SetCookie(w, &http.Cookie{Name: name, Path: "/", Secure: true, HttpOnly: name == SessionCookie, SameSite: http.SameSiteStrictMode, MaxAge: -1, Expires: time.Unix(1, 0)})
	}
}
func resetBrowserSession(w http.ResponseWriter) error {
	var b [32]byte
	if _, e := rand.Read(b[:]); e != nil {
		return ErrUnavailable
	}
	clearCookies(w)
	setCookie(w, CSRFCookie, hex.EncodeToString(b[:]), time.Now().Add(15*time.Minute), false)
	return nil
}
func csrfValid(r *http.Request) bool {
	c := cookie(r, CSRFCookie)
	v := r.Header.Get("X-CSRF-Token")
	return c != "" && token(v) && len(r.Header.Values("X-CSRF-Token")) == 1 && subtle.ConstantTimeCompare([]byte(c), []byte(v)) == 1
}
func (s *web) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; connect-src 'self'; style-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
	w.Header().Set("Strict-Transport-Security", "max-age=31536000")
	if !s.secure(r) {
		writeError(w, ErrForbidden)
		return
	}
	if r.URL.EscapedPath() != r.URL.Path {
		writeError(w, ErrInvalid)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, Prefix)
	if r.URL.Path == Prefix+path && businessPath(path) {
		s.business(w, r, path)
		return
	}
	if r.URL.RawQuery != "" || r.URL.ForceQuery {
		writeError(w, ErrInvalid)
		return
	}
	if (r.URL.Path == "/" || r.URL.Path == "/portal.js" || r.URL.Path == "/portal.css") && r.Method == "GET" {
		s.page(w, r)
		return
	}
	path = strings.TrimPrefix(r.URL.Path, Prefix)
	if r.URL.Path != Prefix+path || (path != "/me" && path != "/auth/activate" && path != "/auth/login" && path != "/auth/logout" && path != "/auth/password") {
		http.NotFound(w, r)
		return
	}
	if path == "/me" {
		s.me(w, r)
		return
	}
	if r.Method != "POST" {
		w.WriteHeader(405)
		return
	}
	if len(r.Header.Values("Origin")) != 1 || r.Header.Get("Origin") != s.config.Origin || !csrfValid(r) {
		writeError(w, ErrForbidden)
		return
	}
	if r.Header.Get("Content-Type") != "application/json" {
		writeError(w, ErrInvalid)
		return
	}
	s.command(w, r, path)
}

func (s *web) business(w http.ResponseWriter, r *http.Request, path string) {
	if !s.config.LegacySections && path != "/me/months" && path != "/me/totals" && path != "/me/earnings" {
		http.NotFound(w, r)
		return
	}
	business, ok := s.auth.(Business)
	if !ok {
		http.NotFound(w, r)
		return
	}
	q, e := businessQuery(path, r.URL.RawQuery, r.URL.ForceQuery)
	if e != nil {
		writeError(w, e)
		return
	}
	if r.Method != "GET" {
		w.WriteHeader(405)
		return
	}
	session := cookie(r, SessionCookie)
	if session == "" {
		writeError(w, ErrUnauthenticated)
		return
	}
	var out any
	if path == "/me/months" {
		out, e = business.Months(r.Context(), session)
	} else if path == "/me/totals" {
		out, e = business.Totals(r.Context(), session)
	} else {
		out, e = business.Customers(r.Context(), session, businessPurpose(path), q)
	}
	if e != nil {
		if errors.Is(e, ErrUnauthenticated) || errors.Is(e, ErrForbidden) {
			if err := resetBrowserSession(w); err != nil {
				writeError(w, err)
				return
			}
		}
		writeError(w, e)
		return
	}
	writeJSON(w, 200, out)
}
func (s *web) page(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/portal.css" {
		w.Header().Set("Content-Type", "text/css; charset=utf-8")
		css := demoStylesheet
		if s.config.LegacySections {
			css = stylesheet
		}
		_, _ = w.Write([]byte(css))
		return
	}
	if r.URL.Path == "/portal.js" {
		w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
		_, _ = w.Write([]byte(script))
		return
	}
	if cookie(r, CSRFCookie) == "" {
		var b [32]byte
		if _, e := rand.Read(b[:]); e != nil {
			writeError(w, ErrUnavailable)
			return
		}
		setCookie(w, CSRFCookie, hex.EncodeToString(b[:]), time.Now().Add(15*time.Minute), false)
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	html := demoPage
	if s.config.LegacySections {
		html = page
	}
	_, _ = w.Write([]byte(html))
}
func (s *web) me(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		w.WriteHeader(405)
		return
	}
	session := cookie(r, SessionCookie)
	if session == "" {
		writeError(w, ErrUnauthenticated)
		return
	}
	out, e := s.auth.Me(r.Context(), session)
	if e != nil {
		// A reset/revoked session must not trap this browser behind a stale
		// Cookie until its old 8h expiry. Infrastructure failure is different:
		// retain the browser credentials and do not pretend to log it out.
		if errors.Is(e, ErrUnauthenticated) || errors.Is(e, ErrForbidden) {
			if err := resetBrowserSession(w); err != nil {
				writeError(w, err)
				return
			}
		}
		writeError(w, e)
		return
	}
	writeJSON(w, 200, out)
}
func (s *web) login(w http.ResponseWriter, r *http.Request, b []byte, ip string, reserve func(string, int) bool) (any, error) {
	var in Login
	if e := decodeFlat(b, &in, "login", "password"); e != nil {
		return nil, e
	}
	// Do not silently orphan/replace the browser's existing session.
	if cookie(r, SessionCookie) != "" {
		return nil, ErrForbidden
	}
	if len(in.Login) > 64 || len(in.Password) > 1024 {
		return nil, ErrInvalid
	}
	// One address gets five wrong passwords per account. The wider account limit
	// stops guessing spread over many addresses.
	name := strings.ToLower(strings.TrimSpace(in.Login))
	if !reserve("login:"+ip+" "+name, 5) || !reserve("account:"+name, 100) {
		return nil, ErrBusy
	}
	session, e := s.auth.Login(r.Context(), in)
	if e != nil {
		return nil, e
	}
	if !token(session.Token) || !token(session.CSRF) || session.Token == session.CSRF || session.ExpiresAt <= time.Now().Unix() || session.ExpiresAt > time.Now().Add(8*time.Hour).Unix()+1 {
		return nil, ErrUncertain
	}
	expires := time.Unix(session.ExpiresAt, 0)
	setCookie(w, SessionCookie, session.Token, expires, true)
	setCookie(w, CSRFCookie, session.CSRF, expires, false)
	return Me{true}, nil
}
func (s *web) command(w http.ResponseWriter, r *http.Request, path string) {
	// Reserve attempts first so parallel guesses cannot pass together, then give
	// them back unless this was a rejected credential.
	ip, ok := s.clientIP(r)
	reserved := []string{}
	reserve := func(key string, n int) bool {
		if !s.rate.allow(key, n) {
			return false
		}
		reserved = append(reserved, key)
		return true
	}
	if !ok || path != "/auth/logout" && !reserve("peer:"+ip, 20) {
		writeError(w, ErrBusy)
		return
	}
	b, e := readBody(r.Body, 4096)
	if e != nil {
		writeError(w, e)
		return
	}
	var out any = struct{}{}
	switch path {
	case "/auth/login":
		out, e = s.login(w, r, b, ip, reserve)
	case "/auth/activate":
		var in Activation
		e = decodeFlat(b, &in, "token", "password")
		if e == nil {
			e = s.auth.Activate(r.Context(), in)
		}
	case "/auth/logout", "/auth/password":
		session := cookie(r, SessionCookie)
		if session == "" {
			e = ErrUnauthenticated
		} else if path == "/auth/logout" {
			e = decodeFlat(b, &struct{}{})
			if e == nil {
				e = s.auth.Logout(r.Context(), session, cookie(r, CSRFCookie))
			}
		} else {
			var in Password
			e = decodeFlat(b, &in, "old_password", "new_password")
			if e == nil {
				e = s.auth.Password(r.Context(), session, cookie(r, CSRFCookie), in)
			}
		}
		if e == nil {
			clearCookies(w)
		}
	}
	// The session itself was refused: let this browser sign in again. A wrong
	// current password is a different error and keeps the session.
	if (path == "/auth/password" || path == "/auth/logout") && (errors.Is(e, ErrUnauthenticated) || errors.Is(e, ErrForbidden)) {
		if err := resetBrowserSession(w); err != nil {
			writeError(w, err)
			return
		}
	}
	if !errors.Is(e, ErrUnauthenticated) && !errors.Is(e, ErrWrongPassword) && !errors.Is(e, ErrInvalid) && !errors.Is(e, ErrForbidden) {
		for _, key := range reserved {
			s.rate.refund(key)
		}
	}
	if e != nil {
		writeError(w, e)
		return
	}
	writeJSON(w, 200, out)
}

//go:embed portal.html
var page string

//go:embed portal.js
var script string

//go:embed portal.css
var stylesheet string

//go:embed demo.html
var demoPage string

//go:embed demo.css
var demoStylesheet string
