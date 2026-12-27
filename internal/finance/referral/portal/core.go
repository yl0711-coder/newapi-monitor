package portal

import (
	"net/http"
	"strings"
	"sync"
	"time"
)

type window struct {
	count int
	until time.Time
}
type limiter struct {
	mu      sync.Mutex
	entries map[string]window
	now     func() time.Time
}

// maxLimiterEntries bounds memory. Each address can only add a few keys.
const maxLimiterEntries = 16384

func newLimiter() *limiter { return &limiter{entries: make(map[string]window), now: time.Now} }
func (l *limiter) allow(key string, n int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	v := l.entries[key]
	if !now.Before(v.until) {
		if len(l.entries) >= maxLimiterEntries {
			for k, w := range l.entries {
				if !now.Before(w.until) {
					delete(l.entries, k)
				}
			}
			if len(l.entries) >= maxLimiterEntries {
				return false
			}
		}
		v = window{until: now.Add(5 * time.Minute)}
	}
	if v.count >= n {
		return false
	}
	v.count++
	l.entries[key] = v
	return true
}

// refund returns one reserved attempt after it turned out not to be a failure.
func (l *limiter) refund(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if v := l.entries[key]; v.count > 0 {
		v.count--
		l.entries[key] = v
	}
}

// CoreHandler must ONLY be served on Listen's peer-verified UDS. It is not
// mounted in Monitor's public HTTP mux. Business projections arrive in FA05.
func CoreHandler(auth Auth) http.Handler {
	rate := newLimiter()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if nilAuth(auth) {
			writeError(w, ErrUnavailable)
			return
		}
		if r.Host != "referral.core" || r.URL.EscapedPath() != r.URL.Path {
			writeError(w, ErrInvalid)
			return
		}
		for name := range r.Header {
			if strings.HasPrefix(name, "X-Internal-") || name == "X-Agency-Id" || name == "X-User-Id" || name == "X-Role" {
				writeError(w, ErrInvalid)
				return
			}
		}
		path := strings.TrimPrefix(r.URL.Path, Prefix)
		if r.URL.Path == Prefix+path && businessPath(path) {
			coreBusiness(w, r, auth, path)
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery {
			writeError(w, ErrInvalid)
			return
		}
		if r.URL.Path != Prefix+path || (path != "/me" && path != "/auth/activate" && path != "/auth/login" && path != "/auth/logout" && path != "/auth/password") {
			http.NotFound(w, r)
			return
		}
		if path == "/me" {
			if r.Method != "GET" {
				w.WriteHeader(405)
				return
			}
			if bearer(r) == "" {
				writeError(w, ErrUnauthenticated)
				return
			}
			out, e := auth.Me(r.Context(), bearer(r))
			if e != nil {
				writeError(w, e)
				return
			}
			writeJSON(w, 200, out)
			return
		}
		if r.Method != "POST" {
			w.WriteHeader(405)
			return
		}
		// Per-address and per-account limits are applied by the portal, which knows
		// the browser address. This is only an overall bound on password work.
		if path != "/auth/logout" && !rate.allow("auth", 600) {
			writeError(w, ErrBusy)
			return
		}
		if r.Header.Get("Content-Type") != "application/json" {
			writeError(w, ErrInvalid)
			return
		}
		b, e := readBody(r.Body, 4096)
		if e != nil {
			writeError(w, e)
			return
		}
		out, e := coreCommand(r, auth, path, b)
		if e != nil {
			writeError(w, e)
			return
		}
		writeJSON(w, 200, out)
	})
}

func coreBusiness(w http.ResponseWriter, r *http.Request, auth Auth, path string) {
	business, ok := auth.(Business)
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
	if bearer(r) == "" {
		writeError(w, ErrUnauthenticated)
		return
	}
	var out any
	if path == "/me/months" {
		out, e = business.Months(r.Context(), bearer(r))
	} else if path == "/me/totals" {
		out, e = business.Totals(r.Context(), bearer(r))
	} else {
		out, e = business.Customers(r.Context(), bearer(r), businessPurpose(path), q)
	}
	if e != nil {
		writeError(w, e)
		return
	}
	writeJSON(w, 200, out)
}

func coreCommand(r *http.Request, auth Auth, path string, b []byte) (out any, e error) {
	out = struct{}{}
	switch path {
	case "/auth/activate":
		var in Activation
		e = decodeFlat(b, &in, "token", "password")
		if e == nil {
			if !token(in.Token) {
				e = ErrUnauthenticated
			} else {
				e = auth.Activate(r.Context(), in)
			}
		}
	case "/auth/login":
		var in Login
		e = decodeFlat(b, &in, "login", "password")
		if e == nil {
			if len(in.Login) > 64 || len(in.Password) > 1024 {
				e = ErrInvalid
			} else {
				out, e = auth.Login(r.Context(), in)
			}
		}
	case "/auth/logout", "/auth/password":
		csrf := r.Header.Get("X-Partner-CSRF")
		if bearer(r) == "" {
			e = ErrUnauthenticated
		} else if !token(csrf) || len(r.Header.Values("X-Partner-CSRF")) != 1 {
			e = ErrForbidden
		} else if path == "/auth/logout" {
			e = decodeFlat(b, &struct{}{})
			if e == nil {
				e = auth.Logout(r.Context(), bearer(r), csrf)
			}
		} else {
			var in Password
			e = decodeFlat(b, &in, "old_password", "new_password")
			if e == nil {
				e = auth.Password(r.Context(), bearer(r), csrf, in)
			}
		}
	}
	return out, e
}
