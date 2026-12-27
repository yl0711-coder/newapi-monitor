// Package portal defines the restricted, same-host Finance protocol. It has no
// database, Monitor administrative or upstream dependencies.
package portal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
)

const Prefix = "/api/partner/v1"

var (
	ErrInvalid         = errors.New("invalid portal request")
	ErrUnauthenticated = errors.New("portal authentication required")
	ErrForbidden       = errors.New("portal action denied")
	ErrWrongPassword   = errors.New("portal current password rejected")
	ErrBusy            = errors.New("portal rate limit")
	ErrUnavailable     = errors.New("portal core unavailable")
	ErrUncertain       = errors.New("portal operation outcome unknown")
	ErrNotFound        = errors.New("portal object not available")
)

type Login struct {
	Login    string `json:"login"`
	Password string `json:"password"`
}
type Activation struct {
	Token    string `json:"token"`
	Password string `json:"password"`
}
type Password struct {
	Old string `json:"old_password"`
	New string `json:"new_password"`
}
type Session struct {
	Token     string `json:"token"`
	CSRF      string `json:"csrf"`
	ExpiresAt int64  `json:"expires_at"`
}

// Me deliberately contains no identity or unpublished financial fields.
type Me struct {
	Authenticated bool `json:"authenticated"`
}

// Auth is the only core port implemented by the Monitor-owned composition.
// No method accepts a caller-selected agency, user ID, role or database path.
type Auth interface {
	Activate(context.Context, Activation) error
	Login(context.Context, Login) (Session, error)
	Logout(context.Context, string, string) error
	Password(context.Context, string, string, Password) error
	Me(context.Context, string) (Me, error)
}

func nilAuth(a Auth) bool {
	if a == nil {
		return true
	}
	v := reflect.ValueOf(a)
	switch v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Interface, reflect.Chan:
		return v.IsNil()
	default:
		return false
	}
}

type failure struct {
	Code string `json:"code"`
}

func token(v string) bool {
	if len(v) != 64 {
		return false
	}
	for _, c := range v {
		if c < '0' || c > '9' && c < 'a' || c > 'f' {
			return false
		}
	}
	return true
}

// decodeFlat rejects unknown, duplicate, differently-cased, nested and trailing
// input. Protocol objects are intentionally flat; decoding never logs the body.
func decodeFlat(raw []byte, out any, fields ...string) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	t, e := d.Token()
	if e != nil || t != json.Delim('{') {
		return ErrInvalid
	}
	seen := make(map[string]bool, len(fields))
	for d.More() {
		k, e := d.Token()
		if e != nil {
			return ErrInvalid
		}
		key, ok := k.(string)
		if !ok || seen[key] {
			return ErrInvalid
		}
		allowed := false
		for _, f := range fields {
			if f == key {
				allowed = true
				break
			}
		}
		if !allowed {
			return ErrInvalid
		}
		seen[key] = true
		var v json.RawMessage
		if e = d.Decode(&v); e != nil || len(v) == 0 || v[0] == '{' || v[0] == '[' || bytes.Equal(v, []byte("null")) {
			return ErrInvalid
		}
	}
	if _, e = d.Token(); e != nil {
		return ErrInvalid
	}
	if _, e = d.Token(); !errors.Is(e, io.EOF) || len(seen) != len(fields) {
		return ErrInvalid
	}
	if e = json.Unmarshal(raw, out); e != nil {
		return ErrInvalid
	}
	return nil
}

func readBody(r io.Reader, limit int64) ([]byte, error) {
	b, e := io.ReadAll(io.LimitReader(r, limit+1))
	if e != nil || int64(len(b)) > limit {
		return nil, ErrInvalid
	}
	return b, nil
}

func statusError(e error) (int, string) {
	switch {
	case errors.Is(e, ErrInvalid):
		return http.StatusBadRequest, "INVALID"
	case errors.Is(e, ErrUnauthenticated):
		return http.StatusUnauthorized, "AUTH_REQUIRED"
	case errors.Is(e, ErrWrongPassword):
		return http.StatusBadRequest, "PASSWORD_WRONG"
	case errors.Is(e, ErrForbidden):
		return http.StatusForbidden, "DENIED"
	case errors.Is(e, ErrNotFound):
		return http.StatusNotFound, "NOT_FOUND"
	case errors.Is(e, ErrBusy):
		return http.StatusTooManyRequests, "RETRY_LATER"
	case errors.Is(e, ErrUncertain):
		return http.StatusServiceUnavailable, "OUTCOME_UNKNOWN"
	default:
		return http.StatusServiceUnavailable, "UNAVAILABLE"
	}
}
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func writeError(w http.ResponseWriter, e error) {
	status, code := statusError(e)
	writeJSON(w, status, failure{code})
}
func bearer(r *http.Request) string {
	v := r.Header.Values("Authorization")
	if len(v) != 1 || !strings.HasPrefix(v[0], "Bearer ") || !token(strings.TrimPrefix(v[0], "Bearer ")) {
		return ""
	}
	return strings.TrimPrefix(v[0], "Bearer ")
}
