//go:build linux || darwin

package portal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func protocolClient(fn roundTrip) *Client                             { return &Client{http: &http.Client{Transport: fn}} }
func response(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func TestClientTypedRoutesAndCredentials(t *testing.T) {
	var paths []string
	c := protocolClient(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "referral.core" || r.URL.Scheme != "http" || r.URL.RawQuery != "" || r.Header.Get("X-Agency-ID") != "" {
			t.Fatal("generic forwarding")
		}
		paths = append(paths, r.Method+" "+r.URL.Path)
		switch r.URL.Path {
		case Prefix + "/auth/login":
			return response(200, fmt.Sprintf(`{"token":%q,"csrf":%q,"expires_at":%d}`, sampleToken, sampleCSRF, time.Now().Add(time.Hour).Unix())), nil
		case Prefix + "/me":
			if bearer(r) != sampleToken {
				t.Fatal("missing own token")
			}
			return response(200, `{"authenticated":true}`), nil
		case Prefix + "/auth/logout", Prefix + "/auth/password":
			if bearer(r) != sampleToken || r.Header.Get("X-Partner-CSRF") != sampleCSRF {
				t.Fatal("missing identity/CSRF")
			}
		}
		return response(200, `{}`), nil
	})
	if e := c.Activate(t.Context(), Activation{sampleToken, "password"}); e != nil {
		t.Fatal(e)
	}
	if _, e := c.Login(t.Context(), Login{"agent", "password"}); e != nil {
		t.Fatal(e)
	}
	if _, e := c.Me(t.Context(), sampleToken); e != nil {
		t.Fatal(e)
	}
	if e := c.Password(t.Context(), sampleToken, sampleCSRF, Password{"old", "new"}); e != nil {
		t.Fatal(e)
	}
	if e := c.Logout(t.Context(), sampleToken, sampleCSRF); e != nil {
		t.Fatal(e)
	}
	if len(paths) != 5 {
		t.Fatal(paths)
	}
}
func TestClientFailClosedWithoutRetry(t *testing.T) {
	cases := []struct {
		name string
		code int
		body string
		want error
	}{
		{"unauth", 401, `{"code":"AUTH_REQUIRED"}`, ErrUnauthenticated},
		{"denied", 403, `{"code":"DENIED"}`, ErrForbidden},
		{"invalid", 400, `{"code":"INVALID"}`, ErrInvalid},
		{"busy", 429, `{"code":"RETRY_LATER"}`, ErrBusy},
		{"unavailable", 503, `{"code":"UNAVAILABLE"}`, ErrUnavailable},
		{"commit-unknown", 503, `{"code":"OUTCOME_UNKNOWN"}`, ErrUncertain},
		{"malformed", 200, `secret raw diagnostic`, ErrUncertain},
		{"extra-field", 200, `{"token":"x","csrf":"y","expires_at":1,"agency_id":"a"}`, ErrUncertain},
		{"bad-session", 200, `{"token":"x","csrf":"y","expires_at":1}`, ErrUncertain},
		{"huge", 200, strings.Repeat("x", 4097), ErrUncertain},
		{"unexpected-server-error", 500, `{"code":"UNAVAILABLE"}`, ErrUncertain},
		{"redirect", 302, `{}`, ErrUncertain},
	}
	for _, v := range cases {
		t.Run(v.name, func(t *testing.T) {
			n := 0
			c := protocolClient(func(*http.Request) (*http.Response, error) { n++; return response(v.code, v.body), nil })
			out, e := c.Login(t.Context(), Login{"agent", "password"})
			if !errors.Is(e, v.want) || n != 1 || out.Token != "" {
				t.Fatal(e, n)
			}
		})
	}
	for _, method := range []string{"read", "write"} {
		t.Run("transport-"+method, func(t *testing.T) {
			n := 0
			c := protocolClient(func(*http.Request) (*http.Response, error) { n++; return nil, errors.New("private socket path") })
			var e error
			want := ErrUnavailable
			if method == "read" {
				_, e = c.Me(t.Context(), sampleToken)
			} else {
				want = ErrUncertain
				e = c.Logout(t.Context(), sampleToken, sampleCSRF)
			}
			if !errors.Is(e, want) || n != 1 || strings.Contains(e.Error(), "private") {
				t.Fatal(e, n)
			}
		})
	}
}
func TestClientRejectsInvalidSessionEnvelopes(t *testing.T) {
	for name, s := range map[string]Session{"same-token": {sampleToken, sampleToken, time.Now().Add(time.Hour).Unix()}, "expired": {sampleToken, sampleCSRF, time.Now().Unix()}, "too-long": {sampleToken, sampleCSRF, time.Now().Add(9 * time.Hour).Unix()}} {
		t.Run(name, func(t *testing.T) {
			c := protocolClient(func(*http.Request) (*http.Response, error) {
				return response(200, fmt.Sprintf(`{"token":%q,"csrf":%q,"expires_at":%d}`, s.Token, s.CSRF, s.ExpiresAt)), nil
			})
			if out, e := c.Login(t.Context(), Login{}); !errors.Is(e, ErrUncertain) || out.Token != "" {
				t.Fatal(e)
			}
		})
	}
	c := protocolClient(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid credential reached transport")
		return nil, context.Canceled
	})
	if _, e := c.Me(t.Context(), "bad"); !errors.Is(e, ErrUnauthenticated) {
		t.Fatal(e)
	}
	if e := c.Logout(t.Context(), sampleToken, "bad"); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
}
