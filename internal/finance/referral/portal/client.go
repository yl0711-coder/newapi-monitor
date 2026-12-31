//go:build linux || darwin

package portal

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"time"
)

// Client has no configurable URL, generic proxy method or retry loop.
type Client struct {
	http      *http.Client
	transport *http.Transport
}

func NewClient(c SocketConfig) (*Client, error) {
	if e := c.validate(); e != nil {
		return nil, e
	}
	tr := &http.Transport{Proxy: nil, DisableKeepAlives: true, MaxConnsPerHost: 4, MaxResponseHeaderBytes: 4096,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return dial(ctx, c) }}
	return &Client{http: &http.Client{Transport: tr, Timeout: 4 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, transport: tr}, nil
}
func (c *Client) Close() { c.transport.CloseIdleConnections() }

func (c *Client) call(ctx context.Context, method, path, session, csrf string, in, out any, fields ...string) error {
	var body io.Reader
	if in != nil {
		b, e := json.Marshal(in)
		if e != nil {
			return ErrInvalid
		}
		body = bytes.NewReader(b)
	}
	r, e := http.NewRequestWithContext(ctx, method, "http://referral.core"+Prefix+path, body)
	if e != nil {
		return ErrInvalid
	}
	r.Header.Set("Content-Type", "application/json")
	if session != "" {
		if !token(session) {
			return ErrUnauthenticated
		}
		r.Header.Set("Authorization", "Bearer "+session)
	}
	if csrf != "" {
		if !token(csrf) {
			return ErrForbidden
		}
		r.Header.Set("X-Partner-CSRF", csrf)
	}
	response, e := c.http.Do(r)
	unknown := func() error {
		if method != http.MethodGet {
			return ErrUncertain
		}
		return ErrUnavailable
	}
	if e != nil {
		return unknown()
	}
	defer response.Body.Close()
	b, e := readBody(response.Body, 4096)
	if e != nil {
		return unknown()
	}
	if response.StatusCode != http.StatusOK {
		var f failure
		if decodeFlat(b, &f, "code") != nil {
			return unknown()
		}
		switch {
		case response.StatusCode == 400 && f.Code == "INVALID":
			return ErrInvalid
		case response.StatusCode == 400 && f.Code == "PASSWORD_WRONG":
			return ErrWrongPassword
		case response.StatusCode == 401 && f.Code == "AUTH_REQUIRED":
			return ErrUnauthenticated
		case response.StatusCode == 403 && f.Code == "DENIED":
			return ErrForbidden
		case response.StatusCode == 429 && f.Code == "RETRY_LATER":
			return ErrBusy
		case response.StatusCode == 503 && f.Code == "OUTCOME_UNKNOWN":
			return ErrUncertain
		case response.StatusCode == 503 && f.Code == "UNAVAILABLE":
			return ErrUnavailable
		default:
			return unknown()
		}
	}
	if e = decodeFlat(b, out, fields...); e != nil {
		return unknown()
	}
	return nil
}
func (c *Client) Activate(ctx context.Context, in Activation) error {
	return c.call(ctx, "POST", "/auth/activate", "", "", in, &struct{}{})
}
func (c *Client) Login(ctx context.Context, in Login) (Session, error) {
	var out Session
	e := c.call(ctx, "POST", "/auth/login", "", "", in, &out, "token", "csrf", "expires_at")
	if e != nil {
		return Session{}, e
	}
	if !token(out.Token) || !token(out.CSRF) || out.Token == out.CSRF || out.ExpiresAt <= time.Now().Unix() || out.ExpiresAt > time.Now().Add(8*time.Hour).Unix()+1 {
		return Session{}, ErrUncertain
	}
	return out, nil
}
func (c *Client) Logout(ctx context.Context, session, csrf string) error {
	return c.call(ctx, "POST", "/auth/logout", session, csrf, struct{}{}, &struct{}{})
}
func (c *Client) Password(ctx context.Context, session, csrf string, in Password) error {
	return c.call(ctx, "POST", "/auth/password", session, csrf, in, &struct{}{})
}
func (c *Client) Me(ctx context.Context, session string) (Me, error) {
	var out Me
	e := c.call(ctx, "GET", "/me", session, "", nil, &out, "authenticated")
	if e == nil && !out.Authenticated {
		e = ErrUnavailable
	}
	return out, e
}
