package monitor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestUpstreamResponseMessageKeepsNumericCodeMessages(t *testing.T) {
	cases := []struct {
		name string
		body string
		want []string
	}{
		{"sub2api binding", `{"code":401,"message":"session network fingerprint changed, please login again","reason":"SESSION_BINDING_MISMATCH"}`,
			[]string{"session network fingerprint changed", "会话绑定"}},
		{"sub2api invalid refresh", `{"code":401,"message":"invalid refresh token","reason":"REFRESH_TOKEN_INVALID"}`,
			[]string{"invalid refresh token", "只能用一次"}},
		{"numeric code without reason", `{"code":500,"message":"upstream busy"}`, []string{"upstream busy"}},
		{"newapi string code", `{"code":"ACCESS_TOKEN_EXPIRED","message":"expired"}`, []string{"expired", "个人访问令牌已过期"}},
	}
	for _, tc := range cases {
		got := upstreamResponseMessage([]byte(tc.body))
		for _, want := range tc.want {
			if !strings.Contains(got, want) {
				t.Fatalf("%s: message %q lacks %q", tc.name, got, want)
			}
		}
	}
	if got := upstreamResponseMessage([]byte("<html>502 Bad Gateway</html>")); got != "" {
		t.Fatalf("non-JSON body produced %q", got)
	}
}

func TestSub2APIRefreshFailureShowsUpstreamReason(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"code":401,"message":"session network fingerprint changed, please login again","reason":"SESSION_BINDING_MISMATCH"}`))
	}))
	defer srv.Close()
	row := ChannelUpstreamAccount{Domain: "example.test", Provider: upstreamProviderSub2API, BaseURL: srv.URL}
	_, err := importSub2APISession(context.Background(), srv.Client(), row, "fixture-refresh")
	var auth *upstreamAuthError
	if !errors.As(err, &auth) {
		t.Fatalf("want auth error, got %v", err)
	}
	if msg := err.Error(); !strings.Contains(msg, "HTTP 401") || !strings.Contains(msg, "会话绑定") {
		t.Fatalf("error lacks upstream reason: %q", msg)
	}
}
