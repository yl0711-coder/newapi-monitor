package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// tokenForceOpenAPIServer serves the documented /api/open-apis endpoints with
// the response shapes observed on maas.hainahn.com (2026-12-03). Any console
// path (session refresh, /api/orgs, /api/usages) fails the test.
func tokenForceOpenAPIServer(t *testing.T, key string, queries *[]string) (*httptest.Server, *int32) {
	t.Helper()
	var calls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") != "Bearer "+key {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = w.Write([]byte(`{"status":20012,"message":"请设置有效的ApiKey","result":null,"error":{"code":"APIKEY_ERROR"}}`))
			return
		}
		switch r.URL.Path {
		case "/api/open-apis/projects/balance":
			_, _ = w.Write([]byte(`{"status":0,"message":"Success","result":{"currentBalance":512.5,"currentBalanceWithoutGift":500,"currentGiftBalance":12.5,"balanceThreshold":0}}`))
		case "/api/open-apis/usages/detail":
			if queries != nil {
				*queries = append(*queries, r.URL.RawQuery)
			}
			q := r.URL.Query()
			for _, field := range []string{"beginTime", "endTime"} {
				if _, err := time.Parse("2006-01-02T15:04:05.000Z", q.Get(field)); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte(`{"status":1,"message":"Invalid request parameter type","result":null}`))
					return
				}
			}
			if q.Get("beginTime") == "2026-12-01T08:00:00.000Z" {
				_, _ = w.Write([]byte(`{"status":0,"result":{"content":[` +
					`{"requestId":"r1","orgId":236,"requestTime":"2026-12-01T08:08:09.022+00:00","finishTime":"2026-12-01T08:08:11.955+00:00","inputTokens":52852,"outputTokens":344,"costInCny":0.0100910912},` +
					`{"requestId":"r2","orgId":236,"requestTime":"2026-12-01T08:07:55.493+00:00","finishTime":"2026-12-01T08:07:57.554+00:00","inputTokens":81664,"outputTokens":145,"costInCny":0.0036375104}` +
					`],"totalElements":2,"totalPages":1,"number":0,"size":100}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":0,"result":{"content":[],"totalElements":0,"totalPages":0,"number":0,"size":100}}`))
		default:
			t.Errorf("API-key mode must not call %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server, &calls
}

func TestTokenForceAPIKeyBalanceUsesOpenAPIWithoutRefresh(t *testing.T) {
	server, calls := tokenForceOpenAPIServer(t, "admin-key", nil)
	row := ChannelUpstreamAccount{Provider: upstreamProviderTokenForce, BaseURL: server.URL, UserID: 236}
	result, updated, err := syncTokenForceBalance(context.Background(), server.Client(), row, tokenForceCredential{APIKey: "admin-key"})
	if err != nil || result.BalanceRaw != 512.5 || result.BalanceUnit != tokenForceLedgerUnit || updated.APIKey != "admin-key" || updated.AccessToken != "" {
		t.Fatalf("result=%+v updated=%+v err=%v", result, updated, err)
	}
	if *calls != 1 {
		t.Fatalf("balance must be exactly one request, got %d", *calls)
	}
}

func TestTokenForceAPIKeyUsageIsOrgWideWithMillisecondTimes(t *testing.T) {
	var queries []string
	server, _ := tokenForceOpenAPIServer(t, "admin-key", &queries)
	row := ChannelUpstreamAccount{Domain: "hainahn.com", Provider: upstreamProviderTokenForce, BaseURL: server.URL, UserID: 236}
	from := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC).Unix()
	result, updated, err := syncTokenForceUsage(context.Background(), server.Client(), row, tokenForceCredential{APIKey: "admin-key"},
		from, from+3600, newUpstreamUsageRequestPacer(10, 0))
	if err != nil || updated.APIKey != "admin-key" {
		t.Fatalf("updated=%+v err=%v", updated, err)
	}
	var requests, tokens int64
	var cost float64
	for _, hour := range result.Hours {
		requests += hour.Requests
		tokens += hour.Tokens
		cost += hour.Quota
	}
	if requests != 2 || tokens != 52852+344+81664+145 || cost < 0.0137286 || cost > 0.0137287 {
		t.Fatalf("hours=%+v", result.Hours)
	}
	if len(queries) == 0 {
		t.Fatal("no detail query sent")
	}
	for _, q := range queries {
		if strings.Contains(q, "orgId") {
			t.Fatalf("open API query must not carry orgId: %s", q)
		}
	}
}

func TestTokenForceAPIKeyRejectedIsCredentialError(t *testing.T) {
	server, calls := tokenForceOpenAPIServer(t, "admin-key", nil)
	row := ChannelUpstreamAccount{Domain: "hainahn.com", Provider: upstreamProviderTokenForce, BaseURL: server.URL, UserID: 236}
	var authErr *upstreamAuthError
	if _, _, err := syncTokenForceBalance(context.Background(), server.Client(), row, tokenForceCredential{APIKey: "wrong"}); !errors.As(err, &authErr) {
		t.Fatalf("422 on balance must be a credential error, err=%v", err)
	}
	from := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC).Unix()
	if _, _, err := syncTokenForceUsage(context.Background(), server.Client(), row, tokenForceCredential{APIKey: "wrong"}, from, from+3600, newUpstreamUsageRequestPacer(10, 0)); !errors.As(err, &authErr) {
		t.Fatalf("422 on usage must be a credential error, err=%v", err)
	}
	if *calls != 2 {
		t.Fatalf("a rejected key must not be retried or refreshed, got %d requests", *calls)
	}
}

func TestTokenForceSessionModeQueryUnchanged(t *testing.T) {
	row := ChannelUpstreamAccount{UserID: 123}
	from := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC).Unix()
	query, path := tokenForceUsageQuery(row, tokenForceCredential{AccessToken: "a"}, from, from+3600, 2)
	if path != "/api/usages/detail" || query.Get("orgId") != "123" || query.Get("beginTime") != "2026-12-01T08:00:00Z" ||
		query.Get("endTime") != "2026-12-01T09:00:00Z" || query.Get("page") != "2" || query.Get("size") != "100" {
		t.Fatalf("path=%s query=%s", path, query.Encode())
	}
	query, path = tokenForceUsageQuery(row, tokenForceCredential{APIKey: "k"}, from, from+3600, 0)
	if path != "/api/open-apis/usages/detail" || query.Has("orgId") || query.Get("beginTime") != "2026-12-01T08:00:00.000Z" {
		t.Fatalf("path=%s query=%s", path, query.Encode())
	}
}

func TestTokenForceAPIKeyIsRedactedAndValidated(t *testing.T) {
	secrets := upstreamCredentialSecrets(tokenForceCredential{APIKey: "admin-key"})
	found := false
	for _, s := range secrets {
		found = found || s == "admin-key"
	}
	if !found {
		t.Fatalf("API key must be in the redaction set: %v", secrets)
	}
	in := channelUpstreamSaveInput{Domain: "hainahn.com", Provider: upstreamProviderTokenForce, BaseURL: "https://maas.hainahn.com", UserID: 236, APIKey: "k", RefreshToken: "r"}
	if err := validateChannelUpstreamInput(&in); err == nil {
		t.Fatal("API key and refresh token together must be rejected")
	}
	in = channelUpstreamSaveInput{Domain: "hainahn.com", Provider: upstreamProviderTokenForce, BaseURL: "https://maas.hainahn.com", UserID: 236, APIKey: "k"}
	if err := validateChannelUpstreamInput(&in); err != nil || in.APIKey != "k" {
		t.Fatalf("API key alone must be accepted: %+v %v", in, err)
	}
}

// An account isolated after its console session expired (hainahn.com,
// 2026-12-02) is switched to an API key on the same org: the save verifies
// the key with one balance read, reopens the paused usage lanes and keeps
// every cursor so history resumes from the gap instead of restarting.
func TestTokenForceSwitchToAPIKeyReopensIsolatedAccountAndKeepsCursors(t *testing.T) {
	gin.SetMode(gin.TestMode)
	server, _ := tokenForceOpenAPIServer(t, "admin-key", nil)
	domain := normalizeChannelBaseDomain(server.URL)
	m := newChannelUpstreamTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 778, Name: "tokenforce", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(server.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	sealed, err := m.sealUpstreamCredential(domain, upstreamProviderTokenForce, tokenForceCredential{RefreshToken: "dead", AccessToken: "expired"})
	if err != nil {
		t.Fatal(err)
	}
	isolated := ChannelUpstreamAccount{Domain: domain, Provider: upstreamProviderTokenForce, BaseURL: server.URL, UserID: 236,
		Account: "org:236", Enabled: true, UsageSyncEnabled: true, Credential: sealed, CredentialVersion: upstreamCredentialVersion,
		BalanceUnit: tokenForceLedgerUnit, Status: upstreamStatusReconnect, NextSyncAt: upstreamAccountIsolatedUntil,
		UsageStatus: upstreamStatusReconnect, UsageNextSyncAt: upstreamAccountIsolatedUntil, UsageConsecutiveFails: 1,
		UsageBackfillNextSyncAt: upstreamAccountIsolatedUntil, UsageBackfillDone: true, UsageBackfillCursor: 1796140800,
		UsageDataUntil: 1796189063, UsageAdapter: upstreamUsageAdapterTokenForce}
	if err := m.storeDB.Create(&isolated).Error; err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	usageEnabled := true
	in := channelUpstreamSaveInput{Domain: domain, Provider: upstreamProviderTokenForce, BaseURL: server.URL, UserID: 236, APIKey: "admin-key", UnitPerUSD: 1, Enabled: &usageEnabled, UsageSyncEnabled: &usageEnabled}
	w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", in)
	if w.Code != http.StatusOK || strings.Contains(w.Body.String(), "admin-key") {
		t.Fatalf("save status=%d body=%s", w.Code, w.Body.String())
	}
	var row ChannelUpstreamAccount
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if row.BalanceRaw != 512.5 || row.NextSyncAt == upstreamAccountIsolatedUntil {
		t.Fatalf("balance not verified with the key: %+v", row)
	}
	if row.UsageStatus != upstreamStatusPending || row.UsageNextSyncAt != 0 || row.UsageBackfillNextSyncAt != 0 || row.UsageConsecutiveFails != 0 {
		t.Fatalf("usage lanes stayed paused: status=%s next=%d backfillNext=%d fails=%d", row.UsageStatus, row.UsageNextSyncAt, row.UsageBackfillNextSyncAt, row.UsageConsecutiveFails)
	}
	if row.UsageDataUntil != 1796189063 || row.UsageBackfillCursor != 1796140800 || !row.UsageBackfillDone {
		t.Fatalf("cursors reset: until=%d cursor=%d done=%v", row.UsageDataUntil, row.UsageBackfillCursor, row.UsageBackfillDone)
	}
	stored, err := m.credentialForAccount(row)
	if cred, ok := stored.(tokenForceCredential); err != nil || !ok || cred.APIKey != "admin-key" || cred.RefreshToken != "" {
		t.Fatalf("stored credential mode wrong: ok=%v err=%v", ok, err)
	}
}

func TestTokenForceAPIKeyRejectsAnotherOrganizationsRows(t *testing.T) {
	server, _ := tokenForceOpenAPIServer(t, "admin-key", nil)
	row := ChannelUpstreamAccount{Domain: "hainahn.com", Provider: upstreamProviderTokenForce, BaseURL: server.URL, UserID: 999}
	from := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC).Unix()
	result, _, err := syncTokenForceUsage(context.Background(), server.Client(), row, tokenForceCredential{APIKey: "admin-key"}, from, from+3600, newUpstreamUsageRequestPacer(10, 0))
	var authErr *upstreamAuthError
	if !errors.As(err, &authErr) || len(result.Hours) != 0 || !strings.Contains(err.Error(), "999") {
		t.Fatalf("rows of org 236 must not be booked under org 999: hours=%d err=%v", len(result.Hours), err)
	}
	if tokenForceCheckUsageOrg(json.RawMessage(`{"requestId":"x"}`), 999) != nil {
		t.Fatal("a row without orgId must stay accepted")
	}
}

func TestTokenForceOpenAPIOtherUnprocessableIsNotCredentialError(t *testing.T) {
	validation := &upstreamHTTPError{Status: http.StatusUnprocessableEntity, Message: "时间范围不能超过7天"}
	if errors.As(tokenForceOpenAPIAuthError(validation), new(*upstreamAuthError)) {
		t.Fatal("a 422 that is not about the key must not isolate the account")
	}
	invalid := &upstreamHTTPError{Status: http.StatusUnprocessableEntity, Message: "请设置有效的ApiKey"}
	if !errors.As(tokenForceOpenAPIAuthError(invalid), new(*upstreamAuthError)) {
		t.Fatal("the documented invalid-key 422 is a credential error")
	}
}
