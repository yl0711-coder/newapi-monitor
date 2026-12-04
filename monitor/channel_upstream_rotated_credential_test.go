package monitor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Sub2API consumes the old refresh token on refresh. If the run is cancelled
// right after the refresh (release restart, closed admin page), the new token
// must already be stored, or the next run replays a consumed token and the
// account is isolated.
func TestSub2APIRotatedCredentialSurvivesCancelledSync(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/auth/refresh":
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"access-rotated","refresh_token":"refresh-rotated","expires_in":3600}}`))
		default:
			cancel() // the process shuts down while the usage query is in flight
			<-r.Context().Done()
		}
	}))
	defer server.Close()

	m := newChannelUpstreamTestMonitor(t)
	m.cfg.UpstreamUsageBackfillDays = 1
	now := time.Now().Unix()
	row := ChannelUpstreamAccount{
		Domain: server.Listener.Addr().String(), Provider: upstreamProviderSub2API, BaseURL: server.URL,
		Account: "finance@example.com", Enabled: true, Status: upstreamStatusOK,
		UsageSyncEnabled: true, UsageStatus: upstreamStatusPending, UsageBackfillCursor: cstDayStart(now) - 86400,
	}
	if err := m.persistSyncedUpstreamAccount(context.Background(), &row, sub2APICredential{AccessToken: "access-expired", RefreshToken: "refresh-old", ExpiresAt: now - 60}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.syncStoredUpstreamUsage(ctx, row.Domain); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected the cancelled run to stop, got %v", err)
	}
	var stored ChannelUpstreamAccount
	if err := m.storeDB.First(&stored, "domain = ?", row.Domain).Error; err != nil {
		t.Fatal(err)
	}
	var saved sub2APICredential
	if err := m.openUpstreamCredential(stored, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.RefreshToken != "refresh-rotated" || saved.AccessToken != "access-rotated" {
		t.Fatalf("rotated credential lost on cancellation: refresh=%q", saved.RefreshToken)
	}
}
