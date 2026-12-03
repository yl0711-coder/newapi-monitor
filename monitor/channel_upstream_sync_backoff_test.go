package monitor

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A supplier 429 asks for fewer log queries. Repeated 429s with a short
// Retry-After must not walk the account into the 30 min/2 h/6 h recovery stages
// (bcai.online, 2026-12-02), yet a long Retry-After stays authoritative.
func TestUsageRateLimitBacksOffWithoutSpendingIncidentBudget(t *testing.T) {
	now := int64(1_800_000_000)
	shortRetry := &upstreamHTTPError{Status: http.StatusTooManyRequests, Message: "already has a query running", RetryAt: now + 60}
	wantDelays := []int64{120, 300, 900, 1800, 3600, 3600, 3600, 3600, 3600, 3600, 3600, 3600}

	tail := ChannelUpstreamAccount{Provider: upstreamProviderNewAPI, UsageStatus: upstreamStatusOK}
	history := ChannelUpstreamAccount{Provider: upstreamProviderNewAPI}
	for i, want := range wantDelays {
		applyUpstreamUsageResult(&tail, upstreamUsageResult{}, shortRetry, now, Settings{})
		if tail.UsageNextSyncAt != now+want {
			t.Fatalf("tail 429 #%d next=%+d, want %+d", i+1, tail.UsageNextSyncAt-now, want)
		}
		if tail.UsageConsecutiveFails >= upstreamRecoveryProbeThreshold || upstreamNeedsRecoveryProbe(tail.UsageStatus, tail.UsageConsecutiveFails) {
			t.Fatalf("tail 429 #%d entered recovery probing: fails=%d", i+1, tail.UsageConsecutiveFails)
		}
		if tail.UsageStatus != upstreamStatusError || tail.UsageLastError == "" {
			t.Fatalf("tail 429 #%d must stay visible: %+v", i+1, tail)
		}

		applyUpstreamUsageBackfillResult(&history, shortRetry, now, Settings{})
		if history.UsageBackfillNextSyncAt != now+want {
			t.Fatalf("history 429 #%d next=%+d, want %+d", i+1, history.UsageBackfillNextSyncAt-now, want)
		}
		if history.UsageBackfillConsecutiveFails >= upstreamRecoveryProbeThreshold {
			t.Fatalf("history 429 #%d entered recovery probing: fails=%d", i+1, history.UsageBackfillConsecutiveFails)
		}
	}

	longRetry := &upstreamHTTPError{Status: http.StatusTooManyRequests, RetryAt: now + 3*3600}
	applyUpstreamUsageResult(&tail, upstreamUsageResult{}, longRetry, now, Settings{})
	if tail.UsageNextSyncAt != now+3*3600 {
		t.Fatalf("supplier Retry-After was shortened: next=%+d", tail.UsageNextSyncAt-now)
	}

	// A real 5xx outage keeps the existing incident budget.
	outage := ChannelUpstreamAccount{Provider: upstreamProviderNewAPI, UsageConsecutiveFails: upstreamRecoveryProbeThreshold - 1}
	applyUpstreamUsageResult(&outage, upstreamUsageResult{}, &upstreamHTTPError{Status: http.StatusBadGateway}, now, Settings{})
	if outage.UsageConsecutiveFails != upstreamRecoveryProbeThreshold {
		t.Fatalf("5xx no longer counts toward the incident budget: fails=%d", outage.UsageConsecutiveFails)
	}

	// Success after rate limiting clears the counter as before.
	applyUpstreamUsageResult(&tail, upstreamUsageResult{DataUntil: now}, nil, now, Settings{})
	if tail.UsageConsecutiveFails != 0 || tail.UsageStatus != upstreamStatusOK {
		t.Fatalf("success did not clear rate-limit state: %+v", tail)
	}
}

// When a current (single-window) NewAPI tail no longer fits one request budget
// the account switches to hourly commits. That switch must resume within
// seconds without counting a failure or touching the published watermark
// (xiaoyaoxx.cn, 2026-12-02: the next try was pushed four hours out).
func TestNewAPITailBudgetSwitchResumesSoonWithoutFailure(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/api/log/self" {
			http.NotFound(w, r)
			return
		}
		// Windows of a minute or more look denser than one scan allows; shorter
		// windows hold 250 rows (three pages plus the first-page proof). The
		// reader splits and pages until the per-round request budget is spent.
		from, _ := strconv.ParseInt(r.URL.Query().Get("start_timestamp"), 10, 64)
		to, _ := strconv.ParseInt(r.URL.Query().Get("end_timestamp"), 10, 64)
		if to-from >= 60 {
			_, _ = w.Write([]byte(`{"success":true,"data":{"total":5001,"items":[]}}`))
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("p"))
		count := 100
		if page == 3 {
			count = 50
		}
		items := make([]string, count)
		for i := range items {
			items[i] = fmt.Sprintf(`{"created_at":%d,"quota":1,"prompt_tokens":1,"completion_tokens":1}`, from)
		}
		_, _ = fmt.Fprintf(w, `{"success":true,"data":{"total":250,"items":[%s]}}`, strings.Join(items, ","))
	}))
	defer server.Close()

	m := newChannelUpstreamTestMonitor(t)
	m.cfg.UpstreamUsageBackfillDays = 7
	m.cfg.UpstreamSyncTimeoutSec = 30
	now := time.Now().Unix()
	watermark := now - 300
	row := ChannelUpstreamAccount{
		Domain: server.Listener.Addr().String(), Provider: upstreamProviderNewAPI, BaseURL: server.URL,
		Account: "31", UserID: 31, Enabled: true, UsageSyncEnabled: true,
		UsageStatus: upstreamStatusOK, UsageLastSuccessAt: watermark, UsageDataUntil: watermark,
		UsageNextSyncAt: now - 1, UsageBackfillDone: true,
	}
	if err := m.persistSyncedUpstreamAccount(context.Background(), &row, newAPICredential{AccessToken: "usage-token"}); err != nil {
		t.Fatal(err)
	}
	if newAPITailNeedsIncrementalSync(row, now) {
		t.Fatal("fixture must start on the single-window path")
	}

	if _, err := m.syncStoredUpstreamUsage(context.Background(), row.Domain); err != nil {
		t.Fatalf("budget switch reported as failure: %v", err)
	}
	if calls.Load() < int64(upstreamUsageMaxRequestsPerRun) {
		t.Fatalf("fixture did not exhaust the request budget: calls=%d", calls.Load())
	}
	var stored ChannelUpstreamAccount
	if err := m.storeDB.First(&stored, "domain = ?", row.Domain).Error; err != nil {
		t.Fatal(err)
	}
	after := time.Now().Unix()
	if stored.UsageTailMode != upstreamUsageTailModeHourly {
		t.Fatalf("account did not switch to hourly commits: mode=%q", stored.UsageTailMode)
	}
	if stored.UsageConsecutiveFails != 0 || stored.UsageStatus != upstreamStatusOK || stored.UsageLastError != "" {
		t.Fatalf("budget switch counted as failure: %+v", stored)
	}
	if stored.UsageNextSyncAt < now || stored.UsageNextSyncAt > after+20 {
		t.Fatalf("hourly run not scheduled soon: next in %ds", stored.UsageNextSyncAt-after)
	}
	if stored.UsageDataUntil != watermark || stored.UsageLastSuccessAt != watermark {
		t.Fatalf("watermark or success time changed without published data: until=%d success=%d", stored.UsageDataUntil, stored.UsageLastSuccessAt)
	}
	if !newAPITailNeedsIncrementalSync(stored, after) {
		t.Fatal("next run would not use hourly commits")
	}
}
