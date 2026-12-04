package monitor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewAPIQuotaDataWindowBuildsHourlyBuckets(t *testing.T) {
	from := int64(1_800_000_000 - 1_800_000_000%3600)
	to := from + 3*3600
	var gotQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/data/self" || r.Header.Get("Authorization") != "Bearer tok" || r.Header.Get("New-Api-User") != "31" {
			http.Error(w, "unexpected", http.StatusTeapot)
			return
		}
		gotQuery = r.URL.RawQuery
		_, _ = fmt.Fprintf(w, `{"success":true,"data":[
			{"model_name":"a","created_at":%d,"token_used":100,"count":3,"quota":500},
			{"model_name":"b","created_at":%d,"token_used":50,"count":2,"quota":0},
			{"model_name":"a","created_at":%d,"token_used":7,"count":1,"quota":250},
			{"model_name":"a","created_at":%d,"token_used":9,"count":9,"quota":999}]}`, from, from, from+2*3600, to)
	}))
	defer server.Close()
	row := ChannelUpstreamAccount{Domain: "q.example", Provider: upstreamProviderNewAPI, BaseURL: server.URL, UserID: 31, BalanceUnit: 500}
	result, err := fetchNewAPIQuotaDataWindow(context.Background(), server.Client(), row, newAPICredential{AccessToken: "tok"}, from, to, nil)
	if err != nil {
		t.Fatal(err)
	}
	if gotQuery != "end_timestamp="+strconv.FormatInt(to-1, 10)+"&start_timestamp="+strconv.FormatInt(from, 10) {
		t.Fatalf("query=%s", gotQuery)
	}
	if result.Adapter != upstreamUsageAdapterNewAPIQuotaData || result.DataUntil != to || len(result.Hours) != 3 {
		t.Fatalf("result=%+v", result)
	}
	h0, h1, h2 := result.Hours[0], result.Hours[1], result.Hours[2]
	if h0.HourTs != from || h0.Requests != 5 || h0.Quota != 500 || h0.Tokens != 150 || h0.CostUSD != 1 || h0.UnitPerUSD != 500 {
		t.Fatalf("hour0=%+v", h0)
	}
	// A closed hour without rows is published as an explicit zero bucket.
	if h1.HourTs != from+3600 || h1.Requests != 0 || h1.Quota != 0 {
		t.Fatalf("hour1=%+v", h1)
	}
	// Rows at or after `to` belong to the next window.
	if h2.HourTs != from+2*3600 || h2.Requests != 1 || h2.Quota != 250 || h2.SourceKind != upstreamUsageAdapterNewAPIQuotaData {
		t.Fatalf("hour2=%+v", h2)
	}
}

func TestNewAPIQuotaDataWindowRefusesSilentZeroAndAuthFailure(t *testing.T) {
	from := int64(1_800_000_000 - 1_800_000_000%3600)
	status := http.StatusOK
	body := `{"success":true,"data":[]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	row := ChannelUpstreamAccount{Domain: "q.example", Provider: upstreamProviderNewAPI, BaseURL: server.URL, UserID: 31}
	cred := newAPICredential{AccessToken: "tok"}
	if _, err := fetchNewAPIQuotaDataWindow(context.Background(), server.Client(), row, cred, from, from+3600, nil); err == nil || !strings.Contains(err.Error(), "没有任何记录") {
		t.Fatalf("empty dashboard must not publish zero spend: %v", err)
	}
	// Less than one hour (fresh tail right after the hour) may be empty.
	if result, err := fetchNewAPIQuotaDataWindow(context.Background(), server.Client(), row, cred, from, from+600, nil); err != nil || len(result.Hours) != 1 || result.Hours[0].Requests != 0 {
		t.Fatalf("short empty window: %+v %v", result, err)
	}
	body = `{"success":false,"message":"无权进行此操作"}`
	if _, err := fetchNewAPIQuotaDataWindow(context.Background(), server.Client(), row, cred, from, from+3600, nil); err == nil {
		t.Fatal("unsuccessful envelope accepted")
	}
	status, body = http.StatusUnauthorized, `{"success":false}`
	_, err := fetchNewAPIQuotaDataWindow(context.Background(), server.Client(), row, cred, from, from+3600, nil)
	var authErr *upstreamAuthError
	if !errors.As(err, &authErr) {
		t.Fatalf("401 must ask for reconnect: %v", err)
	}
	for _, w := range [][2]int64{{from + 1, from + 3600}, {from, from}, {from, from + 24*3600 + 3600}} {
		if _, err := fetchNewAPIQuotaDataWindow(context.Background(), server.Client(), row, cred, w[0], w[1], nil); err == nil {
			t.Fatalf("invalid window accepted: %v", w)
		}
	}
}

func TestNewAPIQuotaDataPlanBoundsWindows(t *testing.T) {
	now := int64(1_800_000_000)
	today := cstDayStart(now)
	row := ChannelUpstreamAccount{Provider: upstreamProviderNewAPI, UsageAdapter: upstreamUsageAdapterNewAPIQuotaData, UsageDataUntil: today - 3*86400, UsageBackfillCursor: today - 2*86400}

	// Stale tail: one day per run, starting at the watermark hour.
	plan := planUpstreamUsageSyncForLane(row, now, 7, upstreamUsageLaneTail)
	planNewAPIQuotaDataWindows(row, &plan, now)
	if plan.tailFrom != today-3*86400 || plan.tailTo != plan.tailFrom+86400 {
		t.Fatalf("stale tail plan=%+v", plan)
	}
	// Current tail stops short of the not-yet-flushed minutes.
	row.UsageDataUntil = now - 300
	plan = planUpstreamUsageSyncForLane(row, now, 7, upstreamUsageLaneTail)
	planNewAPIQuotaDataWindows(row, &plan, now)
	wantTailEnd := now - newAPIQuotaDataLagSeconds
	if plan.tailTo != wantTailEnd || plan.tailFrom%3600 != 0 || plan.tailFrom >= plan.tailTo {
		t.Fatalf("current tail plan=%+v", plan)
	}
	// History imports one whole closed day per request.
	plan = planUpstreamUsageSyncForLane(row, now, 7, upstreamUsageLaneHistory)
	planNewAPIQuotaDataWindows(row, &plan, now)
	if plan.backfillFrom != today-2*86400 || plan.backfillTo != today-86400 {
		t.Fatalf("history plan=%+v", plan)
	}
	// A mid-day cursor left by per-entry history stops at today.
	row.UsageBackfillCursor = today - 86400 + 8*3600
	plan = planUpstreamUsageSyncForLane(row, now, 7, upstreamUsageLaneHistory)
	planNewAPIQuotaDataWindows(row, &plan, now)
	if plan.backfillFrom != today-86400+8*3600 || plan.backfillTo != today {
		t.Fatalf("mid-day history plan=%+v", plan)
	}
	// Yesterday is not imported until its last minutes were flushed upstream.
	row.UsageBackfillCursor = today - 86400
	early := today + 300
	plan = planUpstreamUsageSyncForLane(row, early, 7, upstreamUsageLaneHistory)
	planNewAPIQuotaDataWindows(row, &plan, early)
	if plan.backfillTo > plan.backfillFrom {
		t.Fatalf("history imported a day ending %ds ago: %+v", early-plan.backfillTo, plan)
	}
	// Right after midnight the tail has nothing safe to read yet.
	row.UsageDataUntil = today - 60
	plan = planUpstreamUsageSyncForLane(row, early, 7, upstreamUsageLaneTail)
	planNewAPIQuotaDataWindows(row, &plan, early)
	if plan.tailTo > plan.tailFrom && plan.tailTo > early-newAPIQuotaDataLagSeconds {
		t.Fatalf("tail read unflushed minutes: %+v", plan)
	}
}

// End to end: a stale paged log account listed for the dashboard source
// catches up a day per run with one request and never touches /api/log/self.
func TestNewAPIQuotaDataSyncCatchesUpStaleAccount(t *testing.T) {
	var dataCalls, logCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/data/self":
			dataCalls.Add(1)
			from, _ := strconv.ParseInt(r.URL.Query().Get("start_timestamp"), 10, 64)
			to, _ := strconv.ParseInt(r.URL.Query().Get("end_timestamp"), 10, 64)
			rows := []string{}
			for h := from; h <= to; h += 3600 {
				rows = append(rows, fmt.Sprintf(`{"model_name":"m","created_at":%d,"token_used":10,"count":2,"quota":1000}`, h))
			}
			_, _ = fmt.Fprintf(w, `{"success":true,"data":[%s]}`, strings.Join(rows, ","))
		default:
			logCalls.Add(1)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	m := newChannelUpstreamTestMonitor(t)
	m.cfg.UpstreamUsageBackfillDays = 7
	m.cfg.UpstreamSyncTimeoutSec = 30
	domain := server.Listener.Addr().String()
	m.cfg.UpstreamNewAPIQuotaDataDomains = []string{domain}
	now := time.Now().Unix()
	today := cstDayStart(now)
	watermark := today - 2*86400 - 3600
	row := ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderNewAPI, BaseURL: server.URL, BalanceUnit: 500,
		Account: "31", UserID: 31, Enabled: true, UsageSyncEnabled: true,
		UsageStatus: upstreamStatusOK, UsageLastSuccessAt: watermark, UsageDataUntil: watermark,
		UsageNextSyncAt: now - 1, UsageBackfillDone: true, UsageTailMode: upstreamUsageTailModePaged,
		UsageAdapter: upstreamUsageAdapterNewAPILog,
	}
	if err := m.persistSyncedUpstreamAccount(context.Background(), &row, newAPICredential{AccessToken: "usage-token"}); err != nil {
		t.Fatal(err)
	}

	stored, err := m.syncStoredUpstreamUsage(context.Background(), domain)
	if err != nil {
		t.Fatal(err)
	}
	if dataCalls.Load() != 1 || logCalls.Load() != 0 {
		t.Fatalf("calls data=%d log=%d", dataCalls.Load(), logCalls.Load())
	}
	if stored.UsageAdapter != upstreamUsageAdapterNewAPIQuotaData || stored.UsageTailMode != "" || stored.UsageStatus != upstreamStatusOK {
		t.Fatalf("account=%+v", stored)
	}
	if stored.UsageDataUntil != watermark+86400 {
		t.Fatalf("watermark advanced %ds, want one day", stored.UsageDataUntil-watermark)
	}
	var hours []ChannelUpstreamUsageHour
	if err := m.storeDB.Where("domain = ?", domain).Order("hour_ts").Find(&hours).Error; err != nil {
		t.Fatal(err)
	}
	if len(hours) != 24 || hours[0].HourTs != watermark || hours[0].Requests != 2 || hours[0].Quota != 1000 || hours[0].CostUSD != 2 {
		t.Fatalf("hours=%d first=%+v", len(hours), hours[0])
	}
	if pricingLedgerAccountSupported(stored) {
		t.Fatal("dashboard totals must not be offered to the pricing ledger")
	}

	// Further runs walk forward to the current lag boundary.
	for i := 0; i < 4 && stored.UsageDataUntil < now-newAPIQuotaDataLagSeconds-60; i++ {
		if err := m.storeDB.Model(&ChannelUpstreamAccount{}).Where("domain = ?", domain).Update("usage_next_sync_at", 0).Error; err != nil {
			t.Fatal(err)
		}
		if stored, err = m.syncStoredUpstreamUsage(context.Background(), domain); err != nil {
			t.Fatal(err)
		}
	}
	after := time.Now().Unix()
	if stored.UsageDataUntil < now-newAPIQuotaDataLagSeconds || stored.UsageDataUntil > after-newAPIQuotaDataLagSeconds || logCalls.Load() != 0 {
		t.Fatalf("did not catch up: until=%d now=%d logCalls=%d", stored.UsageDataUntil, now, logCalls.Load())
	}

	// Removing the domain returns the account to per-entry logs.
	m.cfg.UpstreamNewAPIQuotaDataDomains = nil
	selectNewAPIUsageAdapter(m.cfg, &stored)
	if stored.UsageAdapter != upstreamUsageAdapterNewAPILog || newAPIUsesQuotaData(stored) {
		t.Fatalf("adapter after opt-out=%q", stored.UsageAdapter)
	}
}
