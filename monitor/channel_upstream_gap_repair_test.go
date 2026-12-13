package monitor

import (
	"bytes"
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

func gapRepairDay(ts int64) string {
	return time.Unix(ts, 0).In(cstLocation).Format("2006-01-02")
}

func fastGapRepairPacing(t *testing.T) {
	t.Helper()
	previous := upstreamGapRepairRequestInterval
	upstreamGapRepairRequestInterval = 0
	t.Cleanup(func() { upstreamGapRepairRequestInterval = previous })
}

func newGapRepairNewAPIAccount(t *testing.T, m *Monitor, baseURL, domain string) ChannelUpstreamAccount {
	t.Helper()
	today := cstDayStart(time.Now().Unix())
	row := ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderNewAPI, BaseURL: baseURL, UserID: 31, BalanceUnit: 500000,
		Enabled: true, UsageSyncEnabled: true, UsageStatus: upstreamStatusOK, UsageAdapter: upstreamUsageAdapterNewAPILog,
		UsageDataUntil: today + 600, UsageBackfillCursor: today, UsageBackfillDone: true,
	}
	if err := m.persistSyncedUpstreamAccount(t.Context(), &row, newAPICredential{AccessToken: "usage-token"}); err != nil {
		t.Fatal(err)
	}
	return row
}

func assertGapRepairCursorsUnchanged(t *testing.T, m *Monitor, want ChannelUpstreamAccount) {
	t.Helper()
	var got ChannelUpstreamAccount
	if err := m.storeDB.First(&got, "domain = ?", want.Domain).Error; err != nil {
		t.Fatal(err)
	}
	if got.UsageDataUntil != want.UsageDataUntil || got.UsageBackfillCursor != want.UsageBackfillCursor || got.UsageBackfillDone != want.UsageBackfillDone ||
		got.UsageAdapter != want.UsageAdapter || got.UsageTailMode != want.UsageTailMode || got.UsageNextSyncAt != want.UsageNextSyncAt ||
		got.UsageBackfillNextSyncAt != want.UsageBackfillNextSyncAt || got.UsageStatus != want.UsageStatus {
		t.Fatalf("gap repair changed live sync state: got %+v want %+v", got, want)
	}
}

func gapRepairHours(t *testing.T, m *Monitor, domain string, from, to int64) []ChannelUpstreamUsageHour {
	t.Helper()
	var hours []ChannelUpstreamUsageHour
	if err := m.storeDB.Where("domain = ? AND hour_ts >= ? AND hour_ts < ?", domain, from, to).Order("hour_ts ASC").Find(&hours).Error; err != nil {
		t.Fatal(err)
	}
	return hours
}

func TestUpstreamGapRepairNewAPIFillsOnlyMissingHours(t *testing.T) {
	fastGapRepairPacing(t)
	dayTs := cstDayStart(time.Now().Unix()) - 20*86400
	anchorHour := dayTs + 3*86400 + 2*3600
	var rows []upstreamUsageFixtureRow
	for h := int64(0); h < 24; h++ {
		rows = append(rows, upstreamUsageFixtureRow{ID: int64(len(rows) + 1), CreatedAt: dayTs + h*3600 + 60})
	}
	rows = append(rows,
		upstreamUsageFixtureRow{ID: int64(len(rows) + 1), CreatedAt: dayTs + 86400 + 3600 + 5},
		upstreamUsageFixtureRow{ID: int64(len(rows) + 2), CreatedAt: dayTs + 86400 + 2*3600 + 5},
		upstreamUsageFixtureRow{ID: int64(len(rows) + 3), CreatedAt: anchorHour + 10},
		upstreamUsageFixtureRow{ID: int64(len(rows) + 4), CreatedAt: anchorHour + 20},
	)
	server, queries := newUpstreamUsageFixtureServer(t, rows, nil)
	m := newChannelUpstreamTestMonitor(t)
	domain := server.Listener.Addr().String()
	row := newGapRepairNewAPIAccount(t, m, server.URL, domain)
	// Hours 00-05 of the first day were stored earlier as zero; the repair
	// must never rewrite them even though the upstream now reports usage.
	for h := int64(0); h < 6; h++ {
		stored := ChannelUpstreamUsageHour{Domain: domain, HourTs: dayTs + h*3600, BucketSeconds: 3600, Provider: upstreamProviderNewAPI,
			UnitPerUSD: 500000, FetchedAt: 111}
		if err := m.storeDB.Create(&stored).Error; err != nil {
			t.Fatal(err)
		}
	}
	anchor := ChannelUpstreamUsageHour{Domain: domain, HourTs: anchorHour, BucketSeconds: 3600, Provider: upstreamProviderNewAPI,
		Requests: 2, Tokens: 6, Quota: 1000000, CostUSD: 2, UnitPerUSD: 500000, FetchedAt: 222}
	if err := m.storeDB.Create(&anchor).Error; err != nil {
		t.Fatal(err)
	}
	days := []string{gapRepairDay(dayTs), gapRepairDay(dayTs + 86400), gapRepairDay(dayTs + 2*86400)}

	// A changed anchor proves nothing about the account: refuse before reading gaps.
	if err := m.storeDB.Model(&ChannelUpstreamUsageHour{}).Where("domain = ? AND hour_ts = ?", domain, anchorHour).Update("requests", 3).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := m.runUpstreamGapRepair(t.Context(), domain, days, nil, "test-operator"); !errors.Is(err, errUpstreamGapRepairRefused) {
		t.Fatalf("mismatched anchor accepted: %v", err)
	}
	if err := m.storeDB.Model(&ChannelUpstreamUsageHour{}).Where("domain = ? AND hour_ts = ?", domain, anchorHour).Update("requests", 2).Error; err != nil {
		t.Fatal(err)
	}

	preview, err := m.runUpstreamGapRepair(t.Context(), domain, days, nil, "test-operator")
	if err != nil {
		t.Fatal(err)
	}
	if !preview.AnchorMatched || preview.AnchorHourTs != anchorHour || len(preview.Days) != 3 {
		t.Fatalf("preview=%+v", preview)
	}
	first, second, third := preview.Days[0], preview.Days[1], preview.Days[2]
	if first.Status != upstreamGapDayReady || first.ExistingHours != 6 || len(first.MissingHours) != 18 || first.MissingHours[0] != 6 ||
		first.Requests != 18 || first.Tokens != 54 || first.CostUSD != 18 || len(first.Digest) != 64 {
		t.Fatalf("first day preview=%+v", first)
	}
	if second.Status != upstreamGapDayReady || second.FetchedHours != 24 || second.NonzeroHours != 2 || second.Requests != 2 || second.CostUSD != 2 {
		t.Fatalf("second day preview=%+v", second)
	}
	if third.Status != upstreamGapDayEmpty || third.Digest != "" {
		t.Fatalf("empty upstream day must not be offered as zero spend: %+v", third)
	}
	if got := gapRepairHours(t, m, domain, dayTs, dayTs+3*86400); len(got) != 6 {
		t.Fatalf("preview wrote usage facts: %d rows", len(got))
	}

	bad := map[string]string{first.Day: strings.Repeat("a", 64)}
	rejected, err := m.runUpstreamGapRepair(t.Context(), domain, []string{first.Day}, bad, "test-operator")
	if err != nil || rejected.Days[0].Status != upstreamGapDayRejected {
		t.Fatalf("digest mismatch accepted: %+v err=%v", rejected, err)
	}
	if got := gapRepairHours(t, m, domain, dayTs, dayTs+86400); len(got) != 6 {
		t.Fatalf("rejected apply wrote rows: %d", len(got))
	}

	approvals := map[string]string{first.Day: first.Digest, second.Day: second.Digest}
	queriesBefore := queries.Load()
	applied, err := m.runUpstreamGapRepair(t.Context(), domain, []string{first.Day, second.Day}, approvals, "test-operator")
	if err != nil || applied.Days[0].Status != upstreamGapDayApplied || applied.Days[1].Status != upstreamGapDayApplied {
		t.Fatalf("apply=%+v err=%v", applied, err)
	}
	if queries.Load() == queriesBefore {
		t.Fatal("apply did not re-read the upstream")
	}
	firstDay := gapRepairHours(t, m, domain, dayTs, dayTs+86400)
	if len(firstDay) != 24 {
		t.Fatalf("first day rows=%d", len(firstDay))
	}
	fresh, err := m.syncNewAPIUsage(t.Context(), row, newAPICredential{AccessToken: "usage-token"}, dayTs+6*3600, dayTs+86400, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i, hour := range firstDay {
		if i < 6 {
			if hour.Requests != 0 || hour.FetchedAt != 111 || hour.CostUSD != 0 {
				t.Fatalf("existing hour %d was rewritten: %+v", i, hour)
			}
			continue
		}
		want := fresh.Hours[i-6]
		if hour.Requests != want.Requests || hour.Tokens != want.Tokens || hour.Quota != want.Quota || hour.CostUSD != 1 || hour.UnitPerUSD != 500000 ||
			hour.Provider != upstreamProviderNewAPI || hour.BucketSeconds != 3600 || hour.SourceKind != "" || hour.Provisional || hour.FetchedAt == 0 {
			t.Fatalf("repaired hour %d differs from a tail row: got %+v want %+v", i, hour, want)
		}
	}
	if secondDay := gapRepairHours(t, m, domain, dayTs+86400, dayTs+2*86400); len(secondDay) != 24 || secondDay[0].Requests != 0 || secondDay[1].Requests != 1 {
		t.Fatalf("second day rows=%+v", secondDay)
	}
	var receipts []ChannelUpstreamHistoricalRepair
	if err := m.storeDB.Where("domain = ?", domain).Order("day_ts ASC").Find(&receipts).Error; err != nil {
		t.Fatal(err)
	}
	if len(receipts) != 2 || receipts[0].Adapter != "missing_hours:newapi_log" || receipts[0].Provider != upstreamProviderNewAPI ||
		receipts[0].Digest != first.Digest || receipts[0].Requests != 18 || receipts[0].CostUSD != 18 || receipts[0].Actor != "test-operator" {
		t.Fatalf("receipts=%+v", receipts)
	}
	assertGapRepairCursorsUnchanged(t, m, row)

	again, err := m.runUpstreamGapRepair(t.Context(), domain, []string{first.Day}, approvals, "test-operator")
	if err != nil || again.Days[0].Status != upstreamGapDayRejected || !strings.Contains(again.Days[0].Reason, "回执") {
		t.Fatalf("repeat apply was not rejected by its receipt: %+v err=%v", again, err)
	}
}

func TestUpstreamGapRepairCapHitWritesNothing(t *testing.T) {
	fastGapRepairPacing(t)
	dayTs := cstDayStart(time.Now().Unix()) - 5*86400
	dense := dayTs + 12*3600
	rows := usageFixtureRows(6001, dense, 3600)
	rows = append(rows, upstreamUsageFixtureRow{ID: 7000, CreatedAt: dayTs + 3*3600 + 1})
	server, _ := newUpstreamUsageFixtureServer(t, rows, nil)
	m := newChannelUpstreamTestMonitor(t)
	domain := server.Listener.Addr().String()
	row := newGapRepairNewAPIAccount(t, m, server.URL, domain)
	for hour := dayTs; hour < dayTs+86400; hour += 3600 {
		if hour == dense {
			continue
		}
		stored := ChannelUpstreamUsageHour{Domain: domain, HourTs: hour, BucketSeconds: 3600, Provider: upstreamProviderNewAPI, UnitPerUSD: 500000}
		if hour == dayTs+3*3600 {
			stored.Requests, stored.Tokens, stored.Quota, stored.CostUSD = 1, 3, 500000, 1
		}
		if err := m.storeDB.Create(&stored).Error; err != nil {
			t.Fatal(err)
		}
	}
	preview, err := m.runUpstreamGapRepair(t.Context(), domain, []string{gapRepairDay(dayTs)}, nil, "test-operator")
	if err != nil {
		t.Fatal(err)
	}
	day := preview.Days[0]
	if !preview.Incomplete || day.Status != upstreamGapDayIncomplete || day.Digest != "" || !strings.Contains(day.Reason, "安全上限") {
		t.Fatalf("cap hit was not reported as incomplete: %+v", preview)
	}
	if got := gapRepairHours(t, m, domain, dayTs, dayTs+86400); len(got) != 23 {
		t.Fatalf("cap hit wrote rows: %d", len(got))
	}
	var receipts int64
	if err := m.storeDB.Model(&ChannelUpstreamHistoricalRepair{}).Where("domain = ?", domain).Count(&receipts).Error; err != nil || receipts != 0 {
		t.Fatalf("receipts=%d err=%v", receipts, err)
	}
	assertGapRepairCursorsUnchanged(t, m, row)
}

func newGapRepairOrionServer(t *testing.T, items func(from, to time.Time) []any, calls *atomic.Int64) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/console/me/requests" || r.Header.Get("Authorization") != "Bearer smk_fixture" {
			http.Error(w, "unexpected", http.StatusUnauthorized)
			return
		}
		calls.Add(1)
		from, errFrom := time.Parse(time.RFC3339Nano, r.URL.Query().Get("from"))
		to, errTo := time.Parse(time.RFC3339Nano, r.URL.Query().Get("to"))
		if errFrom != nil || errTo != nil {
			http.Error(w, "bad window", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": items(from, to), "next_cursor": nil})
	}))
	t.Cleanup(server.Close)
	return server
}

func TestUpstreamGapRepairOrionFillsMissingHoursOfClosedDay(t *testing.T) {
	fastGapRepairPacing(t)
	dayTs := cstDayStart(time.Now().Unix()) - 30*86400
	quietHour := dayTs + 15*3600
	var calls atomic.Int64
	server := newGapRepairOrionServer(t, func(from, to time.Time) []any {
		if to.Sub(from) != time.Hour || from.Unix() == quietHour {
			return []any{}
		}
		return []any{orionItem("r-"+from.Format("150405"), from.Add(5*time.Minute), 0.5, 100, 20)}
	}, &calls)
	m := newChannelUpstreamTestMonitor(t)
	domain := server.Listener.Addr().String()
	row := ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderOrion, BaseURL: server.URL, Enabled: true, UsageSyncEnabled: true,
		UsageStatus: upstreamStatusOK, UsageAdapter: upstreamUsageAdapterOrion, UsageDataUntil: time.Now().Unix() - 60,
		UsageBackfillCursor: dayTs - 60*86400, UsageBackfillDone: false, UsageBackfillNextSyncAt: time.Now().Unix() + 1200,
	}
	if err := m.persistSyncedUpstreamAccount(t.Context(), &row, orionCredential{AccessToken: "smk_fixture"}); err != nil {
		t.Fatal(err)
	}
	for h := int64(0); h < 10; h++ {
		stored := ChannelUpstreamUsageHour{Domain: domain, HourTs: dayTs + h*3600, BucketSeconds: 3600, Provider: upstreamProviderOrion,
			SourceKind: upstreamUsageAdapterOrion, Requests: 1, Tokens: 130, Quota: 0.5, CostUSD: 0.5, UnitPerUSD: 1, FetchedAt: 333}
		if err := m.storeDB.Create(&stored).Error; err != nil {
			t.Fatal(err)
		}
	}
	day := gapRepairDay(dayTs)
	preview, err := m.runUpstreamGapRepair(t.Context(), domain, []string{day}, nil, "test-operator")
	if err != nil {
		t.Fatal(err)
	}
	got := preview.Days[0]
	if got.Status != upstreamGapDayReady || got.ExistingHours != 10 || len(got.MissingHours) != 14 || got.MissingHours[0] != 10 ||
		got.FetchedHours != 14 || got.NonzeroHours != 13 || got.Requests != 13 || got.CostUSD != 6.5 || calls.Load() != 29 { // anchor, then every hour read twice
		t.Fatalf("orion preview=%+v calls=%d", got, calls.Load())
	}
	applied, err := m.runUpstreamGapRepair(t.Context(), domain, []string{day}, map[string]string{day: got.Digest}, "test-operator")
	if err != nil || applied.Days[0].Status != upstreamGapDayApplied {
		t.Fatalf("orion apply=%+v err=%v", applied, err)
	}
	hours := gapRepairHours(t, m, domain, dayTs, dayTs+86400)
	if len(hours) != 24 {
		t.Fatalf("orion day rows=%d", len(hours))
	}
	for i, hour := range hours {
		if i < 10 && hour.FetchedAt != 333 {
			t.Fatalf("existing orion hour %d rewritten: %+v", i, hour)
		}
		wantRequests := int64(1)
		if hour.HourTs == quietHour {
			wantRequests = 0
		}
		if hour.Requests != wantRequests || hour.SourceKind != upstreamUsageAdapterOrion || hour.UnitPerUSD != 1 || hour.Provider != upstreamProviderOrion ||
			hour.BucketSeconds != 3600 || hour.Provisional || (wantRequests == 1 && (hour.CostUSD != 0.5 || hour.Tokens != 130)) {
			t.Fatalf("orion hour %d=%+v", i, hour)
		}
	}
	var receipt ChannelUpstreamHistoricalRepair
	if err := m.storeDB.First(&receipt, "domain = ? AND day_ts = ?", domain, dayTs).Error; err != nil || receipt.Adapter != "missing_hours:orion_requests" || receipt.CostUSD != 6.5 {
		t.Fatalf("orion receipt=%+v err=%v", receipt, err)
	}
	assertGapRepairCursorsUnchanged(t, m, row)
}

func TestUpstreamGapRepairRejectsBusyAccountAndGatesEndpoint(t *testing.T) {
	var calls atomic.Int64
	server := newGapRepairOrionServer(t, func(time.Time, time.Time) []any { return []any{} }, &calls)
	m := newChannelUpstreamTestMonitor(t)
	domain := server.Listener.Addr().String()
	row := ChannelUpstreamAccount{Domain: domain, Provider: upstreamProviderOrion, BaseURL: server.URL, Enabled: true, UsageSyncEnabled: true, UsageStatus: upstreamStatusOK}
	if err := m.persistSyncedUpstreamAccount(t.Context(), &row, orionCredential{AccessToken: "smk_fixture"}); err != nil {
		t.Fatal(err)
	}
	day := gapRepairDay(cstDayStart(time.Now().Unix()) - 3*86400)
	router := gin.New()
	router.POST("/preview", func(c *gin.Context) { c.Set("uname", "root-fixture"); m.previewUpstreamGapRepairHandler(c) })
	post := func() int {
		body := []byte(`{"domain":"` + domain + `","from":"` + day + `","to":"` + day + `"}`)
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/preview", bytes.NewReader(body)))
		return recorder.Code
	}
	m.cfg.UpstreamUsageSyncEnabled = true
	if status := post(); status != http.StatusServiceUnavailable {
		t.Fatalf("disabled repair status=%d", status)
	}
	m.cfg.UpstreamUsageHistoryRepairEnabled = true
	if status := post(); status != http.StatusForbidden {
		t.Fatalf("unlisted domain status=%d", status)
	}
	m.cfg.UpstreamUsageHistoryRepairDomains = []string{domain}
	// An in-flight sync of the same account holds its gate.
	release, err := m.tryAcquireUpstreamAccountBackground(domain)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.runUpstreamGapRepair(t.Context(), domain, []string{day}, nil, "test-operator"); !errors.Is(err, errUpstreamAccountBusy) {
		t.Fatalf("repair ran concurrently with a sync: %v", err)
	}
	if status := post(); status != http.StatusConflict {
		t.Fatalf("busy repair status=%d", status)
	}
	release()
	if calls.Load() != 0 {
		t.Fatalf("busy repair reached the upstream %d times", calls.Load())
	}
	if _, _, err := parseUpstreamGapRepairDays(upstreamGapRepairInput{From: gapRepairDay(cstDayStart(time.Now().Unix()) - 60*86400), To: day}, false, time.Now()); err == nil {
		t.Fatal("range over the day limit accepted")
	}
	if _, _, err := parseClosedHistoricalDay(gapRepairDay(time.Now().Unix()), time.Now()); err == nil {
		t.Fatal("open day accepted")
	}
}
