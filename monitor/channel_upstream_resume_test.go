package monitor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestTencentResumeLargeMonthAndRejectDrift(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	now := time.Date(2026, 12, 17, 18, 0, 0, 0, cstLocation)
	start := time.Date(2026, 12, 16, 17, 0, 0, 0, cstLocation).Unix()
	n := tencentBillMaxPages*tencentBillPageSize + 7
	rows := make([]tencentBillItem, n)
	for i := range rows {
		rows[i] = tencentMinuteRow(fmt.Sprint("row", i), "2026-12-16 17:03:00", "0.00000001", "0.001")
	}
	f, client := startTencentBillServer(t, now, map[string][]tencentBillItem{"2026-12": rows})
	run := func(budget int) (upstreamUsageResult, error) {
		return m.fetchTencentUsageWindow(t.Context(), client, tencentFixtureAccount, tencentFixtureCred, start, start+3600, newUpstreamUsageRequestPacer(budget, 0))
	}
	partial, err := run(60)
	if !errors.Is(err, errTencentBillPending) || partial.DataUntil != 0 || len(partial.Hours) != 0 {
		t.Fatalf("partial=%+v err=%v", partial, err)
	}
	got, err := run(5)
	if err != nil || got.DataUntil != start+3600 || len(got.Hours) != 1 || got.Hours[0].Tokens != int64(n) || got.Hours[0].Quota != float64(n)/1e8 {
		t.Fatalf("result=%+v err=%v", got, err)
	}
	if len(f.calls) > tencentBillMaxPages+5 {
		t.Fatal("replayed entire month")
	}
	if _, err = run(3); !errors.Is(err, errTencentBillPending) {
		t.Fatal(err)
	}
	rows[600].ID = "changed"
	got, err = run(5)
	if err == nil || !strings.Contains(err.Error(), "边界变化") || got.DataUntil != 0 {
		t.Fatalf("drift: %+v err=%v", got, err)
	}
	var count int64
	if err := m.storeDB.Model(&TencentBillCheckpoint{}).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("stale checkpoint: %d %v", count, err)
	}
}

// Waiting for a request slot between two pages pauses the read with its progress
// saved; it must not be reported as never having reached the provider.
func TestTencentQueueTimeoutAfterPagesIsAPause(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	now := time.Date(2026, 12, 17, 18, 0, 0, 0, cstLocation)
	start := time.Date(2026, 12, 16, 17, 0, 0, 0, cstLocation).Unix()
	rows := make([]tencentBillItem, 3*tencentBillPageSize)
	for i := range rows {
		rows[i] = tencentMinuteRow(fmt.Sprint("row", i), "2026-12-16 17:03:00", "0.00000001", "0.001")
	}
	_, client := startTencentBillServer(t, now, map[string][]tencentBillItem{"2026-12": rows})
	base := client.Transport
	allowed := 0
	client.Transport = tencentQueueFixture(func(r *http.Request) (*http.Response, error) {
		if allowed--; allowed < 0 {
			return nil, &upstreamLocalQueueError{err: context.DeadlineExceeded}
		}
		return base.RoundTrip(r)
	})
	run := func(pages int) error {
		allowed = pages
		_, err := m.fetchTencentUsageWindow(t.Context(), client, tencentFixtureAccount, tencentFixtureCred, start, start+3600, newUpstreamUsageRequestPacer(60, 0))
		return err
	}
	if err := run(2); !errors.Is(err, errTencentBillPending) {
		t.Fatalf("saved progress reported as %v", err)
	}
	if err := run(0); !isUpstreamLocalQueueTimeout(err) {
		t.Fatalf("no progress reported as %v", err)
	}
	if err := run(4); err != nil { // Two boundary checks, the last page, the end.
		t.Fatalf("did not resume: %v", err)
	}
}

type tencentQueueFixture func(*http.Request) (*http.Response, error)

func (f tencentQueueFixture) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTencentResumeAtBillMonthBoundary(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, cstLocation)
	from := time.Date(2026, 11, 30, 23, 0, 0, 0, cstLocation).Unix()
	_, client := startTencentBillServer(t, now, map[string][]tencentBillItem{
		"2026-11": {tencentMinuteRow("nov", "2026-11-30 23:01:00", "1", "1")},
		"2026-12": {tencentMinuteRow("late", "2026-11-30 23:57:00", "2", "3")},
	})
	run := func() (upstreamUsageResult, error) {
		return m.fetchTencentUsageWindow(t.Context(), client, tencentFixtureAccount, tencentFixtureCred, from, from+3600, newUpstreamUsageRequestPacer(2, 0))
	}
	if part, err := run(); !errors.Is(err, errTencentBillPending) || len(part.Hours) > 0 || part.DataUntil > 0 {
		t.Fatalf("cross-month partial: %+v %v", part, err)
	}
	full, err := run()
	if err != nil || len(full.Hours) != 1 || full.Hours[0].Quota != 3 || full.Hours[0].Tokens != 4000 {
		t.Fatalf("late bill %+v %v", full, err)
	}
}

func TestTencentWaitingDoesNotOccupyHistorySlot(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	now := time.Date(2026, 12, 17, 2, 0, 0, 0, cstLocation).Unix()
	row := ChannelUpstreamAccount{Domain: "a.example", Provider: upstreamProviderTencent, Enabled: true, UsageSyncEnabled: true, UsageStatus: upstreamStatusOK, UsageBackfillCursor: tencentPublishThrough(now)}
	if err := m.storeDB.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	row.Domain = "b.example"
	row.Provider = upstreamProviderNewAPI
	if err := m.storeDB.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"b.example", "a.example"} {
		got, err := m.loadDueUpstreamUsageAccountsForLane(t.Context(), now+int64(i)*3600, 1, upstreamUsageLaneHistory)
		if err != nil || len(got) != 1 || got[0].Domain != want {
			t.Fatalf("round %d rows=%d err=%v", i, len(got), err)
		}
	}
}

func TestNewAPITailReviewDoesNotBlockFreshness(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	from := time.Date(2026, 12, 16, 23, 0, 0, 0, cstLocation).Unix()
	now := from + 3600 + 180
	backend, _ := newUpstreamUsageFixtureServer(t, usageFixtureRows(20, from, 3600), nil)
	row := ChannelUpstreamAccount{Domain: backend.Listener.Addr().String(), Provider: upstreamProviderNewAPI, BaseURL: backend.URL, UserID: 31, BalanceUnit: 500000, UsageDataUntil: from + 3600, UsageTailMode: upstreamUsageTailModeHourly}
	cred := newAPICredential{AccessToken: "usage-token"}
	fresh, _, _, err := m.syncNewAPITailIncremental(t.Context(), row, cred, from, now, now, newUpstreamUsageRequestPacer(1, 0))
	applyUpstreamUsageResult(&row, fresh, err, now, m.cfg)
	if err != nil || row.UsageStatus != upstreamStatusOK || row.UsageDataUntil != now || row.UsageReviewProgress == "" {
		t.Fatalf("fresh=%+v err=%v", fresh, err)
	}
	if _, err := m.deferUsageReview(t.Context(), row.Domain, from, from+3600, &upstreamHTTPError{Status: 504}); err != nil {
		t.Fatal(err)
	}
	for _, code := range []int{401, 429} {
		if _, err := m.deferUsageReview(t.Context(), row.Domain, from, from+3600, &upstreamHTTPError{Status: code}); err == nil {
			t.Fatalf("masked %d", code)
		}
	}
	progress, err := m.reviewNewAPIOverlap(t.Context(), row, cred, now, now, now, newUpstreamUsageRequestPacer(4, 0))
	if err != nil || progress == "" {
		t.Fatalf("progress %q %v", progress, err)
	}
	var partial UsageReviewSegment
	if err := m.storeDB.First(&partial).Error; err != nil || partial.Next <= from {
		t.Fatalf("not resumed: %+v %v", partial, err)
	}
	var count int64
	if err := m.storeDB.Model(&ChannelUpstreamUsageHour{}).Where("hour_ts = ?", from).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("partial publication: %d %v", count, err)
	}
	progress, err = m.reviewNewAPIOverlap(t.Context(), row, cred, now, now, now, newUpstreamUsageRequestPacer(50, 0))
	if err != nil || progress != "" {
		t.Fatalf("not complete %s %v", progress, err)
	}
	var h ChannelUpstreamUsageHour
	if err := m.storeDB.First(&h, "hour_ts = ?", from).Error; err != nil || h.Requests != 20 {
		t.Fatalf("%+v err=%v", h, err)
	}
}

func TestNewAPITailSlowDenseResumesToCompletion(t *testing.T) {
	from := time.Date(2026, 12, 16, 20, 0, 0, 0, cstLocation).Unix()
	now := from + 3900
	front := newSlowUsageFront(t, usageFixtureRows(7500, from, 3600), 0, true)
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	row := ChannelUpstreamAccount{Domain: front.Listener.Addr().String(), Provider: upstreamProviderNewAPI, BaseURL: front.URL, UserID: 31, BalanceUnit: 500000, UsageDataUntil: from, UsageTailMode: upstreamUsageTailModePaged}
	cred := newAPICredential{AccessToken: "usage-token"}
	for round := range 6 {
		result, yield, _, err := m.syncNewAPITailIncremental(t.Context(), row, cred, from, now, now, newUpstreamUsageRequestPacer(upstreamUsageMaxRequestsPerRun, 0))
		if round == 0 {
			if !isNewAPIBackfillTimeout(err) || yield || result.DataUntil != from {
				t.Fatalf("missing initial failure: %+v %v", result, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if yield {
			if result.DataUntil != from {
				t.Fatalf("advanced before full hour: %+v", result)
			}
			continue
		}
		var h ChannelUpstreamUsageHour
		if err := m.storeDB.First(&h, "domain=? AND hour_ts=?", row.Domain, from).Error; err != nil || h.Requests != 7500 || result.DataUntil != now {
			t.Fatalf("published: %+v %v %d", h, err, result.DataUntil)
		}
		return
	}
	t.Fatal("slow dense hour never completed")
}
