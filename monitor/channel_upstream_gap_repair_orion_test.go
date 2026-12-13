package monitor

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// denseOrionFixture serves count(hour) requests for each hour, 100 per page.
type denseOrionFixture struct {
	calls  atomic.Int64
	failAt atomic.Int64 // answer 502 from this call on; 0 = never
	count  func(hour int64) int
}

func (f *denseOrionFixture) serve(w http.ResponseWriter, r *http.Request) {
	call := f.calls.Add(1)
	if at := f.failAt.Load(); at > 0 && call >= at {
		http.Error(w, "upstream down", http.StatusBadGateway)
		return
	}
	from, _ := time.Parse(time.RFC3339Nano, r.URL.Query().Get("from"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("cursor"))
	total, items := f.count(from.Unix()), []any{}
	for i := offset; i < min(offset+100, total); i++ {
		items = append(items, orionItem(fmt.Sprintf("r-%d-%d", from.Unix(), i), from.Add(time.Duration(i%3600)*time.Second), 0.01, 100, 20))
	}
	var next any
	if offset+100 < total {
		next = strconv.Itoa(offset + 100)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"items": items, "next_cursor": next})
}

// modelrouter.best's shape: 00-08 stored, 09 holds 2398 seconds, 10-23 missing,
// and busy hours far above what one window or one call may read.
func newDenseOrionGap(t *testing.T) (*Monitor, *denseOrionFixture, string, int64) {
	t.Helper()
	fastGapRepairPacing(t)
	dayTs := cstDayStart(time.Now().Unix()) - 19*86400
	fixture := &denseOrionFixture{count: func(hour int64) int {
		switch (hour - dayTs) / 3600 {
		case 9:
			return 7050
		case 10:
			return 16000 // 160 pages read twice: more than one call's 300 requests
		}
		return 10
	}}
	server := httptest.NewServer(http.HandlerFunc(fixture.serve))
	t.Cleanup(server.Close)
	m := newChannelUpstreamTestMonitor(t)
	domain := server.Listener.Addr().String()
	row := ChannelUpstreamAccount{Domain: domain, Provider: upstreamProviderOrion, BaseURL: server.URL, Enabled: true, UsageSyncEnabled: true,
		UsageStatus: upstreamStatusOK, UsageAdapter: upstreamUsageAdapterOrion, UsageDataUntil: time.Now().Unix() - 60}
	if err := m.persistSyncedUpstreamAccount(t.Context(), &row, orionCredential{AccessToken: "smk_fixture"}); err != nil {
		t.Fatal(err)
	}
	for h := int64(0); h < 10; h++ {
		stored := ChannelUpstreamUsageHour{Domain: domain, HourTs: dayTs + h*3600, BucketSeconds: 3600, Provider: upstreamProviderOrion,
			SourceKind: upstreamUsageAdapterOrion, Requests: 10, Tokens: 1300, Quota: 0.1, CostUSD: 0.1, UnitPerUSD: 1, FetchedAt: 333}
		if h == 9 {
			stored.BucketSeconds, stored.Requests, stored.Tokens, stored.Quota, stored.CostUSD = 2398, 3614, 469820, 36.14, 36.14
		}
		if err := m.storeDB.Create(&stored).Error; err != nil {
			t.Fatal(err)
		}
	}
	return m, fixture, domain, dayTs
}

func orionStagingRows(t *testing.T, m *Monitor) (int64, int64) {
	t.Helper()
	var lanes, pages int64
	if err := m.storeDB.Model(&OrionUsageCheckpoint{}).Count(&lanes).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Model(&OrionUsagePage{}).Count(&pages).Error; err != nil {
		t.Fatal(err)
	}
	return lanes, pages
}

func TestUpstreamGapRepairOrionDenseDayResumesAcrossCalls(t *testing.T) {
	m, fixture, domain, dayTs := newDenseOrionGap(t)
	day := gapRepairDay(dayTs)
	var got upstreamGapRepairDayView
	rounds := 0
	for rounds = 1; rounds <= 10; rounds++ {
		before := fixture.calls.Load()
		view, err := m.runUpstreamGapRepair(t.Context(), domain, []string{day}, nil, "op")
		if err != nil {
			t.Fatal(err)
		}
		if used := fixture.calls.Load() - before; used > upstreamGapRepairMaxRequestsPerCall {
			t.Fatalf("round %d used %d upstream requests", rounds, used)
		}
		if n := len(gapRepairHours(t, m, domain, dayTs, dayTs+86400)); n != 10 {
			t.Fatalf("preview changed bills: rows=%d", n)
		}
		got = view.Days[0]
		if got.Status == upstreamGapDayReady {
			break
		}
		if got.Status != upstreamGapDayNotRead || !got.Resumable || !view.Incomplete || got.Digest != "" {
			t.Fatalf("round %d=%+v", rounds, got)
		}
	}
	const requests = 7050 + 16000 + 13*10
	if rounds < 2 || got.Status != upstreamGapDayReady || got.Requests != requests || got.FetchedHours != 15 || got.CostUSD < requests*0.01-1e-6 || got.CostUSD > requests*0.01+1e-6 {
		t.Fatalf("rounds=%d view=%+v", rounds, got)
	}
	before := fixture.calls.Load()
	applied, err := m.runUpstreamGapRepair(t.Context(), domain, []string{day}, map[string]string{day: got.Digest}, "op")
	if err != nil || applied.Days[0].Status != upstreamGapDayApplied {
		t.Fatalf("apply=%+v err=%v", applied, err)
	}
	if used := fixture.calls.Load() - before; used != 1 {
		t.Fatalf("apply read %d upstream pages, want the identity anchor only", used)
	}
	hours := gapRepairHours(t, m, domain, dayTs, dayTs+86400)
	if len(hours) != 24 || hours[8].FetchedAt != 333 || hours[9].BucketSeconds != 3600 || hours[9].Requests != 7050 || hours[10].Requests != 16000 {
		t.Fatalf("rows=%d h9=%+v h10=%+v", len(hours), hours[9], hours[10])
	}
	if lanes, pages := orionStagingRows(t, m); lanes != 0 || pages != 0 {
		t.Fatalf("staging left after apply: lanes=%d pages=%d", lanes, pages)
	}
}

func TestUpstreamGapRepairOrionKeepsProgressAfterFailureAndDropsStale(t *testing.T) {
	m, fixture, domain, dayTs := newDenseOrionGap(t)
	day := gapRepairDay(dayTs)
	fixture.failAt.Store(60)
	view, err := m.runUpstreamGapRepair(t.Context(), domain, []string{day}, nil, "op")
	if err != nil || view.Days[0].Status == upstreamGapDayReady || view.Days[0].Digest != "" {
		t.Fatalf("failed read=%+v err=%v", view, err)
	}
	lanes, pages := orionStagingRows(t, m)
	if lanes != 1 || pages != 58 { // one anchor read, 58 good pages
		t.Fatalf("progress lost: lanes=%d pages=%d", lanes, pages)
	}
	// An abandoned read is not continued a day later.
	if err := m.discardStaleOrionGapStaging(t.Context(), domain, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	if lanes, _ = orionStagingRows(t, m); lanes != 1 {
		t.Fatal("fresh staging dropped")
	}
	tail := OrionUsageCheckpoint{Domain: domain, Lane: "tail", NextPage: 2, UpdatedAt: 1}
	if err := m.storeDB.Create(&tail).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.discardStaleOrionGapStaging(t.Context(), domain, time.Now().Unix()+orionGapStagingMaxSeconds+5); err != nil {
		t.Fatal(err)
	}
	if lanes, pages = orionStagingRows(t, m); lanes != 1 || pages != 0 {
		t.Fatalf("stale staging or the sync's own lane mishandled: lanes=%d pages=%d", lanes, pages)
	}
}
