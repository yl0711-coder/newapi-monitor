package monitor

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func carryoverFixture(t *testing.T) (*Monitor, ChannelUpstreamAccount, ChannelUpstreamAccount, int64) {
	t.Helper()
	m := newChannelUpstreamTestMonitor(t)
	day := cstDayStart(time.Now().Unix()) - 40*86400
	oldAccount := ChannelUpstreamAccount{Domain: "switched.example", Provider: upstreamProviderNewAPI, BaseURL: "https://switched.example",
		UserID: 7, BalanceUnit: 500000, Enabled: true, UsageSyncEnabled: true, UsageStatus: upstreamStatusOK, UpdatedAt: time.Now().Unix()}
	if err := m.persistSyncedUpstreamAccount(t.Context(), &oldAccount, newAPICredential{AccessToken: "old-token"}); err != nil {
		t.Fatal(err)
	}
	for h := int64(0); h < 24; h++ {
		row := ChannelUpstreamUsageHour{Domain: oldAccount.Domain, HourTs: day + h*3600, BucketSeconds: 3600, Provider: upstreamProviderNewAPI, UnitPerUSD: 500000, FetchedAt: 100}
		if h == 3 || h == 4 {
			row.Requests, row.Tokens, row.Quota, row.CostUSD = 10, 100, 750000, 1.5
		}
		if err := m.storeDB.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	next := ChannelUpstreamAccount{Domain: oldAccount.Domain, Provider: upstreamProviderSub2API, BaseURL: oldAccount.BaseURL, Account: "new", UserID: 9,
		Enabled: true, UsageSyncEnabled: true, UsageStatus: upstreamStatusOK, UsageAdapter: upstreamUsageAdapterSub2Trend, UpdatedAt: time.Now().Unix()}
	return m, oldAccount, next, day
}

func carryoverZeroDay(domain, provider string, day int64) []ChannelUpstreamUsageHour {
	hours := make([]ChannelUpstreamUsageHour, 24)
	for h := range hours {
		hours[h] = ChannelUpstreamUsageHour{Domain: domain, HourTs: day + int64(h)*3600, BucketSeconds: 3600, Provider: provider, SourceKind: sub2VerifiedDaySource}
	}
	return hours
}

func carryoverCost(rows []ChannelUpstreamUsageHour) (total float64) {
	for _, row := range rows {
		total += row.CostUSD
	}
	return total
}

func TestIdentityChangeKeepsPreviousBillsThroughZeroBackfill(t *testing.T) {
	m, _, next, day := carryoverFixture(t)
	// An unfinished empty hour must not be carried as if it were a bill.
	if err := m.storeDB.Create(&ChannelUpstreamUsageHour{Domain: next.Domain, HourTs: day + 86400, BucketSeconds: 900, Provider: upstreamProviderNewAPI, Provisional: true}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.persistUpstreamAccountIdentityChange(t.Context(), &next, true, false); err != nil {
		t.Fatal(err)
	}
	if extra := gapRepairHours(t, m, next.Domain, day+86400, day+2*86400); len(extra) != 0 {
		t.Fatalf("unfinished empty hour carried: %+v", extra)
	}
	rows := gapRepairHours(t, m, next.Domain, day, day+86400)
	if len(rows) != 24 || carryoverCost(rows) != 3 || rows[3].Provider != upstreamProviderSub2API || rows[3].SourceKind != upstreamUsageSourcePreviousAccount || rows[3].FetchedAt != 100 {
		t.Fatalf("identity change lost previous bills: n=%d cost=%v row=%+v", len(rows), carryoverCost(rows), rows[3])
	}
	// The new account reports a verified empty day, then real spend in one
	// carried hour and one previously empty hour.
	if err := m.persistUpstreamUsageWindow(t.Context(), next.Domain, day, day+86400, carryoverZeroDay(next.Domain, next.Provider, day), 200); err != nil {
		t.Fatal(err)
	}
	rows = gapRepairHours(t, m, next.Domain, day, day+86400)
	if len(rows) != 24 || carryoverCost(rows) != 3 || rows[3].FetchedAt != 100 || rows[5].SourceKind != sub2VerifiedDaySource {
		t.Fatalf("zero backfill erased previous bills: n=%d cost=%v", len(rows), carryoverCost(rows))
	}
	hours := carryoverZeroDay(next.Domain, next.Provider, day)
	hours[3].Requests, hours[3].Quota, hours[3].CostUSD, hours[3].UnitPerUSD = 2, 4, 4, 1
	hours[5].Requests, hours[5].Quota, hours[5].CostUSD, hours[5].UnitPerUSD = 1, 2, 2, 1
	if err := m.persistUpstreamUsageWindow(t.Context(), next.Domain, day, day+86400, hours, 300); err != nil {
		t.Fatal(err)
	}
	rows = gapRepairHours(t, m, next.Domain, day, day+86400)
	if rows[3].CostUSD != 4 || rows[3].UnitPerUSD != 1 || rows[4].CostUSD != 1.5 || rows[5].CostUSD != 2 {
		t.Fatalf("current account spend mispriced or lost: %+v %+v %+v", rows[3], rows[4], rows[5])
	}
	accounts := map[string]ChannelUpstreamAccountView{next.Domain: {Provider: next.Provider, UsageSyncEnabled: true, UsageAdapter: next.UsageAdapter}}
	metrics, err := projectChannelUpstreamUsageWindow(rows, stabilityScope{FromTs: day, ToTs: day + 86400}, time.Now().Unix(), accounts, nil)
	if err != nil || metrics[next.Domain].IntegrityStatus != upstreamUsageIntegrityComplete || math.Abs(metrics[next.Domain].CostUSD-7.5) > 1e-9 {
		t.Fatalf("reader rejected carried bills: %+v err=%v", metrics[next.Domain], err)
	}
}

func TestCarryoverRestoresBillsZeroedBeforeTheFix(t *testing.T) {
	m, _, next, day := carryoverFixture(t)
	if err := m.persistUpstreamAccountIdentityChange(t.Context(), &next, true, false); err != nil {
		t.Fatal(err)
	}
	// State left by the old release: first hours absent, the rest zeroed.
	if err := m.storeDB.Where("domain = ?", next.Domain).Delete(&ChannelUpstreamUsageHour{}).Error; err != nil {
		t.Fatal(err)
	}
	zero := carryoverZeroDay(next.Domain, next.Provider, day)[4:]
	if err := m.storeDB.Create(&zero).Error; err != nil {
		t.Fatal(err)
	}
	preview, err := m.runUpstreamCarryover(t.Context(), next.Domain, "", "", false)
	if err != nil || preview.Hours != 5 || preview.CostUSD != 3 || preview.Requests != 20 || len(preview.Days) != 1 || preview.Days[0].MissingHours != 4 || preview.Days[0].ZeroedHours != 1 {
		t.Fatalf("preview=%+v err=%v", preview, err)
	}
	if got := carryoverCost(gapRepairHours(t, m, next.Domain, day, day+86400)); got != 0 {
		t.Fatalf("preview wrote bills: %v", got)
	}
	if _, err := m.runUpstreamCarryover(t.Context(), next.Domain, strings.Repeat("a", 64), "operator", true); !errors.Is(err, errUpstreamHistoricalDayConflict) {
		t.Fatalf("stale digest accepted: %v", err)
	}
	applied, err := m.runUpstreamCarryover(t.Context(), next.Domain, preview.Digest, "operator", true)
	if err != nil || !applied.Applied {
		t.Fatalf("apply=%+v err=%v", applied, err)
	}
	if rows := gapRepairHours(t, m, next.Domain, day, day+86400); len(rows) != 24 || carryoverCost(rows) != 3 {
		t.Fatalf("restored n=%d cost=%v", len(rows), carryoverCost(rows))
	}
	var receipts []ChannelUpstreamHistoricalRepair
	if err := m.storeDB.Find(&receipts, "domain = ?", next.Domain).Error; err != nil || len(receipts) != 1 || receipts[0].CostUSD != 3 || receipts[0].Actor != "operator" {
		t.Fatalf("receipts=%+v err=%v", receipts, err)
	}
	if again, err := m.runUpstreamCarryover(t.Context(), next.Domain, "", "", false); err != nil || again.Hours != 0 {
		t.Fatalf("second preview still offers hours: %+v err=%v", again, err)
	}
}

func TestCarriedHourNeverLendsItsUnitToTheCurrentAccount(t *testing.T) {
	archived := ChannelUpstreamUsageArchive{Domain: "a.example", HourTs: 3600, BucketSeconds: 3600, Requests: 1, CostUSD: 1.25}
	row, ok := carriedUpstreamUsageHour(archived, upstreamProviderNewAPI)
	if !ok || row.Quota != 1.25 || row.UnitPerUSD != 1 {
		t.Fatalf("face value not stated: %+v", row)
	}
	archived.Quota, archived.CostUSD = 100, 0 // unpriced evidence stays in the archive
	if _, ok := carriedUpstreamUsageHour(archived, upstreamProviderNewAPI); ok {
		t.Fatal("unpriced hour carried as zero cost")
	}
	archived.Quota, archived.BucketSeconds = 0, 86400
	if _, ok := carriedUpstreamUsageHour(archived, upstreamProviderNewAPI); ok {
		t.Fatal("daily bucket carried into an hourly ledger")
	}
}

func TestUpstreamGapRepairCompletesPartialHour(t *testing.T) {
	fastGapRepairPacing(t)
	day := cstDayStart(time.Now().Unix()) - 20*86400
	anchorHour := day + 86400 + 2*3600
	rows := []upstreamUsageFixtureRow{
		{ID: 1, CreatedAt: day + 9*3600 + 60}, {ID: 2, CreatedAt: day + 9*3600 + 3000},
		{ID: 3, CreatedAt: day + 10*3600 + 5}, {ID: 4, CreatedAt: anchorHour + 10}, {ID: 5, CreatedAt: anchorHour + 20},
	}
	server, _ := newUpstreamUsageFixtureServer(t, rows, nil)
	m := newChannelUpstreamTestMonitor(t)
	domain := server.Listener.Addr().String()
	newGapRepairNewAPIAccount(t, m, server.URL, domain)
	for h := int64(0); h < 10; h++ {
		row := ChannelUpstreamUsageHour{Domain: domain, HourTs: day + h*3600, BucketSeconds: 3600, Provider: upstreamProviderNewAPI, UnitPerUSD: 500000, FetchedAt: 111}
		if h == 9 {
			row.BucketSeconds, row.Requests, row.Tokens, row.Quota, row.CostUSD = 2398, 5, 3, 500000, 1
		}
		if err := m.storeDB.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	anchor := ChannelUpstreamUsageHour{Domain: domain, HourTs: anchorHour, BucketSeconds: 3600, Provider: upstreamProviderNewAPI, Requests: 2, Tokens: 6, Quota: 1000000, CostUSD: 2, UnitPerUSD: 500000, FetchedAt: 222}
	if err := m.storeDB.Create(&anchor).Error; err != nil {
		t.Fatal(err)
	}
	name := gapRepairDay(day)
	// The partial row recorded more than the upstream now returns: refuse.
	view, err := m.runUpstreamGapRepair(t.Context(), domain, []string{name}, nil, "operator")
	if err != nil || view.Days[0].Status != upstreamGapDayRejected {
		t.Fatalf("shrinking hour accepted: %+v err=%v", view.Days, err)
	}
	if err := m.storeDB.Model(&ChannelUpstreamUsageHour{}).Where("domain = ? AND hour_ts = ?", domain, day+9*3600).Update("requests", 1).Error; err != nil {
		t.Fatal(err)
	}
	view, err = m.runUpstreamGapRepair(t.Context(), domain, []string{name}, nil, "operator")
	if err != nil || view.Days[0].Status != upstreamGapDayReady || len(view.Days[0].PartialHours) != 1 || len(view.Days[0].MissingHours) != 14 {
		t.Fatalf("preview=%+v err=%v", view.Days, err)
	}
	view, err = m.runUpstreamGapRepair(t.Context(), domain, []string{name}, map[string]string{name: view.Days[0].Digest}, "operator")
	if err != nil || view.Days[0].Status != upstreamGapDayApplied {
		t.Fatalf("apply=%+v err=%v", view.Days, err)
	}
	stored := gapRepairHours(t, m, domain, day, day+86400)
	if len(stored) != 24 || stored[9].BucketSeconds != 3600 || stored[9].Requests != 2 || stored[9].CostUSD != 2 || carryoverCost(stored) != 3 {
		t.Fatalf("stored n=%d hour=%+v cost=%v", len(stored), stored[9], carryoverCost(stored))
	}
	var archived []ChannelUpstreamUsageArchive
	if err := m.storeDB.Find(&archived, "domain = ?", domain).Error; err != nil || len(archived) != 1 || archived[0].BucketSeconds != 2398 || archived[0].CostUSD != 1 || archived[0].ArchiveReason != upstreamArchiveReasonPartialHour {
		t.Fatalf("partial evidence=%+v err=%v", archived, err)
	}
}
