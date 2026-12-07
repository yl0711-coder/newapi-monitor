package monitor

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	analysis "github.com/yl0711-coder/newapi-monitor/internal/customeranalysis"
)

// Analyses may hold at most one of the two shared usage read slots, so the
// usage page and the customer portal always keep one slot while several
// administrators open analyses at the same time.
func TestCustomerAnalysisLaneLeavesSharedSlotForUsagePages(t *testing.T) {
	m := &Monitor{}
	releaseAnalysis, err := m.customerAnalysisBudget(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	if _, err := m.customerAnalysisBudget(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second analysis must queue behind the first: %v", err)
	}
	cancel()
	releasePage, err := m.acquireUsageFactsReadBudget(context.Background())
	if err != nil {
		t.Fatalf("usage page lost its reserved slot: %v", err)
	}
	if got := m.usageFactsReadBudgetStats(); got.InUse != 2 {
		t.Fatalf("expected analysis + page to hold both slots: %+v", got)
	}
	releasePage()
	releaseAnalysis()
	if got := m.usageFactsReadBudgetStats(); got.InUse != 0 || got.Waiters != 0 {
		t.Fatalf("leaked budget: %+v", got)
	}
	if len(m.customerAnalysisGate) != 0 {
		t.Fatal("leaked analysis lane")
	}
	// A queued analysis that gives up while waiting for the shared slot must
	// hand the lane back as well.
	p1, _ := m.acquireUsageFactsReadBudget(context.Background())
	p2, _ := m.acquireUsageFactsReadBudget(context.Background())
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	if _, err := m.customerAnalysisBudget(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("analysis must wait for a shared slot: %v", err)
	}
	cancel()
	if len(m.customerAnalysisGate) != 0 {
		t.Fatal("analysis lane kept after shared-slot timeout")
	}
	p1()
	p2()
}

// A reader whose through stops before a day ends must not leave that day in
// the shared per-request cache for a reader that can see the whole day.
func TestCustomerAnalysisMinuteRollupCacheRespectsThrough(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	must(m.storeDB.AutoMigrate(&ChannelSnap{}))
	must(m.storeDB.Create(&MetricFinalizeState{ID: 1, CoverageFromTs: day, NextTs: day + 86400, SemanticsVersion: stabilityTrafficClassificationVersion}).Error)
	must(m.storeDB.Create(&CapacityUserMinuteSample{BucketTs: day + 60, UserID: 1, ChannelID: 1, Success: 3, Tokens: 20, Quota: 100, RefundQuota: 30}).Error)
	must(m.storeDB.Create(&MetricSample{BucketTs: day + 60, ChannelID: 1, Success: 3, Tokens: 20}).Error)
	must(m.storeDB.Create(&UsageDailyFact{DateTs: day, UserID: 1, Requests: 3, PromptTokens: 20, ConsumeQuota: 100, RefundQuota: 30}).Error)
	r.rollups = map[int64]map[analysis.Window]analysis.Value{}
	p := singleAnalysisPlan("hour", day, day+3600)
	early := r
	early.through = day + 23*3600
	rows, err := early.readHours(context.Background(), p)
	must(err)
	if rows[p.Pairs[0].Current].Available {
		t.Fatal("unfinished day must not be filled from minutes")
	}
	late := r
	late.through = day + 86400
	rows, err = late.readHours(context.Background(), p)
	must(err)
	if v := rows[p.Pairs[0].Current]; !v.Available || v.Totals == nil || v.Totals.Requests != 3 {
		t.Fatalf("later reader reused the earlier reader's skipped day: %+v", v)
	}
}

func TestCustomerAnalysisRetentionReasons(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, usageCST)
	old := now.AddDate(0, 0, -30).Unix()
	recent := now.AddDate(0, 0, -2).Unix()
	if got := analysisHeatUnavailableReason(old, now, 8); !strings.Contains(got, "只保留最近 8 天") {
		t.Fatalf("old heat reason: %s", got)
	}
	if got := analysisHeatUnavailableReason(recent, now, 8); strings.Contains(got, "保留") {
		t.Fatalf("recent heat must not blame retention: %s", got)
	}
	if got := analysisQualityUnavailableReason(old, now, 7); !strings.Contains(got, "只保留最近 7 天") {
		t.Fatalf("old quality reason: %s", got)
	}
	if got := analysisQualityUnavailableReason(recent, now, 7); strings.Contains(got, "保留") {
		t.Fatalf("recent quality must not blame retention: %s", got)
	}
}

func TestClipQualityPairCutsBothSidesToVerifiedWholeHours(t *testing.T) {
	day := int64(1796572800) // 2026-12-07 00:00 Beijing
	pair := analysis.Pair{Current: analysis.Window{From: day, To: day + 14*3600}, Baseline: analysis.Window{From: day - 86400, To: day - 86400 + 14*3600}}
	clipped, ok := clipQualityPair(pair, day-7*86400, day+13*3600+14*60)
	if !ok || clipped.Current != (analysis.Window{From: day, To: day + 13*3600}) || clipped.Baseline != (analysis.Window{From: day - 86400, To: day - 86400 + 13*3600}) {
		t.Fatal("today was not cut to the same verified whole hours on both sides", clipped, ok)
	}
	if _, ok := clipQualityPair(pair, day-7*86400, day+14*3600); ok {
		t.Fatal("a fully verified period must not be cut")
	}
	if _, ok := clipQualityPair(pair, day-7*86400, day+30*60); ok {
		t.Fatal("less than one verified hour must stay unavailable instead of showing a sliver")
	}
	if _, ok := clipQualityPair(pair, day+3600, day+13*3600+14*60); ok {
		t.Fatal("a period starting before retained coverage is a gap, not lag, and must not be cut")
	}
	odd := pair
	odd.Current.From += 60
	if _, ok := clipQualityPair(odd, day-7*86400, day+13*3600+14*60); ok {
		t.Fatal("non-hour-aligned windows cannot be reconciled with hour facts")
	}
}

func TestAnalysisProjectionCoverageReusesVerdictOnlyForSameFinalizeState(t *testing.T) {
	m := newTestMonitor(t)
	from := int64(1796572800)
	// A metric minute without its user-minute projection is one request error.
	if err := m.storeDB.Create(&MetricSample{BucketTs: from + 60, ChannelID: 1, ModelName: "m", Grp: "g", TrafficClassVersion: stabilityTrafficClassificationVersion, Success: 1}).Error; err != nil {
		t.Fatal(err)
	}
	state := MetricFinalizeState{ID: 1, NextTs: from + 3600, UpdatedAt: 100}
	read := func(s MetricFinalizeState) int64 {
		r, err := m.analysisProjectionCoverage(context.Background(), m.storeDB, s, from, from+3600)
		if err != nil {
			t.Fatal(err)
		}
		return r.RequestErrors
	}
	if read(state) != 1 {
		t.Fatal("fixture should reconcile to one request error")
	}
	if err := m.storeDB.Where("bucket_ts = ?", from+60).Delete(&MetricSample{}).Error; err != nil {
		t.Fatal(err)
	}
	if read(state) != 1 {
		t.Fatal("unchanged finalize state must reuse the verdict instead of rescanning")
	}
	state.UpdatedAt++
	if read(state) != 0 {
		t.Fatal("a rewritten finalize state must rescan and see the correction")
	}
}
