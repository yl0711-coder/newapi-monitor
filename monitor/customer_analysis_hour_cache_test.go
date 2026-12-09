package monitor

import (
	"context"
	"testing"

	analysis "github.com/yl0711-coder/newapi-monitor/internal/customeranalysis"
)

func TestAnalysisHourCacheReusesOnlyIdenticalProofs(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	h1, h2 := day+9*3600, day+10*3600
	seedAnalysisHour(t, m, 1, h1, []UsageHourFact{{HourTs: h1, DayTs: day, UserID: 1, ModelName: "a", Requests: 2, PromptTokens: 10, ConsumeQuota: 100}})
	plan := analysis.Plan{Grain: "hour", Pairs: []analysis.Pair{{Current: analysis.Window{From: h1, To: h1 + 3600}, Baseline: analysis.Window{From: h2, To: h2 + 3600}}}}
	read := func() (analysis.Value, analysis.Value) {
		t.Helper()
		out, err := r.readHours(context.Background(), plan)
		if err != nil {
			t.Fatal(err)
		}
		return out[plan.Pairs[0].Current], out[plan.Pairs[0].Baseline]
	}
	if a, b := read(); !a.Available || a.Totals.Requests != 2 || b.Available {
		t.Fatalf("first read %+v %+v", a, b)
	}
	if m.analysisHours.len() != 1 {
		t.Fatal("checked hour not cached", m.analysisHours.len())
	}
	// A later hour is read from its rows while the cached hour is reused.
	seedAnalysisHour(t, m, 1, h2, []UsageHourFact{{HourTs: h2, DayTs: day, UserID: 1, ModelName: "a", Requests: 5, PromptTokens: 10, ConsumeQuota: 100}})
	if a, b := read(); !a.Available || a.Totals.Requests != 2 || !b.Available || b.Totals.Requests != 5 {
		t.Fatalf("mixed read %+v %+v", a, b)
	}
	// Republished hour: new rows and a new proof hash are read, not the cache.
	if err := m.storeDB.Where("hour_ts=?", h1).Delete(&UsageHourFact{}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Where("hour_ts=?", h1).Delete(&UsageFactMemberHourState{}).Error; err != nil {
		t.Fatal(err)
	}
	seedAnalysisHour(t, m, 1, h1, []UsageHourFact{{HourTs: h1, DayTs: day, UserID: 1, ModelName: "a", Requests: 7, PromptTokens: 10, ConsumeQuota: 100}})
	if a, _ := read(); !a.Available || a.Totals.Requests != 7 {
		t.Fatalf("republished hour served from cache %+v", a)
	}
	// A proof that no longer belongs to the member's epoch is never answered
	// from the cache, even with an unchanged hash.
	if err := m.storeDB.Model(&UsageFactMemberState{}).Where("user_id=1").Update("source_epoch", "new-epoch").Error; err != nil {
		t.Fatal(err)
	}
	if a, b := read(); a.Available || b.Available {
		t.Fatalf("old epoch hour still available %+v %+v", a, b)
	}
}

func TestAnalysisHourCacheIsBounded(t *testing.T) {
	var c analysisHourCache
	for i := 0; i < analysisHourCacheLimit+5; i++ {
		c.put(analysisHourCacheKey{user: int64(i), hour: 1, epoch: "e", hash: "h"}, analysis.Totals{Requests: 1})
	}
	if c.len() > analysisHourCacheLimit {
		t.Fatal("cache grew past its limit", c.len())
	}
	c.put(analysisHourCacheKey{user: 1, hour: 1, epoch: "e"}, analysis.Totals{})
	if _, ok := c.get(analysisHourCacheKey{user: 1, hour: 1, epoch: "e"}); ok {
		t.Fatal("an entry without a proof hash was cached")
	}
}
