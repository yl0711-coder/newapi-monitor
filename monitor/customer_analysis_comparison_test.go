package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	analysis "github.com/yl0711-coder/newapi-monitor/internal/customeranalysis"
	"gorm.io/gorm"
)

func TestCustomerAnalysisDimensionsRetainRemovedAndNewItems(t *testing.T) {
	value := func(n int64) analysis.Value {
		return analysis.Value{Available: true, Totals: &analysis.Totals{Requests: n, ConsumeQuota: n * 100}}
	}
	a := analysisBreakdowns{Available: true, Summary: value(20), Rows: map[string][]analysisDimension{"model": {{Key: "new", Label: "new-model", Totals: *value(20).Totals}}}}
	b := analysisBreakdowns{Available: true, Summary: value(30), Rows: map[string][]analysisDimension{"model": {{Key: "old", Label: "old-model", Totals: *value(30).Totals}}}}
	p := analysis.Pair{Current: analysis.Window{From: 100, To: 200}, Baseline: analysis.Window{From: 0, To: 100}}
	out := compareAnalysisDimensions(p, a, b)
	if len(out.Rows["model"]) != 2 {
		t.Fatal("removed item lost")
	}
	for _, v := range out.Rows["model"] {
		if !v.Point.Current.Available || !v.Point.Baseline.Available {
			t.Fatal("complete absent row was not certified zero")
		}
		if v.Key == "old" && (v.Point.Current.Totals.Requests != 0 || v.Point.Baseline.Totals.Requests != 30 || v.Point.RequestChange == nil || *v.Point.RequestChange != -100) {
			t.Fatal("removed model did not retain decline")
		}
		if v.Key == "new" && (v.Point.Baseline.Totals.Requests != 0 || v.Point.Comparison != "new_usage") {
			t.Fatal("new model missing zero-baseline semantics")
		}
	}
	b.Available = false
	b.Summary = unavailableAnalysis()
	out = compareAnalysisDimensions(p, a, b)
	for _, v := range out.Rows["model"] {
		if v.Point.Baseline.Available || v.Point.Baseline.Totals != nil || v.Point.RequestChange != nil {
			t.Fatal("unknown counterpart filled zero")
		}
	}
}

func TestCustomerAnalysisFocusedHourDimensionsNeedOnlyThatHour(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	for _, h := range []int64{15, 23} {
		rows := []UsageHourFact{{UserID: 1, HourTs: day + h*3600, DayTs: day, ChannelID: 2, ModelName: "synthetic", Requests: h, PromptTokens: h * 10, ConsumeQuota: h * 100}}
		seedAnalysisHour(t, m, 1, day+h*3600, rows)
		out, e := r.periodBreakdown(context.Background(), analysis.Window{From: day + h*3600, To: day + (h+1)*3600}, []TrackedUser{{UserID: 1, Username: "synthetic"}}, "hour")
		if e != nil || !out.Available || out.Summary.Totals.Requests != h {
			t.Fatalf("hour %d: %+v %v", h, out, e)
		}
	}
	out, e := r.periodBreakdown(context.Background(), analysis.Window{From: day + 14*3600, To: day + 15*3600}, []TrackedUser{{UserID: 1}}, "hour")
	if e != nil || out.Available {
		t.Fatal("unproven hour was certified zero")
	}
}

func TestCustomerAnalysisMinuteDimensionsAndQualityUseExactScope(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	s := MetricFinalizeState{ID: 1, CoverageFromTs: day, NextTs: day + 2*86400, SemanticsVersion: stabilityTrafficClassificationVersion, TTFTSemanticsVersion: ttftCoverageSemanticsVersion, TTFTCoverageFromTs: day, TTFTCoverageThroughTs: day + 2*86400}
	if e := m.storeDB.Create(&s).Error; e != nil {
		t.Fatal(e)
	}
	for i, n := range []int64{3, 4} {
		ts := day + int64(i)*86400
		if e := m.storeDB.Create(&CapacityUserMinuteSample{UserID: 1, BucketTs: ts, ChannelID: 2, ModelName: "synthetic", Success: n, Tokens: n * 100, Quota: n * 1000}).Error; e != nil {
			t.Fatal(e)
		}
		if e := m.storeDB.Create(&MetricSample{BucketTs: ts, ChannelID: 2, ModelName: "synthetic", Success: n, Tokens: n * 100, Quota: n * 1000}).Error; e != nil {
			t.Fatal(e)
		}
	}
	r.through = day + 2*86400
	w := analysis.Window{From: day, To: day + 60}
	d, e := r.periodBreakdown(context.Background(), w, []TrackedUser{{UserID: 1}}, "minute")
	if e != nil || !d.Available || d.Summary.Totals.Requests != 3 {
		t.Fatalf("%+v %v", d, e)
	}
	q, e := r.analysisQuality(context.Background(), w)
	if e != nil || !q.Available || q.Window != w || q.Attempts != 3 {
		t.Fatalf("%+v %v", q, e)
	}
	q, e = r.analysisQuality(context.Background(), analysis.Window{From: day, To: day + 2*86400})
	if e != nil || !q.Available || q.Attempts != 7 || q.PeakUsageRPM != 4 || q.PeakTPM != 400 {
		t.Fatalf("multi-day peaks: %+v %v", q, e)
	}
	q, e = r.analysisQuality(context.Background(), analysis.Window{From: day, To: day + 2*86400 + 60})
	if e != nil || q.Available {
		t.Fatal("incomplete quality scope silently shortened")
	}
}

func TestCustomerAnalysisPublicationVersionTracksBothSources(t *testing.T) {
	m := newAnalysisPreviewMemoryStore(t)
	a, e := m.customerAnalysisVersion(context.Background(), 1<<40)
	if e != nil {
		t.Fatal(e)
	}
	if e = m.storeDB.Model(&UsageFactSyncState{}).Where("id=1").Update("serving_generation", 3).Error; e != nil {
		t.Fatal(e)
	}
	b, e := m.customerAnalysisVersion(context.Background(), 1<<40)
	if e != nil || a == b {
		t.Fatal("facts version missing")
	}
	if e = m.storeDB.Create(&MetricFinalizeState{ID: 1, NextTs: 120, UpdatedAt: time.Now().Unix()}).Error; e != nil {
		t.Fatal(e)
	}
	c, e := m.customerAnalysisVersion(context.Background(), 1<<40)
	if e != nil || c == b {
		t.Fatal("minute version missing")
	}
}

// Minute finalizer progress past the response horizon, and its bookkeeping
// timestamp, must not change the version: they cannot change the response.
func TestCustomerAnalysisVersionIgnoresMinuteProgressPastHorizon(t *testing.T) {
	m := newAnalysisPreviewMemoryStore(t)
	if e := m.storeDB.Create(&MetricFinalizeState{ID: 1, NextTs: 7200, TTFTCoverageThroughTs: 7200, UpdatedAt: 1}).Error; e != nil {
		t.Fatal(e)
	}
	ctx := context.Background()
	a, _ := m.customerAnalysisVersion(ctx, 3600)
	if e := m.storeDB.Model(&MetricFinalizeState{}).Where("id=1").Updates(map[string]any{"next_ts": 7260, "ttft_coverage_through_ts": 7260, "updated_at": 99}).Error; e != nil {
		t.Fatal(e)
	}
	b, _ := m.customerAnalysisVersion(ctx, 3600)
	if a != b {
		t.Fatal("minute progress beyond horizon changed the version")
	}
	if c, _ := m.customerAnalysisVersion(ctx, 7230); c == b {
		t.Fatal("minute progress inside horizon must change the version")
	}
}

func TestCustomerAnalysisVersionHorizonEndsAtSelectedDay(t *testing.T) {
	day := time.Date(2026, 11, 20, 0, 0, 0, 0, usageCST)
	p := analysis.Plan{Date: "2026-11-20", Through: day.Unix() + 3600}
	if h := customerAnalysisVersionHorizon(p, day.Unix()+40*86400, day.AddDate(0, 0, 40)); h != day.Unix()+86400 {
		t.Fatalf("historic horizon %d", h)
	}
	// Just after midnight the previous day's last hour may be unpublished, but
	// its quality window still reaches the day end: the horizon must too.
	if h := customerAnalysisVersionHorizon(p, day.Unix()+23*3600, day.Add(24*time.Hour+3*time.Minute)); h != day.Unix()+86400 {
		t.Fatalf("yesterday before last hour published: horizon %d", h)
	}
	if h := customerAnalysisVersionHorizon(p, day.Unix()+7200, day.Add(150*time.Minute)); h != day.Unix()+7200 {
		t.Fatalf("today horizon %d", h)
	}
}

func TestCustomerAnalysisRequestRejectsUnsupportedScope(t *testing.T) {
	m := newAnalysisPreviewMemoryStore(t)
	day := usageFactDayStart(time.Now().Unix())
	m.setUsageFactsPublishedReadiness(true, day-40*86400, day)
	for _, query := range []string{"token_id=123", "days=365", "point=-2", "hour=NaN"} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("GET", "/usage/analysis/details?date="+time.Unix(day-86400, 0).In(usageCST).Format("2006-01-02")+"&"+query, nil)
		if _, _, e := m.customerAnalysisPlan(c); !errors.Is(e, analysis.ErrInput) {
			t.Fatalf("accepted %s", query)
		}
	}
}

func newCompleteAnalysisHTTP(t *testing.T) (*Monitor, *gin.Engine, string) {
	t.Helper()
	m := newAnalysisPreviewMemoryStore(t)
	m.usageCache = newUsageResultCacheForTest(nil, 16, 2<<20)
	t.Cleanup(m.usageCache.Close)
	day := usageFactDayStart(time.Now().Unix()) - 86400
	if e := m.storeDB.Create(&TrackedUser{UserID: 1, Username: "synthetic-user", GroupID: 34}).Error; e != nil {
		t.Fatal(e)
	}
	if e := m.storeDB.Create(&CustomerGroup{ID: 34, Name: "synthetic-company"}).Error; e != nil {
		t.Fatal(e)
	}
	if e := m.storeDB.Create(&UsageFactPublishedMember{UserID: 1, TrackedRevision: 1, SourceFloorHour: day - 30*86400, PublishedAt: day}).Error; e != nil {
		t.Fatal(e)
	}
	s := UsageFactSyncState{ID: 1, TrafficClassVersion: userTrafficClassificationVersion, PublishedAt: day, PublishedRangeStart: day - 30*86400, PublishedThrough: day + 86400, PublishedWindowDays: 31, PublishedFingerprint: portalMemberFingerprintFromIDs([]int64{1}), ServingGeneration: 1, Generation: 1}
	if e := m.storeDB.Save(&s).Error; e != nil {
		t.Fatal(e)
	}
	m.setUsageFactsPublishedReadiness(true, s.PublishedRangeStart, s.PublishedThrough)
	m.publishUsageFactGenerations(1, 1)
	if e := m.storeDB.Create(&UsageDailyFact{DateTs: day, UserID: 1, ChannelID: 2, ModelName: "test", Requests: 2, PromptTokens: 20, ConsumeQuota: 100}).Error; e != nil {
		t.Fatal(e)
	}
	if e := m.storeDB.Create(&MetricFinalizeState{ID: 1, CoverageFromTs: day, NextTs: day + 86400, SemanticsVersion: stabilityTrafficClassificationVersion}).Error; e != nil {
		t.Fatal(e)
	}
	r := gin.New()
	m.RegisterRoutes(r)
	return m, r, "/usage/analysis/details?user_id=1&grain=day&days=14&date=" + time.Unix(day, 0).In(usageCST).Format("2006-01-02")
}

func TestCustomerAnalysisCompleteHTTPHasSingleScopeAndVersion(t *testing.T) {
	m, r, path := newCompleteAnalysisHTTP(t)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	var d analysisDetails
	if e := json.Unmarshal(w.Body.Bytes(), &d); e != nil {
		t.Fatal(e)
	}
	if d.Version == "" || len(d.Report.Points) != 14 || len(d.Daily.Points) != 90 || !d.Focus.Current.Available || d.Focus.Current.Totals.Requests != 2 || d.Changes.Summary.Current.Totals.Requests != 2 || d.Window != d.Focus.Pair.Current || d.BaselineWindow != d.Focus.Pair.Baseline {
		t.Fatalf("incoherent response %+v", d)
	}
	if d.Quality.Available || !strings.Contains(d.Quality.Reason, "未对平") {
		t.Fatal("mismatched quality shown as zero instead of waiting")
	}
	if m.prodDB != nil {
		t.Fatal("local report acquired production connection")
	}
}

func TestCustomerAnalysisDailyObservationDoesNotChangeFocusedScope(t *testing.T) {
	_, r, path := newCompleteAnalysisHTTP(t)
	path = strings.Replace(path, "days=14", "days=7", 1)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	var d analysisDetails
	if e := json.Unmarshal(w.Body.Bytes(), &d); e != nil {
		t.Fatal(e)
	}
	if len(d.Report.Points) != 7 || len(d.Daily.Points) != 90 || d.Window.To-d.Window.From != 86400 || d.Focus.Current.Totals.Requests != 2 {
		t.Fatal("observation length leaked into primary/focused analysis")
	}
}

func TestCustomerAnalysisRejectsPublicationChangingDuringAssembly(t *testing.T) {
	m, r, path := newCompleteAnalysisHTTP(t)
	changed := false
	name := "analysis-version-test"
	if e := m.storeDB.Callback().Query().After("gorm:query").Register(name, func(tx *gorm.DB) {
		if tx.Statement.Table == "metric_finalize_states" && !changed {
			changed = true
			if e := m.storeDB.Model(&UsageFactSyncState{}).Where("id=1").Update("serving_generation", 2).Error; e != nil {
				t.Error(e)
			}
		}
	}); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = m.storeDB.Callback().Query().Remove(name) })
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
	if !changed || w.Code != 409 || !strings.Contains(w.Body.String(), "版本") {
		t.Fatalf("mixed publication escaped: %d %s", w.Code, w.Body.String())
	}
}

func TestCustomerAnalysisDailySummarySurvivesHourlyRetentionGap(t *testing.T) {
	_, r, path := newCompleteAnalysisHTTP(t)
	path = strings.Replace(path, "grain=day", "grain=hour", 1)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	var d analysisDetails
	if e := json.Unmarshal(w.Body.Bytes(), &d); e != nil {
		t.Fatal(e)
	}
	if !d.Focus.Current.Available || d.Focus.Current.Totals.Requests != 2 || !d.Changes.Summary.Current.Available {
		t.Fatal("sealed daily summary was unnecessarily hidden")
	}
	for _, p := range d.Report.Points {
		if p.Current.Available {
			t.Fatal("daily total expanded into false hourly points")
		}
	}
}

func TestCustomerAnalysisDetailsPartsSplitTheSameResponse(t *testing.T) {
	_, r, path := newCompleteAnalysisHTTP(t)
	get := func(part string) (int, analysisDetails) {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", path+"&part="+part, nil))
		var d analysisDetails
		if w.Code == 200 {
			if e := json.Unmarshal(w.Body.Bytes(), &d); e != nil {
				t.Fatal(e)
			}
		}
		return w.Code, d
	}
	_, all := get("all")
	code, core := get("core")
	if code != 200 || core.Part != "core" || len(core.Report.Points) != 14 || len(core.Daily.Points) != 90 || core.Focus.Current.Totals.Requests != 2 {
		t.Fatalf("core %d %+v", code, core)
	}
	if len(core.Heat.Points) != 0 || core.Quality.Reason != "" || core.HeatReason != "" {
		t.Fatal("core part computed the slow panels")
	}
	code, extra := get("extra")
	if code != 200 || extra.Part != "extra" || len(extra.Report.Points) != 0 || len(extra.Daily.Points) != 0 || extra.Version != core.Version {
		t.Fatalf("extra %d %+v", code, extra)
	}
	if len(all.Heat.Points) != 168 || len(extra.Heat.Points) != 168 || extra.HeatReason != all.HeatReason || extra.Quality.Reason != all.Quality.Reason || extra.Focus.Current.Totals.Requests != 2 {
		t.Fatal("extra part differs from the combined response")
	}
	if code, _ := get("other"); code != 400 {
		t.Fatal("unknown part accepted", code)
	}
}
