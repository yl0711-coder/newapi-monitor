package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	analysis "github.com/yl0711-coder/newapi-monitor/internal/customeranalysis"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// These fixtures are synthetic and in-memory. They need no production copy,
// secrets, network, Docker or temporary database file.
func newCustomerAnalysisFixture(t *testing.T) (*Monitor, customerAnalysisReader, int64) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = pool.Close() })
	if err := db.AutoMigrate(&UsageHourFact{}, &UsageDailyFact{}, &UsageFactMemberHourState{}, &UsageFactMemberDayState{}, &UsageFactPublishedMember{}, &UsageFactMemberState{}, &MetricSample{}, &CapacityUserMinuteSample{}, &MetricFinalizeState{}); err != nil {
		t.Fatal(err)
	}
	m := &Monitor{storeDB: db}
	day := time.Date(2026, 11, 25, 0, 0, 0, 0, usageCST).Unix()
	s := UsageFactMemberState{UserID: 1, Active: true, SourceFloorHour: int64Ptr(day - 40*86400), SourceFirstLogHour: int64Ptr(day - 40*86400), SourceFloorCheckedAt: day, SourceHistoryStatus: "complete_hot", SourceEpoch: "test-epoch", ClassificationVersion: userTrafficClassificationVersion, QuerySemanticsVersion: usageFactQuerySemanticsVersion}
	if err := db.Create(&s).Error; err != nil {
		t.Fatal(err)
	}
	return m, customerAnalysisReader{m: m, ids: []int64{1}, from: day - 60*86400, through: day + 86400}, day
}

func singleAnalysisPlan(grain string, from, to int64) analysis.Plan {
	w := analysis.Window{From: from, To: to}
	return analysis.Plan{Grain: grain, Pairs: []analysis.Pair{{Current: w, Baseline: w}}}
}

func seedAnalysisHour(t *testing.T, m *Monitor, uid, hour int64, rows []UsageHourFact) {
	t.Helper()
	if len(rows) > 0 {
		if err := m.storeDB.Create(&rows).Error; err != nil {
			t.Fatal(err)
		}
	}
	metrics := factsMetrics(rows)
	proof := UsageFactMemberHourState{UserID: uid, HourTs: hour, Status: "complete", SourceEpoch: "test-epoch", Rows: len(rows), Requests: metrics.Requests, Tokens: metrics.tokens(), ContentHash: usageFactContentHash(rows), CompletedAt: hour + 3600}
	if err := m.storeDB.Create(&proof).Error; err != nil {
		t.Fatal(err)
	}
}

func TestCustomerAnalysisCoarseUsesHybridFactsWithoutDuplicates(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	if err := m.storeDB.Create(&UsageDailyFact{DateTs: day, UserID: 1, Requests: 3, PromptTokens: 200, CompletionTokens: 100, ConsumeQuota: 500, RefundQuota: 50}).Error; err != nil {
		t.Fatal(err)
	}
	// Staging for an already compacted day must not be counted a second time.
	if err := m.storeDB.Create(&UsageHourFact{HourTs: day, DayTs: day, UserID: 1, Requests: 3, ConsumeQuota: 500, RefundQuota: 50}).Error; err != nil {
		t.Fatal(err)
	}
	// A different account cannot enter this selection.
	if err := m.storeDB.Create(&UsageDailyFact{DateTs: day, UserID: 2, Requests: 999, ConsumeQuota: 999999}).Error; err != nil {
		t.Fatal(err)
	}
	p := singleAnalysisPlan("day", day, day+86400)
	got, err := analysis.BuildReport(context.Background(), r, p)
	if err != nil {
		t.Fatal(err)
	}
	v := got.Points[0].Current
	if !v.Available || v.Totals.Requests != 3 || v.Totals.Tokens != 300 || v.Totals.ConsumeQuota != 500 || v.Totals.RefundQuota != 50 {
		t.Fatalf("%+v", v)
	}
	r.through = day + 3600
	got, err = analysis.BuildReport(context.Background(), r, p)
	if err != nil || got.Points[0].Current.Available || got.Points[0].Current.Totals != nil {
		t.Fatal("unpublished whole day must remain unknown")
	}
}

func TestCustomerAnalysisPartialHistoricalDayNeedsHourlyProof(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	if err := m.storeDB.Create(&UsageDailyFact{DateTs: day, UserID: 1, Requests: 100, ConsumeQuota: 5000}).Error; err != nil {
		t.Fatal(err)
	}
	p := singleAnalysisPlan("month", day, day+3600)
	got, err := analysis.BuildReport(context.Background(), r, p)
	if err != nil {
		t.Fatal(err)
	}
	if got.Points[0].Current.Available {
		t.Fatal("full-day fact manufactured a partial-day zero")
	}
	seedAnalysisHour(t, m, 1, day, []UsageHourFact{{HourTs: day, DayTs: day, UserID: 1, Requests: 2, PromptTokens: 3, ConsumeQuota: 50}})
	got, err = analysis.BuildReport(context.Background(), r, p)
	if err != nil || !got.Points[0].Current.Available || got.Points[0].Current.Totals.Requests != 2 {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestCustomerAnalysisHoursCertifiedZeroMissingAndTampered(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	p := singleAnalysisPlan("hour", day, day+3600)
	got, err := analysis.BuildReport(context.Background(), r, p)
	if err != nil {
		t.Fatal(err)
	}
	if got.Points[0].Current.Available {
		t.Fatal("missing hour became zero")
	}
	seedAnalysisHour(t, m, 1, day, nil)
	got, err = analysis.BuildReport(context.Background(), r, p)
	if err != nil || !got.Points[0].Current.Available || got.Points[0].Current.Totals.Requests != 0 {
		t.Fatalf("zero proof: %+v %v", got, err)
	}
	// Same record count but changed money must fail the existing content hash.
	if err := m.storeDB.Where("user_id=1 AND hour_ts=?", day).Delete(&UsageFactMemberHourState{}).Error; err != nil {
		t.Fatal(err)
	}
	seedAnalysisHour(t, m, 1, day, []UsageHourFact{{HourTs: day, DayTs: day, UserID: 1, Requests: 1, ConsumeQuota: 10}})
	if err := m.storeDB.Model(&UsageHourFact{}).Where("user_id=1").Update("consume_quota", 11).Error; err != nil {
		t.Fatal(err)
	}
	got, err = analysis.BuildReport(context.Background(), r, p)
	if err != nil || got.Points[0].Current.Available {
		t.Fatal("tampered money accepted")
	}
}

func TestCustomerAnalysisHoursIncludeAllMembersAndRefreshingProof(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	seedAnalysisHour(t, m, 1, day, []UsageHourFact{{HourTs: day, DayTs: day, UserID: 1, Requests: 1, ConsumeQuota: 10}})
	if err := m.storeDB.Model(&UsageFactMemberHourState{}).Where("user_id=1").Updates(map[string]any{"status": "running", "lease_token": "refresh", "completed_at": day + 3600}).Error; err != nil {
		t.Fatal(err)
	}
	p := singleAnalysisPlan("hour", day, day+3600)
	got, err := analysis.BuildReport(context.Background(), r, p)
	if err != nil || !got.Points[0].Current.Available {
		t.Fatal("valid published proof lost during refresh")
	}
	r.ids = []int64{1, 2}
	got, err = analysis.BuildReport(context.Background(), r, p)
	if err != nil || got.Points[0].Current.Available {
		t.Fatal("incomplete company returned a subtotal")
	}
}

func TestCustomerAnalysisKnownEmptyPrefixIsNotMissing(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	if err := m.storeDB.Model(&UsageFactMemberState{}).Where("user_id=1").Update("source_first_log_hour", day+86400).Error; err != nil {
		t.Fatal(err)
	}
	got, err := analysis.BuildReport(context.Background(), r, singleAnalysisPlan("hour", day, day+3600))
	if err != nil || !got.Points[0].Current.Available || got.Points[0].Current.Totals.Requests != 0 {
		t.Fatal("verified empty prefix unavailable")
	}
}

func TestCustomerAnalysisMinutesCoverageProjectionAndRefunds(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	if err := m.storeDB.Create(&MetricFinalizeState{ID: 1, CoverageFromTs: day, NextTs: day + 300, SemanticsVersion: stabilityTrafficClassificationVersion}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&CapacityUserMinuteSample{BucketTs: day, UserID: 1, ChannelID: 1, Success: 2, Anomaly: 1, Failed: 4, Tokens: 20, Quota: 100, RefundQuota: 30}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&MetricSample{BucketTs: day, ChannelID: 1, Success: 2, Anomaly: 1, Failed: 4, Tokens: 20}).Error; err != nil {
		t.Fatal(err)
	}
	p := singleAnalysisPlan("5minute", day, day+300)
	got, err := analysis.BuildReport(context.Background(), r, p)
	if err != nil {
		t.Fatal(err)
	}
	v := got.Points[0].Current
	if !v.Available || v.Totals.Requests != 3 || v.Totals.ConsumeQuota != 100 || v.Totals.RefundQuota != 30 {
		t.Fatalf("%+v", v)
	}
	if err := m.storeDB.Model(&MetricSample{}).Where("bucket_ts=?", day).Update("success", 3).Error; err != nil {
		t.Fatal(err)
	}
	got, err = analysis.BuildReport(context.Background(), r, p)
	if err != nil || got.Points[0].Current.Available {
		t.Fatal("damaged user projection certified")
	}
}

func TestCustomerAnalysisMinutesOutsideRetentionNeverZeroFilled(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	if err := m.storeDB.Create(&MetricFinalizeState{ID: 1, CoverageFromTs: day, NextTs: day + 3600, SemanticsVersion: stabilityTrafficClassificationVersion}).Error; err != nil {
		t.Fatal(err)
	}
	p := singleAnalysisPlan("minute", day-60, day)
	got, err := analysis.BuildReport(context.Background(), r, p)
	if err != nil || got.Points[0].Current.Available {
		t.Fatal("retention gap became zero")
	}
	p = singleAnalysisPlan("minute", day, day+60)
	got, err = analysis.BuildReport(context.Background(), r, p)
	if err != nil || !got.Points[0].Current.Available || got.Points[0].Current.Totals.Requests != 0 {
		t.Fatal("complete empty minute not readable")
	}
}

func TestCustomerAnalysisSharesBudgetAndCancels(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	release1, err := m.acquireUsageFactsReadBudget(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release1()
	release2, err := m.acquireUsageFactsReadBudget(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release2()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err = analysis.BuildReport(ctx, r, singleAnalysisPlan("day", day, day+86400))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shared budget bypassed: %v", err)
	}
	if got := m.usageFactsReadBudgetStats(); got.InUse != 2 || got.Waiters != 0 {
		t.Fatalf("leaked budget: %+v", got)
	}
}

func TestCustomerAnalysisOverflowAndDisjointRanges(t *testing.T) {
	v := analysis.Totals{Requests: 1<<63 - 1}
	if addAnalysisTotals(&v, analysis.Totals{Requests: 1}) || v.Requests != 1<<63-1 {
		t.Fatal("overflow or partial mutation")
	}
	if addAnalysisTotals(&v, analysis.Totals{Tokens: -1}) {
		t.Fatal("negative source counter")
	}
	ranges := analysisRanges([]analysis.Window{{From: 600, To: 660}, {From: 0, To: 60}, {From: 60, To: 120}})
	if len(ranges) != 2 || ranges[0].From != 0 || ranges[0].To != 120 || ranges[1].From != 600 {
		t.Fatal("unrequested time gap was scanned")
	}
}

func TestCustomerAnalysisRouteRequiresAdminAndNoStore(t *testing.T) {
	gin.SetMode(gin.TestMode)
	m := &Monitor{}
	m.cfg.SessionSecret = "customer-analysis-offline-test-secret"
	r := gin.New()
	m.RegisterRoutes(r)
	for _, path := range []string{"/usage/analysis", "/usage/analysis/overview", "/usage/analysis/details"} {
		for _, tc := range []struct {
			role   int
			status int
		}{{0, 401}, {1, 403}, {roleAdmin, 503}} {
			w := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, path+"?user_id=1", nil)
			req.Header.Set("Accept", "application/json")
			if tc.role > 0 {
				req.AddCookie(&http.Cookie{Name: sessionCookie, Value: m.signSession("test", tc.role, time.Now().Unix())})
			}
			r.ServeHTTP(w, req)
			if w.Code != tc.status || !strings.Contains(w.Header().Get("Cache-Control"), "no-store") {
				t.Fatalf("%s role %d: %d headers=%v body=%s", path, tc.role, w.Code, w.Header(), w.Body.String())
			}
		}
	}
}

func TestCustomerAnalysisHTTPReadsLocalFactsAndRechecksCachedScope(t *testing.T) {
	gin.SetMode(gin.TestMode)
	m := newTestMonitor(t)
	m.cfg.LocalSnapshotOnly = true
	m.cfg.UsageFactsLocalReadOnly = true
	m.cfg.UsageFactsReadEnabled = true
	m.cfg.SessionSecret = "customer-analysis-test-only"
	m.usageCache = newUsageResultCacheForTest(nil, 8, 1024*1024)
	day := usageFactDayStart(time.Now().Unix()) - 86400
	if err := m.storeDB.Create(&TrackedUser{UserID: 1, Username: "synthetic-account"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&UsageFactPublishedMember{UserID: 1, TrackedRevision: 1, SourceFloorHour: day - 30*86400, PublishedAt: day}).Error; err != nil {
		t.Fatal(err)
	}
	s := UsageFactSyncState{ID: 1, TrafficClassVersion: userTrafficClassificationVersion, PublishedAt: day, PublishedRangeStart: day - 30*86400, PublishedThrough: day + 86400, PublishedWindowDays: 31, PublishedFingerprint: portalMemberFingerprintFromIDs([]int64{1}), ServingGeneration: 1, Generation: 1}
	if err := m.storeDB.Save(&s).Error; err != nil {
		t.Fatal(err)
	}
	m.setUsageFactsPublishedReadiness(true, s.PublishedRangeStart, s.PublishedThrough)
	m.publishUsageFactGenerations(1, 1)
	if err := m.storeDB.Create(&UsageDailyFact{DateTs: day, UserID: 1, Requests: 2, PromptTokens: 200, ConsumeQuota: 500000}).Error; err != nil {
		t.Fatal(err)
	}
	r := gin.New()
	m.RegisterRoutes(r)
	request := func(query string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/usage/analysis?date="+time.Unix(day, 0).In(usageCST).Format("2006-01-02")+query, nil)
		req.Header.Set("Accept", "application/json")
		req.AddCookie(&http.Cookie{Name: sessionCookie, Value: m.signSession("admin", roleAdmin, time.Now().Unix())})
		r.ServeHTTP(w, req)
		return w
	}
	w := request("&user_id=1&grain=day")
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	var body struct {
		Report analysis.Report `json:"report"`
		Source string          `json:"source"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Source != "monitor_local_facts" || len(body.Report.Points) != 7 || !body.Report.Points[6].Current.Available || body.Report.Points[6].Current.Totals.Requests != 2 {
		t.Fatalf("%+v", body)
	}
	if m.prodDB != nil {
		t.Fatal("local-only test unexpectedly acquired a source connection")
	}
	for _, query := range []string{"&user_id=999&grain=day", "&user_id=1&group_id=34&grain=day", "&user_id=1&grain=second", "&user_id=1&hour=999"} {
		if got := request(query); got.Code != 400 {
			t.Fatalf("%s -> %d %s", query, got.Code, got.Body.String())
		}
	}
	if err := m.storeDB.Model(&UsageMemberControl{}).Where("user_id=1").Update("tracked_revision", 2).Error; err != nil {
		t.Fatal(err)
	}
	// Cache remains populated, but the new member revision must fail closed.
	w = request("&user_id=1&grain=day")
	if w.Code == 200 {
		t.Fatal("cached output bypassed current membership revision")
	}
}
