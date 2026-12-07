package monitor

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	analysis "github.com/yl0711-coder/newapi-monitor/internal/customeranalysis"
	"gorm.io/gorm"
)

func TestCustomerAnalysisOverviewInvalidOrUnreadyWindowNeverPanics(t *testing.T) {
	_, router, _ := newCompleteAnalysisHTTP(t)
	today := time.Unix(usageFactDayStart(time.Now().Unix()), 0).In(usageCST)
	for _, tc := range []struct {
		name, query string
		status      int
	}{
		{"invalid date", "date=not-a-date", 400},
		{"future date", "date=" + today.AddDate(0, 0, 1).Format("2006-01-02"), 400},
		{"invalid baseline", "date=" + today.AddDate(0, 0, -1).Format("2006-01-02") + "&baseline=invalid", 400},
		{"no completed hour today", "date=" + today.Format("2006-01-02"), 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if v := recover(); v != nil {
					t.Fatalf("overview panicked instead of returning a JSON error: %v", v)
				}
			}()
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest("GET", "/usage/analysis/overview?"+tc.query, nil))
			if w.Code != tc.status || !strings.Contains(w.Header().Get("Content-Type"), "application/json") || !strings.Contains(w.Body.String(), "error") {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
		})
	}
}

func TestCustomerAnalysisOverviewSeparatesIncompleteCompany(t *testing.T) {
	m, _, day := newCustomerAnalysisFixture(t)
	m.usageFactsReadyFrom.Store(day - 60*86400)
	for _, row := range []UsageDailyFact{{DateTs: day, UserID: 1, Requests: 20, ConsumeQuota: 100}, {DateTs: day - 86400, UserID: 1, Requests: 10, ConsumeQuota: 50}, {DateTs: day, UserID: 3, Requests: 5, ConsumeQuota: 30}} {
		if e := m.storeDB.Create(&row).Error; e != nil {
			t.Fatal(e)
		}
	}
	tracked := []TrackedUser{{UserID: 1, GroupID: 1}, {UserID: 2, GroupID: 1}, {UserID: 3, GroupID: 2}}
	pair := analysis.Pair{Current: analysis.Window{From: day, To: day + 86400}, Baseline: analysis.Window{From: day - 86400, To: day}}
	out, e := m.buildAnalysisOverview(context.Background(), pair, tracked, []TrackedUser{tracked[0], tracked[2]}, []CustomerGroup{{ID: 1, Name: "pending"}, {ID: 2, Name: "ready"}}, day+86400)
	if e != nil {
		t.Fatal(e)
	}
	if len(out.Rows) != 2 || out.Rows[0].Point.Current.Available || !out.Rows[1].Point.Current.Available || out.Rows[1].Point.Current.Totals.Requests != 5 {
		t.Fatalf("%+v", out)
	}
}

func TestCustomerAnalysisOverviewPartialDayUsesPerUserProof(t *testing.T) {
	m, _, day := newCustomerAnalysisFixture(t)
	m.usageFactsReadyFrom.Store(day - 86400)
	seedAnalysisHour(t, m, 1, day, []UsageHourFact{{HourTs: day, DayTs: day, UserID: 1, Requests: 7, PromptTokens: 70, ConsumeQuota: 100}})
	users := []TrackedUser{{UserID: 1, GroupID: 1}, {UserID: 2, GroupID: 2}}
	pair := analysis.Pair{Current: analysis.Window{From: day, To: day + 3600}, Baseline: analysis.Window{From: day, To: day + 3600}}
	out, e := m.buildAnalysisOverview(context.Background(), pair, users, users, nil, day+3600)
	if e != nil {
		t.Fatal(e)
	}
	if !out.Rows[0].Point.Current.Available || out.Rows[0].Point.Current.Totals.Requests != 7 || out.Rows[1].Point.Current.Available {
		t.Fatalf("%+v", out)
	}
}

func TestCustomerAnalysisDimensionsShareExactlyOneTotal(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	for _, row := range []UsageDailyFact{{DateTs: day, UserID: 1, ChannelID: 2, ModelName: "a", Grp: "sales-a", Requests: 4, PromptTokens: 40, ConsumeQuota: 100}, {DateTs: day, UserID: 1, ChannelID: 3, ModelName: "b", Grp: "sales-b", Requests: 6, CompletionTokens: 60, ConsumeQuota: 200, RefundQuota: 10}, {DateTs: day, UserID: 99, ChannelID: 2, ModelName: "other", Requests: 999, ConsumeQuota: 9999}} {
		if e := m.storeDB.Create(&row).Error; e != nil {
			t.Fatal(e)
		}
	}
	out, e := r.analysisBreakdowns(context.Background(), analysis.Window{From: day, To: day + 86400}, []TrackedUser{{UserID: 1, Username: "owned"}})
	if e != nil || !out.Available {
		t.Fatalf("%+v %v", out, e)
	}
	for _, dim := range []string{"account", "model", "group", "channel"} {
		sum := analysis.Totals{}
		for _, row := range out.Rows[dim] {
			if !addAnalysisTotals(&sum, row.Totals) {
				t.Fatal("bad counters")
			}
		}
		if sum != *out.Summary.Totals || sum.Requests != 10 || sum.ConsumeQuota-sum.RefundQuota != 290 {
			t.Fatalf("%s: %+v", dim, sum)
		}
	}
}

func TestCustomerAnalysisQualitySeparatesAttemptsAndMergesMinutePeaks(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	state := MetricFinalizeState{ID: 1, CoverageFromTs: day, NextTs: day + 86400, SemanticsVersion: stabilityTrafficClassificationVersion, TTFTSemanticsVersion: ttftCoverageSemanticsVersion, TTFTCoverageFromTs: day, TTFTCoverageThroughTs: day + 86400}
	if e := m.storeDB.Create(&state).Error; e != nil {
		t.Fatal(e)
	}
	for ch := 1; ch <= 2; ch++ {
		u := CapacityUserMinuteSample{BucketTs: day, UserID: 1, ChannelID: ch, Success: 1, Tokens: 100}
		a := MetricSample{BucketTs: day, ChannelID: ch, Success: 1, Tokens: 100}
		if ch == 1 {
			u.Failed = 1
			a.Failed = 1
			u.TtftInf = 1
			u.TtftObserved = 1
			u.TtftMaxMs = 12000
			u.TtftOver3s = 1
			a.TtftInf = 1
			a.TtftObserved = 1
			a.TtftMaxMs = 12000
			a.TtftOver3s = 1
		} else {
			u.Ttft500 = 1
			u.TtftObserved = 1
			u.TtftMaxMs = 300
			a.Ttft500 = 1
			a.TtftObserved = 1
			a.TtftMaxMs = 300
		}
		if e := m.storeDB.Create(&u).Error; e != nil {
			t.Fatal(e)
		}
		if e := m.storeDB.Create(&a).Error; e != nil {
			t.Fatal(e)
		}
	}
	w := analysis.Window{From: day, To: day + 86400}
	out, e := r.analysisQuality(context.Background(), w)
	if e != nil || !out.Available || out.Attempts != 3 || out.UsageRequests != 2 || out.PeakUsageRPM != 2 || out.PeakAttemptRPM != 3 || out.PeakTPM != 200 || !out.FRTAvailable || out.FRTP95 == nil || out.FRTP95.LowerMS != 10000 || out.FRTP95.UpperMS != nil {
		t.Fatalf("%+v %v", out, e)
	}
	if e = m.storeDB.Model(&MetricSample{}).Where("channel_id=1").Updates(map[string]any{"ttft_inf": 0, "ttft_10k": 1, "ttft_max_ms": 9000}).Error; e != nil {
		t.Fatal(e)
	}
	// Finalized minutes are rewritten only through the finalizer, which also
	// rewrites its state; the projection verdict cache keys on that state.
	if e := m.storeDB.Model(&MetricFinalizeState{}).Where("id=1").Update("updated_at", gorm.Expr("updated_at+1")).Error; e != nil {
		t.Fatal(e)
	}
	out, e = r.analysisQuality(context.Background(), w)
	if e != nil || !out.Available || out.FRTAvailable || out.FRTP95 != nil {
		t.Fatal("FRT corruption hid valid counts or produced an exact latency")
	}
}

func TestCustomerAnalysisQualityCounterOverflow(t *testing.T) {
	n := int64(1<<63 - 1)
	if analysisAddCounter(&n, 1) || n != 1<<63-1 {
		t.Fatal("counter wrapped")
	}
	if analysisAddCounter(&n, -1) {
		t.Fatal("negative counter accepted")
	}
}

func TestCustomerAnalysisQualityMissingCoverageIsNotZeroOrWrongCause(t *testing.T) {
	m, r, day := newCustomerAnalysisFixture(t)
	s := MetricFinalizeState{ID: 1, CoverageFromTs: day, NextTs: day + 86400, SemanticsVersion: stabilityTrafficClassificationVersion}
	if e := m.storeDB.Create(&s).Error; e != nil {
		t.Fatal(e)
	}
	for _, w := range []analysis.Window{{From: day - 86400, To: day}, {From: day + 86400, To: day + 2*86400}, {From: day - 60, To: day + 60}} {
		q, e := r.analysisQuality(context.Background(), w)
		if e != nil || q.Available || !strings.Contains(q.Reason, "2026-11-25 00:00 → 2026-11-26 00:00") || !strings.Contains(q.Reason, "缺失不计为零") {
			t.Fatalf("coverage misreported: %+v %v", q, e)
		}
	}
	w := analysis.Window{From: day, To: day + 86400}
	q, e := r.analysisQuality(context.Background(), w)
	if e != nil || !q.Available || q.Attempts != 0 || q.Reason != "" {
		t.Fatalf("certified empty period mistaken for missing: %+v %v", q, e)
	}
	if e := m.storeDB.Create(&MetricSample{BucketTs: day, ChannelID: 2, Failed: 1}).Error; e != nil {
		t.Fatal(e)
	}
	// Finalized minutes are rewritten only through the finalizer, which also
	// rewrites its state; the projection verdict cache keys on that state.
	if e := m.storeDB.Model(&MetricFinalizeState{}).Where("id=1").Update("updated_at", gorm.Expr("updated_at+1")).Error; e != nil {
		t.Fatal(e)
	}
	q, e = r.analysisQuality(context.Background(), w)
	if e != nil || q.Available || !strings.Contains(q.Reason, "投影尚未对平") {
		t.Fatalf("projection failure mistaken for missing coverage: %+v %v", q, e)
	}
	if e := m.storeDB.Model(&MetricFinalizeState{}).Where("id=1").Update("semantics_version", -1).Error; e != nil {
		t.Fatal(e)
	}
	q, e = r.analysisQuality(context.Background(), w)
	if e != nil || q.Available || !strings.Contains(q.Reason, "口径尚未匹配") {
		t.Fatalf("semantics mismatch hidden: %+v %v", q, e)
	}
}

// Shortly after midnight today has no sealed hour. That is not a busy source:
// the client needs a stable code and the day to fall back to, not a retry hint.
func TestCustomerAnalysisTodayNotReadySuggestsPreviousDay(t *testing.T) {
	_, router, _ := newCompleteAnalysisHTTP(t)
	now := time.Now().In(usageCST)
	for _, path := range []string{"/usage/analysis/overview?date=" + now.Format("2006-01-02"), "/usage/analysis/overview"} {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		body := w.Body.String()
		if w.Code != 503 || w.Header().Get("Retry-After") != "" || !strings.Contains(body, `"code":"today_not_ready"`) || !strings.Contains(body, `"suggested_date":"`+now.AddDate(0, 0, -1).Format("2006-01-02")+`"`) {
			t.Fatalf("%s: status=%d retry=%q body=%s", path, w.Code, w.Header().Get("Retry-After"), body)
		}
	}
}

func TestCustomerAnalysisRowLimitHasOwnMessage(t *testing.T) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/usage/analysis/details", nil)
	analysisHTTPError(c, fmt.Errorf("%w: hour facts", errAnalysisRowLimit))
	if w.Code != 400 || !strings.Contains(w.Body.String(), `"code":"row_limit"`) {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
}
