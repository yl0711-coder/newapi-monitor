package monitor

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// Production keeps the publication guard active (no read-only snapshot). The
// guard re-reads the serving snapshot with c.Request.Context() after the
// handler returns, so the handler must not leave a cancelled context behind.
func TestCustomerAnalysisDetailsUnderActivePublicationGuard(t *testing.T) {
	gin.SetMode(gin.TestMode)
	m, now, _ := newUsageServingAvailabilityFixture(t)
	if m.usageFactsLocalSnapshotReadOnly() || !m.usageFactsReadRequested() {
		t.Fatal("fixture must exercise the production guard path")
	}
	router := gin.New()
	router.GET("/usage/analysis", m.usageAggregateAuthorizationGuard(m.serveCustomerAnalysis))
	router.GET("/usage/analysis/overview", m.usageAggregateAuthorizationGuard(m.serveCustomerAnalysisOverview))
	router.GET("/usage/analysis/details", m.usageAggregateAuthorizationGuard(m.serveCustomerAnalysisDetails))
	date := time.Unix(usageFactDayStart(now.Unix())-86400, 0).In(usageCST).Format("2006-01-02")
	for _, path := range []string{
		"/usage/analysis?user_id=152&grain=day&date=" + date,
		"/usage/analysis/overview?baseline=previous&date=" + date,
		"/usage/analysis/details?user_id=152&baseline=previous&date=" + date,
	} {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("%s -> %d %s", path, w.Code, w.Body.String())
		}
	}
}
