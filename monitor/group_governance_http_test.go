package monitor

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestGroupGovernanceReportCanceledRefresh(t *testing.T) {
	m := newTestMonitor(t)
	m.cfg.GroupGovernanceEnabled = true
	router := gin.New()
	router.GET("/group-governance/report", m.serveGroupGovernanceReport)
	read := func(ctx context.Context) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/group-governance/report", nil))
		return w
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if w := read(ctx); w.Code != statusClientClosedRequest || w.Body.Len() != 0 {
		t.Fatalf("canceled refresh: HTTP %d, %d bytes", w.Code, w.Body.Len())
	}
	if w := read(context.Background()); w.Code != http.StatusOK {
		t.Fatalf("next refresh: HTTP %d", w.Code)
	}
	db, err := m.storeDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if w := read(context.Background()); w.Code != http.StatusInternalServerError {
		t.Fatalf("unavailable store: HTTP %d", w.Code)
	}
}

func TestGroupGovernanceLargeReportTransport(t *testing.T) {
	gin.SetMode(gin.TestMode)
	m := newTestMonitor(t)
	m.cfg.GroupGovernanceEnabled = true
	m.prodDB = &sql.DB{} // Expanding and refreshing must never query production.
	seed := ggTestMetrics(1, 2000)[0]
	policy := groupGovernancePolicy()
	r := ggRealtimeReport{Version: policy.Version, Policy: policy, Status: "ready", Channels: make([]ggChannelMetrics, 2400)}
	for i := range r.Channels {
		v := seed
		v.Key = fmt.Sprintf("transport-%d", i)
		v.Model = fmt.Sprintf("model-%d", i)
		r.Channels[i] = ggChannelMetrics{ggMetrics: v}
	}
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) <= 4<<20 {
		t.Fatalf("fixture no longer reproduces proxy temp limit: %d bytes", len(raw))
	}
	if err = m.storeDB.Create(&GroupGovernanceRealtimeState{ID: 1, UpdatedAt: time.Now().Unix(), ReportJSON: string(raw)}).Error; err != nil {
		t.Fatal(err)
	}
	read := func(accept string) *httptest.ResponseRecorder {
		t.Helper()
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodGet, "/group-governance/report", nil)
		c.Request.Header.Set("Accept-Encoding", accept)
		m.serveGroupGovernanceReport(c)
		if recorder.Code != http.StatusOK {
			t.Fatalf("status %d", recorder.Code)
		}
		for key, want := range map[string]string{"Cache-Control": "private, no-store", "X-Accel-Buffering": "no", "Vary": "Accept-Encoding", "Content-Type": "application/json; charset=utf-8"} {
			if got := recorder.Header().Get(key); got != want {
				t.Fatalf("%s = %q, want %q", key, got, want)
			}
		}
		return recorder
	}
	identity := read("identity")
	var payload struct {
		Realtime struct {
			Status   string `json:"status"`
			Channels []struct {
				Key string `json:"key"`
			} `json:"channels"`
		} `json:"realtime"`
	}
	if err := json.Unmarshal(identity.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Realtime.Status != "ready" || len(payload.Realtime.Channels) != len(r.Channels) || identity.Body.Len() <= 4<<20 {
		t.Fatalf("expected full current publication: status=%s channels=%d bytes=%d", payload.Realtime.Status, len(payload.Realtime.Channels), identity.Body.Len())
	}
	for _, accept := range []string{"gzip, deflate, br", "br, gzip;q=0.5", "*;q=1", "", "gzip;q=0, *;q=1"} {
		t.Run(accept, func(t *testing.T) {
			response := read(accept)
			body := response.Body.Bytes()
			if response.Header().Get("Content-Encoding") == "gzip" {
				if len(body) >= 4<<20 || len(body)*4 >= identity.Body.Len() {
					t.Fatalf("compression ineffective: %d => %d", identity.Body.Len(), len(body))
				}
				gz, err := gzip.NewReader(bytes.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				body, err = io.ReadAll(gz)
				if err != nil {
					t.Fatal(err)
				}
				if err = gz.Close(); err != nil {
					t.Fatal(err)
				}
				t.Logf("complete JSON %d bytes, gzip %d bytes", len(body), response.Body.Len())
			} else if accept != "" && accept != "gzip;q=0, *;q=1" {
				t.Fatal("gzip negotiation ignored")
			}
			if !bytes.Equal(body, identity.Body.Bytes()) {
				t.Fatal("transport changed or truncated detail, cutoff, or recommendation fields")
			}
		})
	}
}

func TestGroupGovernanceGzipNegotiation(t *testing.T) {
	for _, tc := range []struct {
		header string
		want   bool
	}{
		{"", false}, {"identity", false}, {"br", false}, {"gzip", true},
		{"GZIP;Q=0.5, br", true}, {"*", true}, {"*;q=0", false},
		{"gzip;q=0, *;q=1", false}, {"*;q=1, gzip;q=0", false},
		{"gzip;q=invalid", false}, {"gzip;q=NaN", false}, {"gzip;q=2", false},
	} {
		t.Run(tc.header, func(t *testing.T) {
			if got := groupGovernanceAcceptsGzip(tc.header); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestGroupGovernanceReportJSONKeeps402ReasonOwnership(t *testing.T) {
	gin.SetMode(gin.TestMode)
	m := newTestMonitor(t)
	m.cfg.GroupGovernanceEnabled = true
	policy := groupGovernancePolicy()
	now := time.Now().Unix()
	reasons := []ggErrorReason{
		{RuleID: logChainUnifiedDirectRuleID, RuleVersion: logChainUnifiedRuleVersion, Code: "insufficient_user_quota", Variant: "quota_insufficient", Reason: "上游报告我方账号额度不足", Responsibility: "平台", ResponsibilityCode: string(RespPlatform), Attributed: true, Count: 1},
		{RuleID: logChainUnifiedDirectRuleID, RuleVersion: logChainUnifiedRuleVersion, Code: "account_quota_exceeded", Variant: "quota_exceeded", Reason: "上游报告我方账号额度超限", Responsibility: "平台", ResponsibilityCode: string(RespPlatform), Attributed: true, Count: 1},
		{RuleID: logChainUnifiedDirectRuleID, RuleVersion: logChainUnifiedRuleVersion, Code: "insufficient_balance", Variant: "balance", Reason: "上游账号余额不足", Responsibility: "上游", ResponsibilityCode: string(RespUpstream), Attributed: true, Count: 1},
	}
	report := ggRealtimeReport{Version: policy.Version, Policy: policy, Status: "ready", GeneratedAt: now, Channels: []ggChannelMetrics{{ggMetrics: ggMetrics{Key: "402", Group: "g", Model: "m", ChannelID: 7, Reasons: reasons}}}}
	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&GroupGovernanceRealtimeState{ID: 1, UpdatedAt: now, ReportJSON: string(raw)}).Error; err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodGet, "/group-governance/report", nil)
	m.serveGroupGovernanceReport(c)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()
	for _, want := range []string{"insufficient_user_quota", "account_quota_exceeded", "insufficient_balance", "quota_insufficient", "quota_exceeded", "balance", "上游报告我方账号额度不足", "上游报告我方账号额度超限", "上游账号余额不足", `"responsibility_code":"platform"`, `"responsibility":"平台"`, `"responsibility_code":"upstream"`, `"responsibility":"上游"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("response missing %q: %s", want, body)
		}
	}
}
