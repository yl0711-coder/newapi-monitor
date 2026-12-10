package monitor

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestHKUsageUsesOnlyClosedBeijingHours(t *testing.T) {
	now := time.Date(2026, 12, 8, 2, 37, 0, 0, time.UTC)
	d, end, baseline, offset, err := hkUsageWindow("", "week", now)
	if err != nil || baseline != "week" || offset != 7 || d.Format(time.DateTime) != "2026-12-08 00:00:00" ||
		end.Format(time.DateTime) != "2026-12-08 10:00:00" || end.Sub(d) != 10*time.Hour {
		t.Fatalf("incorrect selected day: %v to %v %s %d %v", d, end, baseline, offset, err)
	}
	_, _, _, _, err = hkUsageWindow("2026-12-09", "previous", now)
	if !errors.Is(err, errHKSelection) {
		t.Fatalf("future dates accepted: %v", err)
	}
}

func TestHKUsageDisplayRequiresAnExplicitAmountContract(t *testing.T) {
	env := map[string]string{"MONITOR_HK_USAGE_DB": "/only-hk.db", "MONITOR_HK_USAGE_QUOTA_PER_UNIT": "500000"}
	get := func(k string) string { return env[k] }
	if c := loadHKViewConfig(get); c.money(1250000) != "口径待确认" {
		t.Fatal("HK incorrectly inherited main-site currency")
	}
	env["MONITOR_HK_USAGE_CURRENCY"] = "HKD"
	if c := loadHKViewConfig(get); c.money(-1250000) != "HKD -2.50" {
		t.Fatal("money display changed original signed refund")
	}
	if z, missing := hkCache(0, 1, 2), hkCache(0, 0, 2); z != "0（1/2 条已知）" || missing != "未取得" {
		t.Fatal("missing cache values were treated as zero", z, missing)
	}
}

func TestHKUsageRequiresAdminAndMissingDatabaseIsNotCreated(t *testing.T) {
	m := &Monitor{cfg: Settings{SessionSecret: "hk-local-unit-test-only"}}
	path := filepath.Join(t.TempDir(), "missing-hk-usage.db")
	r := gin.New()
	registerHKUsageViews(r.Group("/", noStoreSensitive, m.requireRole(roleAdmin)), hkViewConfig{path: path})
	for _, tc := range []struct{ role, want int }{{-1, 401}, {1, 403}, {roleAdmin, 503}} {
		req := httptest.NewRequest(http.MethodGet, hkUsagePath+"?date=2025-01-02", nil)
		req.Header.Set("Accept", "application/json")
		if tc.role >= 0 {
			req.AddCookie(&http.Cookie{Name: sessionCookie, Value: m.signSession("synthetic", tc.role, time.Now().Unix())})
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != tc.want || !strings.Contains(w.Header().Get("Cache-Control"), "no-store") {
			t.Fatalf("role %d status %d cache %q", tc.role, w.Code, w.Header().Get("Cache-Control"))
		}
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("read-only request created a database", err)
	}
}

func TestHKUsageDisabledDoesNotShowAnEntryOrRoute(t *testing.T) {
	t.Setenv("MONITOR_HK_USAGE_DB", "")
	if hkMonitorPage(pageHTML) != pageHTML {
		t.Fatal("disabled feature changed the main page")
	}
	r := gin.New()
	registerHKUsageViews(r.Group("/"), hkViewConfig{})
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, hkUsagePath, nil))
	if w.Code != 404 {
		t.Fatal("disabled location still had a route", w.Code)
	}
}
