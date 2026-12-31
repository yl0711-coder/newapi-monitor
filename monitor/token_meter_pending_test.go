package monitor

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func TestTokenMeterSameWindowFirstAndRepeatAssessment(t *testing.T) {
	t.Run("RecentWorkerAfterFirstDrain", checkTokenRecentWorkerAfterFirstDrain)
	m := tokenMeterTestMonitor(t)
	now := time.Now()
	at := now.Unix()/60*60 - 120
	for i, quota := range []int64{600000, 120, 600000, 120} {
		id := int64(i + 1)
		tokenMeterAddTestLog(t, m, id, at, 7, 100, quota, fmt.Sprintf("window-fixture-%d", id))
	}
	m.cfg.SessionSecret = strings.Repeat("fixture-", 6)
	f := tokenMeterWebFixture{m: m, r: gin.New(), admin: m.signSession("local-admin", roleAdmin, now.Unix())}
	m.RegisterRoutes(f.r)
	if _, err := m.scanTokenMeterPage(t.Context(), "live", now, 32); err != nil {
		t.Fatal(err)
	}
	scope := gin.H{"source_epoch": "source-test", "from": at, "to": at + 60}
	check := func(stage string, want map[string]float64, updating []int) {
		t.Helper()
		expected := map[string]any{"pending": 0.0, "candidate": 0.0, "insufficient": 0.0, "not_hit": 0.0}
		for k, n := range want {
			expected[k] = n
		}
		seen := map[int]bool{}
		for _, k := range []string{"pending", "candidate", "insufficient", "not_hit"} {
			scope["status"] = k
			report := tokenWebJSON(t, f.request(t, "detection/query", f.admin, "", scope, 200))
			s, a, progress := tokenObj(report["summary"]), tokenObj(report["analysis"]), tokenObj(report["latest_progress"])
			if !reflect.DeepEqual(a["status_counts"], expected) || !reflect.DeepEqual(progress["states"], expected) ||
				s["observed_results"] != 4.0 || progress["sample_count"] != 4.0 || s["unprocessed_requests"] != expected["pending"] || s["insufficient_requests"] != expected["insufficient"] ||
				s["update_pending_requests"] != float64(len(updating)) || progress["update_pending_requests"] != float64(len(updating)) {
				t.Fatalf("%s %s counts=%v progress=%v summary=%v", stage, k, a["status_counts"], progress, s)
			}
			coverage := tokenObj(a["rule_coverage"])
			if len(coverage) != len(tokenMeterRuleNames) {
				t.Fatalf("%s rule counts missing", stage)
			}
			for _, name := range tokenMeterRuleNames {
				operands := coverage[name].([]any)
				if operands[0].(float64) > 4-expected["pending"].(float64) || operands[1].(float64) > operands[0].(float64) {
					t.Fatalf("%s %s %v", stage, name, operands)
				}
			}
			items := report["items"].([]any)
			if float64(len(items)) != expected[k] {
				t.Fatalf("%s %s list count=%d", stage, k, len(items))
			}
			for _, raw := range items {
				row := tokenObj(raw)
				id := int(tokenObj(row["request"])["log_id"].(float64))
				r := tokenObj(row["result"])
				if _, exists := seen[id]; r["status"] != k || exists {
					t.Fatalf("%s non-exclusive row %d %v", stage, id, r)
				}
				seen[id] = r["update_pending"].(bool)
			}
		}
		for id := 1; id <= 4; id++ {
			marked, ok := seen[id]
			if !ok || marked != slices.Contains(updating, id) {
				t.Fatalf("%s update_pending[%d]=%v", stage, id, marked)
			}
		}
		t.Logf("%s same_window_consumptions=4 states=%v update_pending_ids=%v all_buttons_match_items=true", stage, expected, updating)
	}
	check("all pending", map[string]float64{"pending": 4}, nil)
	// Two committed source rows stay queued while the first two are assessed.
	due := m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch='source-test' AND log_id IN (3,4)")
	if err := due.Update("next_check_at", now.Unix()+600).Error; err != nil {
		t.Fatal(err)
	}
	tokenMeterDrain(t, m, now)
	check("partial", map[string]float64{"pending": 2, "candidate": 1, "insufficient": 1}, nil)
	if err := due.Update("next_check_at", now.Unix()).Error; err != nil {
		t.Fatal(err)
	}
	tokenMeterDrain(t, m, now)
	check("all assessed", map[string]float64{"candidate": 2, "insufficient": 2}, nil)
	// Re-read at the delayed cursor after both a frozen issue and a retained
	// ordinary observation have changed. The prior conclusions stay visible.
	if _, err := m.prodDB.Exec("UPDATE logs SET quota=quota+5 WHERE id IN (1,2)"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.scanTokenMeterPage(t.Context(), "ingest", now.Add(10*time.Minute), 32); err != nil {
		t.Fatal(err)
	}
	check("corrected and queued", map[string]float64{"candidate": 2, "insufficient": 2}, []int{1, 2})
	tokenMeterDrain(t, m, now.Add(10*time.Minute))
	check("updated", map[string]float64{"candidate": 3, "insufficient": 1}, nil)
}

// Match the size and overlap of a reported five-minute sample. Synthetic
// evidence only. A due recheck is not a fifth, mutually exclusive result.
func TestTokenMeterInsufficientWindow(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now()
	at := now.Unix()/300*300 - 900
	m.cfg.NginxEvidenceMode = "pilot"
	// Establish the policy before publishing this synthetic window, as on
	// a running service. A first-time policy scan has its own recheck queue.
	rvCheck(t, m.runTokenMeterAssessmentRound(t.Context(), now))
	m.cfg.SessionSecret = strings.Repeat("fixture-", 6)
	f := tokenMeterWebFixture{m: m, r: gin.New(), admin: m.signSession("local-admin", roleAdmin, now.Unix())}
	m.RegisterRoutes(f.r)
	for lo := 1; lo <= 1028; lo += 100 {
		var batch []TokenMeterObservation
		for id := lo; id <= min(1028, lo+99); id++ {
			next := now.Unix() + 3600
			if id <= 937 {
				next = now.Unix() - 60
			}
			batch = append(batch, TokenMeterObservation{SourceEpoch: "source-test", LogID: int64(id), CreatedAt: at + int64(id%300), UserID: 7, Model: "mock-model", LinkStatus: "pending", FirstCheckedAt: at + 300, CheckedAt: at + 300, NextCheckAt: next, CheckHash: "fixture", UsageJSON: "{}"})
		}
		rvCheck(t, m.storeDB.Create(&batch).Error)
	}
	check := func(updates float64) {
		req := gin.H{"source_epoch": "source-test", "from": at, "to": at + 300}
		report := tokenWebJSON(t, f.request(t, "detection/query", f.admin, "", req, 200))
		summary, analysis, progress := tokenObj(report["summary"]), tokenObj(report["analysis"]), tokenObj(report["latest_progress"])
		counts := tokenObj(analysis["status_counts"])
		t.Logf("five-minute statuses=%v updates=%v rules=%d", counts, summary["update_pending_requests"], len(tokenObj(analysis["rule_coverage"])))
		if counts["insufficient"] != 1028.0 || counts["candidate"] != 0.0 || counts["pending"] != 0.0 || summary["update_pending_requests"] != updates || progress["update_pending_requests"] != updates || len(tokenObj(analysis["rule_coverage"])) != len(tokenMeterRuleNames) {
			t.Fatal(summary, counts)
		}
	}
	check(937)
	for range 6 {
		rvCheck(t, m.runTokenMeterAssessmentRound(t.Context(), now))
	}
	check(0)
}

func TestTokenMeterHealthFailureClassAndBoundary(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	m.cfg.SessionSecret = strings.Repeat("fixture-", 6)
	f := tokenMeterWebFixture{m: m, r: gin.New(), admin: m.signSession("local-admin", roleAdmin, time.Now().Unix())}
	m.RegisterRoutes(f.r)
	rvCheck(t, m.storeDB.Exec("DROP TABLE token_meter_health_counts").Error)
	for _, tc := range []struct {
		path, stage string
		health      func(*gorm.DB, gin.H, map[string]TokenMeterState, string, int64) error
	}{
		{"health", "links", m.tokenMeterIngestHealth}, {"detection/health", "queue", m.tokenMeterDetectionHealth},
	} {
		err := tc.health(m.storeDB, gin.H{}, nil, "source-test", time.Now().Unix())
		var query *tokenHealthReadError
		if !errors.As(err, &query) || query.stage != tc.stage || query.Unwrap() == nil {
			t.Fatal(tc.stage, err)
		}
		w := f.request(t, tc.path, f.admin, "", nil, 503)
		if w.Header().Get("X-Monitor-Health") != "token" || !strings.Contains(w.Body.String(), "覆盖未知") || strings.Contains(w.Body.String(), "token_meter_health_counts") {
			t.Fatal(w.Body.String())
		}
	}
}
