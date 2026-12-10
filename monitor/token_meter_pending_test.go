package monitor

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestTokenMeterSameWindowFirstAndRepeatAssessment(t *testing.T) {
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
