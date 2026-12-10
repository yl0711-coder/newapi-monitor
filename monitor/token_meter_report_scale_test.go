package monitor

import (
	"fmt"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestTokenMeterDayReportPaging(t *testing.T) {
	f := tokenWebFixture(t)
	const n = 220000
	const insufficient = `{"usage_format":"clear","input_amplification":"unavailable","cache_structure":"unavailable","price_difference":"unavailable","data_gap":"hit"}`
	const clear = `{"usage_format":"clear"}`
	start := f.at/60*60 - 86340 + 7 // Both ends lie inside minutes.
	err := f.m.storeDB.Exec(`WITH RECURSIVE seq(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM seq WHERE i+1<?)
 INSERT INTO token_meter_observations(source_epoch,log_id,created_at,checked_at,assessment_json,usage_json,check_hash)
 SELECT 'fixture',10+i,?+(i*86400/?),CASE WHEN i<80 THEN 0 ELSE ? END,
 CASE WHEN i<80 THEN '' WHEN i<160 THEN ? ELSE ? END,'{}',CASE WHEN i<80 THEN '' ELSE 'digest' END FROM seq`,
		n, start, n, f.at, clear, insufficient).Error
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{"candidate": 2, "pending": 81, "not_hit": 81, "insufficient": n - 160}
	for _, status := range []string{"candidate", "pending", "not_hit", "insufficient", ""} {
		t.Run(status+"-pages", func(t *testing.T) {
			limit := 50
			if status == "candidate" {
				limit = 1
			}
			q := gin.H{"source_epoch": "fixture", "from": start, "to": start + 86400, "status": status, "limit": limit, "newest_first": status == "not_hit"}
			read := func(label string) map[string]any {
				w := f.request(t, "detection/query", f.admin, "", q, 200)
				t.Logf("%s status=%q %s", label, status, w.Header().Get("Server-Timing"))
				return tokenWebJSON(t, w)
			}
			first := read("first")
			s, a := tokenObj(first["summary"]), tokenObj(first["analysis"])
			for name, expected := range want {
				if got := tokenObj(a["status_counts"])[name]; got != expected {
					t.Fatalf("%s count=%v want %.0f", name, got, expected)
				}
			}
			if s["observed_results"] != float64(n+4) || first["has_more"] != true {
				t.Fatal("range count or missing next page", s)
			}
			rules := tokenObj(a["rule_coverage"])
			if fmt.Sprint(rules["usage_format"]) != fmt.Sprintf("[%d 0]", n-80+1) || fmt.Sprint(rules["telemetry_gap"]) != fmt.Sprintf("[%d %d]", n-160, n-160) || fmt.Sprint(rules["historical_price_difference"]) != "[2 2]" {
				t.Fatal("range rule coverage", rules)
			}
			if status == "insufficient" || status == "" {
				if s["truncated"] != true || len(tokenObj(s["amounts"])) != 0 {
					t.Fatal("money budget", s)
				}
			}
			all := func(page map[string]any) []any { return page["items"].([]any) }
			firstIDs := fmt.Sprint(all(first))
			refresh := read("refresh")
			if refresh["snapshot"] != first["snapshot"] || fmt.Sprint(all(refresh)) != firstIDs {
				t.Fatal("refresh changed the page or stamp")
			}
			tail := tokenObj(tokenObj(all(first)[limit-1])["request"])
			q["after_id"], q["after_at"], q["snapshot"] = tail["log_id"], tail["created_at"], first["snapshot"]
			next := read("next")
			if next["snapshot"] != q["snapshot"] {
				t.Fatal("unmodified cursor changed")
			}
			selected := want[status]
			if status == "" {
				selected = n + 4
			}
			if len(all(next)) != min(limit, int(selected)-limit) || next["has_more"] != (selected > float64(2*limit)) {
				t.Fatal("second page size or has_more")
			}
			var at, id float64
			for i, raw := range append(all(first), all(next)...) {
				item := tokenObj(raw)
				head := tokenObj(item["request"])
				rowAt, rowID := head["created_at"].(float64), head["log_id"].(float64)
				if status != "" && tokenObj(item["result"])["status"] != status {
					t.Fatal("filter mismatch", head)
				}
				if i > 0 {
					ascending := rowAt > at || (rowAt == at && rowID > id)
					descending := rowAt < at || (rowAt == at && rowID < id)
					if (status == "not_hit" && !descending) || (status != "not_hit" && !ascending) {
						t.Fatal("duplicate or misordered row", head)
					}
				}
				at, id = rowAt, rowID
			}
			if status != "insufficient" {
				return
			}
			for i, at := range []int64{start - 1, start + 86400} {
				o := TokenMeterObservation{SourceEpoch: "fixture", LogID: n + 20 + int64(i), CreatedAt: at, CheckedAt: f.at, AssessmentJSON: insufficient, CheckHash: "outside"}
				if err := f.m.storeDB.Create(&o).Error; err != nil {
					t.Fatal(err)
				}
			}
			if err := f.m.storeDB.Exec("UPDATE token_meter_observations SET check_hash='other-status' WHERE source_epoch='fixture' AND log_id=92").Error; err != nil {
				t.Fatal(err)
			}
			if r := read("outside-same-minute-and-other-status"); r["snapshot"] != q["snapshot"] {
				t.Fatal("unrelated change expired cursor")
			}
			if err := f.m.storeDB.Exec("UPDATE token_meter_observations SET check_hash='tail-revision' WHERE source_epoch='fixture' AND log_id=210000").Error; err != nil {
				t.Fatal(err)
			}
			f.request(t, "detection/query", f.admin, "", q, 409)
			old := q["snapshot"]
			delete(q, "snapshot")
			delete(q, "after_at")
			delete(q, "after_id")
			if r := read("revised"); r["snapshot"] == old {
				t.Fatal("refresh retained superseded version")
			}
		})
	}
}

func TestTokenMeterReportChangingMembership(t *testing.T) {
	f := tokenWebFixture(t)
	db := f.m.storeDB
	q := gin.H{"source_epoch": "fixture", "from": f.at - 1, "to": f.at + 1, "event_key": "changing", "limit": 1}
	event := TokenMeterEvent{SourceEpoch: "fixture", EventKey: "changing", ChannelID: 8, Model: "model-a"}
	if err := db.Create(&event).Error; err != nil {
		t.Fatal(err)
	}
	first := tokenWebJSON(t, f.request(t, "detection/query", f.admin, "", q, 200))
	q["after_at"], q["after_id"], q["snapshot"] = f.at, 1, first["snapshot"]
	if err := db.Model(&event).Update("single_log_id", 2).Error; err != nil {
		t.Fatal(err)
	}
	f.request(t, "detection/query", f.admin, "", q, 409)
	delete(q, "event_key")
	delete(q, "snapshot")
	delete(q, "after_at")
	delete(q, "after_id")
	q["status"] = "not_hit"
	if err := db.Model(&TokenMeterFinding{}).Where("source_epoch='fixture' AND log_id=1").Update("occurred_at", f.at-120).Error; err != nil {
		t.Fatal(err)
	}
	first = tokenWebJSON(t, f.request(t, "detection/query", f.admin, "", q, 200))
	q["snapshot"], q["after_at"], q["after_id"] = first["snapshot"], f.at, 3
	// Replace one matching observation with an older one that was shadowed
	// by a finding outside the window. Counts alone would remain unchanged.
	if err := db.Exec("DELETE FROM token_meter_observations WHERE source_epoch='fixture' AND log_id=3").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("DELETE FROM token_meter_findings WHERE source_epoch='fixture' AND log_id=1").Error; err != nil {
		t.Fatal(err)
	}
	f.request(t, "detection/query", f.admin, "", q, 409)
}
