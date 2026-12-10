package monitor

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The browser's clock starts just before midnight on a finished Beijing day.
// The fixture exercises the actual report and usage-log routes, including their
// query budgets, without a production connection or a running collector.
func seedTokenMeterDayUI(t *testing.T, f *tokenMeterWebFixture, dir string) {
	t.Helper()
	now := time.Now().In(cstLocation)
	end := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, cstLocation).Unix()
	start := end - 86400
	f.m.cfg.TokenMeterEnabled = true
	f.m.prodDB = newUsageLogsFakeProd(t)
	const clear = `{"usage_format":"clear"}`
	const missing = `{"usage_format":"unavailable"}`
	// Keep the mixed-rule observation just across midnight from the published
	// price candidate so both can be compared in a single fixed window.
	if err := f.m.storeDB.Exec("UPDATE token_meter_observations SET created_at=?, assessment_json=?, quota=77, usage_json=? WHERE source_epoch='fixture' AND log_id=3",
		end+30, tokenMeterOrdinaryPriceGapFixture, `{"total":321,"read":123,"output":9}`).Error; err != nil {
		t.Fatal(err)
	}
	// Most of the day has identical below-risk outcomes for the same account.
	// Keep the newest seconds free for the four distinct results below.
	const bulk = 220000
	if err := f.m.storeDB.Exec(`WITH RECURSIVE seq(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM seq WHERE i+1<?)
 INSERT INTO token_meter_observations(source_epoch,log_id,created_at,user_id,channel_id,model,group_name,checked_at,assessment_json,usage_json,check_hash)
 SELECT 'fixture',100000+i,?+i*86200/?,17,8,'model-a','group',?,?,'{}','seen' FROM seq`, bulk, start, bulk, end, clear).Error; err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		id, at, checked int64
		rules           string
	}{
		{731200, start - 1, end, clear},
		{731201, end - 100, 0, ""},
		{731202, end - 80, end, clear},
		{731203, end - 60, end, missing},
		{731204, end - 40, end, clear},
		{731205, end - 4, end, clear},
		{731206, end, 0, ""},
	} {
		o := TokenMeterObservation{SourceEpoch: "fixture", LogID: row.id, CreatedAt: row.at, UserID: 17, ChannelID: 8, Model: "model-a", GroupName: "group", CheckedAt: row.checked, AssessmentJSON: row.rules, UsageJSON: "{}"}
		if err := f.m.storeDB.Create(&o).Error; err != nil {
			t.Fatal(err)
		}
		quota := int64(120)
		if row.id == 731204 {
			quota = 600000
		}
		var requestID any
		if row.id != 731201 {
			requestID = fmt.Sprintf("demo-%d", row.id)
		}
		if _, err := f.m.prodDB.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,quota,prompt_tokens,completion_tokens,`group`,username,request_id,other) VALUES(?,17,8,?,2,'model-a',?,100,10,'group','demo-account',?,?)", row.id, row.at, quota, requestID, tokenMeterPriceFixture); err != nil {
			t.Fatal(err)
		}
	}
	// Eleven same-second consumptions put the two neighboring precision-boundary
	// IDs on opposite sides of a ten-row usage-log page. Both have Token details.
	const firstID = int64(1 << 53)
	for n := int64(0); n < 11; n++ {
		id, historyAt := firstID+n, start-86400
		if _, err := f.m.prodDB.Exec(`INSERT INTO logs(id,user_id,username,created_at,type,model_name,quota)
			VALUES (?,17,'demo-account',?,2,'history-model',?)`, id, historyAt, 100+n); err != nil {
			t.Fatal(err)
		}
		if n < 2 {
			o := TokenMeterObservation{SourceEpoch: "fixture", LogID: id, CreatedAt: historyAt, UserID: 17, Model: "history-model", CheckedAt: end, AssessmentJSON: clear, UsageJSON: "{}"}
			if err := f.m.storeDB.Create(&o).Error; err != nil {
				t.Fatal(err)
			}
		}
	}
	var found TokenMeterFinding
	if err := f.m.storeDB.Where("source_epoch='fixture' AND log_id=1 AND current=1").Take(&found).Error; err != nil {
		t.Fatal(err)
	}
	found.LogID, found.OccurredAt, found.PublishedAt = 731204, end-40, end-20
	quota, delta := int64(600000), int64(599880)
	found.ActualQuota, found.FormulaDelta = &quota, &delta
	found.EstimateLow, found.EstimateHigh = nil, nil
	var frozen map[string]any
	if err := json.Unmarshal([]byte(found.EvidenceJSON), &frozen); err != nil {
		t.Fatal(err)
	}
	frozen["usage"] = map[string]int{"total": 100, "fresh": 100, "output": 10}
	frozen["assessment"] = map[string]int{"recomputed_quota": 120}
	found.EvidenceJSON = tokenMeterProjectionJSON(frozen)
	if err := f.m.storeDB.Create(&found).Error; err != nil {
		t.Fatal(err)
	}
	// Two disjoint windows share a collector. The recent timeout must not
	// replace the four finished historical decisions with a failure message.
	for i := int64(0); i < 4; i++ {
		o := TokenMeterObservation{SourceEpoch: "fixture", LogID: 780001 + i, CreatedAt: start - 3600 + i, UserID: 17, ChannelID: 8, Model: "model-a", CheckedAt: start, CheckHash: "seen", AssessmentJSON: clear, UsageJSON: "{}"}
		if err := f.m.storeDB.Create(&o).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := f.m.storeDB.Exec(`WITH RECURSIVE seq(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM seq WHERE i<4784)
 INSERT INTO token_meter_observations(source_epoch,log_id,created_at,user_id,channel_id,model,usage_json)
 SELECT 'fixture',800000+i,?+i%600,17,8,'model-a','{}' FROM seq`, end+120).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.m.storeDB.Create(&TokenMeterState{SourceEpoch: "fixture", Task: "live", Through: end + 600, WindowFrom: end + 600, WindowTo: end + 900, LastSuccess: end + 600, LastFailure: end + 900, LastFailureReason: "source_receive_timeout", Error: "source_receive_timeout"}).Error; err != nil {
		t.Fatal(err)
	}
	policy := f.m.tokenMeterRulePolicy("fixture")
	if err := f.m.storeDB.Create(&TokenMeterState{SourceEpoch: "fixture", Task: "rules/" + policy.Fingerprint, Through: 1}).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.m.storeDB.Model(&TokenMeterState{}).Where("source_epoch='fixture' AND task IN ?", []string{"ingest", "assess"}).Updates(map[string]any{"coverage_from": start - 3600, "through": end}).Error; err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "day-clock"), []byte(fmt.Sprint(end-10)), 0600); err != nil {
		t.Fatal(err)
	}
}
