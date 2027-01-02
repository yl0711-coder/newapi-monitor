package monitor

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/gin-gonic/gin"
)

// Compare the weighted full buckets plus the two raw edges with each actual
// visible row. This also distinguishes a current finding from its observation
// when their timestamps, status, or dimensions differ.
func TestTokenMeterCountBucketsMatchRows(t *testing.T) {
	t.Run("CountTriggerUpgrade", checkTokenCountTriggerUpgrade)
	f := tokenWebFixture(t)
	db := f.m.storeDB
	const start = int64(2000000100) // aligned to 300 seconds
	const epoch = "rollup-test"
	exec := func(sql string, args ...any) {
		t.Helper()
		if err := db.Exec(sql, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	const insert = `INSERT INTO token_meter_observations(source_epoch,log_id,created_at,user_id,channel_id,group_name,model,unit,subject,quota_per_unit,checked_at,next_check_at,check_hash,assessment_json)
 VALUES(?,?,?,?,?,?,'mdl','USD','wallet',?,?,?,?,?)`
	const missing = `{"usage_format":"unavailable","data_gap":"hit"}`
	const clear = `{"usage_format":"clear"}`
	for i := range 24 {
		exec(insert, epoch, i+1, start+90+int64(i), 42, 7, "", 500000, start, start+301+int64(i), "checked", missing)
	}
	for i, group := range []any{nil, "", "grp", "grp", nil} {
		exec(insert, epoch, 30+i, start+int64(i*210)-5, nil, 8, group, nil, 0, start+510, "", clear)
	}
	exec(insert, epoch, 41, start+89, 0, 9, "grp", 0, start, int64(9223372036854775807), "checked", clear)
	exec(insert, epoch, 42, start+90, 42, 7, "", 500000, start, 1, "checked", missing)
	var groups int
	if err := db.Raw("SELECT count(*) FROM "+tokenMeterCountTable+" WHERE source_epoch=? AND n=24", epoch).Scan(&groups).Error; err != nil || groups != 1 {
		t.Fatalf("24 staggered due seconds did not share one bucket, groups=%d err=%v", groups, err)
	}
	verify := func(stage string) {
		t.Helper()
		for _, q := range []tokenMeterFilter{{}, {GroupSet: true}, {Group: "grp"}, {UserSet: true}, {ChannelID: 7}, {QuotaPerUnit: "500000"}, {QuotaPerUnit: "00500000"}, {QuotaPerUnit: "0"}, {QuotaPerUnit: "not-a-number"}, {Unit: "USD", Subject: "wallet"}, {Rule: "telemetry_gap"}, {Method: tokenActual}, {Evidence: "direct"}} {
			q.SourceEpoch = epoch
			q.From, q.To = start-3, start+901
			for _, now := range []int64{start + 299, start + 314, start + 599} {
				got, err := tokenMeterCountStatuses(db, q, now, "insufficient")
				if err != nil {
					t.Fatalf("%s filter %+v: %v", stage, q, err)
				}
				sql, args := tokenMeterSQL(q, nil, tokenPopulationSQL)
				var rows []struct {
					Status, RulesJSON                        string
					Generation, Checked, RecheckAt, Revision int64
				}
				if err := db.Raw("SELECT status,rules_json,generation,checked,recheck_at,revision FROM ("+sql+")", args...).Scan(&rows).Error; err != nil {
					t.Fatal(err)
				}
				status := map[string]int{"pending": 0, "not_hit": 0, "insufficient": 0, "candidate": 0}
				generation := map[string]int64{}
				rules := map[string][2]int{}
				for _, key := range tokenMeterRuleNames {
					rules[key] = [2]int{}
				}
				updating, selectedObservations := 0, 0
				for _, r := range rows {
					status[r.Status]++
					if r.Status == "insufficient" && r.Revision == 0 {
						selectedObservations++
					}
					generation[r.Status] = max(generation[r.Status], r.Generation)
					generation[""] = max(generation[""], r.Generation)
					if r.Checked == 0 {
						continue
					}
					if r.RecheckAt > 0 && r.RecheckAt <= now {
						updating++
					}
					var items []tokenMeterRuleView
					if err := json.Unmarshal([]byte(r.RulesJSON), &items); err != nil {
						t.Fatal(err)
					}
					for _, rule := range items {
						key := tokenMeterRuleNames[rule.Code]
						if key == "" {
							continue
						}
						pair := rules[key]
						if rule.Status == "clear" || rule.Status == "hit" {
							pair[0]++
						}
						if rule.Status == "hit" {
							pair[1]++
						}
						rules[key] = pair
					}
				}
				if got.Total != len(rows) || got.SelectedObservations != selectedObservations || got.UpdatePending != updating || !reflect.DeepEqual(got.Counts, status) || !reflect.DeepEqual(got.Generation, generation) || !reflect.DeepEqual(got.Rules, rules) {
					t.Fatalf("%s filter=%+v now=%d raw=%d/%d %v %v %v buckets=%+v", stage, q, now, len(rows), updating, status, generation, rules, got)
				}
			}
		}
	}
	verify("insert")
	// Remove the maximum generation from a group with other members.
	exec("DELETE FROM token_meter_observations WHERE source_epoch=? AND log_id=24", epoch)
	verify("delete-group-maximum")
	// The finding shadows its old observation even outside this query window.
	exec("INSERT INTO token_meter_findings(source_epoch,log_id,revision,current,risk,occurred_at,rules_json) VALUES(?,22,1,1,1,?,'[]')", epoch, start+1200)
	exec("UPDATE token_meter_observations SET assessment_json=?,created_at=?,channel_id=9 WHERE source_epoch=? AND log_id IN (21,22)", clear, start+345, epoch)
	exec("UPDATE token_meter_findings SET occurred_at=?,rules_json=?,actual_quota=750000,quota_per_unit=500000,unit='USD',subject='wallet' WHERE source_epoch=? AND log_id=22", start+300, `[{"code":"usage_format","status":"hit","level":"direct"}]`, epoch)
	verify("moved-and-shadowed")
	exec("UPDATE token_meter_findings SET current=0 WHERE source_epoch=? AND log_id=22", epoch)
	tx := db.Begin()
	if err := tx.Exec("DELETE FROM token_meter_observations WHERE source_epoch=?", epoch).Error; err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback().Error; err != nil {
		t.Fatal(err)
	}
	verify("uncovered-and-rollback")
	reopenTokenMeterHTTPFixture(t, f)
	db = f.m.storeDB
	verify("sqlite-restart")
	t.Log("counts, due-at-second, per-rule denominators/hits and generations match visible rows across timestamp, scope, revision and expiry changes")
}

const tokenMeterOrdinaryPriceGapFixture = `{"price_difference":"hit","data_gap":"hit"}`

func TestTokenMeterRulePagesIncludeOrdinaryObservations(t *testing.T) {
	f := tokenWebFixture(t)
	const rules = tokenMeterOrdinaryPriceGapFixture
	if err := f.m.storeDB.Exec("UPDATE token_meter_observations SET assessment_json=?,quota=77,usage_json=? WHERE source_epoch='fixture' AND log_id=3", rules, `{"total":321,"read":123,"output":9}`).Error; err != nil {
		t.Fatal(err)
	}
	q := gin.H{"source_epoch": "fixture", "from": f.at - 600, "to": f.at + 600, "rule": "historical_price_difference", "limit": 2}
	get := func() map[string]any {
		t.Helper()
		return tokenWebJSON(t, f.request(t, "detection/query", f.admin, "", q, 200))
	}
	first := get()
	items := first["items"].([]any)
	summary := tokenObj(first["summary"])
	actual := tokenObj(tokenObj(summary["amounts"])[tokenActual+"|customer|USD|500000"])
	if len(items) != 2 || tokenObj(tokenObj(items[0])["request"])["log_id"] != float64(1) ||
		tokenObj(tokenObj(items[1])["request"])["log_id"] != float64(2) || first["has_more"] != true ||
		summary["observed_results"] != float64(3) || actual["quota"] != "18014398509481986" {
		t.Fatal("mixed rule results have incorrect first page or money")
	}
	q["after_id"], q["after_at"], q["snapshot"] = 2, f.at, first["snapshot"]
	checkObservation := func(report map[string]any) {
		t.Helper()
		page := report["items"].([]any)
		if len(page) != 1 || report["has_more"] != false {
			t.Fatal("expected one ordinary observation")
		}
		head, result, display := tokenObj(tokenObj(page[0])["request"]), tokenObj(tokenObj(page[0])["result"]), tokenObj(tokenObj(page[0])["display"])
		if head["log_id"] != float64(3) || head["revision"] != float64(0) || result["status"] != "insufficient" ||
			display["input_tokens"] != "321" || display["cache_read_tokens"] != "123" || display["recorded_quota"] != "77" {
			t.Fatal("ordinary observation lost its identity, status, usage or quota")
		}
	}
	checkObservation(get())
	delete(q, "after_id")
	delete(q, "after_at")
	delete(q, "snapshot")
	q["rule"] = "telemetry_gap"
	only := get()
	if summary := tokenObj(only["summary"]); summary["observed_results"] != float64(1) || len(tokenObj(summary["amounts"])) != 0 {
		t.Fatal("observation-only rule included published candidate amounts")
	}
	checkObservation(only)
	detail := tokenWebJSON(t, f.request(t, "detection/detail", f.root, "", gin.H{"source_epoch": "fixture", "log_id": 3, "revision": 0}, 200))
	if detail["status"] != "insufficient" || tokenObj(detail["assessment"])["price_difference"] != "hit" {
		t.Fatal("ordinary detail changed the reported verdict or dropped the individual hit")
	}
	q["status"] = "candidate"
	if got := get()["items"].([]any); len(got) != 0 {
		t.Fatal("ordinary data-gap observation entered the candidate filter")
	}
	delete(q, "status")
	// Two isolated buckets must both contribute, even with other minutes
	// between them. The clipped range excludes the row exactly at "to".
	for i := int64(0); i <= 1; i++ {
		o := TokenMeterObservation{SourceEpoch: "fixture", LogID: 5 + i, CreatedAt: f.at + 900 + i, CheckedAt: f.at + 950, AssessmentJSON: rules}
		if err := f.m.storeDB.Create(&o).Error; err != nil {
			t.Fatal(err)
		}
	}
	q["to"], q["newest_first"] = f.at+901, true
	disjoint := get()
	both := disjoint["items"].([]any)
	if len(both) != 2 || tokenObj(tokenObj(both[0])["request"])["log_id"] != float64(5) ||
		tokenObj(tokenObj(both[1])["request"])["log_id"] != float64(3) || disjoint["has_more"] != false {
		t.Fatal("disjoint ordinary matches lost their ordering or range boundary")
	}
}
