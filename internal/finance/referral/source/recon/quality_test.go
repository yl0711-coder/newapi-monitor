package recon

import (
	"encoding/json"
	"testing"
)

func TestDiagnosticsRejectWrongShapesFromIndependentReview(t *testing.T) {
	for _, name := range []string{"usage", "evidence_gaps", "bill_progress", "user_gaps", "suppliers", "checks", "limitations", "closed", "possible_shared_bill_sources", "confirmed_shared_bill_sources", "usage-scalar-null", "usage-field-null", "gap-field-null", "gap-bad-range", "progress-field-null"} {
		t.Run(name, func(t *testing.T) {
			data := factBytes(basicRows()...)
			doc := auditDocument(data)
			switch name {
			case "user_gaps":
				doc["users"].([]any)[0].(map[string]any)["cost_evidence_gaps"] = 42
			case "usage-scalar-null":
				doc["usage"] = nil
			case "usage-field-null":
				doc["usage"].(map[string]any)["Synced"] = nil
			case "gap-field-null":
				doc["evidence_gaps"] = []any{map[string]any{"reason": "channel_switch_hour", "domain": "test", "from": 1, "to": 2, "user_id": nil, "channel_id": 1, "consume_log_rows": 1, "internal": false}}
			case "gap-bad-range":
				doc["evidence_gaps"] = []any{map[string]any{"reason": "channel_switch_hour", "domain": "test", "from": 2, "to": 1, "user_id": 101, "channel_id": 1, "consume_log_rows": 1, "internal": false}}
			case "progress-field-null":
				doc["bill_progress"] = []any{map[string]any{"domain": "test", "provider": "tencent", "expected_publish_through": 1, "data_until": 0, "finality_through": 0, "refresh_grace_seconds": 1, "watermark_lag_seconds": 1, "watermark_status": "pending", "normal_pending_usage_hours": nil, "normal_provisional_usage_hours": 0, "overdue_usage_hours": 0}}
			default:
				doc[name] = 42
			}
			p := permit()
			f, a := pair(&p, data, doc)
			if out, e := Current(t.Context(), p, f, a); e == nil || len(out.Rows) != 0 {
				t.Fatal("accepted malformed diagnostics", e)
			}
		})
	}
}
func TestSourceQualityRetainsActualScopeAndReasons(t *testing.T) {
	data := factBytes(basicRows()...)
	doc := auditDocument(data)
	doc["usage"].(map[string]any)["Since"] = 1793466000
	doc["evidence_gaps"] = []any{map[string]any{"reason": "channel_switch_hour", "domain": "upstream.fixture", "from": 1793462400, "to": 1793466000, "user_id": 101, "channel_id": 12, "consume_log_rows": 2, "internal": false}}
	doc["bill_progress"] = []any{map[string]any{"domain": "upstream.fixture", "provider": "tencent", "expected_publish_through": 1796040000, "data_until": 1796036400, "finality_through": 1796000400, "refresh_grace_seconds": 3600, "watermark_lag_seconds": 3600, "watermark_status": "pending", "normal_pending_usage_hours": 1, "normal_provisional_usage_hours": 2, "overdue_usage_hours": 0}}
	doc["users"].([]any)[0].(map[string]any)["cost_evidence_gaps"] = []any{map[string]any{"domain": "upstream.fixture", "problems": []string{"channel_switch_attribution_unresolved"}}}
	p := permit()
	f, a := pair(&p, data, doc)
	out, e := Current(t.Context(), p, f, a)
	if e != nil {
		t.Fatal(e)
	}
	if out.Quality == nil || out.Quality.Coverage.Since != 1793466000 || out.Quality.BillProgress[0].DataUntil != 1796036400 || out.Quality.BillProgress[0].DataUntil == out.To || out.Quality.EvidenceGaps[0].To != 1793466000 || out.Users[0].EvidenceGaps[0].Problems[0] != "channel_switch_attribution_unresolved" || len(out.Quality.StrictReasons) == 0 {
		t.Fatal("lost evidence scope/reasons")
	}
	b, e := json.Marshal(out.Quality)
	if e != nil || len(b) == 0 {
		t.Fatal(e)
	}
}
