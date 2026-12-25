//go:build linux || darwin

package recon

import "testing"

func TestReviewEvidencePreservesObservedCoverageAndBillWatermarks(t *testing.T) {
	data := factBytes(basicRows()...)
	doc := auditDocument(data)
	doc["month"], doc["computed_at"], doc["usage_final"] = "2026-12", int64(1798100000), false
	doc["usage"] = map[string]any{"Expected": 744, "Synced": 20, "Final": 10, "Failed": 2, "Stale": 3, "Unfinal": 10, "UnfinalFirst": 1796061600, "Missing": []int64{1796054400}, "Since": 1796058000, "Revisions": 4}
	doc["bill_progress"] = []any{map[string]any{"domain": "supplier.fixture", "provider": "fixture", "expected_publish_through": 1798096400, "data_until": 1798092800, "finality_through": 1798089200, "refresh_grace_seconds": 3600, "watermark_lag_seconds": 3600, "watermark_status": "pending", "normal_pending_usage_hours": 1, "normal_provisional_usage_hours": 2, "overdue_usage_hours": 3}}
	doc["evidence_gaps"] = []any{map[string]any{"reason": "channel_switch_hour", "domain": "supplier.fixture", "from": 1796054400, "to": 1796058000, "user_id": 101, "channel_id": 12, "consume_log_rows": 2, "internal": false}}
	doc["users"].([]any)[0].(map[string]any)["cost_evidence_gaps"] = []any{map[string]any{"domain": "supplier.fixture", "problems": []string{"channel_switch_attribution_unresolved"}}}
	p := permit()
	p.Month = "2026-12"
	f, evidence := pair(&p, data, doc)
	evidence.Header.Set("X-Recon-Computed-At", "1798100000")
	a, dir := archiveFixture(t)
	r, _, err := a.Receive(t.Context(), p, f, &evidence)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	// Exercise the original receipt on disk, not just a hand-built review DTO.
	a, err = OpenArchive(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	v, err := a.ReviewMonth(t.Context(), p, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if v.Evidence == nil || v.Evidence.UsageFinal || v.Evidence.ActualBillsComplete || v.Evidence.CostsAttributed || v.Evidence.EvidenceGapCount != 1 || len(v.Evidence.StrictReasons) == 0 || len(v.Evidence.SourceLimitations) != 1 {
		t.Fatal("lost observed quality", v.Evidence)
	}
	c := v.Evidence.Coverage
	if c.Expected != 744 || c.Synced != 20 || c.Final != 10 || c.Failed != 2 || c.Stale != 3 || c.Unfinal != 10 || c.UnfinalFirst != 1796061600 || c.Since != 1796058000 || c.Revisions != 4 || len(c.Missing) != 1 || c.Missing[0] != 1796054400 {
		t.Fatal("changed coverage", c)
	}
	progress := v.Evidence.BillProgress
	if len(progress) != 1 || progress[0].DataUntil != 1798092800 || progress[0].FinalityThrough != 1798089200 || progress[0].DataUntil == v.ComputedAt || progress[0].DataUntil == 1798732800 {
		t.Fatal("invented watermark", progress)
	}
	if v.Total != (Revenue{235000000, 12000000, 3, 1}) || v.Customers[0].CostReview != (CostReview{AllocatedRows: 1, EstimatedRows: 1, AccountsWithEvidenceGaps: 1}) || v.Customers[1].CostReview != (CostReview{UnknownRows: 1}) {
		t.Fatal("changed money or lost row warnings", v)
	}
}

func TestReviewZeroValuedUncertainRowsStillNeedReview(t *testing.T) {
	rows := basicRows()
	quote := append([]string(nil), rows[1]...)
	quote[6], quote[7] = "0.000000", "0.000000"
	unknown := append([]string(nil), rows[2]...)
	unknown[0], unknown[1], unknown[2], unknown[6] = "org-a", "客户甲", "101", "0.000000"
	rows = append(rows, quote, unknown)
	p := permit()
	data := factBytes(rows...)
	a, _ := archiveFixture(t)
	r, _, err := a.Receive(t.Context(), pWithHash(p, data), fixedArtifact(&p, data), nil)
	if err != nil {
		t.Fatal(err)
	}
	v, err := a.ReviewMonth(t.Context(), p, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if v.Evidence != nil || v.Customers[0].CostReview != (CostReview{AllocatedRows: 1, EstimatedRows: 2, UnknownRows: 1}) || v.Customers[0].Ambiguous || v.Total != (Revenue{235000000, 12000000, 5, 1}) {
		t.Fatal("zero uncertainty hidden or cost readiness confused with ownership", v)
	}
}
