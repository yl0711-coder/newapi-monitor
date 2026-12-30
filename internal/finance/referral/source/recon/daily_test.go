package recon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
)

func dailyDocument(t *testing.T) (Permit, map[string]any) {
	t.Helper()
	p := Permit{SiteID: "fixture-main", SourceEpoch: "fixture-epoch", NamespaceProof: "fixture-approved-binding", Month: "2026-11", ProducerBuild: "fixture-daily-build", ManifestSHA256: strings.Repeat("a", 64)}
	csv := "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n" +
		"org-a,源标签不是组织,101,demo,a.fixture,1,0.200000,0.100000,agreed_allocation,usage,\n" +
		"org-b,另一标签,102,demo,estimate.fixture,2,0.090000,0.050000,quote_estimate,usage,bill_pending\n" +
		",来源账号标签,104,demo,,4,0.050000,0.000000,unknown,usage,\n" +
		",公司,0,,pool.fixture,0,0.000000,0.070000,agreed_allocation,recon:own_pool_excess,\n" +
		"org-a,源标签不是组织,103,demo,pool.fixture,3,0.180000,0.180000,agreed_allocation,usage,\n"
	p.FactsSHA256 = digest([]byte(csv))
	from, to, err := bounds(p)
	if err != nil {
		t.Fatal(err)
	}
	identity := func(n int, user, channel, customer, upstream, kind, reason, source string) map[string]any {
		return map[string]any{"fact_row_no": n, "user_id": user, "channel_id": channel, "customer_id": customer, "sales_group": "demo", "upstream": upstream, "source": source, "cost_kind": kind, "estimate_reason": reason}
	}
	row := func(m map[string]any, day int, revenue string, before, after any, status string, reasons []string) map[string]any {
		m["day"], m["from"], m["to"] = fmt.Sprintf("2026-11-%02d", day), from+int64(day-1)*86400, from+int64(day)*86400
		m["revenue_micro"], m["revenue_status"] = revenue, "covered"
		m["cost_before_micro"], m["cost_after_micro"], m["cost_status"], m["reasons"] = before, after, status, reasons
		m["bill_buckets"] = []any{}
		return m
	}
	rows := []any{
		row(identity(1, "101", "1", "org-a", "a.fixture", "agreed_allocation", "", "usage"), 1, "200000", "100000", "100000", "allocated", []string{}),
		row(identity(2, "102", "2", "org-b", "estimate.fixture", "quote_estimate", "bill_pending", "usage"), 2, "90000", "50000", "50000", "estimated", []string{"bill_pending"}),
		row(identity(3, "104", "4", "", "", "unknown", "", "usage"), 3, "50000", nil, nil, "pending", []string{"unknown_cost"}),
		row(identity(5, "103", "3", "org-a", "pool.fixture", "agreed_allocation", "", "usage"), 4, "180000", "250000", nil, "allocated", []string{"monthly_adjustment_unsliced"}),
	}
	company := identity(4, "0", "0", "", "pool.fixture", "agreed_allocation", "", "recon:own_pool_excess")
	company["sales_group"] = ""
	company["cost_before_micro"], company["cost_after_micro"], company["own_pool_micro"], company["margin_floor_micro"], company["reasons"] = "70000", "70000", "0", "0", []string{"company_month_only"}
	remainder := identity(5, "103", "3", "org-a", "pool.fixture", "agreed_allocation", "", "usage")
	remainder["cost_before_micro"], remainder["cost_after_micro"], remainder["own_pool_micro"], remainder["margin_floor_micro"], remainder["reasons"] = "0", "180000", "70000", "0", []string{"monthly_adjustment_unsliced"}
	days := []any{}
	for day := 0; day < 30; day++ {
		days = append(days, map[string]any{"day": fmt.Sprintf("2026-11-%02d", day+1), "from": from + int64(day)*86400, "to": from + int64(day+1)*86400, "expected_hours": 24, "synced_hours": 24, "final_hours": 24, "stale_hours": 0, "failed_hours": 0})
	}
	control := func(upstream, bill, business, estimate string) map[string]any {
		return map[string]any{"upstream": upstream, "bill_micro": bill, "business_micro": business, "excluded_micro": "0", "unallocated_micro": "0", "estimated_micro": estimate}
	}
	doc := map[string]any{"schema": "recon-daily/1", "basis": "current-calculation", "site_id": p.SiteID, "source_epoch": p.SourceEpoch, "producer_build": p.ProducerBuild, "month": p.Month, "timezone": "Asia/Shanghai", "from": from, "to": to, "computed_at": to + 3600,
		"facts_csv": csv, "facts_sha256": p.FactsSHA256,
		"coverage": map[string]any{"month": Coverage{Expected: 720, Synced: 720, Final: 720}, "days": days},
		"controls": []any{control("a.fixture", "100000", "100000", "0"), control("estimate.fixture", "0", "0", "50000"), control("pool.fixture", "250000", "250000", "0")},
		"rows":     rows, "monthly_remainders": []any{company, remainder}}
	return p, doc
}

func parseDailyDocument(t *testing.T, p Permit, doc map[string]any) (DailyBatch, error) {
	t.Helper()
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return Daily(t.Context(), p, digest(b), Artifact{Body: bytes.NewReader(b), Header: http.Header{"Content-Type": {"application/json"}}})
}

func TestDailyCompanionPreservesMonthAndUnavailableDayCost(t *testing.T) {
	p, doc := dailyDocument(t)
	b, err := parseDailyDocument(t, p, doc)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Monthly.Rows) != 5 || len(b.Rows) != 4 || len(b.Days) != 30 || len(b.Remainders) != 2 || len(b.Controls) != 3 || b.Monthly.FactsSHA256 != p.FactsSHA256 || b.Monthly.Sequence != 0 || b.Monthly.ReportedStrictReady {
		t.Fatal("companion changed monthly identity or certification", b)
	}
	if b.Rows[3].BeforeMicro == nil || *b.Rows[3].BeforeMicro != 250000 || b.Rows[3].AfterMicro != nil || *b.Remainders[1].AfterMicro != 180000 || b.Remainders[1].OwnPool != 70000 || b.Rows[2].CostStatus != "pending" {
		t.Fatal("month-only adjustment allocated to day")
	}
	if b.Coverage.Synced != 720 || b.Monthly.To != doc["to"] || b.Monthly.ComputedAt != doc["computed_at"] {
		t.Fatal("coverage replaced by calendar boundary")
	}
}

func TestDailyRefusesWrongScopeShapesTotalsAndCoverage(t *testing.T) {
	for _, scenario := range []string{"site", "epoch", "build", "fixed", "facts-sha", "facts-bytes", "extra-field", "missing-field", "null-rows", "row-type", "account-id", "amount-type", "amount-exponent", "amount-overflow", "row-no", "identity", "revenue-total", "before-total", "after-total", "unknown-cost", "cost-state", "missing-reason", "missing-bucket-field", "missing-bucket-provisional", "extra-bucket-field", "company-in-day", "duplicate-remainder", "negative-adjustment", "remainder-total", "company-before", "company-adjustment", "month-coverage", "duplicate-day", "future-covered", "covered-partial", "cost-pending-zero", "supplier-equation", "duplicate-supplier"} {
		t.Run(scenario, func(t *testing.T) {
			p, doc := dailyDocument(t)
			rows := doc["rows"].([]any)
			row := rows[0].(map[string]any)
			rem := doc["monthly_remainders"].([]any)[1].(map[string]any)
			coverage := doc["coverage"].(map[string]any)
			days := coverage["days"].([]any)
			switch scenario {
			case "site":
				doc["site_id"] = "other"
			case "epoch":
				doc["source_epoch"] = "rebuilt"
			case "build":
				doc["producer_build"] = "current-server-not-original"
			case "fixed":
				p.Sequence = 2
			case "facts-sha":
				doc["facts_sha256"] = strings.Repeat("b", 64)
			case "facts-bytes":
				doc["facts_csv"] = doc["facts_csv"].(string) + "\n"
			case "extra-field":
				doc["username"] = "must-not-be-a-directory"
			case "missing-field":
				delete(doc, "coverage")
			case "null-rows":
				doc["rows"] = nil
			case "row-type":
				rows[0] = 42
			case "account-id":
				row["user_id"] = 101
			case "amount-type":
				row["revenue_micro"] = 200000
			case "amount-exponent":
				row["revenue_micro"] = "2e5"
			case "amount-overflow":
				row["revenue_micro"] = "9223372036854775808"
			case "row-no":
				row["fact_row_no"] = 0
			case "identity":
				row["customer_id"] = "same-user-wrong-source-key"
			case "revenue-total":
				row["revenue_micro"] = "200001"
			case "before-total":
				row["cost_before_micro"] = "100001"
			case "after-total":
				row["cost_after_micro"] = "100001"
			case "unknown-cost":
				rows[2].(map[string]any)["cost_after_micro"] = "0"
			case "cost-state":
				row["cost_status"] = "estimated"
			case "missing-reason":
				rows[3].(map[string]any)["reasons"] = []string{}
			case "missing-bucket-field":
				row["bill_buckets"] = []any{map[string]any{"from": row["from"], "to": row["to"]}}
			case "missing-bucket-provisional":
				row["bill_buckets"] = []any{map[string]any{"from": row["from"], "to": row["to"], "conversion_ref": "fixture"}}
			case "extra-bucket-field":
				row["bill_buckets"] = []any{map[string]any{"from": row["from"], "to": row["to"], "conversion_ref": "fixture", "provisional": false, "unknown": true}}
			case "company-in-day":
				row["user_id"] = "0"
			case "duplicate-remainder":
				doc["monthly_remainders"] = append(doc["monthly_remainders"].([]any), rem)
			case "negative-adjustment":
				rem["own_pool_micro"] = "-1"
			case "remainder-total":
				rem["cost_after_micro"] = "180001"
			case "company-before":
				doc["monthly_remainders"].([]any)[0].(map[string]any)["cost_before_micro"] = "70001"
			case "company-adjustment":
				rows[3].(map[string]any)["cost_before_micro"] = "250001"
				rem["own_pool_micro"] = "70001"
			case "month-coverage":
				coverage["month"] = Coverage{Expected: 720, Synced: 719, Final: 719}
			case "duplicate-day":
				days[1] = days[0]
			case "future-covered":
				doc["computed_at"] = doc["from"].(int64) + 3600
			case "covered-partial":
				days[0].(map[string]any)["final_hours"] = 23
				coverage["month"] = Coverage{Expected: 720, Synced: 720, Final: 719, Unfinal: 1}
			case "cost-pending-zero":
				rows[2].(map[string]any)["cost_before_micro"] = "0"
			case "supplier-equation":
				doc["controls"].([]any)[0].(map[string]any)["bill_micro"] = "100001"
			case "duplicate-supplier":
				controls := doc["controls"].([]any)
				doc["controls"] = append(controls, controls[0])
			}
			out, err := parseDailyDocument(t, p, doc)
			if !errors.Is(err, ErrInvalid) || len(out.Rows) != 0 || len(out.Monthly.Rows) != 0 {
				t.Fatal("invalid companion exposed partial financial rows", err)
			}
		})
	}
}

func TestDailyOmittedZeroMonthGroupAndRawDigest(t *testing.T) {
	p, doc := dailyDocument(t)
	rows := doc["rows"].([]any)
	for n, value := range []string{"10000", "-10000"} {
		raw, _ := json.Marshal(rows[0])
		var row map[string]any
		if err := json.Unmarshal(raw, &row); err != nil {
			t.Fatal(err)
		}
		row["fact_row_no"], row["customer_id"], row["user_id"], row["channel_id"] = nil, "omitted", "105", "5"
		row["day"] = fmt.Sprintf("2026-11-%02d", n+1)
		row["from"], row["to"] = doc["from"].(int64)+int64(n)*86400, doc["from"].(int64)+int64(n+1)*86400
		row["revenue_micro"], row["cost_before_micro"], row["cost_after_micro"] = value, "0", "0"
		rows = append(rows, row)
	}
	doc["rows"] = rows
	if out, err := parseDailyDocument(t, p, doc); err != nil || len(out.Rows) != 6 {
		t.Fatal("zero monthly movement was lost", err)
	}
	body, _ := json.Marshal(doc)
	a := func(b []byte) Artifact {
		return Artifact{Body: bytes.NewReader(b), Header: http.Header{"Content-Type": {"application/json"}}}
	}
	if _, err := Daily(t.Context(), p, strings.Repeat("f", 64), a(body)); !errors.Is(err, ErrInvalid) {
		t.Fatal("unpinned original accepted", err)
	}
	duplicate := append([]byte(`{"schema":"recon-daily/1",`), body[1:]...)
	if _, err := Daily(t.Context(), p, digest(duplicate), a(duplicate)); !errors.Is(err, ErrInvalid) {
		t.Fatal("duplicate key accepted", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Daily(ctx, p, digest(body), a(body)); err == nil {
		t.Fatal("cancelled parser accepted data")
	}
}

func TestDailyActualProviderSyntheticArtifact(t *testing.T) {
	// Produced by the separate Recon implementation, not this parser's fixture
	// builder. These two fingerprints were delivered independently by its owner.
	body, err := os.ReadFile("testdata/daily-provider-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	const original = "b626f876048d2bdff51995767253fd0593ea04fdea7a5e4a40bb0784b202ee2a"
	p := Permit{SiteID: "main-fixture", SourceEpoch: "demo-e1", NamespaceProof: "fixture-cross-team-binding", Month: "2026-11", ProducerBuild: "synthetic-v1", ManifestSHA256: strings.Repeat("a", 64),
		FactsSHA256: "ec4c90872c424e46c90d56d0291e49688314a19af1a8821bfff8747185658b4b"}
	out, err := Daily(t.Context(), p, original, Artifact{Body: bytes.NewReader(body), Header: http.Header{"Content-Type": {"application/json"}}})
	if err != nil || len(out.Monthly.Rows) != 9 || len(out.Rows) != 8 || len(out.Remainders) != 4 {
		t.Fatal("provider and consumer do not interoperate", err)
	}
	var days []int64
	for _, r := range out.Rows {
		if r.Identity.UserID == 1 {
			if r.BeforeMicro == nil {
				t.Fatal("cross-midnight amount missing")
			}
			days = append(days, *r.BeforeMicro)
		}
	}
	if len(days) != 2 || days[0] != 250001 || days[1] != 750002 {
		t.Fatal("actual provider's rounding or bill shares changed", days)
	}
}
