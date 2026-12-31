package recon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func hash(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func permit() Permit {
	return Permit{SiteID: "main-fixture", SourceEpoch: "e1", NamespaceProof: "approved namespace fixture", Month: "2026-11", ProducerBuild: "recon-v0.1.18-contract-fixture", ManifestSHA256: strings.Repeat("b", 64), Sequence: 2}
}
func factBytes(rows ...[]string) []byte {
	var b bytes.Buffer
	w := csv.NewWriter(&b)
	_ = w.Write(header)
	for _, r := range rows {
		_ = w.Write(r)
	}
	w.Flush()
	return b.Bytes()
}
func basicRows() [][]string {
	return [][]string{
		{"org-a", "客户甲", "101", "group-a", "upstream.fixture", "12", "200.000000", "160.000000", "agreed_allocation", "usage", ""},
		{"org-a", "客户甲", "101", "group-b", "second.fixture", "13", "30.000000", "10.000000", "quote_estimate", "usage", "no_bill_capability"},
		{"org-b", "客户乙", "102", "group-a", "", "14", "5.000000", "0.000000", "unknown", "usage", ""},
		{"org-a", "客户甲", "101", "", "", "0", "12.000000", "0.000000", "no_cost", "subscription", ""},
		{"", "账单无对应用量", "0", "", "upstream.fixture", "0", "0.000000", "10.000000", "agreed_allocation", "recon:unmatched", ""},
		{"", "公司承担", "0", "", "upstream.fixture", "0", "0.000000", "20.000000", "agreed_allocation", "recon:own_pool_excess", ""},
		{"", "公司承担", "0", "", "second.fixture", "0", "0.000000", "5.000000", "quote_estimate", "recon:margin_floor", ""},
	}
}
func fixedArtifact(p *Permit, b []byte) Artifact {
	p.FactsSHA256 = hash(b)
	return Artifact{Body: bytes.NewReader(b), Header: http.Header{"Content-Type": {"text/csv; charset=utf-8"}, "X-Recon-Close-Seq": {strconv.FormatInt(p.Sequence, 10)}, "X-Recon-Facts-Sha256": {p.FactsSHA256}}}
}
func TestFixedRawBytesAndIntegerControl(t *testing.T) {
	p := permit()
	data := factBytes(basicRows()...)
	out, e := Fixed(t.Context(), pWithHash(p, data), fixedArtifact(&p, data))
	if e != nil {
		t.Fatal(e)
	}
	if out.SiteID != "main-fixture" || out.SourceEpoch != "e1" || out.Basis != "fixed-close" || out.Sequence != 2 || len(out.Rows) != 7 || len(out.Users) != 2 || len(out.Company) != 3 || out.From != 1793462400 || out.To != 1796054400 {
		t.Fatal("scope or controls", out.From, out.To)
	}
	want := []User{{ID: 101, CustomerIDs: []string{"org-a"}, Revenue: 242000000, ActualCost: 160000000, EstimatedCost: 10000000, KnownMargin: 72000000}, {ID: 102, CustomerIDs: []string{"org-b"}, Revenue: 5000000, UnknownRevenue: 5000000, UnknownRows: 1}}
	if !reflect.DeepEqual(out.Users, want) || out.ReportedStrictReady || out.EvidenceSHA256 != "" || len(out.Limitations) != 5 {
		t.Fatal(out.Users)
	}
}
func pWithHash(p Permit, b []byte) Permit { p.FactsSHA256 = hash(b); return p }
func TestFixedRejectsVersionsScopeAndBytes(t *testing.T) {
	for _, name := range []string{"wrong-digest", "duplicate-hash", "wrong-seq", "duplicate-seq", "no-seq", "wrong-type", "missing-permit-hash", "bad-namespace", "missing-proof", "bad-month", "sequence-zero", "changed-body", "BOM"} {
		t.Run(name, func(t *testing.T) {
			p := permit()
			data := factBytes(basicRows()...)
			a := fixedArtifact(&p, data)
			switch name {
			case "wrong-digest":
				p.FactsSHA256 = strings.Repeat("c", 64)
			case "duplicate-hash":
				a.Header.Add("X-Recon-Facts-SHA256", p.FactsSHA256)
			case "wrong-seq":
				a.Header.Set("X-Recon-Close-Seq", "3")
			case "duplicate-seq":
				a.Header.Add("X-Recon-Close-Seq", "2")
			case "no-seq":
				a.Header.Del("X-Recon-Close-Seq")
			case "wrong-type":
				a.Header.Set("Content-Type", "text/html")
			case "missing-permit-hash":
				p.ManifestSHA256 = ""
			case "bad-namespace":
				p.SourceEpoch = ""
			case "missing-proof":
				p.NamespaceProof = ""
			case "bad-month":
				p.Month = "2026-1"
			case "sequence-zero":
				p.Sequence = 0
			case "changed-body":
				a.Body = strings.NewReader(string(data) + "\n")
			case "BOM":
				data = append([]byte{0xef, 0xbb, 0xbf}, data...)
				a = fixedArtifact(&p, data)
			}
			if out, e := Fixed(t.Context(), p, a); !errors.Is(e, ErrInvalid) || len(out.Rows) != 0 {
				t.Fatal("accepted bad batch", e)
			}
		})
	}
}
func TestExactMoneyCSVAndUnknownSemantics(t *testing.T) {
	for _, v := range []struct {
		value string
		want  int64
	}{{"0.000000", 0}, {"0.000001", 1}, {"-0.000001", -1}, {"9007199254.740993", 9007199254740993}, {"9223372036854.775807", 9223372036854775807}, {"-9223372036854.775808", -9223372036854775808}} {
		t.Run(v.value, func(t *testing.T) {
			n, e := decimal(v.value)
			if e != nil || n != v.want {
				t.Fatal(n, e)
			}
		})
	}
	for _, s := range []string{"-0.000000", "+1.000000", "01.000000", "1.00000", "1.0000000", "1e2", "1.0e000", "NaN", "9223372036854.775808", "-9223372036854.775809", " 1.000000"} {
		t.Run("reject-"+s, func(t *testing.T) {
			if _, e := decimal(s); e == nil {
				t.Fatal("rounded or accepted bad amount")
			}
		})
	}
	rows := basicRows()
	rows[0][1] = "客户,甲\n新名称"
	rows = append(rows, append([]string(nil), rows[0]...))
	p := permit()
	data := factBytes(rows...)
	out, e := Fixed(t.Context(), pWithHash(p, data), fixedArtifact(&p, data))
	if e != nil || len(out.Rows) != 8 || out.Rows[0].CustomerName != rows[0][1] || out.Rows[7].Number != 8 || out.Users[0].Revenue != 442000000 {
		t.Fatal("CSV/multirow preservation", e)
	}
}
func TestRowsRejectUnknownEnumsAndIllegalCombinations(t *testing.T) {
	for _, v := range []struct {
		name   string
		column int
		value  string
	}{{"kind", 8, "other"}, {"source", 9, "other"}, {"reason", 10, "guess"}, {"no-cost-usage", 8, "no_cost"}, {"wrong-estimate-reason", 8, "quote_estimate"}, {"zero-user", 2, "0"}, {"negative-user", 2, "-1"}, {"fraction-user", 2, "1.0"}, {"exponent-user", 2, "1e2"}, {"zero-prefixed-channel", 5, "01"}, {"cost-precision", 7, "1.00"}} {
		t.Run(v.name, func(t *testing.T) {
			row := basicRows()[0]
			row[v.column] = v.value
			if _, e := parseRow(1, row); e == nil {
				t.Fatal("bad row accepted")
			}
		})
	}
	for _, i := range []int{2, 3, 4, 5, 6} {
		t.Run("special-"+strconv.Itoa(i), func(t *testing.T) {
			row := basicRows()[i]
			switch i {
			case 2:
				row[7] = "1.000000"
			case 3:
				row[8] = "agreed_allocation"
			default:
				row[2] = "101"
			}
			if _, e := parseRow(1, row); e == nil {
				t.Fatal("illegal special row")
			}
		})
	}
}
func auditUser(id int64, customer string, revenue, actual, estimated, unknown, unknownRows, margin, own, floor int64) map[string]any {
	return map[string]any{
		"user_id": id, "customer_ids": []string{customer}, "revenue": revenue, "actual_cost": actual, "estimated_cost": estimated, "unknown_cost_revenue": unknown, "unknown_cost_rows": unknownRows, "known_cost_margin": margin, "company_own_pool_cost": own, "company_margin_floor_cost": floor, "before_company_cost": actual + estimated + own + floor, "before_company_known_cost_margin": margin - own - floor, "cost_evidence_complete": false, "cost_evidence_gaps": []any{},
	}
}
func auditDocument(data []byte) map[string]any {
	return map[string]any{
		"schema_version": 1, "month": "2026-11", "computed_at": int64(1796140800), "currency": "CNY", "units_per_yuan": 1000000, "cost_basis": "after_company_adjustments", "usage": map[string]any{"Expected": 720, "Synced": 720, "Final": 720, "Failed": 0, "Stale": 0, "Unfinal": 0, "UnfinalFirst": 0, "Missing": nil, "Since": 0, "Revisions": 0}, "usage_final": true, "actual_bills_complete": false, "costs_attributed": false, "sampling_status": "pending", "exact_request_matching": false, "adjustment_trace_available": true, "facts_sha256": hash(data), "closed": map[string]any{"seq": 2, "facts_sha256": strings.Repeat("c", 64), "amounts_match": false, "facts_match": false},
		"users": []any{auditUser(101, "org-a", 242000000, 160000000, 10000000, 0, 0, 72000000, 20000000, 5000000), auditUser(102, "org-b", 5000000, 0, 0, 5000000, 1, 0, 0, 0)}, "suppliers": []any{}, "possible_shared_bill_sources": []any{}, "confirmed_shared_bill_sources": []any{}, "company": []any{map[string]any{"source": "recon:unmatched", "cost": 10000000}, map[string]any{"source": "recon:own_pool_excess", "cost": 20000000}, map[string]any{"source": "recon:margin_floor", "cost": 5000000}}, "checks": []any{map[string]any{"ID": "C8", "Name": "sample", "Level": "pending", "Detail": "unavailable"}}, "limitations": []string{"whole month"}, "evidence_gaps": []any{}, "bill_progress": []any{}, "cost_evidence_assessment": map[string]any{"strict_cost_ready": false, "reasons": []string{"exact_request_matching_unavailable"}, "snapshot_closable_under_existing_policy": true, "scope": "current_calculation_only"},
	}
}
func pair(p *Permit, data []byte, doc map[string]any) (Artifact, Artifact) {
	p.Sequence = 0
	p.FactsSHA256 = ""
	b, e := json.Marshal(doc)
	if e != nil {
		panic(e)
	}
	return Artifact{bytes.NewReader(data), http.Header{"Content-Type": {"text/csv"}}}, Artifact{bytes.NewReader(b), http.Header{"Content-Type": {"application/json"}, "X-Recon-Audit-Schema": {"1"}, "X-Recon-Basis": {"current-calculation"}, "X-Recon-Computed-At": {"1796140800"}, "X-Recon-Facts-Sha256": {hash(data)}}}
}
func TestCurrentPairControlsAndCompanyNotChargedTwice(t *testing.T) {
	data := factBytes(basicRows()...)
	doc := auditDocument(data)
	p := permit()
	f, a := pair(&p, data, doc)
	out, e := Current(t.Context(), p, f, a)
	if e != nil {
		t.Fatal(e)
	}
	if out.Basis != "current-calculation" || out.Sequence != 0 || !out.AdjustmentTrace || out.ReportedStrictReady || out.Users[0].ActualCost != 160000000 || out.Users[0].CompanyOwnPool != 20000000 || *out.Users[0].BeforeCost != 195000000 || out.Users[0].KnownMargin != 72000000 || *out.Users[0].BeforeMargin != 47000000 {
		t.Fatal(out.Users)
	}
	if out.EvidenceSHA256 == out.FactsSHA256 || !validDigest(out.EvidenceSHA256) {
		t.Fatal("evidence not independently identified")
	}
	doc["limitations"] = []string{"same facts, changed evidence"}
	f, a = pair(&p, data, doc)
	next, e := Current(t.Context(), p, f, a)
	if e != nil || next.FactsSHA256 != out.FactsSHA256 || next.EvidenceSHA256 == out.EvidenceSHA256 {
		t.Fatal("same money/evidence version conflated", e)
	}
}
func TestCurrentRejectsMispairedOrIncompleteEvidence(t *testing.T) {
	for _, name := range []string{"wrong-month", "wrong-currency", "wrong-units", "missing-flag", "null-flag", "wrong-scope", "unknown-key", "duplicate-user", "missing-user", "wrong-revenue", "wrong-known-margin", "unknown-row-count", "wrong-before-cost", "missing-before-cost", "wrong-company", "duplicate-company", "strict-without-proof", "old-sequence", "header-time", "header-digest", "body-change", "duplicate-JSON", "trailing-JSON"} {
		t.Run(name, func(t *testing.T) {
			data := factBytes(basicRows()...)
			doc := auditDocument(data)
			users := doc["users"].([]any)
			switch name {
			case "wrong-month":
				doc["month"] = "2026-12"
			case "wrong-currency":
				doc["currency"] = "USD"
			case "wrong-units":
				doc["units_per_yuan"] = 100
			case "missing-flag":
				delete(doc, "usage_final")
			case "null-flag":
				doc["usage_final"] = nil
			case "wrong-scope":
				doc["cost_evidence_assessment"].(map[string]any)["scope"] = "fixed-close"
			case "unknown-key":
				doc["agency_id"] = "a"
			case "duplicate-user":
				doc["users"] = append(users, users[0])
			case "missing-user":
				doc["users"] = users[:1]
			case "wrong-revenue":
				users[0].(map[string]any)["revenue"] = 242000001
			case "wrong-known-margin":
				users[0].(map[string]any)["known_cost_margin"] = 72000001
			case "unknown-row-count":
				users[1].(map[string]any)["unknown_cost_rows"] = 0
			case "wrong-before-cost":
				users[0].(map[string]any)["before_company_cost"] = 195000001
			case "missing-before-cost":
				users[0].(map[string]any)["before_company_cost"] = nil
			case "wrong-company":
				doc["company"].([]any)[0].(map[string]any)["cost"] = 1
			case "duplicate-company":
				doc["company"] = append(doc["company"].([]any), doc["company"].([]any)[0])
			case "strict-without-proof":
				doc["cost_evidence_assessment"].(map[string]any)["strict_cost_ready"] = true
			}
			p := permit()
			f, a := pair(&p, data, doc)
			switch name {
			case "old-sequence":
				p.Sequence = 2
			case "header-time":
				a.Header.Set("X-Recon-Computed-At", "1796140801")
			case "header-digest":
				a.Header.Set("X-Recon-Facts-SHA256", strings.Repeat("a", 64))
			case "body-change":
				f.Body = strings.NewReader(string(data) + "\n")
			case "duplicate-JSON":
				b, _ := json.Marshal(doc)
				a.Body = strings.NewReader(strings.TrimSuffix(string(b), "}") + `,"month":"2026-11"}`)
			case "trailing-JSON":
				b, _ := json.Marshal(doc)
				a.Body = strings.NewReader(string(b) + `{}`)
			}
			if out, e := Current(t.Context(), p, f, a); !errors.Is(e, ErrInvalid) || len(out.Rows) != 0 {
				t.Fatal("accepted bad current evidence", e)
			}
		})
	}
}
func TestMissingAdjustmentTraceNeverFilledFromCurrentConfig(t *testing.T) {
	rows := basicRows()[:5]
	data := factBytes(rows...)
	doc := auditDocument(data)
	doc["adjustment_trace_available"] = false
	doc["company"] = doc["company"].([]any)[:1]
	for _, u := range doc["users"].([]any) {
		m := u.(map[string]any)
		m["before_company_cost"], m["before_company_known_cost_margin"] = nil, nil
		m["company_own_pool_cost"], m["company_margin_floor_cost"] = 0, 0
	}
	p := permit()
	f, a := pair(&p, data, doc)
	out, e := Current(t.Context(), p, f, a)
	if e != nil || out.Users[0].BeforeCost != nil || out.AdjustmentTrace {
		t.Fatal("invented before cost", e)
	}
}
func TestAuditOnlyZeroFactUserRetainedWithTrace(t *testing.T) {
	data := factBytes(basicRows()...)
	doc := auditDocument(data)
	users := doc["users"].([]any)
	users[0].(map[string]any)["company_own_pool_cost"] = 10000000
	users[0].(map[string]any)["before_company_cost"] = 185000000
	users[0].(map[string]any)["before_company_known_cost_margin"] = 57000000
	doc["users"] = append(users, auditUser(103, "org-c", 0, 0, 0, 0, 0, 0, 10000000, 0))
	p := permit()
	f, a := pair(&p, data, doc)
	out, e := Current(t.Context(), p, f, a)
	if e != nil || len(out.Users) != 3 || out.Users[2].ID != 103 || out.Users[2].Revenue != 0 {
		t.Fatal("lost valid zero fact adjustment", e)
	}
}

func TestAuditAcceptsOnlyNamedNewerDiagnostics(t *testing.T) {
	data := factBytes(basicRows()...)
	for name, ok := range map[string]bool{"purchase_rate_gaps": true, "unpriced_usage": true, "bill_corrections": true, "measured_rates": true, "estimate_rates": true, "balance_checks": true, "hk_site": true, "something_else": false} {
		doc := auditDocument(data)
		doc[name] = []any{}
		p := permit()
		f, a := pair(&p, data, doc)
		if _, e := Current(t.Context(), p, f, a); (e == nil) != ok {
			t.Fatal(name, e)
		}
	}
}

func TestEstimateReasonsOfLaterReconVersions(t *testing.T) {
	for reason, ok := range map[string]bool{"no_bill_capability": true, "bill_pending": true, "bill_correction": true, "zero_bill": true, "": false, "something_else": false} {
		row := []string{"11", "company", "101", "group", "upstream.test", "7", "2.000000", "1.000000", "quote_estimate", "usage", reason}
		r, e := parseRow(1, row)
		if (e == nil) != ok || ok && (r.Kind != "quote_estimate" || r.CostMicro != 1000000) {
			t.Fatal(reason, r, e)
		}
		row[8] = "agreed_allocation"
		if _, e = parseRow(1, row); (e == nil) != (reason == "") {
			t.Fatal("reason on a billed cost", reason, e)
		}
	}
}

type failedReader struct{}

func (failedReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func TestInputFailureAndNoSideEffects(t *testing.T) {
	p := permit()
	data := factBytes(basicRows()...)
	p.FactsSHA256 = hash(data)
	a := fixedArtifact(&p, data)
	a.Body = failedReader{}
	if _, e := Fixed(t.Context(), p, a); e == nil {
		t.Fatal("read failed open")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := Fixed(ctx, p, fixedArtifact(&p, data)); e == nil {
		t.Fatal("cancelled accepted")
	}
	a = fixedArtifact(&p, data)
	first, e := Fixed(t.Context(), p, a)
	if e != nil {
		t.Fatal(e)
	}
	second, e := Fixed(t.Context(), p, fixedArtifact(&p, data))
	if e != nil || !reflect.DeepEqual(first, second) {
		t.Fatal("nondeterministic parse", e)
	}
}
