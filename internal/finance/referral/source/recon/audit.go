package recon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"slices"
	"strconv"
	"strings"
)

func unique(d *json.Decoder, depth int) error {
	if depth > 32 {
		return ErrInvalid
	}
	t, e := d.Token()
	if e != nil {
		return ErrInvalid
	}
	delim, ok := t.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := map[string]bool{}
		for d.More() {
			key, e := d.Token()
			if e != nil {
				return ErrInvalid
			}
			s, ok := key.(string)
			if !ok {
				return ErrInvalid
			}
			s = strings.ToLower(s)
			if seen[s] {
				return ErrInvalid
			}
			seen[s] = true
			if e = unique(d, depth+1); e != nil {
				return e
			}
		}
	case '[':
		for d.More() {
			if e = unique(d, depth+1); e != nil {
				return e
			}
		}
	default:
		return ErrInvalid
	}
	_, e = d.Token()
	return e
}
func object(b []byte, fields ...string) (map[string]json.RawMessage, error) {
	return objectOptional(b, nil, fields...)
}

// objectOptional also accepts named fields that older producers do not send.
func objectOptional(b []byte, optional []string, fields ...string) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	if e := unique(d, 0); e != nil {
		return nil, ErrInvalid
	}
	if _, e := d.Token(); !errors.Is(e, io.EOF) {
		return nil, ErrInvalid
	}
	var out map[string]json.RawMessage
	if json.Unmarshal(b, &out) != nil || out == nil {
		return nil, ErrInvalid
	}
	for _, key := range fields {
		if _, ok := out[key]; !ok {
			return nil, ErrInvalid
		}
	}
	for key := range out {
		if !slices.Contains(fields, key) && !slices.Contains(optional, key) {
			return nil, ErrInvalid
		}
	}
	return out, nil
}
func field[T any](m map[string]json.RawMessage, k string) (T, error) {
	var out T
	b, ok := m[k]
	if !ok || bytes.Equal(b, []byte("null")) || json.Unmarshal(b, &out) != nil {
		return out, ErrInvalid
	}
	return out, nil
}
func optionalInt(m map[string]json.RawMessage, k string) (*int64, error) {
	b := m[k]
	if bytes.Equal(b, []byte("null")) {
		return nil, nil
	}
	var n int64
	if json.Unmarshal(b, &n) != nil {
		return nil, ErrInvalid
	}
	return &n, nil
}

type audit struct {
	Month, Facts, Sampling                              string
	Computed                                            int64
	UsageFinal, Bills, Attributed, Trace, Exact, Strict bool
	Users                                               []User
	Company                                             []Company
	Quality                                             Quality
}

var auditFields = []string{"schema_version", "month", "computed_at", "currency", "units_per_yuan", "cost_basis", "usage", "usage_final", "actual_bills_complete", "costs_attributed", "sampling_status", "exact_request_matching", "adjustment_trace_available", "facts_sha256", "closed", "users", "suppliers", "possible_shared_bill_sources", "confirmed_shared_bill_sources", "company", "checks", "limitations", "evidence_gaps", "bill_progress", "cost_evidence_assessment"}

// Later Recon versions add these lists: v0.1.19 the first two, v0.1.20 the
// registered bill corrections, the next one the rest; hk_site appears once the
// second site is reconciled. They only explain amounts;
// every cost is already part of the user rows, which are checked against the export.
var auditOptional = []string{"purchase_rate_gaps", "unpriced_usage", "bill_corrections", "measured_rates", "estimate_rates", "balance_checks", "hk_site"}

func parseAudit(b []byte) (audit, error) {
	var a audit
	m, e := objectOptional(b, auditOptional, auditFields...)
	if e != nil {
		return a, e
	}
	a.Quality, e = parseQuality(m)
	if e != nil {
		return a, e
	}
	schema, e := field[int](m, "schema_version")
	if e != nil || schema != 1 {
		return a, ErrInvalid
	}
	currency, e := field[string](m, "currency")
	if e != nil || currency != "CNY" {
		return a, ErrInvalid
	}
	units, e := field[int64](m, "units_per_yuan")
	if e != nil || units != 1000000 {
		return a, ErrInvalid
	}
	basis, e := field[string](m, "cost_basis")
	if e != nil || basis != "after_company_adjustments" {
		return a, ErrInvalid
	}
	for _, f := range []struct {
		k string
		v *string
	}{{"month", &a.Month}, {"facts_sha256", &a.Facts}, {"sampling_status", &a.Sampling}} {
		v, e := field[string](m, f.k)
		if e != nil {
			return a, e
		}
		*f.v = v
	}
	if a.Computed, e = field[int64](m, "computed_at"); e != nil || a.Computed < 1 {
		return a, ErrInvalid
	}
	for _, f := range []struct {
		k string
		v *bool
	}{{"usage_final", &a.UsageFinal}, {"actual_bills_complete", &a.Bills}, {"costs_attributed", &a.Attributed}, {"adjustment_trace_available", &a.Trace}, {"exact_request_matching", &a.Exact}} {
		v, e := field[bool](m, f.k)
		if e != nil {
			return a, e
		}
		*f.v = v
	}
	if !validDigest(a.Facts) || !slices.Contains([]string{"ok", "warn", "fail", "pending"}, a.Sampling) {
		return a, ErrInvalid
	}
	assessment, e := object(m["cost_evidence_assessment"], "strict_cost_ready", "reasons", "snapshot_closable_under_existing_policy", "scope")
	if e != nil {
		return a, e
	}
	if a.Strict, e = field[bool](assessment, "strict_cost_ready"); e != nil {
		return a, e
	}
	a.Quality.StrictReasons, e = field[[]string](assessment, "reasons")
	if e != nil {
		return a, e
	}
	if _, e = field[bool](assessment, "snapshot_closable_under_existing_policy"); e != nil {
		return a, e
	}
	scope, e := field[string](assessment, "scope")
	if e != nil || scope != "current_calculation_only" {
		return a, ErrInvalid
	}
	levels, e := auditLevels(m)
	if e != nil {
		return a, e
	}
	if a.Strict {
		if !a.UsageFinal || !a.Bills || !a.Attributed || !a.Exact || a.Sampling != "ok" {
			return a, ErrInvalid
		}
		for _, id := range []string{"C1", "C2", "C3", "C4", "C5", "C8"} {
			if levels[id] != "ok" {
				return a, ErrInvalid
			}
		}
	}
	users, e := field[[]json.RawMessage](m, "users")
	if e != nil {
		return a, e
	}
	seen := map[int64]bool{}
	for _, raw := range users {
		u, e := parseUser(raw)
		if e != nil || seen[u.ID] {
			return a, ErrInvalid
		}
		seen[u.ID] = true
		a.Users = append(a.Users, u)
	}
	if e = a.parseCompany(m); e != nil {
		return a, e
	}
	return a, nil
}

// auditLevels returns the reported level of each uniquely listed check.
func auditLevels(m map[string]json.RawMessage) (map[string]string, error) {
	checks, e := field[[]json.RawMessage](m, "checks")
	if e != nil {
		return nil, e
	}
	levels := map[string]string{}
	for _, raw := range checks {
		v, e := object(raw, "ID", "Name", "Level", "Detail")
		if e != nil {
			return nil, e
		}
		id, e := field[string](v, "ID")
		if e != nil || !slices.Contains([]string{"C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9", "C10", "C11"}, id) || levels[id] != "" {
			return nil, ErrInvalid
		}
		level, e := field[string](v, "Level")
		if e != nil || !slices.Contains([]string{"ok", "warn", "fail", "pending"}, level) {
			return nil, ErrInvalid
		}
		levels[id] = level
	}
	return levels, nil
}

func (a *audit) parseCompany(m map[string]json.RawMessage) error {
	company, e := field[[]json.RawMessage](m, "company")
	if e != nil {
		return e
	}
	seenCompany := map[string]bool{}
	for _, raw := range company {
		v, e := object(raw, "source", "cost")
		if e != nil {
			return e
		}
		source, e := field[string](v, "source")
		if e != nil || !slices.Contains([]string{"recon:unmatched", "recon:own_pool_excess", "recon:margin_floor"}, source) || seenCompany[source] {
			return ErrInvalid
		}
		cost, e := field[int64](v, "cost")
		if e != nil {
			return e
		}
		seenCompany[source] = true
		a.Company = append(a.Company, Company{source, cost})
	}
	return nil
}
func parseUser(b []byte) (User, error) {
	var u User
	m, e := object(b, "user_id", "customer_ids", "revenue", "actual_cost", "estimated_cost", "unknown_cost_revenue", "unknown_cost_rows", "known_cost_margin", "company_own_pool_cost", "company_margin_floor_cost", "before_company_cost", "before_company_known_cost_margin", "cost_evidence_complete", "cost_evidence_gaps")
	if e != nil {
		return u, e
	}
	for _, f := range []struct {
		k string
		v *int64
	}{{"user_id", &u.ID}, {"revenue", &u.Revenue}, {"actual_cost", &u.ActualCost}, {"estimated_cost", &u.EstimatedCost}, {"unknown_cost_revenue", &u.UnknownRevenue}, {"unknown_cost_rows", &u.UnknownRows}, {"known_cost_margin", &u.KnownMargin}, {"company_own_pool_cost", &u.CompanyOwnPool}, {"company_margin_floor_cost", &u.CompanyMarginFloor}} {
		v, e := field[int64](m, f.k)
		if e != nil {
			return u, e
		}
		*f.v = v
	}
	if u.ID <= 0 || u.UnknownRows < 0 || u.CompanyOwnPool < 0 || u.CompanyMarginFloor < 0 {
		return u, ErrInvalid
	}
	if u.CustomerIDs, e = field[[]string](m, "customer_ids"); e != nil || len(u.CustomerIDs) == 0 {
		return u, ErrInvalid
	}
	slices.Sort(u.CustomerIDs)
	for i, v := range u.CustomerIDs {
		if len(v) > 1024 || i > 0 && v == u.CustomerIDs[i-1] {
			return u, ErrInvalid
		}
	}
	if u.EvidenceComplete, e = field[bool](m, "cost_evidence_complete"); e != nil {
		return u, e
	}
	u.EvidenceGaps, e = records[UserGap](m["cost_evidence_gaps"], []string{"domain", "problems"}, nil, nil)
	if e != nil {
		return u, e
	}
	if u.BeforeCost, e = optionalInt(m, "before_company_cost"); e != nil {
		return u, e
	}
	if u.BeforeMargin, e = optionalInt(m, "before_company_known_cost_margin"); e != nil {
		return u, e
	}
	return u, nil
}
func sameAmounts(a, b User) bool {
	return a.Revenue == b.Revenue && a.ActualCost == b.ActualCost && a.EstimatedCost == b.EstimatedCost && a.UnknownRevenue == b.UnknownRevenue && a.UnknownRows == b.UnknownRows && a.KnownMargin == b.KnownMargin
}
func reconcile(batch *Batch, a audit) error {
	users := map[int64]User{}
	for _, u := range batch.Users {
		users[u.ID] = u
	}
	var own, floor big.Int
	for _, u := range a.Users {
		fromCSV, exists := users[u.ID]
		if !exists && (!a.Trace || u.CompanyOwnPool == 0 && u.CompanyMarginFloor == 0) {
			return ErrInvalid
		}
		if !sameAmounts(u, fromCSV) {
			return ErrInvalid
		}
		for _, c := range fromCSV.CustomerIDs {
			if !slices.Contains(u.CustomerIDs, c) {
				return ErrInvalid
			}
		}
		if !a.Trace && !slices.Equal(u.CustomerIDs, fromCSV.CustomerIDs) {
			return ErrInvalid
		}
		if a.Trace {
			if u.BeforeCost == nil || u.BeforeMargin == nil {
				return ErrInvalid
			}
			var cost, margin big.Int
			cost.Add(big.NewInt(u.ActualCost), big.NewInt(u.EstimatedCost))
			cost.Add(&cost, big.NewInt(u.CompanyOwnPool))
			cost.Add(&cost, big.NewInt(u.CompanyMarginFloor))
			margin.Sub(big.NewInt(u.KnownMargin), big.NewInt(u.CompanyOwnPool))
			margin.Sub(&margin, big.NewInt(u.CompanyMarginFloor))
			if !cost.IsInt64() || cost.Int64() != *u.BeforeCost || !margin.IsInt64() || margin.Int64() != *u.BeforeMargin {
				return ErrInvalid
			}
			own.Add(&own, big.NewInt(u.CompanyOwnPool))
			floor.Add(&floor, big.NewInt(u.CompanyMarginFloor))
		} else if u.BeforeCost != nil || u.BeforeMargin != nil || u.CompanyOwnPool != 0 || u.CompanyMarginFloor != 0 {
			return ErrInvalid
		}
		delete(users, u.ID)
	}
	if len(users) != 0 {
		return ErrInvalid
	}
	company := map[string]int64{}
	for _, v := range batch.Company {
		company[v.Source] = v.CostMicro
	}
	for _, v := range a.Company {
		if n, ok := company[v.Source]; !ok || n != v.CostMicro {
			return ErrInvalid
		}
		delete(company, v.Source)
	}
	if len(company) != 0 {
		return ErrInvalid
	}
	if a.Trace {
		for _, v := range []struct {
			source string
			sum    *big.Int
		}{{"recon:own_pool_excess", &own}, {"recon:margin_floor", &floor}} {
			n := int64(0)
			for _, c := range a.Company {
				if c.Source == v.source {
					n = c.CostMicro
				}
			}
			if !v.sum.IsInt64() || v.sum.Int64() != n {
				return ErrInvalid
			}
		}
	}
	batch.Users = a.Users
	batch.UsageFinal = a.UsageFinal
	batch.ActualBillsComplete = a.Bills
	batch.CostsAttributed = a.Attributed
	batch.AdjustmentTrace = a.Trace
	batch.ReportedStrictReady = a.Strict
	batch.ComputedAt = a.Computed
	batch.Quality = &a.Quality
	return nil
}

// Current requires an audit and CSV from the SAME calculation digest. A caller
// must discard a mismatched pair; this function never retries or substitutes a
// fixed close. Full evidence raw bytes get their own independent fingerprint.
func Current(ctx context.Context, p Permit, facts, evidence Artifact) (Batch, error) {
	if _, _, e := bounds(p); e != nil || p.Sequence != 0 || p.FactsSHA256 != "" && !validDigest(p.FactsSHA256) || len(facts.Header.Values("X-Recon-Close-Seq")) != 0 || len(evidence.Header.Values("X-Recon-Close-Seq")) != 0 {
		return Batch{}, ErrInvalid
	}
	b, e := read(ctx, evidence, "application/json")
	if e != nil {
		return Batch{}, e
	}
	a, e := parseAudit(b)
	if e != nil || a.Month != p.Month || single(evidence.Header, "X-Recon-Audit-Schema") != "1" || single(evidence.Header, "X-Recon-Basis") != "current-calculation" || single(evidence.Header, "X-Recon-Computed-At") != strconv.FormatInt(a.Computed, 10) || single(evidence.Header, "X-Recon-Facts-SHA256") != a.Facts || p.FactsSHA256 != "" && p.FactsSHA256 != a.Facts {
		return Batch{}, ErrInvalid
	}
	f, e := read(ctx, facts, "text/csv")
	if e != nil || digest(f) != a.Facts {
		return Batch{}, ErrInvalid
	}
	batch, e := parseFacts(ctx, p, f, "current-calculation")
	if e != nil || a.Computed < batch.From {
		return Batch{}, ErrInvalid
	}
	if e = reconcile(&batch, a); e != nil {
		return Batch{}, e
	}
	batch.EvidenceSHA256 = digest(b)
	return batch, nil
}
