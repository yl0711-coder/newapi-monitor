package recon

import (
	"bytes"
	"context"
	"encoding/json"
	"math/big"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"
)

// DailyHourCoverage describes observed hours, never the calendar end as a watermark.
type DailyHourCoverage struct {
	Day      string `json:"day"`
	From     int64  `json:"from"`
	To       int64  `json:"to"`
	Expected int64  `json:"expected_hours"`
	Synced   int64  `json:"synced_hours"`
	Final    int64  `json:"final_hours"`
	Stale    int64  `json:"stale_hours"`
	Failed   int64  `json:"failed_hours"`
}

// DailyBillBucket retains the supplier's supporting bucket and conversion reference.
type DailyBillBucket struct {
	From          int64  `json:"from"`
	To            int64  `json:"to"`
	ConversionRef string `json:"conversion_ref"`
	Provisional   bool   `json:"provisional"`
}

// DailyRow is internal evidence, not a customer directory or portal DTO.
type DailyRow struct {
	FactRowNo                 *int64
	Identity                  Row
	Day                       string
	From, To                  int64
	RevenueMicro              int64
	RevenueStatus, CostStatus string
	BeforeMicro, AfterMicro   *int64
	Reasons                   []string
	Buckets                   []DailyBillBucket
}

// DailyRemainder is a month-only balance. It must never be distributed to days
// or agencies without a separately approved and supported allocation rule.
type DailyRemainder struct {
	FactRowNo               *int64
	Identity                Row
	BeforeMicro, AfterMicro *int64
	OwnPool, MarginFloor    int64
	Reasons                 []string
}

// DailySupplierControl is the same run's supplier control equation.
type DailySupplierControl struct {
	Upstream                                         string
	Bill, Business, Excluded, Unallocated, Estimated int64
}

// DailyBatch is a verified current-run companion, not a fixed close, strict
// cost certification, business acceptance or permission to publish anything.
type DailyBatch struct {
	Monthly    Batch
	SHA256     string
	Coverage   Coverage
	Days       []DailyHourCoverage
	Rows       []DailyRow
	Remainders []DailyRemainder
	Controls   []DailySupplierControl
}

type dailyWireIdentity struct {
	FactRowNo      *int64 `json:"fact_row_no"`
	CustomerID     string `json:"customer_id"`
	UserID         string `json:"user_id"`
	SalesGroup     string `json:"sales_group"`
	Upstream       string `json:"upstream"`
	ChannelID      string `json:"channel_id"`
	Source         string `json:"source"`
	CostKind       string `json:"cost_kind"`
	EstimateReason string `json:"estimate_reason"`
}

type dailyWireRow struct {
	dailyWireIdentity
	Day           string            `json:"day"`
	From          int64             `json:"from"`
	To            int64             `json:"to"`
	Revenue       string            `json:"revenue_micro"`
	RevenueStatus string            `json:"revenue_status"`
	Before        *string           `json:"cost_before_micro"`
	After         *string           `json:"cost_after_micro"`
	CostStatus    string            `json:"cost_status"`
	Reasons       []string          `json:"reasons"`
	Buckets       []DailyBillBucket `json:"bill_buckets"`
}

type dailyWireRemainder struct {
	dailyWireIdentity
	Before      *string  `json:"cost_before_micro"`
	After       *string  `json:"cost_after_micro"`
	OwnPool     string   `json:"own_pool_micro"`
	MarginFloor string   `json:"margin_floor_micro"`
	Reasons     []string `json:"reasons"`
}

var dailyIdentityFields = []string{"fact_row_no", "customer_id", "user_id", "sales_group", "upstream", "channel_id", "source", "cost_kind", "estimate_reason"}
var dailyTopFields = []string{"schema", "basis", "site_id", "source_epoch", "producer_build", "month", "timezone", "from", "to", "computed_at", "facts_csv", "facts_sha256", "coverage", "controls", "rows", "monthly_remainders"}

func dailyMoney(v *string) (*int64, error) {
	if v == nil {
		return nil, nil
	}
	n, err := integer(*v)
	if err != nil {
		return nil, err
	}
	return &n, nil
}

func dailyReasons(in []string) bool {
	if in == nil || len(in) > 32 {
		return false
	}
	seen := map[string]bool{}
	for _, s := range in {
		if !text(s, 160) || seen[s] {
			return false
		}
		seen[s] = true
	}
	return true
}

func dailyIdentity(w dailyWireIdentity) (Row, error) {
	if w.FactRowNo != nil && (*w.FactRowNo < 1 || *w.FactRowNo > maxRows) {
		return Row{}, ErrInvalid
	}
	// Reuse the existing source/kind/estimate-reason matrix without inventing
	// a second interpretation. Monthly amounts are checked independently below.
	return parseRow(0, []string{w.CustomerID, "", w.UserID, w.SalesGroup, w.Upstream, w.ChannelID, "0.000000", "0.000000", w.CostKind, w.Source, w.EstimateReason})
}

func dailyKey(r Row) string {
	b, _ := json.Marshal([]any{r.CustomerID, r.UserID, r.SalesGroup, r.Upstream, r.ChannelID, r.Source, r.Kind, r.Reason})
	return string(b)
}

func parseDailyCoverage(raw []byte, from, to, computed int64) (Coverage, []DailyHourCoverage, error) {
	m, err := object(raw, "month", "days")
	if err != nil {
		return Coverage{}, nil, err
	}
	c, err := structured[Coverage](m["month"], []string{"Expected", "Synced", "Final", "Failed", "Stale", "Unfinal", "UnfinalFirst", "Missing", "Since", "Revisions"}, nil, []string{"Missing"})
	if err != nil || c.Expected < 0 || c.Synced < 0 || c.Final < 0 || c.Failed < 0 || c.Stale < 0 || c.Unfinal < 0 || c.UnfinalFirst < 0 || c.Since < 0 || c.Revisions < 0 || c.Synced > c.Expected || c.Final > c.Synced || c.Failed > c.Expected || c.Stale > c.Expected || c.Unfinal > c.Expected {
		return Coverage{}, nil, ErrInvalid
	}
	if bytes.Equal(m["days"], []byte("null")) {
		return Coverage{}, nil, ErrInvalid
	}
	days, err := records[DailyHourCoverage](m["days"], []string{"day", "from", "to", "expected_hours", "synced_hours", "final_hours", "stale_hours", "failed_hours"}, nil, nil)
	if err != nil || int64(len(days)) != (to-from)/86400 {
		return Coverage{}, nil, ErrInvalid
	}
	var sums [5]int64
	seen := map[int64]bool{}
	zone := time.FixedZone("Asia/Shanghai", 8*3600)
	for _, d := range days {
		if d.From < from || d.From >= to || d.To <= d.From || d.To > to || d.To-d.From != 86400 || (d.From-from)%86400 != 0 || time.Unix(d.From, 0).In(zone).Format("2006-01-02") != d.Day || seen[d.From] || d.Expected < 0 || d.Expected > 24 || d.Synced < 0 || d.Synced > d.Expected || d.Final < 0 || d.Final > d.Synced || d.Stale < 0 || d.Stale > d.Expected || d.Failed < 0 || d.Failed > d.Expected {
			return Coverage{}, nil, ErrInvalid
		}
		available := max(int64(0), min(int64(24), (computed-d.From)/3600))
		if d.Expected > available {
			return Coverage{}, nil, ErrInvalid
		}
		seen[d.From] = true
		sums[0] += d.Expected
		sums[1] += d.Synced
		sums[2] += d.Final
		sums[3] += d.Failed
		sums[4] += d.Stale
	}
	if sums != [5]int64{c.Expected, c.Synced, c.Final, c.Failed, c.Stale} {
		return Coverage{}, nil, ErrInvalid
	}
	hours := map[int64]bool{}
	for _, h := range c.Missing {
		if h < from || h >= to || (h-from)%3600 != 0 || hours[h] {
			return Coverage{}, nil, ErrInvalid
		}
		hours[h] = true
	}
	return c, days, nil
}

func parseDailyRows(raw []byte, days []DailyHourCoverage) ([]DailyRow, error) {
	fields := append(slices.Clone(dailyIdentityFields), "day", "from", "to", "revenue_micro", "revenue_status", "cost_before_micro", "cost_after_micro", "cost_status", "reasons", "bill_buckets")
	if bytes.Equal(raw, []byte("null")) {
		return nil, ErrInvalid
	}
	var wires []json.RawMessage
	if json.Unmarshal(raw, &wires) != nil || len(wires) > maxRows {
		return nil, ErrInvalid
	}
	coverage := map[string]DailyHourCoverage{}
	for _, d := range days {
		coverage[d.Day] = d
	}
	out := make([]DailyRow, 0, len(wires))
	for _, wire := range wires {
		w, err := structured[dailyWireRow](wire, fields, nil, []string{"fact_row_no", "cost_before_micro", "cost_after_micro"})
		if err != nil {
			return nil, err
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(wire, &fields) != nil {
			return nil, ErrInvalid
		}
		buckets, err := records[DailyBillBucket](fields["bill_buckets"], []string{"from", "to", "conversion_ref", "provisional"}, nil, nil)
		if err != nil {
			return nil, err
		}
		w.Buckets = buckets
		r, err := dailyIdentity(w.dailyWireIdentity)
		if err != nil || r.UserID < 1 || !dailyReasons(w.Reasons) || w.Buckets == nil || len(w.Buckets) > 1000 {
			return nil, ErrInvalid
		}
		d, ok := coverage[w.Day]
		if !ok || w.From != d.From || w.To != d.To || !slices.Contains([]string{"covered", "provisional", "partial"}, w.RevenueStatus) {
			return nil, ErrInvalid
		}
		if w.RevenueStatus != "partial" && (d.Expected != 24 || d.Synced != 24 || d.Failed != 0 || d.Stale != 0) || w.RevenueStatus == "covered" && d.Final != 24 {
			return nil, ErrInvalid
		}
		revenue, err := integer(w.Revenue)
		if err != nil {
			return nil, err
		}
		before, err := dailyMoney(w.Before)
		if err != nil {
			return nil, err
		}
		after, err := dailyMoney(w.After)
		if err != nil || !slices.Contains([]string{"allocated", "estimated", "provisional", "pending", "not_applicable"}, w.CostStatus) {
			return nil, ErrInvalid
		}
		switch r.Source {
		case "subscription":
			if before != nil || after != nil || w.CostStatus != "not_applicable" || len(w.Buckets) != 0 {
				return nil, ErrInvalid
			}
		case "usage":
			if w.CostStatus == "not_applicable" || r.Kind == "unknown" && (before != nil || after != nil || w.CostStatus != "pending") || w.CostStatus == "allocated" && r.Kind != "agreed_allocation" || w.CostStatus == "estimated" && r.Kind != "quote_estimate" {
				return nil, ErrInvalid
			}
			if w.CostStatus != "pending" && before == nil || after == nil && len(w.Reasons) == 0 {
				return nil, ErrInvalid
			}
		}
		for _, b := range w.Buckets {
			if b.From <= 0 || b.To <= b.From || b.From >= w.To || b.To <= w.From || !text(b.ConversionRef, 160) || b.Provisional && w.CostStatus != "provisional" && w.CostStatus != "pending" {
				return nil, ErrInvalid
			}
		}
		out = append(out, DailyRow{w.FactRowNo, r, w.Day, w.From, w.To, revenue, w.RevenueStatus, w.CostStatus, before, after, w.Reasons, w.Buckets})
	}
	return out, nil
}

func parseDailyRemainders(raw []byte) ([]DailyRemainder, error) {
	if bytes.Equal(raw, []byte("null")) {
		return nil, ErrInvalid
	}
	fields := append(slices.Clone(dailyIdentityFields), "cost_before_micro", "cost_after_micro", "own_pool_micro", "margin_floor_micro", "reasons")
	wires, err := records[dailyWireRemainder](raw, fields, nil, []string{"fact_row_no", "cost_before_micro", "cost_after_micro"})
	if err != nil || len(wires) > maxRows {
		return nil, ErrInvalid
	}
	out := make([]DailyRemainder, 0, len(wires))
	for _, w := range wires {
		r, err := dailyIdentity(w.dailyWireIdentity)
		if err != nil || !dailyReasons(w.Reasons) || len(w.Reasons) == 0 {
			return nil, ErrInvalid
		}
		before, err := dailyMoney(w.Before)
		if err != nil {
			return nil, err
		}
		after, err := dailyMoney(w.After)
		if err != nil {
			return nil, err
		}
		own, err := integer(w.OwnPool)
		if err != nil || own < 0 {
			return nil, ErrInvalid
		}
		floor, err := integer(w.MarginFloor)
		if err != nil || floor < 0 || r.UserID == 0 && (own != 0 || floor != 0) || r.Kind == "unknown" && (before != nil || after != nil) || r.Source == "subscription" && (before != nil || after != nil || own != 0 || floor != 0) {
			return nil, ErrInvalid
		}
		out = append(out, DailyRemainder{w.FactRowNo, r, before, after, own, floor, w.Reasons})
	}
	return out, nil
}

type dailyGroup struct {
	identity                           Row
	revenue, before, after, own, floor big.Int
}

func verifyDailyTotals(month Batch, rows []DailyRow, remainders []DailyRemainder) error {
	groups := map[string]*dailyGroup{}
	monthKeys := map[string]bool{}
	for _, r := range month.Rows {
		groups["row:"+strconv.Itoa(r.Number)] = &dailyGroup{identity: r}
		monthKeys[dailyKey(r)] = true
	}
	group := func(ref *int64, id Row) (*dailyGroup, error) {
		if ref != nil {
			g := groups["row:"+strconv.FormatInt(*ref, 10)]
			if g == nil || dailyKey(id) != dailyKey(g.identity) {
				return nil, ErrInvalid
			}
			return g, nil
		}
		key := dailyKey(id)
		if monthKeys[key] || id.UserID == 0 {
			return nil, ErrInvalid
		}
		if groups["omitted:"+key] == nil {
			groups["omitted:"+key] = &dailyGroup{identity: id}
		}
		return groups["omitted:"+key], nil
	}
	add := func(total *big.Int, n *int64) {
		if n != nil {
			total.Add(total, big.NewInt(*n))
		}
	}
	for _, r := range rows {
		g, err := group(r.FactRowNo, r.Identity)
		if err != nil {
			return err
		}
		g.revenue.Add(&g.revenue, big.NewInt(r.RevenueMicro))
		add(&g.before, r.BeforeMicro)
		add(&g.after, r.AfterMicro)
	}
	seen := map[string]bool{}
	for _, r := range remainders {
		g, err := group(r.FactRowNo, r.Identity)
		if err != nil {
			return err
		}
		key := dailyKey(r.Identity)
		if r.FactRowNo != nil {
			key += ":" + strconv.FormatInt(*r.FactRowNo, 10)
		}
		if seen[key] {
			return ErrInvalid
		}
		seen[key] = true
		add(&g.before, r.BeforeMicro)
		add(&g.after, r.AfterMicro)
		g.own.Add(&g.own, big.NewInt(r.OwnPool))
		g.floor.Add(&g.floor, big.NewInt(r.MarginFloor))
	}
	var own, floor, companyOwn, companyFloor big.Int
	for _, g := range groups {
		r := g.identity
		if !g.revenue.IsInt64() || g.revenue.Int64() != r.RevenueMicro || !g.after.IsInt64() || g.after.Int64() != r.CostMicro {
			return ErrInvalid
		}
		if r.UserID > 0 && r.Kind != "unknown" && r.Source != "subscription" {
			expected := new(big.Int).Add(big.NewInt(r.CostMicro), &g.own)
			expected.Add(expected, &g.floor)
			if g.before.Cmp(expected) != 0 {
				return ErrInvalid
			}
		}
		if r.UserID > 0 {
			own.Add(&own, &g.own)
			floor.Add(&floor, &g.floor)
		} else {
			if g.before.Cmp(big.NewInt(r.CostMicro)) != 0 {
				return ErrInvalid
			}
			if r.Source == "recon:own_pool_excess" {
				companyOwn.Add(&companyOwn, big.NewInt(r.CostMicro))
			}
			if r.Source == "recon:margin_floor" {
				companyFloor.Add(&companyFloor, big.NewInt(r.CostMicro))
			}
		}
	}
	if own.Cmp(&companyOwn) != 0 || floor.Cmp(&companyFloor) != 0 {
		return ErrInvalid
	}
	return nil
}

func parseDailyControls(raw []byte) ([]DailySupplierControl, error) {
	if bytes.Equal(raw, []byte("null")) {
		return nil, ErrInvalid
	}
	var items []json.RawMessage
	if json.Unmarshal(raw, &items) != nil || len(items) > 5000 {
		return nil, ErrInvalid
	}
	out := make([]DailySupplierControl, 0, len(items))
	seen := map[string]bool{}
	for _, b := range items {
		m, err := object(b, "upstream", "bill_micro", "business_micro", "excluded_micro", "unallocated_micro", "estimated_micro")
		if err != nil {
			return nil, err
		}
		upstream, err := field[string](m, "upstream")
		if err != nil || !text(upstream, 1024) || seen[upstream] {
			return nil, ErrInvalid
		}
		seen[upstream] = true
		values := [5]int64{}
		for n, k := range []string{"bill_micro", "business_micro", "excluded_micro", "unallocated_micro", "estimated_micro"} {
			s, err := field[string](m, k)
			if err != nil {
				return nil, err
			}
			v, err := integer(s)
			if err != nil {
				return nil, err
			}
			values[n] = v
		}
		total := new(big.Int).Add(big.NewInt(values[1]), big.NewInt(values[2]))
		total.Add(total, big.NewInt(values[3]))
		if !total.IsInt64() || total.Int64() != values[0] {
			return nil, ErrInvalid
		}
		out = append(out, DailySupplierControl{upstream, values[0], values[1], values[2], values[3], values[4]})
	}
	return out, nil
}

// Daily verifies recon-daily/1 against an independent current-run permit and
// ORIGINAL-byte digest, then reconciles daily rows and month-only balances to
// the embedded unchanged monthly CSV. It performs no I/O beyond the supplied
// bounded stream, and does not adopt a business head or authorize publication.
func Daily(ctx context.Context, p Permit, originalSHA256 string, artifact Artifact) (DailyBatch, error) {
	if ctx.Err() != nil {
		return DailyBatch{}, ctx.Err()
	}
	from, to, err := bounds(p)
	if err != nil || p.Sequence != 0 || !validDigest(p.FactsSHA256) || !validDigest(originalSHA256) {
		return DailyBatch{}, ErrInvalid
	}
	body, err := read(ctx, artifact, "application/json")
	if ctx.Err() != nil {
		return DailyBatch{}, ctx.Err()
	}
	if err != nil || !utf8.Valid(body) || digest(body) != originalSHA256 {
		return DailyBatch{}, ErrInvalid
	}
	m, err := object(body, dailyTopFields...)
	if err != nil {
		return DailyBatch{}, err
	}
	for key, expected := range map[string]string{"schema": "recon-daily/1", "basis": "current-calculation", "site_id": p.SiteID, "source_epoch": p.SourceEpoch, "producer_build": p.ProducerBuild, "month": p.Month, "timezone": "Asia/Shanghai", "facts_sha256": p.FactsSHA256} {
		value, err := field[string](m, key)
		if err != nil || value != expected {
			return DailyBatch{}, ErrInvalid
		}
	}
	f, err := field[int64](m, "from")
	if err != nil || f != from {
		return DailyBatch{}, ErrInvalid
	}
	t, err := field[int64](m, "to")
	if err != nil || t != to {
		return DailyBatch{}, ErrInvalid
	}
	computed, err := field[int64](m, "computed_at")
	if err != nil || computed < from || computed > 253402300799 {
		return DailyBatch{}, ErrInvalid
	}
	csv, err := field[string](m, "facts_csv")
	if err != nil || digest([]byte(csv)) != p.FactsSHA256 {
		return DailyBatch{}, ErrInvalid
	}
	monthly, err := parseFacts(ctx, p, []byte(csv), "current-calculation")
	if err != nil {
		return DailyBatch{}, err
	}
	coverage, days, err := parseDailyCoverage(m["coverage"], from, to, computed)
	if err != nil {
		return DailyBatch{}, err
	}
	rows, err := parseDailyRows(m["rows"], days)
	if err != nil {
		return DailyBatch{}, err
	}
	remainders, err := parseDailyRemainders(m["monthly_remainders"])
	if err != nil || verifyDailyTotals(monthly, rows, remainders) != nil {
		return DailyBatch{}, ErrInvalid
	}
	controls, err := parseDailyControls(m["controls"])
	if err != nil {
		return DailyBatch{}, err
	}
	if ctx.Err() != nil {
		return DailyBatch{}, ctx.Err()
	}
	monthly.ComputedAt, monthly.EvidenceSHA256 = computed, originalSHA256
	monthly.Limitations = []string{"daily_current_companion_only", "not_settlement_authorized", "historical_ownership_unavailable", "monthly_adjustments_may_be_unsliced"}
	return DailyBatch{monthly, originalSHA256, coverage, days, rows, remainders, controls}, nil
}
