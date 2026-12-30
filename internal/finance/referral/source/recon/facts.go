// Package recon consumes existing Recon evidence. It does not fetch URLs,
// recalculate procurement costs, assign agencies or authorize settlement.
package recon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"io"
	"math/big"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

var ErrInvalid = errors.New("invalid or unapproved Recon evidence")

const maxBytes = 32 << 20
const maxRows = 500000

var header = []string{"customer_id", "customer", "user_id", "sales_group", "upstream", "channel_id", "revenue_cny", "cost_cny", "cost_kind", "source", "estimate_reason"}

// Permit comes from an independently approved manifest, never public input or
// a downloaded body's own hash. This parser does not prove human approval.
type Permit struct {
	SiteID, SourceEpoch, NamespaceProof, Month, ProducerBuild, ManifestSHA256 string
	Sequence                                                                  int64  // positive: fixed close; zero: current audit/CSV pair
	FactsSHA256                                                               string // mandatory for a pinned close
}
type Artifact struct {
	Body   io.Reader
	Header http.Header
}
type Row struct {
	Number                                                               int
	CustomerID, CustomerName, SalesGroup, Upstream, Kind, Source, Reason string
	UserID, ChannelID, RevenueMicro, CostMicro                           int64
}
type User struct {
	ID                                                                           int64
	CustomerIDs                                                                  []string
	Revenue, ActualCost, EstimatedCost, UnknownRevenue, UnknownRows, KnownMargin int64
	CompanyOwnPool, CompanyMarginFloor                                           int64
	BeforeCost, BeforeMargin                                                     *int64
	EvidenceComplete                                                             bool
	EvidenceGaps                                                                 []UserGap
}
type Company struct {
	Source    string
	CostMicro int64
}

// Batch is an INTERNAL source snapshot, not a portal DTO or payable amount.
// Legacy formats never establish historical ownership, cash or fixed evidence.
type Batch struct {
	SiteID, SourceEpoch, Month, Basis, ProducerBuild, PermitSHA256, FactsSHA256, EvidenceSHA256 string
	Sequence, From, To, ComputedAt                                                              int64
	Rows                                                                                        []Row
	Users                                                                                       []User
	Company                                                                                     []Company
	UsageFinal, ActualBillsComplete, CostsAttributed, AdjustmentTrace, ReportedStrictReady      bool
	Limitations                                                                                 []string
	Quality                                                                                     *Quality
}

func digest(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func validDigest(s string) bool {
	b, e := hex.DecodeString(s)
	return e == nil && len(b) == 32 && strings.ToLower(s) == s
}
func text(s string, n int) bool {
	return len(s) > 0 && len(s) <= n && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n")
}
func bounds(p Permit) (int64, int64, error) {
	if !text(p.SiteID, 80) || !text(p.SourceEpoch, 80) || !text(p.NamespaceProof, 160) || !text(p.ProducerBuild, 160) || !validDigest(p.ManifestSHA256) || p.Sequence < 0 {
		return 0, 0, ErrInvalid
	}
	month, e := time.Parse("2006-01", p.Month)
	if e != nil || month.Format("2006-01") != p.Month || month.Year() < 2000 || month.Year() > 9999 {
		return 0, 0, ErrInvalid
	}
	from := time.Date(month.Year(), month.Month(), 1, 0, 0, 0, 0, time.FixedZone("Asia/Shanghai", 8*3600))
	return from.Unix(), from.AddDate(0, 1, 0).Unix(), nil
}
func read(ctx context.Context, a Artifact, media string) ([]byte, error) {
	if ctx.Err() != nil || a.Body == nil {
		return nil, ErrInvalid
	}
	content := a.Header.Values("Content-Type")
	if len(content) != 1 || strings.TrimSpace(strings.Split(content[0], ";")[0]) != media {
		return nil, ErrInvalid
	}
	b, e := io.ReadAll(io.LimitReader(a.Body, maxBytes+1))
	if e != nil || len(b) > maxBytes || ctx.Err() != nil {
		return nil, ErrInvalid
	}
	return b, nil
}
func single(h http.Header, key string) string {
	v := h.Values(key)
	if len(v) != 1 {
		return ""
	}
	return v[0]
}
func integer(s string) (int64, error) {
	v, e := strconv.ParseInt(s, 10, 64)
	if e != nil || strconv.FormatInt(v, 10) != s {
		return 0, ErrInvalid
	}
	return v, nil
}

// decimal preserves signed micro-CNY exactly. No floating point, rounding or
// currency conversion occurs; the existing CSV contract has six decimals.
func decimal(s string) (int64, error) {
	negative := strings.HasPrefix(s, "-")
	v := strings.TrimPrefix(s, "-")
	parts := strings.Split(v, ".")
	if len(parts) != 2 || len(parts[0]) == 0 || len(parts[1]) != 6 || len(parts[0]) > 1 && parts[0][0] == '0' {
		return 0, ErrInvalid
	}
	for _, c := range parts[0] + parts[1] {
		if c < '0' || c > '9' {
			return 0, ErrInvalid
		}
	}
	n, ok := new(big.Int).SetString(parts[0]+parts[1], 10)
	if !ok {
		return 0, ErrInvalid
	}
	if negative {
		if n.Sign() == 0 {
			return 0, ErrInvalid
		}
		n.Neg(n)
	}
	if !n.IsInt64() {
		return 0, ErrInvalid
	}
	return n.Int64(), nil
}

// estimateReasons say why a cost is an estimate. All of them are handled alike:
// the amount is shown as an estimate, never as a billed cost.
var estimateReasons = []string{"no_bill_capability", "bill_pending", "bill_correction", "zero_bill"}

func parseRow(number int, c []string) (Row, error) {
	var r Row
	if len(c) != 11 {
		return r, ErrInvalid
	}
	for _, v := range c {
		if len(v) > 1024 || strings.ContainsRune(v, 0) {
			return r, ErrInvalid
		}
	}
	r = Row{Number: number, CustomerID: c[0], CustomerName: c[1], SalesGroup: c[3], Upstream: c[4], Kind: c[8], Source: c[9], Reason: c[10]}
	var e error
	if r.UserID, e = integer(c[2]); e != nil || r.UserID < 0 {
		return Row{}, ErrInvalid
	}
	if r.ChannelID, e = integer(c[5]); e != nil || r.ChannelID < 0 {
		return Row{}, ErrInvalid
	}
	if r.RevenueMicro, e = decimal(c[6]); e != nil {
		return Row{}, e
	}
	if r.CostMicro, e = decimal(c[7]); e != nil {
		return Row{}, e
	}
	switch r.Source {
	case "subscription":
		if r.UserID <= 0 || r.ChannelID != 0 || r.SalesGroup != "" || r.Upstream != "" || r.Kind != "no_cost" || r.CostMicro != 0 || r.Reason != "" {
			return Row{}, ErrInvalid
		}
	case "usage":
		if r.UserID <= 0 || r.Kind == "no_cost" {
			return Row{}, ErrInvalid
		}
		switch r.Kind {
		case "agreed_allocation":
			if r.Reason != "" {
				return Row{}, ErrInvalid
			}
		case "quote_estimate":
			if !slices.Contains(estimateReasons, r.Reason) {
				return Row{}, ErrInvalid
			}
		case "unknown":
			if r.CostMicro != 0 || r.Reason != "" && r.Reason != "no_rates" && r.Reason != "no_recharge" {
				return Row{}, ErrInvalid
			}
		default:
			return Row{}, ErrInvalid
		}
	case "recon:unmatched", "recon:own_pool_excess", "recon:margin_floor":
		if r.UserID != 0 || r.CustomerID != "" || r.ChannelID != 0 || r.SalesGroup != "" || r.RevenueMicro != 0 || r.Reason != "" || r.Kind != "agreed_allocation" && r.Kind != "quote_estimate" || r.Source == "recon:unmatched" && r.Kind != "agreed_allocation" {
			return Row{}, ErrInvalid
		}
	default:
		return Row{}, ErrInvalid
	}
	return r, nil
}

type userSum struct {
	revenue, actual, estimated, unknown, margin big.Int
	unknownRows                                 int64
	customers                                   map[string]bool
}

func checked(n *big.Int) (int64, error) {
	if !n.IsInt64() {
		return 0, ErrInvalid
	}
	return n.Int64(), nil
}
func summarize(rows []Row) ([]User, []Company, error) {
	users := map[int64]*userSum{}
	companies := map[string]*big.Int{}
	for _, r := range rows {
		if r.UserID == 0 {
			if companies[r.Source] == nil {
				companies[r.Source] = new(big.Int)
			}
			companies[r.Source].Add(companies[r.Source], big.NewInt(r.CostMicro))
			continue
		}
		u := users[r.UserID]
		if u == nil {
			u = &userSum{customers: map[string]bool{}}
			users[r.UserID] = u
		}
		u.customers[r.CustomerID] = true
		u.revenue.Add(&u.revenue, big.NewInt(r.RevenueMicro))
		switch r.Kind {
		case "agreed_allocation":
			u.actual.Add(&u.actual, big.NewInt(r.CostMicro))
		case "quote_estimate":
			u.estimated.Add(&u.estimated, big.NewInt(r.CostMicro))
		case "unknown":
			u.unknown.Add(&u.unknown, big.NewInt(r.RevenueMicro))
			u.unknownRows++
		}
	}
	out := make([]User, 0, len(users))
	for id, u := range users {
		u.margin.Sub(&u.revenue, &u.actual)
		u.margin.Sub(&u.margin, &u.estimated)
		u.margin.Sub(&u.margin, &u.unknown)
		v := User{ID: id, UnknownRows: u.unknownRows}
		for key := range u.customers {
			v.CustomerIDs = append(v.CustomerIDs, key)
		}
		slices.Sort(v.CustomerIDs)
		for _, p := range []struct {
			n *big.Int
			v *int64
		}{{&u.revenue, &v.Revenue}, {&u.actual, &v.ActualCost}, {&u.estimated, &v.EstimatedCost}, {&u.unknown, &v.UnknownRevenue}, {&u.margin, &v.KnownMargin}} {
			n, e := checked(p.n)
			if e != nil {
				return nil, nil, e
			}
			*p.v = n
		}
		out = append(out, v)
	}
	slices.SortFunc(out, func(a, b User) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	company := make([]Company, 0, len(companies))
	for source, n := range companies {
		v, e := checked(n)
		if e != nil {
			return nil, nil, e
		}
		company = append(company, Company{source, v})
	}
	slices.SortFunc(company, func(a, b Company) int { return strings.Compare(a.Source, b.Source) })
	return out, company, nil
}
func parseFacts(ctx context.Context, p Permit, b []byte, basis string) (Batch, error) {
	from, to, e := bounds(p)
	if e != nil {
		return Batch{}, e
	}
	reader := csv.NewReader(bytes.NewReader(b))
	reader.FieldsPerRecord = 11
	h, e := reader.Read()
	if e != nil || !slices.Equal(h, header) {
		return Batch{}, ErrInvalid
	}
	rows := []Row{}
	for number := 1; ; number++ {
		if ctx.Err() != nil {
			return Batch{}, ErrInvalid
		}
		record, e := reader.Read()
		if errors.Is(e, io.EOF) {
			break
		}
		if e != nil || number > maxRows {
			return Batch{}, ErrInvalid
		}
		r, e := parseRow(number, record)
		if e != nil {
			return Batch{}, e
		}
		rows = append(rows, r)
	}
	users, company, e := summarize(rows)
	if e != nil {
		return Batch{}, e
	}
	return Batch{SiteID: p.SiteID, SourceEpoch: p.SourceEpoch, Month: p.Month, Basis: basis, ProducerBuild: p.ProducerBuild, PermitSHA256: p.ManifestSHA256, FactsSHA256: digest(b), Sequence: p.Sequence, From: from, To: to, Rows: rows, Users: users, Company: company,
		Limitations: []string{"whole_month_only", "historical_ownership_unavailable", "cash_and_gifts_unavailable", "fixed_cost_evidence_unavailable", "not_settlement_authorized"}}, nil
}

// Fixed verifies a specific close version against an independent permit and
// raw-byte fingerprint. It never combines a current audit with old facts.
func Fixed(ctx context.Context, p Permit, facts Artifact) (Batch, error) {
	if _, _, e := bounds(p); e != nil || p.Sequence < 1 || !validDigest(p.FactsSHA256) {
		return Batch{}, ErrInvalid
	}
	if single(facts.Header, "X-Recon-Close-Seq") != strconv.FormatInt(p.Sequence, 10) || single(facts.Header, "X-Recon-Facts-SHA256") != p.FactsSHA256 {
		return Batch{}, ErrInvalid
	}
	b, e := read(ctx, facts, "text/csv")
	if e != nil || digest(b) != p.FactsSHA256 {
		return Batch{}, ErrInvalid
	}
	return parseFacts(ctx, p, b, "fixed-close")
}
