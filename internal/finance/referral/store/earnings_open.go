//go:build unix

package store

import (
	"context"
	"errors"
	"math/big"
	"slices"
	"strconv"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

// openMonth is Recon's running calculation of a month that is not finalized.
// It lives in memory only: it is replaced on every check, is reloaded after a
// restart and never becomes an earnings edition.
type openMonth struct {
	directoryEpoch string
	computedAt     int64
	customers      map[int64]openCustomer
}
type openCustomer struct {
	name string
	customerMoney
}

// SetOpenMonth replaces the running amounts of one month. The batch has already
// been verified as a matching audit/export pair.
func (a *ContractTerms) SetOpenMonth(directoryEpoch string, b recon.Batch) error {
	if _, ok := earningsMonth(b.Month); !ok || b.SiteID != a.site || b.SourceEpoch != a.epoch || b.Basis != "current-calculation" || b.Sequence != 0 || b.ComputedAt < b.From {
		return ErrInvalid
	}
	out := &openMonth{directoryEpoch: directoryEpoch, computedAt: b.ComputedAt, customers: map[int64]openCustomer{}}
	// The same rows and flags as closeMoney uses for a finalized month.
	for _, r := range b.Rows {
		id, e := strconv.ParseInt(r.CustomerID, 10, 64)
		if e != nil || id < 1 || strconv.FormatInt(id, 10) != r.CustomerID || r.Source != "usage" && r.Source != "subscription" {
			continue // Company costs and accounts without a customer group.
		}
		v := out.customers[id]
		revenue := new(big.Int).Add(big.NewInt(v.revenue), big.NewInt(r.RevenueMicro))
		cost := new(big.Int).Add(big.NewInt(v.cost), big.NewInt(r.CostMicro))
		if !revenue.IsInt64() || !cost.IsInt64() {
			return ErrInvalid
		}
		v.revenue, v.cost = revenue.Int64(), cost.Int64()
		v.unknown = v.unknown || r.Kind == "unknown"
		v.quote = v.quote || r.Kind == "quote_estimate"
		v.plan = v.plan || r.Source == "subscription"
		if v.name == "" && validText(r.CustomerName, 512) {
			v.name = r.CustomerName
		}
		out.customers[id] = v
	}
	a.openMu.Lock()
	defer a.openMu.Unlock()
	if a.open == nil {
		a.open = map[string]*openMonth{}
	}
	a.open[b.Month] = out
	return nil
}
func (a *ContractTerms) DropOpenMonth(month string) {
	a.openMu.Lock()
	defer a.openMu.Unlock()
	delete(a.open, month)
}

// KeepOpenMonths forgets months that are no longer refreshed.
func (a *ContractTerms) KeepOpenMonths(months []string) {
	a.openMu.Lock()
	defer a.openMu.Unlock()
	for month := range a.open {
		if !slices.Contains(months, month) {
			delete(a.open, month)
		}
	}
}
func (a *ContractTerms) openMonth(month string) *openMonth {
	a.openMu.Lock()
	defer a.openMu.Unlock()
	return a.open[month]
}
func (a *ContractTerms) openMonths() []string {
	a.openMu.Lock()
	defer a.openMu.Unlock()
	out := make([]string, 0, len(a.open))
	for month := range a.open {
		out = append(out, month)
	}
	slices.Sort(out)
	return out
}

// partnerOpenEarnings is empty as soon as a close is adopted, even before the
// finalized result is generated, so running amounts never sit beside a close.
func (a *ContractTerms) partnerOpenEarnings(ctx context.Context, q rowsQueryer, agency, month string) ([]EarningsItem, error) {
	seq, _, e := a.adoptedClose(ctx, q, month)
	if e != nil || seq > 0 {
		return nil, e
	}
	_, items, e := a.openEarnings(ctx, q, agency, month)
	return items, e
}

// openEarnings applies the agency's current rule and customers at read time, so
// an ended association disappears immediately. Customers without any usage in
// the open month are not listed yet.
func (a *ContractTerms) openEarnings(ctx context.Context, q rowsQueryer, agency, month string) (EarningsPlan, []EarningsItem, error) {
	open := a.openMonth(month)
	if open == nil {
		return EarningsPlan{}, nil, nil
	}
	plan, e := a.earningsPlan(ctx, q, agency)
	if errors.Is(e, ErrEarningsUnready) {
		return plan, nil, nil
	}
	if e != nil {
		return plan, nil, e
	}
	items := []EarningsItem{}
	for _, g := range plan.Groups {
		v, ok := open.customers[g.GroupID]
		if !ok || open.directoryEpoch != "" && open.directoryEpoch != g.DirectoryEpoch {
			continue
		}
		item, e := earningsItem(plan.Method, plan.RateBPS, v.customerMoney)
		if e != nil {
			return plan, nil, e
		}
		item.GroupID, item.Name, item.AsOf = g.GroupID, v.name, open.computedAt
		if item.Name == "" {
			item.Name = "未命名客户"
		}
		// A new calculation, rule or association is a new version, so one paged
		// view can never mix two of them.
		item.ID = digest(agency + "\x00" + month + "\x00" + strconv.FormatInt(open.computedAt, 10) + "\x00" + strconv.FormatInt(plan.Revision, 10) + "\x00" + strconv.FormatInt(g.GroupID, 10) + "\x00" + strconv.FormatInt(g.Revision, 10))[:32]
		items = append(items, item)
	}
	return plan, items, nil
}
