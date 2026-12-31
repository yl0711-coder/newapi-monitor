//go:build linux || darwin

package referral

import (
	"context"
	"math/big"
	"slices"
	"strconv"
	"sync"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/portal"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/statement"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

type publicationView struct {
	session, principal, agency, month, purpose string
	refs                                       []string
	until                                      int64
	order                                      uint64
	limit                                      int
	cursors                                    map[string]int
	positions                                  map[int]string
}

// monthlySummary is all a partner is told about an amount. The rule, the cost
// source and estimate details stay in Monitor.
const monthlySummary = "月度汇总"

type agentBusiness struct {
	contracts *store.ContractTerms
	store     *store.Store
	auth      *ident.Service
	mu        sync.Mutex
	views     map[string]*publicationView
	sequence  uint64
}

const maxSessionViews, maxViews = 8, 1024

func (a *agentBusiness) trimViews(session string) {
	for _, only := range []string{session, ""} {
		limit, count, oldest := maxViews, 0, ""
		if only != "" {
			limit = maxSessionViews
		}
		for id, v := range a.views {
			if only != "" && v.session != only {
				continue
			}
			count++
			if oldest == "" || v.order < a.views[oldest].order {
				oldest = id
			}
		}
		if count >= limit {
			delete(a.views, oldest)
		}
	}
}

func (a *agentAuth) Months(ctx context.Context, session string) (portal.Months, error) {
	if a.business == nil {
		return portal.Months{}, portal.ErrNotFound
	}
	return a.business.months(ctx, session)
}
func (a *agentAuth) Customers(ctx context.Context, session, purpose string, q portal.CustomerQuery) (portal.Customers, error) {
	if a.business == nil {
		return portal.Customers{}, portal.ErrNotFound
	}
	return a.business.customers(ctx, session, purpose, q)
}
func (a *agentBusiness) months(ctx context.Context, session string) (portal.Months, error) {
	p, e := a.auth.AuthorizeAgent(ctx, session)
	if e != nil {
		return portal.Months{}, portalError(e)
	}
	automatic, managed, e := a.contracts.PartnerMonths(ctx, session, p)
	if e != nil {
		return portal.Months{}, portalError(e)
	}
	months, e := a.contracts.PublicationMonthsCandidates(ctx, session, p)
	if e != nil {
		return portal.Months{}, portalError(e)
	}
	out := portal.Months{Months: append([]string{}, automatic...)}
	for _, month := range months {
		if managed[month] {
			continue
		}
		visible := false
		for _, purpose := range []string{"roster", "usage", "estimate", "daily"} {
			p, e = a.auth.AuthorizeAgent(ctx, session)
			if e != nil {
				return portal.Months{}, portalError(e)
			}
			set, err := a.contracts.PublishedCustomers(ctx, session, p, month, purpose, nil)
			if err != nil {
				return portal.Months{}, portalError(err)
			}
			if len(set.Items) > 0 {
				visible = true
			}
		}
		if visible {
			out.Months = append(out.Months, month)
		}
	}
	if _, e = a.auth.AuthorizeAgent(ctx, session); e != nil {
		return portal.Months{}, portalError(e)
	}
	slices.Sort(out.Months)
	slices.Reverse(out.Months)
	if len(out.Months) > portal.MaxMonths {
		out.Months = out.Months[:portal.MaxMonths]
	}
	return out, nil
}

func (a *agentAuth) Totals(ctx context.Context, session string) (portal.Totals, error) {
	if a.business == nil {
		return portal.Totals{}, portal.ErrNotFound
	}
	return a.business.totals(ctx, session)
}

// totals adds up exactly the customers that the page of each month shows.
func (a *agentBusiness) totals(ctx context.Context, session string) (portal.Totals, error) {
	months, e := a.months(ctx, session)
	if e != nil {
		return portal.Totals{}, e
	}
	out := portal.Totals{Months: []portal.MonthTotal{}}
	for _, month := range months.Months {
		p, e := a.auth.AuthorizeAgent(ctx, session)
		if e != nil {
			return portal.Totals{}, portalError(e)
		}
		set, e := a.published(ctx, session, p, month, "estimate", nil)
		if e != nil {
			return portal.Totals{}, portalError(e)
		}
		if len(set.Items) == 0 {
			continue // Other approved purposes carry no monthly amounts.
		}
		v, ok := monthTotal(month, set.Items)
		if !ok {
			return portal.Totals{}, portal.ErrUnavailable
		}
		out.Months = append(out.Months, v)
	}
	if _, e = a.auth.AuthorizeAgent(ctx, session); e != nil {
		return portal.Totals{}, portalError(e)
	}
	return out, nil
}

// monthTotal leaves an amount empty as soon as one customer's is unconfirmed.
func monthTotal(month string, items []store.PublicCustomer) (portal.MonthTotal, bool) {
	out := portal.MonthTotal{Month: month, Basis: items[0].Basis, AsOf: items[0].AsOf, Customers: len(items), AmountsOnly: items[0].AmountsOnly}
	valid := true
	add := func(total *big.Int, known *bool, s *string) {
		if s == nil {
			*known = false
			return
		}
		n, ok := new(big.Int).SetString(*s, 10)
		if !ok {
			valid = false
			return
		}
		total.Add(total, n)
	}
	revenue, cost, profit, share := new(big.Int), new(big.Int), new(big.Int), new(big.Int)
	hasRevenue, hasCost, hasProfit := true, true, true
	for _, item := range items {
		if item.Basis != out.Basis || item.AsOf != out.AsOf || item.AmountsOnly != out.AmountsOnly {
			return out, false
		}
		m := item.Monthly
		if m == nil {
			hasRevenue, hasCost, hasProfit = false, false, false
		} else {
			add(revenue, &hasRevenue, &m.RevenueMicro)
			add(cost, &hasCost, m.CostMicro)
			add(profit, &hasProfit, m.ProfitMicro)
		}
		if item.AmountsOnly {
			continue
		}
		known := true
		if add(share, &known, item.EstimateFen); !known {
			out.Pending++
		}
	}
	text := func(n *big.Int, known bool) *string {
		if !known {
			return nil
		}
		s := n.String()
		return &s
	}
	out.EstimateFen = share.String()
	out.RevenueMicro, out.CostMicro, out.ProfitMicro = text(revenue, hasRevenue), text(cost, hasRevenue && hasCost), text(profit, hasRevenue && hasProfit)
	return out, valid
}

// published returns the frozen automatic result when it exists for this month,
// the running amounts while the month is open, otherwise an earlier manual publication. Paused months return no customers.
func (a *agentBusiness) published(ctx context.Context, session string, p ident.Proof, month, purpose string, refs []string) (store.PublishedSet, error) {
	if purpose == "estimate" {
		items, managed, e := a.contracts.PartnerEarnings(ctx, session, p, month, refs)
		if e != nil {
			return store.PublishedSet{}, e
		}
		if managed {
			out := store.PublishedSet{Items: []store.PublicCustomer{}, Refs: []string{}}
			from, _ := time.Parse("2006-01", month)
			for _, v := range items {
				out.Refs = append(out.Refs, v.ID)
				basis, asOf := "fixed-close", ""
				if v.AsOf > 0 {
					basis, asOf = "current-calculation", strconv.FormatInt(v.AsOf, 10)
				}
				out.Items = append(out.Items, store.PublicCustomer{Ref: v.ID, Alias: v.Name, Month: month, Basis: basis, AsOf: asOf, EstimateStatus: "estimate_not_payable", AmountsOnly: v.Unruled,
					From: from.Format("2006-01-02"), Until: from.AddDate(0, 1, 0).Format("2006-01-02"), EstimateFen: decimalString(v.Estimated),
					Monthly: &statement.View{RevenueMicro: strconv.FormatInt(v.RevenueMicro, 10), CostMicro: decimalString(v.CostMicro), ProfitMicro: decimalString(v.ProfitMicro)}})
			}
			return out, nil
		}
	}
	return a.contracts.PublishedCustomers(ctx, session, p, month, purpose, refs)
}
func decimalString(v *int64) *string {
	if v == nil {
		return nil
	}
	s := strconv.FormatInt(*v, 10)
	return &s
}
func (a *agentBusiness) customers(ctx context.Context, session, purpose string, q portal.CustomerQuery) (portal.Customers, error) {
	out := portal.Customers{Month: q.Month, Items: []portal.Customer{}, Coverage: "仅展示本账号获准的部分；消费和预计分别授权，预计不是结算单或应付"}
	if purpose == "estimate" {
		out.Coverage = monthlySummary
	}
	p, e := a.auth.AuthorizeAgent(ctx, session)
	if e != nil {
		return out, portalError(e)
	}
	if q.Limit < 1 || q.Limit > 100 || purpose == "daily" && q.Limit > 5 || (purpose != "roster" && purpose != "usage" && purpose != "estimate" && purpose != "daily") {
		return out, portal.ErrInvalid
	}
	now := time.Now().Unix()
	offset := 0
	nonce := q.View
	var refs []string
	if nonce == "" {
		set, err := a.published(ctx, session, p, q.Month, purpose, nil)
		if err != nil {
			return out, portalError(err)
		}
		refs = set.Refs
		current, err := a.store.Lookup(ctx, ident.Digest(session))
		if err != nil {
			return out, portalError(err)
		}
		until := now + 900
		if current.ExpiresAt.Unix() < until {
			until = current.ExpiresAt.Unix()
		}
		if set.Until > 0 && set.Until < until {
			until = set.Until
		}
		nonce, e = ident.NewToken()
		if e != nil {
			return out, portal.ErrUnavailable
		}
		a.mu.Lock()
		if a.views == nil {
			a.views = map[string]*publicationView{}
		}
		for id, v := range a.views {
			if v.until <= now {
				delete(a.views, id)
			}
		}
		// Refreshing only replaces this session's own oldest page positions. The
		// shared bound drops the oldest one and never refuses another partner.
		a.trimViews(ident.Digest(session))
		a.sequence++
		a.views[nonce] = &publicationView{order: a.sequence, session: ident.Digest(session), principal: p.Principal(), agency: p.Agency(), month: q.Month, purpose: purpose, refs: append([]string{}, refs...), until: until, limit: q.Limit, cursors: map[string]int{}, positions: map[int]string{}}
		a.mu.Unlock()
	} else {
		a.mu.Lock()
		view := a.views[nonce]
		if view == nil || view.until <= now || view.session != ident.Digest(session) || view.principal != p.Principal() || view.agency != p.Agency() || view.month != q.Month || view.purpose != purpose || view.limit != q.Limit {
			a.mu.Unlock()
			return out, portal.ErrNotFound
		}
		if q.Cursor != "" {
			position, ok := view.cursors[q.Cursor]
			if !ok {
				a.mu.Unlock()
				return out, portal.ErrNotFound
			}
			offset = position
		}
		refs = append([]string{}, view.refs...)
		a.mu.Unlock()
	}
	// Re-read in a NEW transaction after the current identity check, including the
	// entire pinned set's guards, dependencies, recipient versions and expiry.
	p, e = a.auth.AuthorizeAgent(ctx, session)
	if e != nil {
		return out, portalError(e)
	}
	set, e := a.published(ctx, session, p, q.Month, purpose, refs)
	if e != nil {
		return out, portalError(e)
	}
	if _, e = a.auth.AuthorizeAgent(ctx, session); e != nil {
		return out, portalError(e)
	}
	end := offset + q.Limit
	if end > len(set.Items) {
		end = len(set.Items)
	}
	if offset < 0 || offset > end {
		return out, portal.ErrNotFound
	}
	out.Items = portalCustomers(set.Items[offset:end], purpose)
	out.View = nonce
	a.mu.Lock()
	defer a.mu.Unlock()
	view := a.views[nonce]
	if view == nil || view.until <= time.Now().Unix() {
		return portal.Customers{}, portal.ErrNotFound
	}
	if end < len(set.Items) {
		next := view.positions[end]
		if next == "" {
			next, e = ident.NewToken()
			if e != nil {
				return portal.Customers{}, portal.ErrUnavailable
			}
			view.positions[end] = next
			view.cursors[next] = end
		}
		out.NextCursor = next
	}
	return out, nil
}

// portalCustomers keeps only the fields a partner may read.
func portalCustomers(items []store.PublicCustomer, purpose string) []portal.Customer {
	out := make([]portal.Customer, 0, len(items))
	for _, item := range items {
		customer := portal.Customer{Ref: item.Ref, Alias: item.Alias, Month: item.Month, Basis: item.Basis, Coverage: item.Coverage, AsOf: item.AsOf, From: item.From, Until: item.Until, UsageMicro: item.UsageMicro, EstimateFen: item.EstimateFen, EstimateStatus: item.EstimateStatus, AmountsOnly: item.AmountsOnly, DailyCostBasis: item.DailyCostBasis}
		if m := item.Monthly; m != nil {
			customer.Monthly = &portal.MonthlyStatement{RevenueMicro: m.RevenueMicro, CostMicro: m.CostMicro, ProfitMicro: m.ProfitMicro}
		}
		if purpose == "estimate" {
			customer.Coverage = monthlySummary
		}
		for _, day := range item.Days {
			customer.Days = append(customer.Days, portal.OrganizationDay{Day: day.Day, RevenueMicro: day.RevenueMicro, CostMicro: day.CostMicro, RevenueStatus: day.RevenueStatus, CostStatus: day.CostStatus})
		}
		out = append(out, customer)
	}
	return out
}
