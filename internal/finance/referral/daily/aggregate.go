// Package daily groups verified source facts by customer organization and
// Beijing day. It neither allocates procurement costs nor grants portal access.
package daily

import (
	"context"
	"errors"
	"math/big"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

// ErrInvalid rejects an inconsistent snapshot without returning partial totals.
var ErrInvalid = errors.New("invalid organization daily facts or history")

// Scope pins one source namespace and business month, not a display name.
type Scope struct{ SiteID, SourceEpoch, Month string }

// Fact is an internal projection of an already verified daily artifact. Ref is
// its stable source-line reference. Nil cost is unknown, not zero. Partial
// revenue remains visibly incomplete even when its known sum happens to be zero.
type Fact struct {
	Ref, Day, Source, CostKind string
	CostUnavailableReason      string
	UserID                     int64
	RevenueMicro               int64
	RevenueIncomplete          bool
	RevenueProvisional         bool
	CostProvisional            bool
	CostMicro                  *int64
}

// Organization is a stable directory identity and its approved display name.
type Organization struct{ ID, Name string }

// Membership contains approved historical intervals, not today's account list.
type Membership struct {
	UserID    int64
	Intervals []terms.Interval
}

// Responsibility contains approved historical organization-to-agent intervals.
type Responsibility struct {
	OrganizationID string
	Intervals      []terms.Interval
}

// Histories must be loaded in one authorized database snapshot. This pure
// component validates shape; it cannot prove approval, freshness or permissions.
type Histories struct {
	Scope            Scope
	Organizations    []Organization
	Memberships      []Membership
	Responsibilities []Responsibility
}

// OrganizationDay is INTERNAL. A separate published DTO must select the
// authenticated agent's permitted organizations and fields. No account name or
// account ID appears here; the original artifact remains the internal trace.
type OrganizationDay struct {
	OrganizationID, Name, AgencyID, Day                       string
	RevenueMicro, SubscriptionMicro, CostMicro                *int64
	KnownRevenueMicro, KnownSubscriptionMicro, KnownCostMicro int64
	RevenueStatus, SubscriptionStatus, CostStatus             string
	Facts, UnknownCostFacts                                   int
}

// Unassigned is an internal control subtotal, never an agent-visible customer.
type Unassigned struct {
	Day, Reason                                string
	RevenueMicro, SubscriptionMicro, KnownCost int64
	Facts, UnknownCostFacts                    int
}

// Result contains only derived internal rows, not a publication or commission.
type Result struct {
	Rows       []OrganizationDay
	Unassigned []Unassigned
}

type sum struct {
	revenue, subscription, cost                           big.Int
	count, unknown, usageCount, subscriptionCount         int
	partial, subscriptionPartial, estimated               bool
	provisional, subscriptionProvisional, costProvisional bool
}

func name(s string) bool {
	return utf8.ValidString(s) && utf8.RuneCountInString(s) <= 128 && strings.TrimSpace(s) == s && s != "" && !strings.ContainsAny(s, "\x00\r\n")
}

func scopeBounds(s Scope) (int64, int64, error) {
	if !(ident.Subject{SiteID: s.SiteID, SourceEpoch: s.SourceEpoch, UserID: 1}).Valid() {
		return 0, 0, ErrInvalid
	}
	m, err := time.Parse("2006-01", s.Month)
	if err != nil || m.Format("2006-01") != s.Month || m.Year() < 2000 || m.Year() > 9998 {
		return 0, 0, ErrInvalid
	}
	from, err := terms.ParseDay(s.Month+"-01", false)
	if err != nil {
		return 0, 0, ErrInvalid
	}
	return from, from + int64(m.AddDate(0, 1, 0).Sub(m).Hours())*3600, nil
}

func factDay(f Fact, from, until int64) (int64, error) {
	at, err := terms.ParseDay(f.Day, false)
	if err != nil || at < from || at+86400 > until || f.UserID <= 0 || len(f.Ref) == 0 || len(f.Ref) > 160 || strings.TrimSpace(f.Ref) != f.Ref || strings.ContainsAny(f.Ref, "\x00\r\n") {
		return 0, ErrInvalid
	}
	switch f.Source {
	case "usage":
		if f.CostKind != "unknown" && f.CostKind != "agreed_allocation" && f.CostKind != "quote_estimate" {
			return 0, ErrInvalid
		}
		if f.CostMicro == nil {
			if !name(f.CostUnavailableReason) {
				return 0, ErrInvalid
			}
		} else if f.CostKind == "unknown" || f.CostUnavailableReason != "" {
			return 0, ErrInvalid
		}
	case "subscription":
		if f.CostKind != "no_cost" || f.CostMicro != nil && *f.CostMicro != 0 || f.CostUnavailableReason != "" {
			return 0, ErrInvalid
		}
	default:
		return 0, ErrInvalid
	}
	return at, nil
}

func (s *sum) add(f Fact) {
	s.count++
	if f.Source == "subscription" {
		s.subscription.Add(&s.subscription, big.NewInt(f.RevenueMicro))
		s.subscriptionCount++
		s.subscriptionPartial = s.subscriptionPartial || f.RevenueIncomplete
		s.subscriptionProvisional = s.subscriptionProvisional || f.RevenueProvisional
		return
	}
	s.usageCount++
	s.revenue.Add(&s.revenue, big.NewInt(f.RevenueMicro))
	s.partial = s.partial || f.RevenueIncomplete
	s.provisional = s.provisional || f.RevenueProvisional
	s.costProvisional = s.costProvisional || f.CostProvisional
	s.estimated = s.estimated || f.CostKind == "quote_estimate"
	if f.CostMicro == nil {
		s.unknown++
	} else {
		s.cost.Add(&s.cost, big.NewInt(*f.CostMicro))
	}
}

func known(s *sum) (int64, int64, int64, error) {
	if !s.revenue.IsInt64() || !s.subscription.IsInt64() || !s.cost.IsInt64() {
		return 0, 0, 0, ErrInvalid
	}
	return s.revenue.Int64(), s.subscription.Int64(), s.cost.Int64(), nil
}

// Aggregate maps source accounts to historical organizations before summing.
// It does not split a day, pro-rate monthly values, infer historical membership
// from names, calculate commission or turn a directory observation into approval.
func Aggregate(ctx context.Context, scope Scope, facts []Fact, h Histories) (Result, error) {
	from, until, err := scopeBounds(scope)
	if err != nil || h.Scope != scope || len(facts) > 500000 || len(h.Organizations) > 500 || len(h.Memberships) > 500 || len(h.Responsibilities) > 500 {
		return Result{}, ErrInvalid
	}
	orgs, members, assignments, err := indexHistories(h)
	if err != nil {
		return Result{}, err
	}
	type key struct{ org, agency, day string }
	rows := map[key]*sum{}
	type unresolvedKey struct{ day, reason string }
	unresolved := map[unresolvedKey]*sum{}
	seen := make(map[string]bool, len(facts))
	for n, f := range facts {
		if n%256 == 0 && ctx.Err() != nil {
			return Result{}, ctx.Err()
		}
		at, e := factDay(f, from, until)
		if e != nil || seen[f.Ref] {
			return Result{}, ErrInvalid
		}
		seen[f.Ref] = true
		member, ok := terms.At(members[f.UserID], at)
		reason := "membership_unavailable"
		if ok && member.Until >= at+86400 {
			reason = "responsibility_unavailable"
			assigned, found := terms.At(assignments[member.OrganizationID], at)
			if found && assigned.Until >= at+86400 {
				k := key{member.OrganizationID, assigned.AgencyID, f.Day}
				if rows[k] == nil {
					rows[k] = &sum{}
				}
				rows[k].add(f)
				continue
			}
		}
		k := unresolvedKey{f.Day, reason}
		if unresolved[k] == nil {
			unresolved[k] = &sum{}
		}
		unresolved[k].add(f)
	}
	out := Result{Rows: []OrganizationDay{}, Unassigned: []Unassigned{}}
	for k, s := range rows {
		revenue, subscription, cost, e := known(s)
		if e != nil {
			return Result{}, e
		}
		r := OrganizationDay{OrganizationID: k.org, Name: orgs[k.org], AgencyID: k.agency, Day: k.day,
			KnownRevenueMicro: revenue, KnownSubscriptionMicro: subscription, KnownCostMicro: cost, Facts: s.count, UnknownCostFacts: s.unknown,
			RevenueStatus: "unavailable", SubscriptionStatus: "unavailable", CostStatus: "not_applicable"}
		if s.usageCount > 0 && s.partial {
			r.RevenueStatus = "partial"
		} else if s.usageCount > 0 {
			r.RevenueStatus = "known"
			r.RevenueMicro = &revenue
			if s.provisional {
				r.RevenueStatus = "provisional"
			}
		}
		if s.subscriptionCount > 0 && s.subscriptionPartial {
			r.SubscriptionStatus = "partial"
		} else if s.subscriptionCount > 0 {
			r.SubscriptionStatus = "known"
			r.SubscriptionMicro = &subscription
			if s.subscriptionProvisional {
				r.SubscriptionStatus = "provisional"
			}
		}
		if s.unknown > 0 {
			r.CostStatus = "pending"
		} else if s.usageCount > 0 {
			r.CostStatus = "allocated"
			r.CostMicro = &cost
			if s.estimated {
				r.CostStatus = "estimated"
			}
			if s.costProvisional {
				r.CostStatus = "provisional"
			}
		}
		out.Rows = append(out.Rows, r)
	}
	for k, s := range unresolved {
		revenue, subscription, cost, e := known(s)
		if e != nil {
			return Result{}, e
		}
		out.Unassigned = append(out.Unassigned, Unassigned{k.day, k.reason, revenue, subscription, cost, s.count, s.unknown})
	}
	slices.SortFunc(out.Rows, func(a, b OrganizationDay) int {
		if n := strings.Compare(a.OrganizationID, b.OrganizationID); n != 0 {
			return n
		}
		return strings.Compare(a.Day, b.Day)
	})
	slices.SortFunc(out.Unassigned, func(a, b Unassigned) int {
		if n := strings.Compare(a.Day, b.Day); n != 0 {
			return n
		}
		return strings.Compare(a.Reason, b.Reason)
	})
	if ctx.Err() != nil {
		return Result{}, ctx.Err()
	}
	return out, nil
}

// indexHistories validates the approved histories and keys them by identity.
func indexHistories(h Histories) (map[string]string, map[int64][]terms.Interval, map[string][]terms.Interval, error) {
	orgs := map[string]string{}
	for _, org := range h.Organizations {
		if !terms.ID(org.ID) || !name(org.Name) || orgs[org.ID] != "" {
			return nil, nil, nil, ErrInvalid
		}
		orgs[org.ID] = org.Name
	}
	members := map[int64][]terms.Interval{}
	for _, m := range h.Memberships {
		if m.UserID <= 0 {
			return nil, nil, nil, ErrInvalid
		}
		if _, exists := members[m.UserID]; exists {
			return nil, nil, nil, ErrInvalid
		}
		in, e := terms.Normalize(terms.Membership, m.Intervals)
		if e != nil {
			return nil, nil, nil, ErrInvalid
		}
		for _, i := range in {
			if orgs[i.OrganizationID] == "" {
				return nil, nil, nil, ErrInvalid
			}
		}
		members[m.UserID] = in
	}
	assignments := map[string][]terms.Interval{}
	for _, r := range h.Responsibilities {
		if orgs[r.OrganizationID] == "" {
			return nil, nil, nil, ErrInvalid
		}
		if _, exists := assignments[r.OrganizationID]; exists {
			return nil, nil, nil, ErrInvalid
		}
		in, e := terms.Normalize(terms.Assignment, r.Intervals)
		if e != nil {
			return nil, nil, nil, ErrInvalid
		}
		assignments[r.OrganizationID] = in
	}
	return orgs, members, assignments, nil
}
