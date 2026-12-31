//go:build unix

package recon

import (
	"context"
	"math/big"
	"slices"
	"strings"
)

// MonthlyReview is an INTERNAL candidate list, not an agency roster. Recon
// customer IDs are labels at computation time, not proof of responsibility.
// Even an unambiguous row needs Monitor history and separate disclosure rights.
type MonthlyReview struct {
	ReceiptID, SiteID, SourceEpoch, Month, Basis string
	Sequence, ComputedAt                         int64
	Customers                                    []CustomerReview
	Unassigned                                   Revenue
	Total                                        Revenue
	Evidence                                     *ReviewEvidence
}

// ReviewEvidence retains observed coverage and actual bill progress for the
// internal reviewer. A fixed CSV has none: its month end is not a watermark.
// It intentionally omits supplier procurement amounts and raw audit objects.
type ReviewEvidence struct {
	Coverage                                         Coverage
	BillProgress                                     []BillProgress
	EvidenceGapCount                                 int
	UsageFinal, ActualBillsComplete, CostsAttributed bool
	SourceLimitations, StrictReasons                 []string
}

// Revenue records CNY in signed millionths. Usage already nets refunds and
// includes consumed gifts. Never add subscription revenue to it implicitly.
type Revenue struct {
	UsageMicro, SubscriptionMicro int64
	UsageRows, SubscriptionRows   int
}

// CustomerReview intentionally carries no channel, provider or procurement
// amounts. A source ambiguity requires review; it is never resolved by name.
type CustomerReview struct {
	SourceID, Name string
	Accounts       int
	Ambiguous      bool
	Revenue
	CostReview CostReview
}

// CostReview counts usage rows, including zero-value estimates and unknowns.
// Agreed allocation is not proof of strict cost readiness or agency entitlement.
type CostReview struct {
	AllocatedRows, EstimatedRows, UnknownRows, AccountsWithEvidenceGaps int
}

type revenueSum struct {
	usage, subscription         big.Int
	usageRows, subscriptionRows int
}

func (s *revenueSum) add(r Row) {
	if r.Source == "usage" {
		s.usage.Add(&s.usage, big.NewInt(r.RevenueMicro))
		s.usageRows++
	} else {
		s.subscription.Add(&s.subscription, big.NewInt(r.RevenueMicro))
		s.subscriptionRows++
	}
}

func (s *revenueSum) result() (Revenue, error) {
	u, err := checked(&s.usage)
	if err != nil {
		return Revenue{}, err
	}
	sub, err := checked(&s.subscription)
	if err != nil {
		return Revenue{}, err
	}
	return Revenue{u, sub, s.usageRows, s.subscriptionRows}, nil
}

// ReviewMonth reopens and verifies one private receipt against the separately
// supplied permit. Call from the internal review job, never from a portal GET.
func (a *Archive) ReviewMonth(ctx context.Context, p Permit, receiptID string) (MonthlyReview, error) {
	r, b, err := a.Read(ctx, receiptID)
	if err != nil {
		return MonthlyReview{}, err
	}
	if r.Permit != p {
		return MonthlyReview{}, ErrInvalid
	}
	return reviewMonth(ctx, r.ID, b)
}

func reviewMonth(ctx context.Context, id string, b Batch) (MonthlyReview, error) {
	type group struct {
		CustomerReview
		sum revenueSum
	}
	// Count only memberships seen in actual facts. Audit-only trace entries
	// are not consumption; additional labels are an ambiguity signal.
	multiple := make(map[int64]bool)
	gaps := make(map[int64]bool)
	for _, u := range b.Users {
		if len(u.CustomerIDs) > 1 {
			multiple[u.ID] = true
		}
		gaps[u.ID] = len(u.EvidenceGaps) > 0
	}
	type membership struct {
		id   string
		user int64
	}
	seen := make(map[membership]bool)
	groups := make(map[string]*group)
	var unassigned, total revenueSum
	for _, row := range b.Rows {
		if err := ctx.Err(); err != nil {
			return MonthlyReview{}, err
		}
		if row.UserID == 0 { // company-only controls
			continue
		}
		total.add(row)
		if strings.TrimSpace(row.CustomerID) == "" {
			unassigned.add(row)
			continue
		}
		g := groups[row.CustomerID]
		if g == nil {
			g = &group{CustomerReview: CustomerReview{SourceID: row.CustomerID, Name: row.CustomerName}}
			groups[row.CustomerID] = g
		}
		if g.Name != row.CustomerName || !text(g.Name, 1024) || !text(g.SourceID, 1024) {
			g.Name, g.Ambiguous = "", true
		}
		g.sum.add(row)
		if row.Source == "usage" {
			switch row.Kind {
			case "agreed_allocation":
				g.CostReview.AllocatedRows++
			case "quote_estimate":
				g.CostReview.EstimatedRows++
			case "unknown":
				g.CostReview.UnknownRows++
			}
		}
		key := membership{row.CustomerID, row.UserID}
		if !seen[key] {
			seen[key] = true
			g.Accounts++
			g.Ambiguous = g.Ambiguous || multiple[row.UserID]
			if gaps[row.UserID] {
				g.CostReview.AccountsWithEvidenceGaps++
			}
		}
	}
	out := MonthlyReview{ReceiptID: id, SiteID: b.SiteID, SourceEpoch: b.SourceEpoch, Month: b.Month,
		Basis: b.Basis, Sequence: b.Sequence, ComputedAt: b.ComputedAt}
	if q := b.Quality; q != nil {
		out.Evidence = &ReviewEvidence{Coverage: q.Coverage, BillProgress: slices.Clone(q.BillProgress),
			EvidenceGapCount: len(q.EvidenceGaps), UsageFinal: b.UsageFinal, ActualBillsComplete: b.ActualBillsComplete,
			CostsAttributed: b.CostsAttributed, SourceLimitations: slices.Clone(q.SourceLimitations), StrictReasons: slices.Clone(q.StrictReasons)}
		out.Evidence.Coverage.Missing = slices.Clone(q.Coverage.Missing)
	}
	var err error
	if out.Unassigned, err = unassigned.result(); err != nil {
		return MonthlyReview{}, err
	}
	if out.Total, err = total.result(); err != nil {
		return MonthlyReview{}, err
	}
	for _, g := range groups {
		if g.Revenue, err = g.sum.result(); err != nil {
			return MonthlyReview{}, err
		}
		out.Customers = append(out.Customers, g.CustomerReview)
	}
	slices.SortFunc(out.Customers, func(a, b CustomerReview) int { return strings.Compare(a.SourceID, b.SourceID) })
	if err := ctx.Err(); err != nil {
		return MonthlyReview{}, err
	}
	return out, nil
}
