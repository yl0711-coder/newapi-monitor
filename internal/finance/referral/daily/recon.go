package daily

import (
	"context"
	"strconv"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

// AggregateRecon projects a verified source companion into organization/day
// facts with an EXPLICIT cost basis. It does not validate approval, read a
// database, adopt a version, distribute monthly remainders or publish results.
func AggregateRecon(ctx context.Context, b recon.DailyBatch, h Histories, basis string) (Result, error) {
	if basis != "before_company_adjustments" && basis != "after_company_adjustments" || b.Monthly.Basis != "current-calculation" || len(b.SHA256) != 64 {
		return Result{}, ErrInvalid
	}
	scope := Scope{b.Monthly.SiteID, b.Monthly.SourceEpoch, b.Monthly.Month}
	facts := make([]Fact, 0, len(b.Rows))
	for n, row := range b.Rows {
		cost := row.BeforeMicro
		if basis == "after_company_adjustments" {
			cost = row.AfterMicro
		}
		f := Fact{Ref: b.SHA256 + ":" + strconv.Itoa(n+1), Day: row.Day, Source: row.Identity.Source,
			CostKind: row.Identity.Kind, UserID: row.Identity.UserID, RevenueMicro: row.RevenueMicro, CostMicro: cost}
		switch row.RevenueStatus {
		case "covered":
		case "provisional":
			f.RevenueProvisional = true
		case "partial":
			f.RevenueIncomplete = true
		default:
			return Result{}, ErrInvalid
		}
		switch row.CostStatus {
		case "allocated", "estimated", "not_applicable":
		case "provisional":
			f.CostProvisional = true
		case "pending":
			// A numeric provisional source value never becomes a known cost
			// merely because it was sufficient for an internal month control.
			f.CostMicro = nil
		default:
			return Result{}, ErrInvalid
		}
		if f.Source == "usage" && f.CostMicro == nil {
			f.CostUnavailableReason = "daily_cost_unavailable"
		}
		facts = append(facts, f)
	}
	return Aggregate(ctx, scope, facts, h)
}
