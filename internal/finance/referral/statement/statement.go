// Package statement defines the explicitly disclosed monthly financial view.
// It contains no source accounts, procurement records or authorization material.
package statement

import (
	"strconv"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/margin"
)

type View struct {
	RevenueMicro string  `json:"revenue_micro"`
	CostMicro    *string `json:"cost_micro"`
	ProfitMicro  *string `json:"profit_micro"`
	CostStatus   string  `json:"cost_status"`
	CostBasis    string  `json:"cost_basis"`
	Method       string  `json:"method"`
	RateBPS      string  `json:"rate_bps"`
}

func Integer(s string) (int64, bool) {
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil && strconv.FormatInt(n, 10) == s
}

// Valid checks the public money bridge and expected commission independently
// of display formatting. Missing cost/profit is never interpreted as zero.
func Valid(v *View, estimate *string) bool {
	if v == nil || v.CostBasis != "before_company_adjustments" && v.CostBasis != "after_company_adjustments" || v.Method != "profit" && v.Method != "revenue" {
		return false
	}
	revenue, ok := Integer(v.RevenueMicro)
	if !ok {
		return false
	}
	if v.Method == "revenue" && revenue < 0 {
		return false
	} // Refund-clawback policy is not silently invented.
	rate, ok := Integer(v.RateBPS)
	if !ok || rate < 0 || rate > 10000 {
		return false
	}
	base := revenue
	if v.CostStatus == "pending" {
		if v.CostMicro != nil || v.ProfitMicro != nil {
			return false
		}
		if v.Method == "profit" {
			return estimate == nil
		}
	} else {
		if v.CostStatus != "allocated" && v.CostStatus != "estimated" || v.CostMicro == nil || v.ProfitMicro == nil {
			return false
		}
		cost, costOK := Integer(*v.CostMicro)
		profit, profitOK := Integer(*v.ProfitMicro)
		if !costOK || !profitOK {
			return false
		}
		// Signed subtraction may overflow even when all inputs fit int64.
		if cost > 0 && revenue < -9223372036854775808+cost || cost < 0 && revenue > 9223372036854775807+cost || revenue-cost != profit {
			return false
		}
		if v.Method == "profit" {
			base = profit
		}
	}
	if estimate == nil {
		return false
	}
	fen, ok := Integer(*estimate)
	if !ok || fen < 0 {
		return false
	}
	preview, err := margin.PreviewCommission(margin.CNY, margin.BeforeSharedCosts, rate, []margin.CustomerProfit{{CustomerID: "monthly", ProfitMicroUnits: base}})
	return err == nil && preview.CommissionCents == fen
}
