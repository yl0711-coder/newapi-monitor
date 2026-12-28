package portal

import (
	"math/big"
	"strconv"
	"time"
)

// validTotal applies the same checks as validMonthly to an added-up month.
func validTotal(v MonthTotal) bool {
	if m, e := time.Parse("2006-01", v.Month); e != nil || m.Format("2006-01") != v.Month {
		return false
	}
	if v.Basis != "fixed-close" && v.Basis != "current-calculation" || !validAsOf(v.Basis, v.AsOf, v.Month) || v.Customers < 1 || v.Pending < 0 || v.Pending > v.Customers {
		return false
	}
	if v.AmountsOnly && (v.EstimateFen != "0" || v.Pending != 0) {
		return false
	}
	if v.RevenueMicro == nil {
		zero := "0"
		return v.CostMicro == nil && v.ProfitMicro == nil && validMonthly(&MonthlyStatement{RevenueMicro: zero}, &v.EstimateFen)
	}
	return validMonthly(&MonthlyStatement{RevenueMicro: *v.RevenueMicro, CostMicro: v.CostMicro, ProfitMicro: v.ProfitMicro}, &v.EstimateFen)
}

// validMonthly checks only what the summary itself states: exact integers, a
// balanced profit and no negative share. Monitor verifies the commission rule
// before an amount is stored; repeating it here would require disclosing it.
func validMonthly(v *MonthlyStatement, estimate *string) bool {
	if v == nil || (v.CostMicro == nil) != (v.ProfitMicro == nil) {
		return false
	}
	integer := func(s string) (*big.Int, bool) {
		n, e := strconv.ParseInt(s, 10, 64)
		return big.NewInt(n), e == nil && strconv.FormatInt(n, 10) == s
	}
	revenue, ok := integer(v.RevenueMicro)
	if !ok {
		return false
	}
	if v.CostMicro != nil {
		cost, costOK := integer(*v.CostMicro)
		profit, profitOK := integer(*v.ProfitMicro)
		if !costOK || !profitOK || new(big.Int).Sub(revenue, cost).Cmp(profit) != 0 {
			return false
		}
	}
	if estimate == nil {
		return true
	}
	fen, ok := integer(*estimate)
	return ok && fen.Sign() >= 0
}

// A fixed CSV has no observed computation time. A current calculation must
// retain its actual canonical timestamp, never its month end as a substitute.
func validAsOf(basis, asOf, in string) bool {
	if basis == "fixed-close" {
		return asOf == ""
	}
	n, e := strconv.ParseInt(asOf, 10, 64)
	if e != nil || strconv.FormatInt(n, 10) != asOf || n <= 0 || n > 253402300799 {
		return false
	}
	month, e := time.Parse("2006-01", in)
	if e != nil {
		return false
	}
	from := time.Date(month.Year(), month.Month(), 1, 0, 0, 0, 0, time.FixedZone("CST", 8*3600))
	return n >= from.Unix()
}
