package portal

import (
	"math/big"
	"strconv"
)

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
