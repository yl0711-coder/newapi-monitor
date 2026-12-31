package margin

import (
	"errors"
	"fmt"
	"math/big"
	"sort"
)

type CommissionBasis string

const (
	BeforeSharedCosts CommissionBasis = "before_shared_costs"
	AfterSharedCosts  CommissionBasis = "after_shared_costs"
)

// CustomerProfit is ONE customer's full-period net business profit, including
// all its groups/accounts, not one request or one profitable group. For an
// agency transfer, the caller must select that agency's actual responsibility
// period, not offset it with another agency's period. Membership and a uniform
// effective rate for this preview period remain caller prerequisites.
type CustomerProfit struct {
	CustomerID       string
	ProfitMicroUnits int64
	// nil means unknown/unallocated, not zero. The rule never invents a
	// customer allocation of infrastructure or other common expenses.
	SharedCostMicroUnits *int64
}

type CustomerCommission struct {
	CustomerID               string
	BasisProfitMicroUnits    int64
	CommissionCents          int64
	RetainedProfitMicroUnits int64
}

type CommissionPreview struct {
	Currency                 Currency
	Basis                    CommissionBasis
	RateBPS                  int64
	Customers                []CustomerCommission
	BasisProfitMicroUnits    int64
	CommissionCents          int64
	RetainedProfitMicroUnits int64
}

// PreviewCommission is a calculation, NOT approval of a payable. The confirmed
// business rule is customer-positive-only: losing customers do not offset
// another customer's commission. The two expense bases remain alternatives.
func PreviewCommission(currency Currency, basis CommissionBasis, rateBPS int64, customers []CustomerProfit) (CommissionPreview, error) {
	if err := currency.validate(); err != nil {
		return CommissionPreview{}, err
	}
	if basis != BeforeSharedCosts && basis != AfterSharedCosts {
		return CommissionPreview{}, errors.New("explicit commission basis required")
	}
	if rateBPS < 0 || rateBPS > 10_000 {
		return CommissionPreview{}, errors.New("rate must be between 0 and 10000 basis points")
	}
	out := CommissionPreview{Currency: currency, Basis: basis, RateBPS: rateBPS}
	seen := make(map[string]bool)
	// Sum signed customer results without intermediate int64 overflow. A
	// refund/losing customer may bring a large total back into range; input
	// ordering must not decide whether the same preview succeeds.
	totalProfit, totalCents, totalRetained := new(big.Int), new(big.Int), new(big.Int)
	for _, customer := range customers {
		if !validKey(customer.CustomerID) || seen[customer.CustomerID] {
			return CommissionPreview{}, errors.New("each customer must appear exactly once per preview")
		}
		seen[customer.CustomerID] = true
		profit := customer.ProfitMicroUnits
		if basis == AfterSharedCosts {
			if customer.SharedCostMicroUnits == nil {
				return CommissionPreview{}, fmt.Errorf("shared cost allocation unknown for %s", customer.CustomerID)
			}
			if *customer.SharedCostMicroUnits < 0 {
				return CommissionPreview{}, errors.New("negative shared expense requires an explicit adjustment policy")
			}
			var err error
			profit, err = subtract(profit, *customer.SharedCostMicroUnits)
			if err != nil {
				return CommissionPreview{}, err
			}
		}
		cents := int64(0)
		if profit > 0 {
			// Round half up once per customer to the payout currency's cent.
			n := new(big.Int).Mul(big.NewInt(profit), big.NewInt(rateBPS))
			d := big.NewInt(10_000 * MicroPerCent)
			q, r := new(big.Int), new(big.Int)
			q.QuoRem(n, d, r)
			if new(big.Int).Lsh(r, 1).Cmp(d) >= 0 {
				q.Add(q, big.NewInt(1))
			}
			var err error
			cents, err = exactInt64(q)
			if err != nil {
				return CommissionPreview{}, err
			}
		}
		// Keep internal precision. A very small profit rounded up to a cent
		// can leave a tiny negative retained profit; do not silently erase it.
		retained, err := exactInt64(new(big.Int).Sub(big.NewInt(profit), new(big.Int).Mul(big.NewInt(cents), big.NewInt(MicroPerCent))))
		if err != nil {
			return CommissionPreview{}, err
		}
		totalProfit.Add(totalProfit, big.NewInt(profit))
		totalCents.Add(totalCents, big.NewInt(cents))
		totalRetained.Add(totalRetained, big.NewInt(retained))
		out.Customers = append(out.Customers, CustomerCommission{customer.CustomerID, profit, cents, retained})
	}
	var err error
	out.BasisProfitMicroUnits, err = exactInt64(totalProfit)
	if err != nil {
		return CommissionPreview{}, err
	}
	out.CommissionCents, err = exactInt64(totalCents)
	if err != nil {
		return CommissionPreview{}, err
	}
	out.RetainedProfitMicroUnits, err = exactInt64(totalRetained)
	if err != nil {
		return CommissionPreview{}, err
	}
	sort.Slice(out.Customers, func(i, j int) bool { return out.Customers[i].CustomerID < out.Customers[j].CustomerID })
	return out, nil
}
