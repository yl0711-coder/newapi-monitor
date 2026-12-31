// Package margin contains Finance's deterministic, source-independent rules.
// It does not authorize access, collect facts or confirm payable statements.
package margin

import (
	"errors"
	"fmt"
	"math/big"
	"strings"
)

// Currency is explicit: identical numeric quota conversions do not make CNY USD.
type Currency string

const (
	CNY          Currency = "CNY"
	USD          Currency = "USD"
	MicroPerUnit int64    = 1_000_000
	MicroPerCent int64    = 10_000
)

func (c Currency) validate() error {
	if c != CNY && c != USD {
		return fmt.Errorf("unsupported or missing currency %q", c)
	}
	return nil
}

// ConvertMoney converts already-denominated micro-currency with an exact,
// positive FX ratio. It does not interpret quota, gift balances or recharge
// discounts. Same-currency conversions must be identity, preventing an exchange
// step from silently applying another paid/credit discount. Refunds round
// symmetrically (half away from zero) at the micro-unit boundary.
func ConvertMoney(amount MicroMoney, target Currency, numerator, denominator int64) (MicroMoney, error) {
	if err := amount.Currency.validate(); err != nil {
		return MicroMoney{}, err
	}
	if err := target.validate(); err != nil {
		return MicroMoney{}, err
	}
	if numerator <= 0 || denominator <= 0 || (amount.Currency == target && numerator != denominator) {
		return MicroMoney{}, errors.New("explicit positive FX ratio or same-currency identity required")
	}
	n := new(big.Int).Mul(big.NewInt(amount.Units), big.NewInt(numerator))
	sign := n.Sign()
	n.Abs(n)
	q, r := new(big.Int), new(big.Int)
	d := big.NewInt(denominator)
	q.QuoRem(n, d, r)
	if new(big.Int).Lsh(r, 1).Cmp(d) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	if sign < 0 {
		q.Neg(q)
	}
	units, err := exactInt64(q)
	if err != nil {
		return MicroMoney{}, err
	}
	return MicroMoney{Currency: target, Units: units}, nil
}

// MicroMoney is exactly one millionth of Currency, not quota or display cents.
// Unknown money must be represented separately, never as Units == 0.
type MicroMoney struct {
	Currency Currency
	Units    int64
}

func exactInt64(n *big.Int) (int64, error) {
	if !n.IsInt64() {
		return 0, errors.New("finance amount exceeds int64 range")
	}
	return n.Int64(), nil
}

func subtract(a, b int64) (int64, error) {
	return exactInt64(new(big.Int).Sub(big.NewInt(a), big.NewInt(b)))
}

func validKey(key string) bool { return key != "" && strings.TrimSpace(key) == key }
