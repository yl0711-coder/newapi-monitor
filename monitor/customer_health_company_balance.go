package monitor

import "math/big"

// VerifiedUSD is the subtotal of current, verified members. It is nil when
// none are verified. The exact quota sum is retained for the day's comparison.
type CustomerHealthCompanyBalance struct {
	State           string   `json:"state"`
	VerifiedMembers int      `json:"verified_members"`
	Members         int      `json:"members"`
	VerifiedUSD     *float64 `json:"verified_usd"`
	quota           big.Int
}

func customerCompanyBalance(members []CustomerHealthMember) CustomerHealthCompanyBalance {
	result := CustomerHealthCompanyBalance{State: "no_members"}
	seen := make(map[int64]bool, len(members))
	missingAccounts := 0
	for _, m := range members {
		if m.UserID <= 0 || seen[m.UserID] {
			continue
		}
		seen[m.UserID] = true
		result.Members++
		b := m.Balance
		switch {
		case b.State == "not_found":
			missingAccounts++
		case b.State == "current" && b.Quota != nil && b.CapturedAt > 0:
			result.quota.Add(&result.quota, big.NewInt(*b.Quota))
			result.VerifiedMembers++
		}
	}
	if result.Members == missingAccounts {
		return result
	}
	result.State = "partial"
	if result.VerifiedMembers > 0 {
		usd, _ := new(big.Rat).SetFrac(&result.quota, big.NewInt(quotaPerUSD)).Float64()
		result.VerifiedUSD = &usd
	}
	if result.VerifiedMembers == result.Members {
		result.State = "daily_spend_unknown"
	}
	return result
}

func (b *CustomerHealthCompanyBalance) compareDailySpend(pattern CustomerHealthSpendPattern) {
	if b.State != "daily_spend_unknown" {
		return
	}
	median := pattern.Weekday.Full.medianQuota
	if pattern.DayType == "weekend" {
		median = pattern.Weekend.Full.medianQuota
	}
	if median == nil || median.Sign() <= 0 {
		return
	}
	b.State = "sufficient"
	if new(big.Rat).SetInt(&b.quota).Cmp(median) <= 0 {
		b.State = "low"
	}
}
