package monitor

import "math/big"

// VerifiedUSD is the subtotal of current, verified members. It is nil when
// none are verified. The exact quota sum is retained for the day's comparison.
type CustomerHealthCompanyBalance struct {
	State           string   `json:"state"`
	VerifiedMembers int      `json:"verified_members"`
	Members         int      `json:"members"`
	VerifiedUSD     *float64 `json:"verified_usd"`
	TodayComparison string   `json:"today_comparison"`
	TodayReason     string   `json:"today_reason"`
	Earliest        int64    `json:"earliest_balance_ts"`
	quota           big.Int
}

func customerCompanyBalance(members []CustomerHealthMember) CustomerHealthCompanyBalance {
	result := CustomerHealthCompanyBalance{State: "no_members", TodayComparison: "unknown", TodayReason: "成员余额未核全"}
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
			if result.Earliest == 0 || b.CapturedAt < result.Earliest {
				result.Earliest = b.CapturedAt
			}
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

func customerDailyMedian(p CustomerHealthSpendPattern) *big.Rat {
	if p.DayType == "weekend" {
		return p.Weekend.Full.medianQuota
	}
	return p.Weekday.Full.medianQuota
}
func (b *CustomerHealthCompanyBalance) compareDailySpend(pattern CustomerHealthSpendPattern) {
	if b.State != "daily_spend_unknown" {
		return
	}
	median := customerDailyMedian(pattern)
	if median == nil || median.Sign() <= 0 {
		return
	}
	b.State = "sufficient"
	// 只影响页面的半日余额提示，保留原始额度供今日比较和独立预警使用。
	twice := new(big.Int).Lsh(&b.quota, 1)
	if new(big.Rat).SetInt(twice).Cmp(median) < 0 {
		b.State = "low"
	}
}

// Compare only the exact net amount that won selection for the main row.
// The daily median, 15-minute pattern and email rule use other cutoffs.
func (row *CustomerHealthRow) compareToday(today, target, now int64) {
	b := &row.CompanyBalance
	if row.MonthlyCard {
		b.State, b.TodayComparison, b.TodayReason = "monthly_card", "not_applicable", "月卡用户"
		return
	}
	b.TodayComparison = "unknown"
	switch {
	case b.Members == 0 || b.VerifiedMembers != b.Members:
		b.TodayReason = "成员余额缺失或过期"
	case today <= 0 || b.Earliest < today || b.Earliest > now || now >= today+86400 || now-b.Earliest > 3*customerBalanceInterval:
		b.TodayReason = "余额时点不可比"
	case row.SpendState != customerHealthSpendSampled || row.TodaySpendUSD == nil || row.spendQuota == nil:
		b.TodayReason = "今日扣费或退款金额不完整"
	case row.SpendFromTs != today || row.SpendThroughTs <= today || row.SpendThroughTs < target || row.SpendThroughTs > now:
		b.TodayReason = "今日金额覆盖不足"
	case row.spendQuota.Sign() <= 0:
		b.TodayComparison = "not_below"
		b.TodayReason = "今日已用为零"
		if row.spendQuota.Sign() < 0 {
			b.TodayReason = "今日净退款"
		}
	case b.quota.Cmp(row.spendQuota) < 0:
		b.TodayComparison = "below"
		b.TodayReason = "余额低于今日已用"
	default:
		b.TodayComparison = "not_below"
		b.TodayReason = "余额未低于今日已用"
	}
}
