package monitor

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"
)

type CustomerHealthMoneyDate struct {
	Date           string   `json:"date"`
	DayTs          int64    `json:"day_ts"`
	ThroughTs      int64    `json:"through_ts"`
	State          string   `json:"state"`
	SpendUSD       *float64 `json:"spend_usd"`
	RefundUSD      *float64 `json:"refund_usd"`
	NetUSD         *float64 `json:"net_usd"`
	FullSpecial    string   `json:"full_special,omitempty"`
	SameSpecial    string   `json:"same_special,omitempty"`
	Charged        bool     `json:"charged"`
	SameTimeNetUSD *float64 `json:"same_time_net_usd"`
}
type CustomerHealthMoneyStats struct {
	medianQuota *big.Rat // Exact median of complete days, including half-quota midpoints.
	N           int      `json:"n"`
	MedianUSD   *float64 `json:"median_usd"`
	P25USD      *float64 `json:"p25_usd"`
	P75USD      *float64 `json:"p75_usd"`
}
type CustomerHealthMoneyPeriod struct {
	Full     CustomerHealthMoneyStats `json:"full"`
	SameTime CustomerHealthMoneyStats `json:"same_time"`
}
type CustomerHealthMoneyCompare struct {
	Date      string   `json:"date"`
	NetUSD    *float64 `json:"net_usd"`
	DeltaUSD  *float64 `json:"delta_usd"`
	ChangePct *float64 `json:"change_pct"`
	Reason    string   `json:"reason"`
}
type CustomerHealthSpendPattern struct {
	Decision              string                     `json:"decision"`
	Profile               string                     `json:"profile"`
	ActiveDays            int                        `json:"active_days"`
	ActiveMedian          *float64                   `json:"active_median_usd"`
	MAD                   *float64                   `json:"mad_usd"`
	Observation           string                     `json:"observation,omitempty"`
	WithoutWeekLower      *float64                   `json:"without_week_lower_usd,omitempty"`
	Days                  []CustomerHealthMoneyDate  `json:"days"`
	CutoffTs              int64                      `json:"cutoff_ts"`
	AsOfTs                int64                      `json:"as_of_ts"`
	DayType               string                     `json:"day_type"`
	Weekday               CustomerHealthMoneyPeriod  `json:"weekday"`
	Weekend               CustomerHealthMoneyPeriod  `json:"weekend"`
	TodayUSD              *float64                   `json:"today_usd"`
	TypicalUSD            *float64                   `json:"typical_usd"`
	LowerUSD              *float64                   `json:"lower_usd"`
	ReferenceDates        []string                   `json:"reference_dates"`
	Yesterday             CustomerHealthMoneyCompare `json:"yesterday"`
	LastWeek              CustomerHealthMoneyCompare `json:"last_week"`
	Low                   bool                       `json:"low"`
	Reason                string                     `json:"reason"`
	Summary               string                     `json:"summary"`
	MembershipFingerprint string                     `json:"membership_fingerprint"`
}

type customerMoneyAggregate struct {
	Gid, UID, DayTs, ThroughTs, OffsetTs int64
	Spend, Refund, SameSpend, SameRefund int64
	UnknownQuota, SameUnknownQuota       int64
}

func (m *Monitor) attachCustomerHealthMoney(ctx context.Context, rows []CustomerHealthRow, today, target int64, now time.Time) {
	ids := customerHealthRowUserIDs(rows)
	if len(ids) == 0 {
		for i := range rows {
			rows[i].CompanyBalance.State = "no_members"
		}
		return
	}
	// Keep the balance and trend reads independent. Neither one needs a source connection.
	var balances []CustomerHealthBalance
	balanceErr := m.storeDB.WithContext(ctx).Where("user_id IN ?", ids).Find(&balances).Error
	byID := make(map[int64]CustomerHealthBalance, len(balances))
	for _, b := range balances {
		byID[b.UserID] = b
	}
	for i := range rows {
		for j := range rows[i].Members {
			member := &rows[i].Members[j]
			b := byID[member.UserID]
			if balanceErr != nil {
				b.State = "failed"
			}
			member.Balance = customerBalanceView(b, now.Unix())
		}
		rows[i].CompanyBalance = customerCompanyBalance(rows[i].Members)
	}
	if today <= 0 {
		return
	}
	var aggregates []customerMoneyAggregate
	err := m.storeDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		aggregates, err = queryCustomerMoney(tx, rows, today, target)
		return err
	})
	byCompany := map[int64]map[int64]customerMoneyAggregate{}
	memberNet := map[int64]int64{}
	unknownMembers := map[int64]bool{}
	for _, a := range aggregates {
		if a.UID != 0 {
			if a.UnknownQuota > 0 {
				unknownMembers[a.UID] = true
			} else {
				memberNet[a.UID] = a.Spend - a.Refund
			}
			continue
		}
		if byCompany[a.Gid] == nil {
			byCompany[a.Gid] = map[int64]customerMoneyAggregate{}
		}
		byCompany[a.Gid][a.DayTs] = a
	}
	for i := range rows {
		row := &rows[i]
		days := byCompany[row.GroupID]
		current := days[today]
		actual := current.ThroughTs
		for j := range row.Members {
			member := &row.Members[j]
			if unknownMembers[member.UserID] && actual < row.SpendThroughTs {
				member.TodaySpendUSD = nil
				row.spendQuota = nil
				row.TodaySpendUSD, row.SpendState, row.SpendNote = nil, customerHealthSpendPartial, "成员扣费或退款额度缺失。"
			}
		}
		if err == nil && actual > today && actual >= row.SpendThroughTs {
			row.SpendFromTs, row.SpendThroughTs = today, actual
			applyCustomerHealthSpend(row, memberNet, customerHealthSpendSampled, "客户维护成员金额已连续核对至 "+time.Unix(actual, 0).In(cstLocation).Format("2006-01-02 15:04")+"（北京时间），已扣退款。")
		}
		row.SpendPattern = customerMoneyPattern(*row, today, target, days)
		if err != nil {
			row.SpendPattern = CustomerHealthSpendPattern{Decision: "unknown", Reason: "金额历史本地读取失败"}
			row.SpendPattern.Summary = row.SpendPattern.Reason
		} else {
			row.CompanyBalance.compareDailySpend(row.SpendPattern)
		}
		row.compareToday(today, target, now.Unix())
	}
}

// Aggregate the exact same fixed membership used by the report. A day prefix
// is the shortest certificate among all its members, including missing members.
func queryCustomerMoney(tx *gorm.DB, companies []CustomerHealthRow, today, target int64) ([]customerMoneyAggregate, error) {
	values := []string{}
	args := []any{today}
	for _, company := range companies {
		for _, id := range customerHealthMemberIDs(company.Members) {
			values = append(values, "(?,?)")
			args = append(args, id, company.GroupID)
		}
	}
	if len(values) == 0 {
		return nil, nil
	}
	args = append(args, customerMoneyVersion, max(int64(0), target-target%customerMoneyStep-today), today, today)
	var rows []customerMoneyAggregate
	err := tx.Raw(`WITH RECURSIVE dates(day_ts,age) AS (SELECT ?,0 UNION ALL SELECT day_ts-86400,age+1 FROM dates WHERE age<13),
 members(uid,gid) AS (VALUES `+strings.Join(values, ",")+`),
 prefixes AS MATERIALIZED (SELECT m.gid,d.day_ts,MIN(CASE WHEN p.version=? AND p.through_ts BETWEEN d.day_ts AND d.day_ts+86400
 AND p.through_ts%900=0 THEN p.through_ts ELSE d.day_ts END) AS through_ts
 FROM members m CROSS JOIN dates d LEFT JOIN customer_health_money_days p ON p.user_id=m.uid AND p.day_ts=d.day_ts GROUP BY m.gid,d.day_ts),
 limits AS (SELECT gid,MIN(?,through_ts-day_ts) AS offset_ts FROM prefixes WHERE day_ts=?)
 SELECT p.gid,0 AS uid,p.day_ts,p.through_ts,l.offset_ts,
 COALESCE(SUM(b.spend_quota),0) AS spend,COALESCE(SUM(b.refund_quota),0) AS refund,
 COALESCE(SUM(CASE WHEN b.bucket_ts<p.day_ts+l.offset_ts THEN b.spend_quota END),0) AS same_spend,
 COALESCE(SUM(CASE WHEN b.bucket_ts<p.day_ts+l.offset_ts THEN b.refund_quota END),0) AS same_refund,
 COALESCE(SUM(CASE WHEN b.needs_check THEN 1 ELSE b.unknown_quota END),0) AS unknown_quota,
 COALESCE(SUM(CASE WHEN b.bucket_ts<p.day_ts+l.offset_ts THEN CASE WHEN b.needs_check THEN 1 ELSE b.unknown_quota END END),0) AS same_unknown_quota
 FROM prefixes p JOIN limits l ON l.gid=p.gid JOIN members m ON m.gid=p.gid
 LEFT JOIN customer_health_money_buckets b ON b.user_id=m.uid AND b.bucket_ts>=p.day_ts AND b.bucket_ts<p.through_ts
 GROUP BY p.gid,p.day_ts
 UNION ALL SELECT p.gid,m.uid,p.day_ts,p.through_ts,l.offset_ts,COALESCE(SUM(b.spend_quota),0),COALESCE(SUM(b.refund_quota),0),0,0,COALESCE(SUM(CASE WHEN b.needs_check THEN 1 ELSE b.unknown_quota END),0),0
 FROM prefixes p JOIN limits l ON l.gid=p.gid JOIN members m ON m.gid=p.gid
 LEFT JOIN customer_health_money_buckets b ON b.user_id=m.uid AND b.bucket_ts>=p.day_ts AND b.bucket_ts<p.through_ts
 WHERE p.day_ts=? AND p.through_ts>p.day_ts GROUP BY p.gid,m.uid`, args...).Scan(&rows).Error
	return rows, err
}

func customerMoneyClass(day int64) string {
	w := time.Unix(day, 0).In(cstLocation).Weekday()
	if w == time.Saturday || w == time.Sunday {
		return "weekend"
	}
	return "weekday"
}

func customerMoneyStats(v []float64, minimum int) CustomerHealthMoneyStats {
	if len(v) < minimum {
		return CustomerHealthMoneyStats{N: len(v)}
	}
	return CustomerHealthMoneyStats{N: len(v), MedianUSD: ggQuantile(v, .5), P25USD: ggQuantile(v, .25), P75USD: ggQuantile(v, .75)}
}

func customerFullDayMoneyStats(quotas []int64, minimum int) CustomerHealthMoneyStats {
	if len(quotas) < minimum {
		return CustomerHealthMoneyStats{N: len(quotas)}
	}
	slices.Sort(quotas)
	values := make([]float64, len(quotas))
	for i, quota := range quotas {
		values[i] = float64(quota) / quotaPerUSD
	}
	middle := new(big.Int).Add(big.NewInt(quotas[(len(quotas)-1)/2]), big.NewInt(quotas[len(quotas)/2]))
	median := new(big.Rat).SetFrac(middle, big.NewInt(2))
	usd, _ := new(big.Rat).Quo(median, big.NewRat(quotaPerUSD, 1)).Float64()
	return CustomerHealthMoneyStats{N: len(quotas), MedianUSD: &usd, P25USD: ggQuantile(values, .25), P75USD: ggQuantile(values, .75), medianQuota: median}
}

func customerMoneyComparison(today *float64, day CustomerHealthMoneyDate) CustomerHealthMoneyCompare {
	c := CustomerHealthMoneyCompare{Date: day.Date, NetUSD: day.SameTimeNetUSD}
	switch {
	case today == nil || c.NetUSD == nil:
		c.Reason = "同期覆盖不足"
	default:
		delta := *today - *c.NetUSD
		c.DeltaUSD = &delta
		if *c.NetUSD > 0 {
			pct := 100 * delta / *c.NetUSD
			c.ChangePct = &pct
		} else {
			c.Reason = "基期不为正"
		}
	}
	return c
}

func customerMoneyUSD(q int64) *float64 {
	v := float64(q) / quotaPerUSD
	return &v
}

func customerMoneyPattern(row CustomerHealthRow, day, target int64, amounts map[int64]customerMoneyAggregate) CustomerHealthSpendPattern {
	p := CustomerHealthSpendPattern{Days: make([]CustomerHealthMoneyDate, 0, customerMoneyDays), DayType: customerMoneyClass(day), ReferenceDates: []string{},
		MembershipFingerprint: customerHealthMembershipFingerprint([]customerHealthCompany{{members: row.Members}})}
	current := amounts[day]
	offset := current.OffsetTs
	p.AsOfTs = max(row.SpendThroughTs, current.ThroughTs)
	if p.AsOfTs <= day {
		p.AsOfTs = 0
	}
	// AsOfTs can advance on every minute publication. Only complete,
	// covered 15-minute prefixes are distinct observations of the pattern.
	if offset > 0 && offset%customerMoneyStep == 0 && day+offset <= current.ThroughTs && day+offset <= target {
		p.CutoffTs = day + offset
	}
	full := map[string][]int64{}
	same := map[string][]float64{}
	for age := customerMoneyDays - 1; age >= 0; age-- {
		when := day - int64(age)*86400
		a := amounts[when]
		d := CustomerHealthMoneyDate{Date: time.Unix(when, 0).In(cstLocation).Format("2006-01-02"), DayTs: when, State: "missing"}
		class := customerMoneyClass(when)
		if a.ThroughTs > when {
			d.State, d.ThroughTs = "partial", a.ThroughTs
			if a.UnknownQuota > 0 {
				d.State = "incomplete_quota"
			} else {
				d.SpendUSD, d.RefundUSD, d.NetUSD = customerMoneyUSD(a.Spend), customerMoneyUSD(a.Refund), customerMoneyUSD(a.Spend-a.Refund)
			}
			if d.NetUSD != nil && a.ThroughTs == when+86400 {
				d.State = "complete"
				if age > 0 {
					full[class] = append(full[class], a.Spend-a.Refund)
				}
			}
			if offset > 0 && a.ThroughTs >= when+offset && a.SameUnknownQuota == 0 {
				d.Charged = a.SameSpend > 0
				d.SameTimeNetUSD = customerMoneyUSD(a.SameSpend - a.SameRefund)
				if age > 0 {
					same[class] = append(same[class], *d.SameTimeNetUSD)
					if class == p.DayType {
						p.ReferenceDates = append(p.ReferenceDates, d.Date)
					}
				}
			}
		}
		p.Days = append(p.Days, d)
	}
	const minWeekdays, minWeekendDays = 5, 3
	p.Weekday = CustomerHealthMoneyPeriod{Full: customerFullDayMoneyStats(full["weekday"], minWeekdays), SameTime: customerMoneyStats(same["weekday"], minWeekdays)}
	p.Weekend = CustomerHealthMoneyPeriod{Full: customerFullDayMoneyStats(full["weekend"], minWeekendDays), SameTime: customerMoneyStats(same["weekend"], minWeekendDays)}
	p.TodayUSD = p.Days[customerMoneyDays-1].SameTimeNetUSD
	yesterday := p.Days[customerMoneyDays-2]
	p.Yesterday = customerMoneyComparison(p.TodayUSD, yesterday)
	p.LastWeek = customerMoneyComparison(p.TodayUSD, p.Days[customerMoneyDays-8])
	label := "工作日"
	stats := p.Weekday.SameTime
	if p.DayType == "weekend" {
		label, stats = "周末", p.Weekend.SameTime
	}
	p.TypicalUSD = stats.MedianUSD
	p.Decision = "unknown"
	p.Reason = customerMoneyJudgment(&p, same[p.DayType], current, target)
	p.classifyHistory(current, target)
	cutoff := time.Unix(p.CutoffTs, 0).In(cstLocation).Format("15:04")
	if p.TypicalUSD != nil && p.TodayUSD != nil {
		p.Summary = fmt.Sprintf("近两周 %d 个可比%s，截至 %s 通常消耗 %.2f 美元，今天 %.2f 美元", stats.N, label, cutoff, *p.TypicalUSD, *p.TodayUSD)
	} else {
		p.Summary = fmt.Sprintf("近两周 %d 个可比%s，%s", stats.N, label, p.Reason)
		if yesterday.State == "complete" {
			p.Summary += fmt.Sprintf("。昨天全天 %.2f 美元", *yesterday.NetUSD)
		}
		if yesterday.SameTimeNetUSD != nil {
			p.Summary += fmt.Sprintf("。昨天截至 %s 实测 %.2f 美元", cutoff, *yesterday.SameTimeNetUSD)
		}
		if p.TodayUSD != nil {
			p.Summary += fmt.Sprintf("。今天截至 %s 已用 %.2f 美元", cutoff, *p.TodayUSD)
		}
	}
	return p
}

func customerMoneyJudgment(p *CustomerHealthSpendPattern, values []float64, a customerMoneyAggregate, target int64) string {
	const minUSD = 5.0
	const fraction = .30
	if a.SameUnknownQuota > 0 {
		return "同期扣费或退款额度缺失"
	}
	if p.TodayUSD == nil {
		return "今天同期数据不全"
	}
	if p.TypicalUSD == nil {
		return "可比日期不足"
	}
	median := *p.TypicalUSD
	if median <= 0 {
		return "缺少正消费基线"
	}
	absDev := make([]float64, 0, len(values))
	for _, v := range values {
		absDev = append(absDev, math.Abs(v-median))
	}
	mad := *ggQuantile(absDev, .5)
	p.MAD = &mad
	lower := median - max(minUSD, fraction*median, 3*1.4826*mad)
	p.LowerUSD = &lower
	switch {
	case p.CutoffTs < target-target%customerMoneyStep:
		return "今日金额覆盖落后"
	case p.LastWeek.NetUSD == nil:
		return "上周同期数据不全"
	case *p.LastWeek.NetUSD <= 0:
		return "上周同期缺少正消费基期"
	case *p.TodayUSD >= lower:
		p.Decision = "normal"
		return "净消耗达到本公司预警下限"
	case *p.LastWeek.NetUSD-*p.TodayUSD <= max(minUSD, fraction**p.LastWeek.NetUSD):
		p.Decision = "normal"
		return "与上周同期接近"
	}
	gross := float64(a.SameSpend) / quotaPerUSD
	refund := float64(a.SameRefund) / quotaPerUSD
	if refund > 0 && (gross >= lower ||
		*p.LastWeek.NetUSD-gross <= max(minUSD, fraction**p.LastWeek.NetUSD) || refund > (median-*p.TodayUSD)/2) {
		return "退款主导净消耗下降"
	}
	p.Decision = "hit"
	p.Low = true
	return "消耗偏低"
}
