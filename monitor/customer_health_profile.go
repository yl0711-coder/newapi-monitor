package monitor

import (
	"fmt"
	"math"
)

type customerHistoryBand struct {
	lo, hi, lower float64
	valid         bool
}

func customerBand(values []float64, minDays int) customerHistoryBand {
	stats := customerMoneyStats(values, minDays)
	if stats.MedianUSD == nil || *stats.MedianUSD <= 0 {
		return customerHistoryBand{}
	}
	m := *stats.MedianUSD
	dev := make([]float64, len(values))
	for i, v := range values {
		dev[i] = math.Abs(v - m)
	}
	w := max(.3*m, 3*1.4826**ggQuantile(dev, .5))
	iqr := *stats.P75USD - *stats.P25USD
	return customerHistoryBand{lo: min(*stats.P25USD-1.5*iqr, m-w), hi: max(*stats.P75USD+1.5*iqr, m+w), lower: m - max(5, w), valid: true}
}
func (b customerHistoryBand) mark(v *float64) string {
	if v == nil || !b.valid {
		return ""
	}
	if *v > b.hi {
		return fmt.Sprintf("偏高，超过双重上界 %.4f", b.hi)
	}
	if *v < b.lo {
		return fmt.Sprintf("偏低，低于双重下界 %.4f", b.lo)
	}
	return ""
}

// A customer that charged steadily and then stopped is not an intermittent
// user. Ignore only the latest unbroken run of uncharged days: what came
// before it must still pass the same 80% rule. Two comparable days alone
// prove nothing, so a short weekend sample also needs a steady full history.
func customerStoppedSpending(days []CustomerHealthMoneyDate, class string) bool {
	comparable, steady, stopped := customerSteadyUntilStop(days, class)
	if !stopped || !steady || comparable < 2 {
		return false
	}
	if comparable > 2 {
		return true
	}
	_, steady, _ = customerSteadyUntilStop(days, "")
	return steady
}

// customerSteadyUntilStop looks at the days up to the last charged one. An
// empty class covers every day.
func customerSteadyUntilStop(days []CustomerHealthMoneyDate, class string) (n int, steady, stopped bool) {
	var last int64
	eligible := func(d CustomerHealthMoneyDate) bool {
		return d.SameTimeNetUSD != nil && (class == "" || customerMoneyClass(d.DayTs) == class)
	}
	for _, d := range days {
		if eligible(d) && d.Charged {
			last = max(last, d.DayTs)
		}
	}
	active := 0
	for _, d := range days {
		switch {
		case !eligible(d):
		case d.DayTs > last:
			stopped = true
		default:
			n++
			if d.Charged {
				active++
			}
		}
	}
	return n, active > 0 && active*5 >= n*4, stopped
}

// The sample is local to this roster and cutoff. Never discard a marked
// observation from accounting or from the complete-day balance baseline.
func (p *CustomerHealthSpendPattern) classifyHistory(a customerMoneyAggregate, target int64) {
	minDays := 5
	if p.DayType == "weekend" {
		minDays = 3
	}
	var full, same, active, other []float64
	days := p.Days[:len(p.Days)-1]
	for _, d := range days {
		if customerMoneyClass(d.DayTs) != p.DayType {
			continue
		}
		if d.State == "complete" && d.NetUSD != nil {
			full = append(full, *d.NetUSD)
		}
		if d.SameTimeNetUSD == nil {
			continue
		}
		x := *d.SameTimeNetUSD
		same = append(same, x)
		if d.Charged {
			active = append(active, x)
		}
		if d.Date != p.LastWeek.Date {
			other = append(other, x)
		}
	}
	p.ActiveDays = len(active)
	p.ActiveMedian = ggQuantile(active, .5)
	fb, sb := customerBand(full, minDays), customerBand(same, minDays)
	lows := 0
	for i := range days {
		d := &days[i]
		if customerMoneyClass(d.DayTs) != p.DayType {
			continue
		}
		if d.State == "complete" {
			d.FullSpecial = fb.mark(d.NetUSD)
		}
		d.SameSpecial = sb.mark(d.SameTimeNetUSD)
		if sb.valid && d.SameTimeNetUSD != nil && *d.SameTimeNetUSD < sb.lo {
			lows++
		}
	}
	p.Profile = "持续使用"
	switch {
	case len(same) < minDays:
		p.Profile = "样本不足"
		return
	case len(active)*5 < len(same)*4 && !customerStoppedSpending(days, p.DayType):
		p.Profile = "间歇使用"
	case !sb.valid || sb.lower <= 0:
		p.Profile = "同期波动大"
	}
	if p.Profile != "持续使用" {
		if p.Decision != "unknown" {
			p.Reason = "同期波动大，难以判低"
			if p.Profile == "间歇使用" {
				p.Reason = "同期活跃天数不足"
			}
		}
		p.Decision = "unknown"
		p.Low = false
		return
	}
	if len(same) >= 4 {
		v := same[len(same)-4:]
		if v[0] > v[1] && v[1] > v[2] && v[2] > v[3] {
			p.Observation = "最近四个可比时段持续下降"
		}
		if v[0] < v[1] && v[1] < v[2] && v[2] < v[3] {
			p.Observation = "最近四个可比时段持续上升"
		}
	}
	if p.TodayUSD == nil || p.LastWeek.NetUSD == nil || p.CutoffTs < target-target%customerMoneyStep || !sb.valid || *p.TodayUSD >= sb.lower || *p.LastWeek.NetUSD >= sb.lo {
		return
	}
	// The shadow comparison must not create a new mail or a false recovery.
	p.Decision = "unknown"
	p.Low = false
	if *p.LastWeek.NetUSD <= 0 {
		p.Observation = "上周同期净值非正，无法确认每周使用节律"
		return
	}
	if lows != 1 {
		p.Observation = "同类日多次低谷，使用节律待核实"
		return
	}
	alt := customerBand(other, minDays)
	if !alt.valid {
		p.Observation = "独立参照样本不足"
		return
	}
	p.WithoutWeekLower = &alt.lower
	if *p.TodayUSD >= alt.lower {
		return
	}
	if a.SameRefund > 0 && (float64(a.SameSpend)/quotaPerUSD >= min(sb.lower, alt.lower) || float64(a.SameRefund)/quotaPerUSD > (*p.TypicalUSD-*p.TodayUSD)/2) {
		p.Observation = "退款主导净消耗下降"
		return
	}
	p.Observation = "低于通常同期，上周同期也偏低（对照观察，不新增通知）"
}
