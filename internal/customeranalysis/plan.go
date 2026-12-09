// Package customeranalysis owns time-window and comparison semantics for the
// administrative customer usage analysis. Collection, authorization, storage,
// HTTP, currencies and procurement accounting are deliberately not owned here.
package customeranalysis

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	ErrInput    = errors.New("invalid customer analysis request")
	ErrNotReady = errors.New("customer analysis source not ready")
)

var CST = time.FixedZone("Asia/Shanghai", 8*3600)

type Request struct {
	Date     string
	Grain    string
	Baseline string
	Hour     int
	Days     int
}

type Window struct {
	From int64 `json:"from"`
	To   int64 `json:"to"`
}

type Pair struct {
	Label    string `json:"label"`
	Current  Window `json:"current_window"`
	Baseline Window `json:"baseline_window"`
}

type Plan struct {
	Date     string `json:"date"`
	Grain    string `json:"grain"`
	Baseline string `json:"baseline"`
	Timezone string `json:"timezone"`
	Through  int64  `json:"through"`
	Pairs    []Pair `json:"pairs"`
	Days     int    `json:"days"`
}

// BuildPlan clips today's comparison to a completed source watermark. Both
// sides have the same calendar progress; an unfinished day is never compared
// to a whole previous day. Sources still decide availability of each window.
func BuildPlan(r Request, now time.Time, through int64) (Plan, error) {
	p := Plan{Date: r.Date, Grain: r.Grain, Baseline: r.Baseline, Timezone: "Asia/Shanghai", Through: through}
	if r.Days == 0 {
		r.Days = 7
	}
	if r.Days != 7 && r.Days != 14 && r.Days != 30 && r.Days != 90 {
		return p, fmt.Errorf("%w: 仅支持7、14、30或90天观察窗口", ErrInput)
	}
	p.Days = r.Days
	d, err := time.ParseInLocation("2006-01-02", r.Date, CST)
	if err != nil || d.Format("2006-01-02") != r.Date || r.Hour < 0 || r.Hour > 23 {
		return p, fmt.Errorf("%w: 日期或小时无效", ErrInput)
	}
	n := now.In(CST)
	today := time.Date(n.Year(), n.Month(), n.Day(), 0, 0, 0, 0, CST)
	if d.After(today) || d.Before(today.AddDate(0, 0, -365)) {
		return p, fmt.Errorf("%w: 仅支持最近一年且不能选择未来日期", ErrInput)
	}
	shiftDays, err := baselineShift(r.Baseline, d, today)
	if err != nil {
		return p, err
	}
	end := d.AddDate(0, 0, 1).Unix()
	if d.Equal(today) {
		end = min(end, through, now.Unix()/60*60)
		if r.Grain != "minute" && r.Grain != "5minute" && r.Grain != "15minute" {
			// Coarser facts are sealed at whole-hour boundaries. A profile/live
			// money projection is not minute-resolved request or token evidence.
			end = end / 3600 * 3600
		}
	}
	if end <= d.Unix() {
		return p, ErrNotReady
	}
	shift := int64(shiftDays(d)) * 86400
	add := func(label string, from, to, bf, bt int64) {
		p.Pairs = append(p.Pairs, Pair{Label: label, Current: Window{from, to}, Baseline: Window{bf, bt}})
	}
	switch r.Grain {
	case "minute", "5minute", "15minute", "hour":
		step := int64(3600)
		start, stop := d.Unix(), end
		switch r.Grain {
		case "minute":
			step = 60
			start += int64(r.Hour) * 3600
			stop = min(stop, start+3600)
		case "5minute":
			step = 300
		case "15minute":
			step = 900
		}
		// Only complete buckets participate in changes and average rates.
		for ts := start; ts+step <= stop; ts += step {
			add(time.Unix(ts, 0).In(CST).Format("15:04"), ts, ts+step, ts-shift, ts+step-shift)
		}
	case "day":
		for i := r.Days - 1; i >= 0; i-- {
			from := d.AddDate(0, 0, -i).Unix()
			to := min(from+86400, end)
			// "workday" depends on each day's weekday; the others are fixed.
			back := int64(shiftDays(d.AddDate(0, 0, -i))) * 86400
			add(time.Unix(from, 0).In(CST).Format("01-02"), from, to, from-back, to-back)
		}
	case "week":
		p.Baseline = "previous_7_days"
		for i := 1; i >= 0; i-- {
			from := d.AddDate(0, 0, -6-i*7).Unix()
			to := end - int64(i)*7*86400
			add(time.Unix(from, 0).In(CST).Format("01-02")+"～"+time.Unix(to-1, 0).In(CST).Format("01-02"), from, to, from-7*86400, to-7*86400)
		}
	case "month":
		p.Baseline = "previous_month_same_progress"
		for i := -1; i <= 0; i++ {
			a := monthProgress(d, end, i)
			b := monthProgress(d, end, i-1)
			add(time.Unix(a.From, 0).In(CST).Format("2006-01"), a.From, a.To, b.From, b.To)
		}
	default:
		return p, fmt.Errorf("%w: 时间粒度无效", ErrInput)
	}
	if len(p.Pairs) == 0 {
		return p, ErrNotReady
	}
	return p, nil
}

// BaselineDatePrefix marks an explicit comparison day: "date:2026-12-05".
const BaselineDatePrefix = "date:"

// baselineShift returns how many calendar days back the comparison lies for
// a given day. Days are whole CST days, so the time of day is kept.
//   - previous: the day before;
//   - week: the same weekday a week earlier;
//   - workday: the previous Monday–Friday (Monday compares with Friday);
//     statutory holidays and make-up workdays are not known here;
//   - date:YYYY-MM-DD: one explicit earlier day (fixed distance), at most a
//     year before today.
func baselineShift(baseline string, selected, today time.Time) (func(time.Time) int, error) {
	switch baseline {
	case "previous":
		return func(time.Time) int { return 1 }, nil
	case "week":
		return func(time.Time) int { return 7 }, nil
	case "workday":
		return func(day time.Time) int {
			switch day.Weekday() {
			case time.Monday:
				return 3
			case time.Sunday:
				return 2
			default:
				return 1
			}
		}, nil
	}
	if text, ok := strings.CutPrefix(baseline, BaselineDatePrefix); ok {
		b, err := time.ParseInLocation("2006-01-02", text, CST)
		if err != nil || b.Format("2006-01-02") != text {
			return nil, fmt.Errorf("%w: 对照日期无效", ErrInput)
		}
		days := int(selected.Sub(b).Hours() / 24)
		if days < 1 {
			return nil, fmt.Errorf("%w: 对照日期必须早于查看日期", ErrInput)
		}
		if b.Before(today.AddDate(0, 0, -365)) {
			return nil, fmt.Errorf("%w: 对照日期仅支持最近一年", ErrInput)
		}
		return func(time.Time) int { return days }, nil
	}
	return nil, fmt.Errorf("%w: 对照方式无效", ErrInput)
}

// Focus selects one exact comparison scope for summaries, dimensions and
// quality. Fine-grained charts default to their whole displayed day/hour;
// coarse charts default to the latest period. An explicit point never silently
// widens back to the whole day.
func Focus(p Plan, point int) (Pair, error) {
	if len(p.Pairs) == 0 || point < -1 || point >= len(p.Pairs) {
		return Pair{}, ErrInput
	}
	if point >= 0 {
		return p.Pairs[point], nil
	}
	last := p.Pairs[len(p.Pairs)-1]
	if p.Grain == "day" || p.Grain == "week" || p.Grain == "month" {
		return last, nil
	}
	first := p.Pairs[0]
	return Pair{Label: "所选范围", Current: Window{first.Current.From, last.Current.To}, Baseline: Window{first.Baseline.From, last.Baseline.To}}, nil
}

func monthProgress(date time.Time, selectedEnd int64, offset int) Window {
	first := time.Date(date.Year(), date.Month(), 1, 0, 0, 0, 0, CST).AddDate(0, offset, 0)
	next := first.AddDate(0, 1, 0)
	// The same day-of-month and time of day, capped at the shorter month.
	elapsed := selectedEnd - date.Unix()
	to := first.AddDate(0, 0, date.Day()-1).Unix() + elapsed
	return Window{From: first.Unix(), To: min(to, next.Unix())}
}

// Windows deduplicates source ranges in display order. It is not permission to read
// the entire min/max envelope: adapters merge only overlapping windows.
func (p Plan) Windows() []Window {
	seen := map[Window]bool{}
	var out []Window
	for _, pair := range p.Pairs {
		for _, w := range []Window{pair.Current, pair.Baseline} {
			if !seen[w] {
				seen[w] = true
				out = append(out, w)
			}
		}
	}
	return out
}
