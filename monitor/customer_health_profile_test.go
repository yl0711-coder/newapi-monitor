package monitor

import (
	"math"
	"strings"
	"testing"
	"time"
)

// Synthetic companies only. User identities, roster hashes and the DB aren't exercised.
func checkCustomerHealthPatternRedAndNotice(t *testing.T) {
	q := func(dollars int64) int64 { return dollars * quotaPerUSD }
	for _, tc := range []struct {
		label          string
		balance, spent int64
		state          string
		notice         bool
	}{
		{"higher_than_day_but_below_spent", q(105), q(125), "sufficient", true},
		{"higher_than_spent_but_below_day", q(80), q(10), "sufficient", false},
		{"large_balance", q(250), q(10), "sufficient", false},
		{"same_as_both", q(100), q(100), "sufficient", false},
		{"one_quota_above_daily", q(100) + 1, q(100) + 2, "sufficient", true},
		{"today_only", q(80), q(90), "sufficient", true},
		{"exact_half", q(50), q(90), "sufficient", true},
		{"both", q(50) - 1, q(90), "low", true},
		{"low_only", q(50) - 1, q(10), "low", false},
		{"zero_spend", 0, 0, "low", false},
		{"negative_balance", -1, 1, "low", true},
		{"negative_zero_spend", -1, 0, "low", false},
		{"net_refund", -2, -1, "low", false},
	} {
		p := CustomerHealthSpendPattern{DayType: "weekday"}
		p.Weekday.Full = customerFullDayMoneyStats([]int64{q(96), q(99), q(100), q(101), q(104)}, 5)
		b := customerCompanyBalance([]CustomerHealthMember{{UserID: 1, Balance: CustomerHealthMemberBalance{State: "current", CapturedAt: 1, Quota: &tc.balance}}})
		b.compareDailySpend(p)
		row := CustomerHealthRow{Members: []CustomerHealthMember{{UserID: 1}, {UserID: 1}}, CompanyBalance: b, SpendFromTs: 1, SpendThroughTs: 10}
		applyCustomerHealthSpend(&row, map[int64]int64{1: tc.spent}, customerHealthSpendSampled, "")
		row.compareToday(1, 10, 12)
		candidate := row.CompanyBalance.TodayComparison == "below"
		if row.CompanyBalance.TodayComparison == "unknown" {
			t.Fatal(tc.label)
		}
		row.compareToday(1, 10, 86401)
		if row.CompanyBalance.TodayComparison != "unknown" {
			t.Fatal("midnight rollover")
		}
		applyCustomerHealthSpend(&row, nil, customerHealthSpendPartial, "")
		row.compareToday(1, 10, 12)
		if row.CompanyBalance.TodayComparison != "unknown" || row.spendQuota != nil {
			t.Fatal("partial kept comparison")
		}
		t.Logf("%s state=%s candidate_notice=%t", tc.label, b.State, candidate)
		if b.State != tc.state || candidate != tc.notice {
			t.Fatal(tc.label)
		}
	}
}
func checkCustomerHealthPatternIsolatedThursday(t *testing.T) {
	day := time.Date(2026, 12, 17, 0, 0, 0, 0, cstLocation).Unix() // simulated follow-up day
	for _, tc := range []struct {
		name      string
		prev, now int64
		low       bool
	}{
		{"normal_week_and_weak_today", 100, 40, true},
		{"isolated_low_week_and_weak_today", 10, 40, false},
		{"isolated_high_week_and_normal_today", 1000, 100, false},
		{"isolated_high_week_and_weak_today", 1000, 40, true},
		{"zero_week_and_weak_today", 0, 40, false},
		{"high_today_is_not_low", 100, 1000, false},
	} {
		a := map[int64]customerMoneyAggregate{}
		for i := 0; i < customerMoneyDays; i++ {
			d := day - int64(i)*86400
			n := int64(100)
			if i == 7 {
				n = tc.prev
			}
			if i == 0 {
				n = tc.now
			}
			through := d + 86400
			if i == 0 {
				through = d + 36000
			}
			a[d] = customerMoneyAggregate{DayTs: d, ThroughTs: through, OffsetTs: 36000, Spend: n * quotaPerUSD, SameSpend: n * quotaPerUSD}
		}
		p := customerMoneyPattern(CustomerHealthRow{}, day, day+36000, a)
		t.Logf("synthetic %s, last=%d today=%d median=%.1f lower=%.1f full=%.1f low=%t reason=%s", tc.name, tc.prev, tc.now, *p.TypicalUSD, *p.LowerUSD, *p.Weekday.Full.MedianUSD, p.Low, p.Reason)
		if tc.prev == 10 && (!strings.Contains(p.Observation, "上周同期也偏低") || p.Decision != "unknown" || p.WithoutWeekLower == nil) {
			t.Fatal(p)
		}
		if p.Low != tc.low || *p.TypicalUSD != 100 || *p.LowerUSD != 70 || *p.Weekday.Full.MedianUSD != 100 {
			t.Fatal(tc.name)
		}
	}
}
func checkCustomerHealthPatternWeekendSmallSample(t *testing.T) {
	for i, values := range [][]int64{{50, 100, 150}, {50, 100, 900}, {50, 150, 900}, {50, 100, 150, 900}, {50, 100, 150, 160}} {
		var x []int64
		for _, v := range values {
			x = append(x, v*quotaPerUSD)
		}
		s := customerFullDayMoneyStats(x, 3)
		if s.MedianUSD == nil || *s.MedianUSD != []float64{100, 100, 150, 125, 125}[i] {
			t.Fatal(values, s)
		}
		t.Logf("weekend samples=%v median=%.1f", values, *s.MedianUSD)
	}
}

func checkCustomerHealthPatternCutoffReplay(t *testing.T) {
	// Independently normalized full-day and prefix ratios from the sanitized
	// historical fixture. They have different denominators.
	day := time.Date(2026, 12, 15, 0, 0, 0, 0, cstLocation).Unix()
	a := map[int64]customerMoneyAggregate{}
	for i, date := range []int{2, 3, 4, 7, 8, 9, 10, 11, 14} {
		when := time.Date(2026, 12, date, 0, 0, 0, 0, cstLocation).Unix()
		full := []int64{10250, 6258, 1762, 142, 13, 238, 53025, 1935, 0}[i]
		same := []int64{5719, 2000, 2139, 0, 0, 0, 932, 2083, 0}[i]
		a[when] = customerMoneyAggregate{DayTs: when, ThroughTs: when + 86400, Spend: full * 1000000, SameSpend: same * 100000, OffsetTs: 36000}
	}
	a[day] = customerMoneyAggregate{DayTs: day, ThroughTs: day + 36000, OffsetTs: 36000}
	p := customerMoneyPattern(CustomerHealthRow{}, day, day+36000, a)
	t.Logf("class=%s n=%d paid=%d profile=%s decision=%s", p.DayType, len(p.ReferenceDates), p.ActiveDays, p.Profile, p.Decision)
	if len(p.ReferenceDates) != 9 || p.ActiveDays != 5 || p.Decision != "unknown" || p.Profile != "间歇使用" {
		t.Fatal(p)
	}
	d := p.Days[8]
	if d.Date != "2026-12-10" || d.FullSpecial == "" || d.SameSpecial != "" {
		t.Fatal(d)
	}
	t.Log(d.Date, d.FullSpecial, "10:00 not unusual")
}

// A steady customer that stops must stay flagged for the whole first week.
// A customer that always skips days must not be flagged on an idle day.
func checkCustomerHealthPatternStoppedCustomer(t *testing.T) {
	stop := time.Date(2026, 12, 14, 0, 0, 0, 0, cstLocation) // Monday
	at := func(day time.Time, spend func(time.Time) int64) CustomerHealthSpendPattern {
		a := map[int64]customerMoneyAggregate{}
		for i := range customerMoneyDays {
			d := day.AddDate(0, 0, -i)
			through := d.Unix() + 86400
			if i == 0 {
				through = d.Unix() + 36000
			}
			n := spend(d) * quotaPerUSD
			a[d.Unix()] = customerMoneyAggregate{DayTs: d.Unix(), ThroughTs: through, OffsetTs: 36000, Spend: n, SameSpend: n}
		}
		return customerMoneyPattern(CustomerHealthRow{}, day.Unix(), day.Unix()+36000, a)
	}
	for k := range 7 {
		day := stop.AddDate(0, 0, k)
		steady := at(day, func(d time.Time) int64 {
			if d.Before(stop) {
				return 1000
			}
			return 0
		})
		if !steady.Low || steady.Decision != "hit" || steady.Profile != "持续使用" {
			t.Errorf("stopped customer not flagged on %s: low=%t profile=%s reason=%s", day.Weekday(), steady.Low, steady.Profile, steady.Reason)
		}
		sparse := at(day, func(d time.Time) int64 {
			if d.Before(stop) && d.Day()%2 == 0 {
				return 1000
			}
			return 0
		})
		if sparse.Low {
			t.Errorf("intermittent customer flagged on %s", day.Weekday())
		}
	}
}
func checkCustomerHealthPatternNoFalseRecovery(t *testing.T) {
	row := acLoadSamples(222).Money[0]
	row.SpendPattern.Decision = "unknown"
	row.SpendPattern.Reason = "净消耗达到本公司预警下限"
	r := acTestRule()
	r.Kind = "spend"
	if !acMoneyFact(r, row, 222).Unknown {
		t.Fatal("localized label triggered recovery")
	}
	q := int64(math.MaxInt64)
	row.Members = []CustomerHealthMember{{UserID: 1, Balance: CustomerHealthMemberBalance{Quota: &q, CapturedAt: 30, State: "current"}}, {UserID: 2, Balance: CustomerHealthMemberBalance{Quota: &q, CapturedAt: 31, State: "current"}}}
	row.CompanyBalance = customerCompanyBalance(row.Members)
	row.SpendFromTs, row.SpendThroughTs = 1, 31
	applyCustomerHealthSpend(&row, map[int64]int64{1: q, 2: q}, customerHealthSpendSampled, "")
	row.compareToday(1, 31, 32)
	if row.spendQuota.IsInt64() || row.CompanyBalance.TodayComparison != "not_below" {
		t.Fatal("sum overflow")
	}
	row.compareToday(1, 32, 32)
	if row.CompanyBalance.TodayComparison != "unknown" {
		t.Fatal("stale")
	}
}

func TestCustomerHealthPattern(t *testing.T) {
	t.Run("RedAndNotice", checkCustomerHealthPatternRedAndNotice)
	t.Run("HalfDayIndependentOfAlert", checkCustomerHealthHalfDayIndependentOfAlert)
	t.Run("IsolatedThursday", checkCustomerHealthPatternIsolatedThursday)
	t.Run("WeekendSmallSample", checkCustomerHealthPatternWeekendSmallSample)
	t.Run("CutoffReplay", checkCustomerHealthPatternCutoffReplay)
	t.Run("StoppedCustomer", checkCustomerHealthPatternStoppedCustomer)
	t.Run("NoFalseRecovery", checkCustomerHealthPatternNoFalseRecovery)
	t.Run("RefundTrend", checkCustomerHealthRefundTrend)
}

func checkCustomerHealthRefundTrend(t *testing.T) {
	day := time.Date(2026, 12, 17, 0, 0, 0, 0, cstLocation).Unix()
	a := map[int64]customerMoneyAggregate{}
	for i := range customerMoneyDays {
		when := day - int64(i)*86400
		spend := int64(100) * quotaPerUSD
		a[when] = customerMoneyAggregate{DayTs: when, ThroughTs: when + 86400, Spend: spend, SameSpend: spend, OffsetTs: 36000}
	}
	revise := func(age, s, r int64) {
		when := day - age*86400
		v := a[when]
		v.Spend, v.SameSpend = s*quotaPerUSD, s*quotaPerUSD
		v.Refund, v.SameRefund = r*quotaPerUSD, r*quotaPerUSD
		if age == 0 {
			v.ThroughTs = day + 36000
		}
		a[when] = v
	}
	read := func() CustomerHealthSpendPattern { return customerMoneyPattern(CustomerHealthRow{}, day, day+36000, a) }
	revise(0, 100, 90)
	revise(1, 100, 100)
	p := read()
	if p.ActiveDays != len(p.ReferenceDates) || p.Low || p.Decision != "unknown" || !strings.Contains(p.Reason, "退款") {
		t.Fatal(p)
	}
	revise(0, 100, 0)
	for _, i := range []int64{1, 2, 3, 6} { // Thu compares Wed, Tue, Mon and the preceding Fri.
		revise(i, 100+i, 0)
	}
	if !strings.Contains(read().Observation, "持续下降") {
		t.Fatal(read())
	}
	for _, i := range []int64{1, 2, 3, 6} { // Thu compares Wed, Tue, Mon and the preceding Fri.
		revise(i, 100-i, 0)
	}
	if !strings.Contains(read().Observation, "持续上升") {
		t.Fatal(read())
	}
}

// Compare 101 companies over the same 14-day local aggregates. The benchmark
// neither queries a source nor changes persisted history.
func BenchmarkCustomerHealthPatterns(b *testing.B) {
	day := time.Date(2026, 12, 17, 0, 0, 0, 0, cstLocation).Unix()
	a := map[int64]customerMoneyAggregate{}
	for i := range customerMoneyDays {
		when := day - int64(i)*86400
		spend := int64(100+i) * quotaPerUSD
		through := when + 86400
		if i == 0 {
			through = when + 36000
		}
		a[when] = customerMoneyAggregate{DayTs: when, ThroughTs: through, Spend: spend, SameSpend: spend, OffsetTs: 36000}
	}
	rows := make([]CustomerHealthRow, 101)
	for i := range rows {
		rows[i] = CustomerHealthRow{GroupID: int64(i + 1), Members: []CustomerHealthMember{{UserID: int64(i + 1)}}}
	}
	b.ReportAllocs()
	for b.Loop() {
		for i := range rows {
			rows[i].SpendPattern = customerMoneyPattern(rows[i], day, day+36000, a)
		}
	}
}
