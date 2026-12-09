package customeranalysis

import (
	"context"
	"errors"
	"testing"
	"time"
)

func at(s string) time.Time {
	v, e := time.ParseInLocation("2006-01-02 15:04", s, CST)
	if e != nil {
		panic(e)
	}
	return v
}

func TestPlanGrainsAndEqualProgress(t *testing.T) {
	now := at("2026-11-26 13:40")
	for _, tc := range []struct {
		grain string
		want  int
	}{{"minute", 60}, {"5minute", 288}, {"15minute", 96}, {"hour", 24}, {"day", 7}, {"week", 2}, {"month", 2}} {
		t.Run(tc.grain, func(t *testing.T) {
			p, err := BuildPlan(Request{Date: "2026-11-25", Grain: tc.grain, Baseline: "previous", Hour: 9}, now, now.Unix())
			if err != nil || len(p.Pairs) != tc.want {
				t.Fatalf("plan=%+v err=%v", p, err)
			}
			for _, pair := range p.Pairs {
				if pair.Current.To <= pair.Current.From || pair.Baseline.To <= pair.Baseline.From {
					t.Fatal("non-positive window")
				}
				if tc.grain != "month" && pair.Current.To-pair.Current.From != pair.Baseline.To-pair.Baseline.From {
					t.Fatal("unequal progress")
				}
			}
		})
	}
}

func TestTodayClosedBucketsAndCommonWatermark(t *testing.T) {
	now, through := at("2026-11-26 13:40"), at("2026-11-26 12:36").Unix()
	for _, tc := range []struct {
		grain string
		want  int
	}{{"hour", 12}, {"5minute", 151}, {"15minute", 50}} {
		p, err := BuildPlan(Request{Date: "2026-11-26", Grain: tc.grain, Baseline: "week"}, now, through)
		if err != nil || len(p.Pairs) != tc.want {
			t.Fatalf("%s: %d %v", tc.grain, len(p.Pairs), err)
		}
		for _, r := range p.Pairs {
			if r.Current.To > through || r.Current.From-r.Baseline.From != 7*86400 {
				t.Fatal("unfinalized or mismatched baseline")
			}
		}
	}
	p, err := BuildPlan(Request{Date: "2026-11-26", Grain: "day", Baseline: "previous"}, now, through)
	if err != nil {
		t.Fatal(err)
	}
	last := p.Pairs[len(p.Pairs)-1]
	if last.Current.To-last.Current.From != 12*3600 || last.Baseline.To-last.Baseline.From != 12*3600 {
		t.Fatal("today compared with full yesterday")
	}
	_, err = BuildPlan(Request{Date: "2026-11-26", Grain: "minute", Baseline: "previous", Hour: 13}, now, through)
	if !errors.Is(err, ErrNotReady) {
		t.Fatalf("future hour: %v", err)
	}
}

func TestCalendarMonthClampsAndLeapYear(t *testing.T) {
	for _, tc := range []struct{ date, from, to string }{{"2026-03-31", "2026-02-01 00:00", "2026-03-01 00:00"}, {"2024-03-31", "2024-02-01 00:00", "2024-03-01 00:00"}, {"2026-01-25", "2025-12-01 00:00", "2025-12-26 00:00"}} {
		now := at(tc.date + " 23:59").Add(24 * time.Hour)
		p, err := BuildPlan(Request{Date: tc.date, Grain: "month", Baseline: "previous"}, now, now.Unix())
		if err != nil {
			t.Fatal(err)
		}
		b := p.Pairs[1].Baseline
		if b.From != at(tc.from).Unix() || b.To != at(tc.to).Unix() {
			t.Fatalf("%s: %+v", tc.date, b)
		}
	}
}

func TestPlanInvalidInput(t *testing.T) {
	now := at("2026-11-26 13:40")
	base := Request{Date: "2026-11-25", Grain: "hour", Baseline: "previous"}
	for _, mutate := range []func(*Request){func(r *Request) { r.Date = "2026-02-30" }, func(r *Request) { r.Date = "2026-11-27" }, func(r *Request) { r.Date = "2020-01-01" }, func(r *Request) { r.Grain = "second" }, func(r *Request) { r.Baseline = "arbitrary" }, func(r *Request) { r.Hour = 24 }, func(r *Request) { r.Hour = -1 }} {
		r := base
		mutate(&r)
		if _, err := BuildPlan(r, now, now.Unix()); !errors.Is(err, ErrInput) {
			t.Fatalf("%+v: %v", r, err)
		}
	}
}

type fakeReader struct {
	values map[Window]Value
	called *bool
	err    error
}

func (r fakeReader) Read(_ context.Context, _ Plan) (map[Window]Value, error) {
	if r.called != nil {
		*r.called = true
	}
	return r.values, r.err
}

func TestReportUnknownZeroRefundAndNegativeBaseline(t *testing.T) {
	a, b := Window{1, 61}, Window{61, 121}
	p := Plan{Pairs: []Pair{{Current: a, Baseline: b}}}
	for _, tc := range []struct {
		name              string
		current, baseline Value
		comparison        string
		wantChange        bool
	}{
		{"unknown", Value{}, Value{Available: true, Totals: &Totals{}}, "unavailable", false},
		{"certified zero", Value{Available: true, Totals: &Totals{}}, Value{Available: true, Totals: &Totals{}}, "comparable", false},
		{"new usage", Value{Available: true, Totals: &Totals{Requests: 1, ConsumeQuota: 10}}, Value{Available: true, Totals: &Totals{}}, "new_usage", false},
		{"refund", Value{Available: true, Totals: &Totals{ConsumeQuota: 10, RefundQuota: 15}}, Value{Available: true, Totals: &Totals{ConsumeQuota: 20}}, "comparable", true},
		{"negative baseline", Value{Available: true, Totals: &Totals{ConsumeQuota: 10}}, Value{Available: true, Totals: &Totals{RefundQuota: 20}}, "comparable", false},
		{"invalid counters", Value{Available: true, Totals: &Totals{Tokens: -1}}, Value{Available: true, Totals: &Totals{}}, "unavailable", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := BuildReport(context.Background(), fakeReader{values: map[Window]Value{a: tc.current, b: tc.baseline}}, p)
			if err != nil {
				t.Fatal(err)
			}
			v := r.Points[0]
			if v.Comparison != tc.comparison || (v.MoneyChange != nil) != tc.wantChange {
				t.Fatalf("%+v", v)
			}
			if !v.Current.Available && v.Current.Totals != nil {
				t.Fatal("unknown exposed as totals")
			}
		})
	}
}

func TestReportCancellationAndSourceFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	if _, err := BuildReport(ctx, fakeReader{called: &called}, Plan{}); !errors.Is(err, context.Canceled) || called {
		t.Fatal("cancelled request reached source")
	}
	sentinel := errors.New("source unavailable")
	if _, err := BuildReport(context.Background(), fakeReader{err: sentinel}, Plan{}); !errors.Is(err, sentinel) {
		t.Fatal("source failure hidden")
	}
}

func TestPlanHistoryAndFocusedScope(t *testing.T) {
	now := at("2026-11-26 13:40")
	for _, grain := range []string{"minute", "5minute", "15minute", "hour", "day", "week", "month"} {
		p, e := BuildPlan(Request{Date: "2026-11-25", Grain: grain, Baseline: "week", Hour: 10, Days: 14}, now, now.Unix())
		if e != nil {
			t.Fatal(e)
		}
		if grain == "day" && len(p.Pairs) != 14 {
			t.Fatal("14-day plan ignored")
		}
		whole, e := Focus(p, -1)
		if e != nil {
			t.Fatal(e)
		}
		if grain == "minute" && whole.Current.To-whole.Current.From != 3600 {
			t.Fatal("minute scope widened")
		}
		if grain == "hour" && whole.Current.To-whole.Current.From != 86400 {
			t.Fatal("hour overview is not entire selected day")
		}
		first, e := Focus(p, 0)
		if e != nil || first != p.Pairs[0] {
			t.Fatal("focused bucket changed")
		}
		for _, i := range []int{-2, len(p.Pairs)} {
			if _, e = Focus(p, i); !errors.Is(e, ErrInput) {
				t.Fatal("invalid focus accepted")
			}
		}
	}
	if _, e := BuildPlan(Request{Date: "2026-11-25", Grain: "day", Baseline: "previous", Days: 365}, now, now.Unix()); !errors.Is(e, ErrInput) {
		t.Fatal("unbounded day window")
	}
}

func TestPlanWorkdayAndExplicitDateBaselines(t *testing.T) {
	now := at("2026-12-09 13:40") // Wednesday
	first := func(r Request) Pair {
		t.Helper()
		p, err := BuildPlan(r, now, now.Unix())
		if err != nil || len(p.Pairs) == 0 {
			t.Fatalf("%+v: %v", r, err)
		}
		return p.Pairs[0]
	}
	// Monday 12-07 compares with Friday 12-04 at the same time of day.
	if pair := first(Request{Date: "2026-12-07", Grain: "hour", Baseline: "workday"}); pair.Baseline.From != at("2026-12-04 00:00").Unix() {
		t.Fatal("Monday did not compare with Friday", time.Unix(pair.Baseline.From, 0).In(CST))
	}
	for date, want := range map[string]string{"2026-12-08": "2026-12-07 00:00", "2026-12-06": "2026-12-04 00:00", "2026-12-05": "2026-12-04 00:00"} {
		if pair := first(Request{Date: date, Grain: "hour", Baseline: "workday"}); pair.Baseline.From != at(want).Unix() {
			t.Fatal(date, "workday baseline", time.Unix(pair.Baseline.From, 0).In(CST))
		}
	}
	// The daily chart applies "workday" per day: Monday → Friday, Tuesday → Monday.
	p, err := BuildPlan(Request{Date: "2026-12-08", Grain: "day", Baseline: "workday"}, now, now.Unix())
	if err != nil {
		t.Fatal(err)
	}
	mon, tue := p.Pairs[len(p.Pairs)-2], p.Pairs[len(p.Pairs)-1]
	if mon.Baseline.From != at("2026-12-04 00:00").Unix() || tue.Baseline.From != at("2026-12-07 00:00").Unix() {
		t.Fatal("per-day workday shift", mon, tue)
	}
	// An explicit date keeps the same minute range and today's progress.
	pair := first(Request{Date: "2026-12-09", Grain: "minute", Hour: 9, Baseline: "date:2026-11-20"})
	if pair.Baseline.From != at("2026-11-20 09:00").Unix() || pair.Current.To-pair.Current.From != pair.Baseline.To-pair.Baseline.From {
		t.Fatal("explicit date window", pair)
	}
	today, err := BuildPlan(Request{Date: "2026-12-09", Grain: "hour", Baseline: "date:2026-12-01"}, now, now.Unix())
	if err != nil {
		t.Fatal(err)
	}
	last := today.Pairs[len(today.Pairs)-1]
	if last.Current.To != at("2026-12-09 13:00").Unix() || last.Baseline.To != at("2026-12-01 13:00").Unix() {
		t.Fatal("explicit date did not clip to today's progress", last)
	}
	for _, bad := range []string{"date:2026-12-09", "date:2026-12-10", "date:2025-12-01", "date:2026-02-30", "date:", "date:12-01"} {
		if _, err := BuildPlan(Request{Date: "2026-12-09", Grain: "hour", Baseline: bad}, now, now.Unix()); !errors.Is(err, ErrInput) {
			t.Fatal(bad, err)
		}
	}
}
