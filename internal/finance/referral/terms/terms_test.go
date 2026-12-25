package terms

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func day(t *testing.T, s string) int64 {
	t.Helper()
	v, e := ParseDay(s, false)
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func TestRulesDefaultOverrideExpiryZeroAndMissing(t *testing.T) {
	t0, t1, t2, t3 := day(t, "2026-11-01"), day(t, "2026-11-10"), day(t, "2026-11-16"), day(t, "2026-12-01")
	d := []Interval{{From: t0, Until: t2, Method: Paid, RateBPS: 800, PolicyRef: "synthetic-policy", AgreementRef: "default-8"}, {From: t2, Until: t3, Method: Paid, RateBPS: 1000, PolicyRef: "synthetic-policy", AgreementRef: "default-10"}}
	o := []Interval{{From: t1, Until: t2, Method: Profit, RateBPS: 2500, PolicyRef: "synthetic-policy", AgreementRef: "exception"}}
	for _, c := range []struct {
		at             int64
		status, source string
		method         Method
		rate           int64
	}{{t0, "configured", "default", Paid, 800}, {t1, "configured", "override", Profit, 2500}, {t2, "configured", "default", Paid, 1000}, {t3, "unconfigured", "", "", 0}} {
		r, e := Resolve(d, o, c.at)
		if e != nil || r.Status != c.status || r.Source != c.source || r.Method != c.method || r.RateBPS != c.rate {
			t.Fatal(c, r, e)
		}
	}
	r, e := Resolve(nil, []Interval{{From: t0, Until: t1, Method: Paid, RateBPS: 0, PolicyRef: "zero-policy", AgreementRef: "signed-zero"}}, t0)
	if e != nil || r.Status != "configured" || r.RateBPS != 0 || r.Source != "override" {
		t.Fatal(r, e)
	}
}
func TestIntervalsRejectOverlapAndCloneUnsortedInput(t *testing.T) {
	a, b, c := day(t, "2026-11-01"), day(t, "2026-11-16"), day(t, "2026-12-01")
	id := strings.Repeat("a", 32)
	in := []Interval{{From: b, Until: c, AgencyID: id, AgreementRef: "B"}, {From: a, Until: b, AgreementRef: "explicit-direct"}}
	copy := append([]Interval{}, in...)
	out, e := Normalize(Assignment, in)
	if e != nil || out[0].From != a || !reflect.DeepEqual(in, copy) {
		t.Fatal(out, e)
	}
	if _, e = Normalize(Assignment, []Interval{in[0], {From: a, Until: b + 86400, AgreementRef: "overlap"}}); e == nil {
		t.Fatal("overlap accepted")
	}
	for _, p := range []Interval{{From: a + 1, Until: b, AgreementRef: "bad-day"}, {From: b, Until: a, AgreementRef: "reverse"}, {From: a, Until: b, AgencyID: "bad", AgreementRef: "invalid"}, {From: a, Until: b, AgreementRef: ""}} {
		if _, e = Normalize(Assignment, []Interval{p}); e == nil {
			t.Fatal(p)
		}
	}
	if i, ok := At(out, b); !ok || i.AgencyID != id {
		t.Fatal("half-open transition", i, ok)
	}
}
func TestContractDatesAndTypedPayload(t *testing.T) {
	if _, e := Normalize(Kind("unknown"), nil); e == nil {
		t.Fatal("unknown empty union accepted")
	}
	for _, v := range []string{"2026-02-29", "2026-2-01", "2026-11-01Z", "", "0001-01-01"} {
		if _, e := ParseDay(v, false); e == nil {
			t.Fatal(v)
		}
	}
	if end, e := ParseDay("", true); e != nil || end != EndOfTime {
		t.Fatal(end, e)
	}
	a, b := day(t, "2026-12-31"), day(t, "2027-01-01")
	p := Interval{From: a, Until: b, OrganizationID: strings.Repeat("a", 32)}
	if _, e := Normalize(Membership, []Interval{p}); e != nil {
		t.Fatal(e)
	}
	for _, kind := range []Kind{Default, Override} {
		for _, rate := range []int64{-1, 10001} {
			t.Run(fmt.Sprint(kind, rate), func(t *testing.T) {
				if _, e := Normalize(kind, []Interval{{From: a, Until: b, Method: Paid, RateBPS: rate, PolicyRef: "p", AgreementRef: "a"}}); e == nil {
					t.Fatal(rate)
				}
			})
		}
	}
	p.Method = Paid
	if _, e := Normalize(Membership, []Interval{p}); e == nil {
		t.Fatal("mixed payload")
	}
}

func TestContractCapacityAndHalfOpenGaps(t *testing.T) {
	a, b, c := day(t, "2026-11-01"), day(t, "2026-11-16"), day(t, "2026-12-01")
	in, e := Normalize(Assignment, []Interval{{From: a, Until: b, AgreementRef: "explicit-direct"}})
	if e != nil {
		t.Fatal(e)
	}
	if i, ok := At(in, a); !ok || i.AgencyID != "" {
		t.Fatal("explicit direct lost")
	}
	for _, at := range []int64{a - 1, b, c} {
		if _, ok := At(in, at); ok {
			t.Fatal("gap became direct", at)
		}
	}
	r, e := Resolve(nil, nil, a)
	if e != nil || r.Status != "unconfigured" {
		t.Fatal(r, e)
	}
	intervals := []Interval{}
	for i := 0; i < MaxIntervals; i++ {
		intervals = append(intervals, Interval{From: a + int64(i)*86400, Until: a + int64(i+1)*86400, Method: Paid, PolicyRef: "explicit-policy", AgreementRef: "explicit-contract"})
	}
	if got, e := Normalize(Default, intervals); e != nil || len(got) != MaxIntervals {
		t.Fatal(len(got), e)
	}
	if _, e = Normalize(Default, append(intervals, intervals[0])); e == nil {
		t.Fatal("over budget accepted")
	}
	// Shanghai historical timezone is not a hard-coded UTC+8 approximation.
	if hour := time.Unix(day(t, "1988-07-01"), 0).UTC().Hour(); hour != 15 {
		t.Fatal("historical Shanghai daylight saving lost", hour)
	}
}
