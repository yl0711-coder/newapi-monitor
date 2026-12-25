package terms

import "testing"

func TestStableRuleFullPeriodAndFallback(t *testing.T) {
	from, _ := ParseDay("2026-11-01", false)
	mid, _ := ParseDay("2026-11-16", false)
	to, _ := ParseDay("2026-12-01", false)
	full := Interval{From: from, Until: to, Method: Profit, RateBPS: 2500, PolicyRef: "policy", AgreementRef: "agreement"}
	for _, scenario := range []string{"default", "same-override", "same-terms-renewal", "mid-change", "policy-change", "missing", "zero", "full-override", "hidden-default-change", "overlap"} {
		t.Run(scenario, func(t *testing.T) {
			d := []Interval{full}
			o := []Interval{}
			switch scenario {
			case "same-override":
				v := full
				v.Until = mid
				o = []Interval{v}
			case "mid-change":
				v := full
				v.Until = mid
				v.RateBPS = 800
				o = []Interval{v}
			case "policy-change":
				v := full
				v.Until = mid
				v.PolicyRef = "different-policy"
				o = []Interval{v}
			case "same-terms-renewal":
				v := full
				d[0].Until = mid
				v.From = mid
				v.AgreementRef = "renewed-agreement"
				d = append(d, v)
			case "missing":
				d[0].From = mid
			case "zero":
				d[0].RateBPS = 0
			case "full-override":
				d = nil
				o = []Interval{full}
			case "hidden-default-change":
				v := full
				d[0].Until = mid
				v.From = mid
				v.RateBPS = 800
				d = append(d, v)
				o = []Interval{full}
			case "overlap":
				d = append(d, full)
			}
			r, why, e := StableRule(d, o, from, to)
			if scenario == "overlap" {
				if e == nil {
					t.Fatal("overlap accepted")
				}
				return
			}
			if e != nil {
				t.Fatal(e)
			}
			expected := ""
			if scenario == "mid-change" || scenario == "policy-change" {
				expected = "terms_require_slices"
			}
			if scenario == "missing" {
				expected = "terms_unconfigured"
			}
			if why != expected {
				t.Fatal(r, why)
			}
			if why == "" && (r.Status != "configured" || (scenario == "zero" && r.RateBPS != 0)) {
				t.Fatal(r)
			}
		})
	}
}
