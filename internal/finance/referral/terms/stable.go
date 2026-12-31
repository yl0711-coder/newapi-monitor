package terms

import "slices"

// StableRule requires one economic rule over the ENTIRE source period. It does
// not divide monthly totals at a contractual boundary without source slices.
func StableRule(defaults, overrides []Interval, from, to int64) (Rule, string, error) {
	if from >= to {
		return Rule{}, "", ErrInvalid
	}
	d, e := Normalize(Default, defaults)
	if e != nil {
		return Rule{}, "", e
	}
	o, e := Normalize(Override, overrides)
	if e != nil {
		return Rule{}, "", e
	}
	points := []int64{from}
	for _, set := range [][]Interval{d, o} {
		for _, i := range set {
			for _, at := range []int64{i.From, i.Until} {
				if at > from && at < to {
					points = append(points, at)
				}
			}
		}
	}
	slices.Sort(points)
	points = slices.Compact(points)
	first, e := Resolve(d, o, from)
	if e != nil {
		return Rule{}, "", e
	}
	if first.Status != "configured" {
		return Rule{}, "terms_unconfigured", nil
	}
	for _, at := range points {
		r, e := Resolve(d, o, at)
		if e != nil {
			return Rule{}, "", e
		}
		if r.Status != "configured" {
			return Rule{}, "terms_unconfigured", nil
		}
		// A same-terms renewal changes its evidence reference, not the economic
		// unit. Actual method/rate/policy changes still require source slices.
		if r.Method != first.Method || r.RateBPS != first.RateBPS || r.PolicyRef != first.PolicyRef {
			return Rule{}, "terms_require_slices", nil
		}
	}
	return first, "", nil
}
