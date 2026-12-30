// Package terms resolves explicit dated contracts, never money or permissions.
package terms

import (
	"errors"
	"slices"
	"strings"
	"time"
	_ "time/tzdata" // Keep billing calendar available in minimal Linux images.
)

const MaxIntervals = 100
const EndOfTime int64 = 253402271999

type Kind string

const (
	Membership Kind = "membership"
	Assignment Kind = "assignment"
	Default    Kind = "default"
	Override   Kind = "override"
)

type Method string

const (
	Paid    Method = "paid"
	Profit  Method = "profit"
	Revenue Method = "revenue" // Net New API consumption; not legacy cash paid.
)

var ErrInvalid = errors.New("invalid referral contract intervals")

// Interval is the typed union shared with the relational storage constraints.
// Empty AgencyID means explicitly direct ONLY for an assignment interval.
type Interval struct {
	From, Until              int64
	OrganizationID, AgencyID string
	Method                   Method
	RateBPS                  int64
	PolicyRef, AgreementRef  string
	RenumberRef              string `json:",omitempty"`
	RenewalRef               string `json:",omitempty"`
}

var beijing = func() *time.Location {
	l, e := time.LoadLocation("Asia/Shanghai")
	if e != nil {
		panic(e)
	}
	return l
}()

func Day(v int64) bool {
	t := time.Unix(v, 0).In(beijing)
	return v > 0 && v < EndOfTime && t.Year() >= 1970 && t.Year() <= 9999 && t.Hour() == 0 && t.Minute() == 0 && t.Second() == 0
}
func ParseDay(v string, end bool) (int64, error) {
	if v == "" && end {
		return EndOfTime, nil
	}
	t, e := time.ParseInLocation("2006-01-02", v, beijing)
	if e != nil || t.Format("2006-01-02") != v || !Day(t.Unix()) {
		return 0, ErrInvalid
	}
	return t.Unix(), nil
}
func text(v string, max int) bool {
	return len(v) > 0 && len(v) <= max && strings.TrimSpace(v) == v && !strings.ContainsAny(v, "\x00\r\n")
}
func ID(v string) bool {
	if len(v) != 32 {
		return false
	}
	for _, r := range v {
		if r < '0' || r > '9' {
			if r < 'a' || r > 'f' {
				return false
			}
		}
	}
	return true
}

// Normalize clones caller input, preserves gaps, and rejects duplicate or
// overlapping intervals. Adjacent dates are valid left-closed/right-open.
func Normalize(kind Kind, in []Interval) ([]Interval, error) {
	if kind != Membership && kind != Assignment && kind != Default && kind != Override {
		return nil, ErrInvalid
	}
	if len(in) > MaxIntervals {
		return nil, ErrInvalid
	}
	out := slices.Clone(in)
	if out == nil {
		out = []Interval{}
	}
	for _, p := range out {
		if !Day(p.From) || (p.Until != EndOfTime && !Day(p.Until)) || p.Until <= p.From {
			return nil, ErrInvalid
		}
		switch kind {
		case Membership:
			if !ID(p.OrganizationID) || p.AgencyID != "" || p.Method != "" || p.RateBPS != 0 || p.PolicyRef != "" || p.AgreementRef != "" || p.RenumberRef != "" || p.RenewalRef != "" {
				return nil, ErrInvalid
			}
		case Assignment:
			if p.OrganizationID != "" || (p.AgencyID != "" && !ID(p.AgencyID)) || p.Method != "" || p.RateBPS != 0 || p.PolicyRef != "" || !text(p.AgreementRef, 160) {
				return nil, ErrInvalid
			}
			if (p.RenumberRef != "" || p.RenewalRef != "") && (!text(p.RenumberRef, 160) || !text(p.RenewalRef, 160)) {
				return nil, ErrInvalid
			}
		case Default, Override:
			if p.OrganizationID != "" || p.AgencyID != "" || (p.Method != Paid && p.Method != Profit && p.Method != Revenue) || p.RateBPS < 0 || p.RateBPS > 10000 || !text(p.PolicyRef, 160) || !text(p.AgreementRef, 160) || p.RenumberRef != "" || p.RenewalRef != "" {
				return nil, ErrInvalid
			}
		default:
			return nil, ErrInvalid
		}
	}
	slices.SortFunc(out, func(a, b Interval) int {
		if a.From < b.From {
			return -1
		}
		if a.From > b.From {
			return 1
		}
		return 0
	})
	for i := 1; i < len(out); i++ {
		if out[i-1].Until > out[i].From {
			return nil, ErrInvalid
		}
	}
	return out, nil
}

// At reads a Normalize result. It is not an input-validation or auth boundary.
func At(in []Interval, at int64) (Interval, bool) {
	i, found := slices.BinarySearchFunc(in, at, func(p Interval, v int64) int {
		if p.Until <= v {
			return -1
		}
		if p.From > v {
			return 1
		}
		return 0
	})
	if !found {
		return Interval{}, false
	}
	return in[i], true
}

// Rule is a resolved rule for one assigned agency and one instant. Zero is a
// known rate; no matching interval is explicitly unavailable, not a zero rate.
type Rule struct {
	Status, Source          string
	Method                  Method
	RateBPS                 int64
	PolicyRef, AgreementRef string
}

func Resolve(defaults, overrides []Interval, at int64) (Rule, error) {
	d, e := Normalize(Default, defaults)
	if e != nil {
		return Rule{}, e
	}
	o, e := Normalize(Override, overrides)
	if e != nil {
		return Rule{}, e
	}
	i, ok := At(o, at)
	source := "override"
	if !ok {
		i, ok = At(d, at)
		source = "default"
	}
	if !ok {
		return Rule{Status: "unconfigured"}, nil
	}
	return Rule{"configured", source, i.Method, i.RateBPS, i.PolicyRef, i.AgreementRef}, nil
}
