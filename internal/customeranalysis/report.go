package customeranalysis

import (
	"context"
	"math"
)

// Totals are platform usage facts, not recognized revenue or procurement cost.
// NetQuota remains in the existing metering unit; presentation may display CNY
// using the platform's established ratio. No exchange rate is introduced here.
type Totals struct {
	Requests     int64 `json:"requests"`
	Tokens       int64 `json:"tokens"`
	ConsumeQuota int64 `json:"consume_quota"`
	RefundQuota  int64 `json:"refund_quota"`
}

type Value struct {
	Available bool    `json:"available"`
	Reason    string  `json:"reason,omitempty"`
	Source    string  `json:"source,omitempty"`
	Totals    *Totals `json:"totals"`
}

type Reader interface {
	Read(context.Context, Plan) (map[Window]Value, error)
}

type Point struct {
	Pair
	Current       Value    `json:"current"`
	Baseline      Value    `json:"baseline_value"`
	MoneyChange   *float64 `json:"money_change_percent"`
	RequestChange *float64 `json:"request_change_percent"`
	TokenChange   *float64 `json:"token_change_percent"`
	Comparison    string   `json:"comparison"`
}

type Report struct {
	Plan   Plan    `json:"plan"`
	Points []Point `json:"points"`
}

// BuildReport preserves unavailable vs certified zero. The source must certify
// completeness; absence of a row is never interpreted as zero by this module.
func BuildReport(ctx context.Context, reader Reader, plan Plan) (Report, error) {
	out := Report{Plan: plan, Points: make([]Point, 0, len(plan.Pairs))}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	values, err := reader.Read(ctx, plan)
	if err != nil {
		return out, err
	}
	for _, pair := range plan.Pairs {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		out.Points = append(out.Points, Compare(pair, values[pair.Current], values[pair.Baseline]))
	}
	return out, nil
}

// Compare is shared by the single-customer trend and batched customer overview.
func Compare(pair Pair, current, baseline Value) Point {
	a, b := safeValue(current), safeValue(baseline)
	point := Point{Pair: pair, Current: a, Baseline: b, Comparison: "unavailable"}
	if a.Available && b.Available {
		point.Comparison = "comparable"
		point.MoneyChange = change(a.Totals.ConsumeQuota-a.Totals.RefundQuota, b.Totals.ConsumeQuota-b.Totals.RefundQuota)
		point.RequestChange = change(a.Totals.Requests, b.Totals.Requests)
		point.TokenChange = change(a.Totals.Tokens, b.Totals.Tokens)
		if b.Totals.Requests == 0 && a.Totals.Requests > 0 {
			point.Comparison = "new_usage"
		}
	}
	return point
}

func safeValue(v Value) Value {
	if !v.Available || v.Totals == nil || v.Totals.Requests < 0 || v.Totals.Tokens < 0 || v.Totals.ConsumeQuota < 0 || v.Totals.RefundQuota < 0 {
		v.Available = false
		v.Totals = nil
		if v.Reason == "" {
			v.Reason = "所选时段资料未完整核验"
		}
	}
	return v
}

func change(current, baseline int64) *float64 {
	if baseline <= 0 {
		return nil
	}
	n := (float64(current)/float64(baseline) - 1) * 100
	if math.IsInf(n, 0) || math.IsNaN(n) {
		return nil
	}
	return &n
}
