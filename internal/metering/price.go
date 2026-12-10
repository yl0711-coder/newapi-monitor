package metering

import (
	"math"
	"math/big"
)

const PricingVersion = "newapi-rc26-half-up-v1"

func (s Snapshot) field(k string) Field {
	f, ok := s.Fields[k]
	if !ok {
		return Field{State: "missing"}
	}
	return f
}
func (s Snapshot) checkedGroup() *big.Rat {
	g := value(s.field("group_ratio"))
	u := s.field("user_group_ratio")
	if g == nil {
		return nil
	}
	if u.State == "missing" || (u.State == "sentinel" && u.Reason == "minus_one") {
		return g
	}
	if v := value(u); v != nil && v.Cmp(g) == 0 {
		return g
	}
	return nil
}
func (s Snapshot) weightedInput() (*big.Rat, string) {
	if s.Total == nil || s.Fresh == nil || s.Read == nil {
		return nil, "cache_or_input_missing"
	}
	w := s.Write
	if s.Semantic == "openai" && w == nil && s.field("cache_creation_tokens").State == "missing" {
		// Charge the explicitly included prompt and its documented cached subset.
		// No inference about unreported cache writes is exposed as an observed zero.
		if s.field("cache_creation_tokens_5m").State != "missing" || s.field("cache_creation_tokens_1h").State != "missing" {
			return nil, "openai_write_semantics_unknown"
		}
		w = ptr(0)
	}
	if w == nil {
		return nil, "cache_write_missing"
	}
	if s.Semantic == "openai" && *w != 0 {
		return nil, "openai_write_semantics_unknown"
	}
	splits := [2]int64{}
	for i, k := range []string{"cache_creation_tokens_5m", "cache_creation_tokens_1h"} {
		f := s.field(k)
		if f.State == "missing" {
			continue
		}
		v := f.Int64()
		if v == nil {
			return nil, "cache_ttl_unknown"
		}
		splits[i] = *v
	}
	if splits[0] > *w || splits[1] > *w-splits[0] {
		return nil, "cache_ttl_conflict"
	}
	a := rat(*s.Fresh)
	for _, term := range []struct {
		n   int64
		key string
	}{{*s.Read, "cache_ratio"}, {*w - splits[0] - splits[1], "cache_creation_ratio"}, {splits[0], "cache_creation_ratio_5m"}, {splits[1], "cache_creation_ratio_1h"}} {
		if term.n == 0 {
			continue
		}
		v := value(s.field(term.key))
		if v == nil {
			return nil, term.key + "_unavailable"
		}
		a.Add(a, new(big.Rat).Mul(rat(term.n), v))
	}
	return a, ""
}

// Quote prices the recorded usage when normalInput is nil. For a conditional
// estimate it preserves output and scales only the recorded input categories.
func Quote(s Snapshot, normalInput *int64) (*int64, string) {
	if len(s.FormatErrors) > 0 {
		return nil, "invalid_record"
	}
	if s.PriceBlock != "" {
		return nil, s.PriceBlock
	}
	if s.Path == "" || s.BillingSource != "wallet" {
		return nil, "path_or_billing_subject_unsupported"
	}
	if s.Total == nil || s.Output == nil || (*s.Total == 0 && *s.Output == 0) {
		return nil, "usage_unavailable"
	}
	g := s.checkedGroup()
	if g == nil {
		return nil, "effective_group_ratio_unavailable"
	}
	n := *s.Total
	if normalInput != nil {
		if *normalInput < 0 || n <= 0 {
			return nil, "invalid_reference_input"
		}
		n = min(n, *normalInput)
	}
	if s.Mode == "tiered_expr" {
		return tierQuote(s, n, g, normalInput == nil)
	}
	if s.Mode != "ratio" {
		return nil, "billing_mode_unsupported"
	}
	m, c := value(s.field("model_ratio")), value(s.field("completion_ratio"))
	if m == nil || c == nil {
		return nil, "historical_ratio_missing"
	}
	a, reason := s.weightedInput()
	if reason != "" {
		return nil, reason
	}
	if n != *s.Total {
		a.Mul(a, big.NewRat(n, *s.Total))
	}
	a.Add(a, new(big.Rat).Mul(rat(*s.Output), c)).Mul(a, m).Mul(a, g)
	return roundedQuota(a, m.Sign() > 0 && g.Sign() > 0)
}

func roundedQuota(amount *big.Rat, minimum bool) (*int64, string) {
	if amount.Sign() < 0 {
		return nil, "negative_charge"
	}
	v := new(big.Rat).Add(amount, big.NewRat(1, 2))
	q := new(big.Int).Quo(v.Num(), v.Denom())
	if !q.IsInt64() || q.Int64() > math.MaxInt32 {
		return nil, "quota_saturation_or_overflow"
	}
	n := q.Int64()
	if minimum && n == 0 {
		n = 1
	}
	return &n, ""
}

func tierQuote(s Snapshot, n int64, group *big.Rat, actual bool) (*int64, string) {
	if s.QuotaPerUnit == nil || *s.QuotaPerUnit <= 0 {
		return nil, "historical_quota_unit_missing"
	}
	if len(s.Tiers) == 0 || len(s.Tiers) > 16 {
		return nil, "tier_expression_unsupported"
	}
	if s.Read == nil || s.Fresh == nil || s.Total == nil || *s.Total <= 0 {
		return nil, "tier_cache_split_incomplete"
	}
	used := map[string]bool{}
	for _, b := range s.Tiers {
		for k := range b.Rates {
			used[k] = true
		}
	}
	scale := big.NewRat(n, *s.Total)
	vars := map[string]*big.Rat{"p": rat(*s.Fresh), "c": rat(*s.Output), "cr": rat(*s.Read), "cc": rat(0), "cc1h": rat(0)}
	write := s.Write
	if write == nil && s.Semantic == "openai" && s.field("cache_creation_tokens").State == "missing" && s.field("cache_creation_tokens_5m").State == "missing" && s.field("cache_creation_tokens_1h").State == "missing" && !used["cc"] && !used["cc1h"] {
		// A formula using only inclusive input, cached read and output
		// does not require the provider to report a cache-write category.
		write = ptr(0)
	}
	if write == nil || *write < 0 {
		return nil, "tier_cache_split_incomplete"
	}
	if s.Semantic == "anthropic" {
		w5, w1 := int64(0), int64(0)
		for _, w := range []struct {
			k   string
			dst *int64
		}{{"cache_creation_tokens_5m", &w5}, {"cache_creation_tokens_1h", &w1}} {
			f := s.field(w.k)
			switch {
			case f.State == "missing":
			case f.Int64() != nil:
				*w.dst = *f.Int64()
			default:
				return nil, "tier_ttl_unknown"
			}
		}
		if w5 > *write || w1 != *write-w5 {
			return nil, "tier_ttl_incomplete"
		}
		vars["cc"], vars["cc1h"] = rat(w5), rat(w1)
	} else if s.Semantic == "openai" {
		vars["p"] = rat(*s.Total)
		if used["cr"] {
			vars["p"].Sub(vars["p"], rat(*s.Read))
		}
		if used["cc"] {
			vars["p"].Sub(vars["p"], rat(*write))
		}
		if vars["p"].Sign() < 0 {
			return nil, "tier_overlapping_cache"
		}
		vars["cc"] = rat(*write)
	} else {
		return nil, "tier_semantic_unknown"
	}
	for k, v := range vars {
		if k != "c" {
			v.Mul(v, scale)
		}
	}
	for i, b := range s.Tiers {
		match := b.Op == ""
		if !match {
			threshold, ok := new(big.Rat).SetString(b.Threshold)
			if !ok {
				return nil, "tier_threshold_invalid"
			}
			cmp := rat(n).Cmp(threshold)
			switch b.Op {
			case ">":
				match = cmp > 0
			case ">=":
				match = cmp >= 0
			case "<":
				match = cmp < 0
			case "<=":
				match = cmp <= 0
			default:
				return nil, "tier_operator_unsupported"
			}
		}
		if !match {
			continue
		}
		if actual && s.MatchedTier != i+1 {
			return nil, "recorded_tier_mismatch"
		}
		a := rat(0)
		for k, c := range b.Rates {
			rate, ok := new(big.Rat).SetString(c)
			if !ok || rate.Sign() < 0 || vars[k] == nil {
				return nil, "tier_term_unsupported"
			}
			a.Add(a, new(big.Rat).Mul(rate, vars[k]))
		}
		a.Mul(a, group).Mul(a, big.NewRat(*s.QuotaPerUnit, 1000000))
		return roundedQuota(a, false)
	}
	return nil, "tier_not_found"
}
