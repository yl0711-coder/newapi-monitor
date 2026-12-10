package metering

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"slices"
	"sort"
)

const RuleVersion = "metering-rules-v4"

// ReferenceSizeRange is shared by the indexed lookup and the rule itself.
func ReferenceSizeRange(size int64, historical bool) (int64, int64) {
	tolerance := min(int64(64), size/20)
	if historical {
		tolerance = max(1, size/10)
	}
	return max(1, size-tolerance), size + min(tolerance, int64(1<<63-1)-size)
}

type Sample struct {
	SourceEpoch                                                        string
	LogID, CreatedAt, ArrivedAt, UserID, ChannelID                     int64
	Model, MappedModel, Group, Path, Encoding, ConfigVersion, Provider string
	Stream                                                             *bool
	RequestBytes, Quota                                                *int64
	Snapshot                                                           Snapshot
	Excluded                                                           bool
}
type RuleConfig struct {
	AsOf, ForwardSeconds       int64
	Truncated                  bool
	MinInput, InputMultiple    int64
	MinHistorical, ClusterHits int
	PriorReference             *Reference
}
type Rule struct {
	Code   string `json:"code"`
	Level  string `json:"level"`
	Status string `json:"status"`
	Reason string `json:"reason"`
}
type ReferenceSample struct {
	SourceEpoch  string            `json:"source_epoch"`
	LogID        int64             `json:"log_id"`
	CreatedAt    int64             `json:"created_at"`
	ChannelID    int64             `json:"channel_id"`
	RequestBytes int64             `json:"request_bytes"`
	Total        int64             `json:"total"`
	Provider     string            `json:"verified_provider_group,omitempty"`
	Cache        *FrozenCacheInput `json:"cache_inputs,omitempty"`
}

// PriceKey binds these cache counts to the historical ratio fields used
// to compute the normalized cost. It is not a supplier identifier.
type FrozenCacheInput struct {
	Fresh                 *int64 `json:"fresh"`
	Read                  *int64 `json:"read"`
	Write                 *int64 `json:"write,omitempty"`
	Write5                *int64 `json:"write_5m,omitempty"`
	Write1                *int64 `json:"write_1h,omitempty"`
	WeightedInputPerToken string `json:"weighted_input_per_token"`
	PriceKey              string `json:"price_key"`
}
type Reference struct {
	Kind                  string            `json:"kind"`
	Version               string            `json:"version"`
	Count                 int               `json:"count"`
	Channels              int               `json:"channels"`
	Providers             int               `json:"providers"`
	High                  *int64            `json:"high"`
	Median                *int64            `json:"median"`
	Frozen                bool              `json:"frozen"`
	Truncated             bool              `json:"truncated"`
	Tolerance             int64             `json:"tolerance_bytes"`
	OriginalTolerance     *int64            `json:"original_tolerance_bytes,omitempty"`
	OriginalVersion       string            `json:"original_version,omitempty"`
	OriginalRecordVersion string            `json:"original_record_version,omitempty"`
	Samples               []ReferenceSample `json:"samples,omitempty"`
	CohortGrade           string            `json:"cohort_grade"`
}
type Assessment struct {
	Rules                 []Rule           `json:"rules"`
	Reference             Reference        `json:"reference"`
	Risk                  bool             `json:"risk"`
	ExcludeFromReference  bool             `json:"exclude_from_reference"`
	RecomputedQuota       *int64           `json:"recomputed_quota"`
	DirectDifferenceQuota *int64           `json:"direct_difference_quota"`
	LossLowQuota          *int64           `json:"loss_low_quota"`
	LossHighQuota         *int64           `json:"loss_high_quota"`
	LossMethod            string           `json:"loss_method,omitempty"`
	LossReason            string           `json:"loss_reason,omitempty"`
	InputMultiple         string           `json:"input_multiple,omitempty"`
	Cache                 *CacheComparison `json:"cache_comparison,omitempty"`
	Gaps                  []string         `json:"gaps,omitempty"`
}

// CacheComparison freezes the fractions that triggered the rule so the
// original references can expire without making the finding unauditable.
type CacheComparison struct {
	FreshFraction         string      `json:"fresh_fraction"`
	ReadFraction          string      `json:"read_fraction"`
	WeightedInputPerToken string      `json:"weighted_input_per_token"`
	Compared              int         `json:"compared"`
	Changed               int         `json:"changed"`
	Samples               []CachePeer `json:"samples"`
}
type CachePeer struct {
	LogID                 int64  `json:"log_id"`
	FreshFraction         string `json:"fresh_fraction"`
	ReadFraction          string `json:"read_fraction"`
	WeightedInputPerToken string `json:"weighted_input_per_token"`
}

func (a *Assessment) rule(code, level, status, reason string) {
	a.Rules = append(a.Rules, Rule{code, level, status, reason})
	if code != "data_gap" && status == "hit" {
		a.Risk = true
	}
	if status == "unavailable" && !slices.Contains(a.Gaps, reason) {
		a.Gaps = append(a.Gaps, reason)
	}
}

// EffectiveThresholds supplies the rule defaults used both for execution and
// for the immutable evidence that identifies that execution.
func (cfg RuleConfig) EffectiveThresholds() RuleConfig {
	if cfg.MinInput <= 0 {
		cfg.MinInput = 20000
	}
	if cfg.InputMultiple <= 1 {
		cfg.InputMultiple = 5
	}
	if cfg.MinHistorical < 2 {
		cfg.MinHistorical = 20
	}
	return cfg
}

func Evaluate(row Sample, candidates []Sample, cfg RuleConfig) Assessment {
	cfg = cfg.EffectiveThresholds()
	if cfg.AsOf <= 0 {
		cfg.AsOf = row.ArrivedAt
	}
	cfg.ForwardSeconds = min(max(cfg.ForwardSeconds, 0), 3600)
	s := row.Snapshot
	a := Assessment{Gaps: slices.Clone(s.Gaps)}
	switch {
	case len(s.FormatErrors) > 0:
		a.rule("usage_format", "exact", "hit", s.FormatErrors[0])
	case s.Total == nil || s.Output == nil:
		a.rule("usage_format", "unavailable", "unavailable", "usage_fields_incomplete")
	default:
		a.rule("usage_format", "exact", "clear", "core_counts_valid")
	}
	price, reason := Quote(s, nil)
	if price == nil || row.Quota == nil || *row.Quota < 0 {
		if reason == "" {
			reason = "actual_quota_missing"
		}
		a.rule("price_difference", "unavailable", "unavailable", reason)
	} else {
		a.RecomputedQuota = price
		diff := *row.Quota - *price
		a.DirectDifferenceQuota = &diff
		if diff != 0 {
			a.rule("price_difference", "exact", "hit", "historical_formula_difference")
		} else {
			a.rule("price_difference", "exact", "clear", "historical_formula_matches")
		}
	}
	ref := selectReference(row, candidates, cfg)
	a.Reference = ref
	reason = "reference_insufficient"
	if ref.Truncated {
		reason = "reference_truncated"
	}
	if ref.Frozen && ref.Count == 0 {
		reason = "reference_frozen_no_stable_version"
	}
	if row.RequestBytes == nil {
		reason = "request_size_unavailable"
	}
	if len(s.FormatErrors) > 0 {
		reason = "usage_invalid"
	}
	if ref.High == nil || ref.Median == nil || *ref.High <= 0 || s.Total == nil || ref.Truncated || len(s.FormatErrors) > 0 {
		a.rule("input_amplification", "unavailable", "unavailable", reason)
	} else {
		multiple := big.NewRat(*s.Total, *ref.High)
		a.InputMultiple = multiple.RatString()
		if *s.Total >= cfg.MinInput && multiple.Cmp(rat(cfg.InputMultiple)) >= 0 {
			a.rule("input_amplification", ref.CohortGrade, "hit", ref.Kind+"_input_above_upper_reference")
			if a.RecomputedQuota != nil && ref.Count >= 3 && (ref.CohortGrade == "correlated" || ref.Kind == "historical") {
				low, lwhy := Quote(s, ref.High)
				high, hwhy := Quote(s, ref.Median)
				if low != nil && high != nil {
					l, h := max(0, *row.Quota-*low), max(0, *row.Quota-*high)
					a.LossLowQuota, a.LossHighQuota = ptr(min(l, h)), ptr(max(l, h))
					a.LossMethod = ref.Kind + "_scaled_cache_v1"
				} else if lwhy != "" {
					a.LossReason = lwhy
				} else {
					a.LossReason = hwhy
				}
			}
		} else {
			a.rule("input_amplification", ref.CohortGrade, "clear", "within_reference_or_low_input")
		}
	}
	a.cacheRule(row)
	if ref.CohortGrade == "inferred" && ref.Count > 0 {
		a.Gaps = append(a.Gaps, "comparability_or_provider_independence_limited")
	}
	if len(a.Gaps) > 0 {
		a.rule("data_gap", "unavailable", "hit", a.Gaps[0])
	} else {
		a.rule("data_gap", "exact", "clear", "required_inputs_available")
	}
	if a.Risk && a.LossLowQuota == nil && a.LossReason == "" {
		switch {
		case a.RecomputedQuota == nil:
			a.LossReason = "historical_price_unavailable"
		case a.DirectDifferenceQuota != nil && *a.DirectDifferenceQuota != 0:
			a.LossReason = "direct_formula_difference_separate"
		default:
			a.LossReason = "comparable_normal_cost_unavailable"
		}
	}
	a.ExcludeFromReference = a.Risk || len(s.FormatErrors) > 0 || s.Total == nil || s.Output == nil
	return a
}
func selectReference(row Sample, peers []Sample, c RuleConfig) Reference {
	ref := Reference{Kind: "none", CohortGrade: "unavailable", Truncated: c.Truncated}
	if row.Stream == nil || row.RequestBytes == nil || *row.RequestBytes <= 0 || row.UserID <= 0 || row.Model == "" || row.Group == "" || row.Path == "" || row.Snapshot.Semantic == "" {
		return ref
	}
	if c.ClusterHits >= 3 {
		p := c.PriorReference
		if p != nil && !p.Truncated && (p.Kind == "contemporary" || p.Kind == "historical") && p.Version != "" && p.Count > 0 && p.Count == len(p.Samples) && p.High != nil && p.Median != nil {
			ref = p.forRequestSize(*row.RequestBytes)
		}
		ref.Frozen = true
		return ref
	}
	if c.Truncated {
		return ref
	}
	// Never use a snapshot not yet observable at the evaluation cutoff, even
	// when the underlying completion time is in the historical search window.
	type identity struct {
		epoch string
		id    int64
	}
	seen := map[identity]bool{}
	var recent, history []Sample
	priceKey := row.Snapshot.ReferencePriceKey()
	for _, p := range peers {
		k := identity{p.SourceEpoch, p.LogID}
		if p.Excluded || p.LogID == 0 || seen[k] || p.ChannelID == row.ChannelID || p.ChannelID <= 0 || p.SourceEpoch != row.SourceEpoch || p.LogID == row.LogID || p.UserID != row.UserID || p.Group != row.Group || p.Model != row.Model || p.MappedModel != row.MappedModel || p.ConfigVersion != row.ConfigVersion || p.Path != row.Path || p.Snapshot.Semantic != row.Snapshot.Semantic || p.Encoding != row.Encoding || p.Stream == nil || *p.Stream != *row.Stream || p.RequestBytes == nil || *p.RequestBytes <= 0 || p.Snapshot.Total == nil || *p.Snapshot.Total <= 0 || p.ArrivedAt <= 0 || p.ArrivedAt > c.AsOf || len(p.Snapshot.FormatErrors) > 0 {
			continue
		}
		if p.Snapshot.ReferencePriceKey() != priceKey {
			continue
		}
		dt := p.CreatedAt - row.CreatedAt
		b := *p.RequestBytes
		if dt < -7*86400 || dt > c.ForwardSeconds {
			continue
		}
		seen[k] = true
		low, high := ReferenceSizeRange(*row.RequestBytes, dt < -3600)
		if b < low || b > high {
			continue
		}
		if dt >= -3600 {
			recent = append(recent, p)
		} else {
			history = append(history, p)
		}
	}
	use := recent
	if len(use) > 0 {
		ref.Kind = "contemporary"
		for _, tol := range []int64{0, 16, 64} {
			var hits []Sample
			for _, p := range use {
				b, q := *p.RequestBytes, *row.RequestBytes
				if max(b, q)-min(b, q) <= tol {
					hits = append(hits, p)
				}
			}
			if len(hits) >= 3 || tol == 64 {
				use = hits
				ref.Tolerance = tol
				break
			}
		}
	} else {
		if len(history) < c.MinHistorical {
			return ref
		}
		ref.Kind = "historical"
		ref.Tolerance = max(1, *row.RequestBytes/10)
		use = history
	}
	if len(use) > 256 {
		ref.Truncated = true
		return ref
	}
	sort.Slice(use, func(i, j int) bool {
		a, b := use[i], use[j]
		if *a.Snapshot.Total != *b.Snapshot.Total {
			return *a.Snapshot.Total < *b.Snapshot.Total
		}
		return a.LogID < b.LogID
	})
	var channels, providers = map[int64]bool{}, map[string]bool{}
	for _, p := range use {
		channels[p.ChannelID] = true
		if p.Provider != "" {
			providers[p.Provider] = true
		}
	}
	ref.Count, ref.Channels, ref.Providers = len(use), len(channels), len(providers)
	ref.High = ptr(*use[len(use)-1].Snapshot.Total)
	lo, hi := *use[(len(use)-1)/2].Snapshot.Total, *use[len(use)/2].Snapshot.Total
	ref.Median = ptr(hi - (hi-lo)/2)
	ref.CohortGrade = "inferred"
	if ref.Kind == "contemporary" && ref.Count >= 3 && ref.Providers >= 2 && row.Encoding == "identity" && row.ConfigVersion != "" && row.MappedModel != "" {
		ref.CohortGrade = "correlated"
	}
	// Freeze each approved numerical sample so the rank and the upper
	// envelope can be audited after ordinary observations have expired.
	hash := sha256.New()
	enc := json.NewEncoder(hash)
	for _, p := range use {
		evidence := ReferenceSample{SourceEpoch: p.SourceEpoch, LogID: p.LogID, CreatedAt: p.CreatedAt, ChannelID: p.ChannelID, RequestBytes: *p.RequestBytes, Total: *p.Snapshot.Total, Provider: p.Provider}
		evidence.Cache = freezeCacheInput(p.Snapshot)
		_ = enc.Encode(evidence)
		ref.Samples = append(ref.Samples, evidence)
	}
	_ = enc.Encode([]any{ref.Kind, ref.CohortGrade, ref.Tolerance, ref.Providers, ref.Channels, RuleVersion})
	ref.Version = hex.EncodeToString(hash.Sum(nil))
	return ref
}

// Keep the original witnesses. If the new request needs a wider tolerance,
// publish the applied tolerance and bind it to its original frozen version.
func (r Reference) forRequestSize(size int64) Reference {
	low, high := ReferenceSizeRange(size, r.Kind == "historical")
	var delta int64
	for _, sample := range r.Samples {
		if sample.RequestBytes < low || sample.RequestBytes > high {
			return Reference{Kind: "none", CohortGrade: "unavailable"}
		}
		delta = max(delta, max(size, sample.RequestBytes)-min(size, sample.RequestBytes))
	}
	if delta > r.Tolerance {
		if r.OriginalTolerance == nil {
			r.OriginalTolerance, r.OriginalVersion = ptr(r.Tolerance), r.Version
		}
		r.Tolerance = delta
		h := sha256.New()
		_ = json.NewEncoder(h).Encode([]any{r.OriginalVersion, r.Tolerance, RuleVersion})
		r.Version = hex.EncodeToString(h.Sum(nil))
	}
	return r
}

// ReferencePriceKey identifies the frozen pricing contract, independently of
// the request's usage quantities and which tier those quantities selected.
func (s Snapshot) ReferencePriceKey() string {
	h := sha256.New()
	enc := json.NewEncoder(h)
	_ = enc.Encode([]any{PricingVersion, s.LayoutVersion, s.Semantic, s.Mode, s.BillingSource, s.PriceBlock, s.QuotaPerUnit, s.Tiers})
	for _, k := range []string{"cache_ratio", "cache_creation_ratio", "cache_creation_ratio_5m", "cache_creation_ratio_1h", "model_ratio", "completion_ratio", "model_price", "group_ratio", "user_group_ratio"} {
		f := s.field(k)
		_ = enc.Encode([3]string{f.State, f.Value, f.Reason})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func freezeCacheInput(s Snapshot) *FrozenCacheInput {
	if s.Mode != "ratio" || s.PriceBlock != "" || s.BillingSource != "wallet" {
		return nil
	}
	cost, why := s.weightedInput()
	if why != "" || s.Total == nil || *s.Total <= 0 || s.Fresh == nil || s.Read == nil {
		return nil
	}
	return &FrozenCacheInput{Fresh: s.Fresh, Read: s.Read, Write: s.Write, Write5: s.field("cache_creation_tokens_5m").Int64(), Write1: s.field("cache_creation_tokens_1h").Int64(), WeightedInputPerToken: cost.Quo(cost, rat(*s.Total)).RatString(), PriceKey: s.ReferencePriceKey()}
}
func (a *Assessment) cacheRule(row Sample) {
	s := row.Snapshot
	input := freezeCacheInput(s)
	if input == nil || a.Reference.Truncated {
		a.rule("cache_structure", "unavailable", "unavailable", "cache_comparison_unavailable")
		return
	}
	own, _ := new(big.Rat).SetString(input.WeightedInputPerToken)
	fresh, read := big.NewRat(*s.Fresh, *s.Total), big.NewRat(*s.Read, *s.Total)
	cache := CacheComparison{FreshFraction: fresh.RatString(), ReadFraction: read.RatString(), WeightedInputPerToken: own.RatString()}
	var comparable, changed int
	for _, p := range a.Reference.Samples {
		t := p.Cache
		if t == nil || t.PriceKey != input.PriceKey || p.Total <= 0 || t.Fresh == nil || t.Read == nil || *t.Fresh < 0 || *t.Read < 0 || *t.Fresh > p.Total || *t.Read > p.Total {
			continue
		}
		d := max(*s.Total, p.Total) - min(*s.Total, p.Total)
		if d > *s.Total/10 {
			continue
		}
		pc, ok := new(big.Rat).SetString(t.WeightedInputPerToken)
		if !ok || pc.Sign() < 0 {
			continue
		}
		comparable++
		pf, pr := big.NewRat(*t.Fresh, p.Total), big.NewRat(*t.Read, p.Total)
		cache.Samples = append(cache.Samples, CachePeer{p.LogID, pf.RatString(), pr.RatString(), pc.RatString()})
		fd := new(big.Rat).Sub(fresh, pf)
		rd := new(big.Rat).Sub(pr, read)
		if fd.Cmp(big.NewRat(1, 2)) >= 0 && rd.Cmp(big.NewRat(1, 2)) >= 0 && own.Cmp(new(big.Rat).Mul(pc, rat(2))) >= 0 {
			changed++
		}
	}
	cache.Changed, cache.Compared = changed, comparable
	a.Cache = &cache
	if comparable < 3 {
		a.rule("cache_structure", "unavailable", "unavailable", "cache_reference_insufficient")
	} else if changed*2 > comparable {
		a.rule("cache_structure", "inferred", "hit", "cache_mix_shift_ttl_route_or_content_unverified")
	} else {
		a.rule("cache_structure", "inferred", "clear", "no_material_cache_mix_shift")
	}
}
