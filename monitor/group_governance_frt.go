package monitor

import (
	"fmt"
	"sort"
)

const ggFRTRuleVersion = "p50-v1"
const ggFRTOpenBucketMs = 10000

// A finite-bucket estimate is a point for the rule. An estimate in the open
// bucket supplies a lower bound and the observed maximum, not a point.
type ggFRTRange struct {
	lower, upper float64
	open         bool
}

func ggFRTLatency(ms *float64, open bool, maximum *int64) ggFRTRange {
	if ms == nil || *ms <= 0 {
		return ggFRTRange{}
	}
	if open || *ms > ggFRTOpenBucketMs {
		if maximum == nil || *maximum <= ggFRTOpenBucketMs {
			return ggFRTRange{}
		}
		return ggFRTRange{ggFRTOpenBucketMs, float64(*maximum), true}
	}
	return ggFRTRange{lower: *ms, upper: *ms}
}

func ggP50(f ModelFRTMetrics) ggFRTRange { return ggFRTLatency(f.P50Ms, f.P50Open, f.MaxMs) }

func (r ggFRTRange) point() *float64 {
	if r.lower > 0 && r.lower == r.upper {
		return ggFloat(r.lower)
	}
	return nil
}

func (r ggFRTRange) scale(factor float64) ggFRTRange {
	return ggFRTRange{r.lower * factor, r.upper * factor, r.open}
}

func (r ggFRTRange) maximum(other ggFRTRange) ggFRTRange {
	lower := max(r.lower, other.lower)
	open := (r.lower == lower && r.open) || (other.lower == lower && other.open)
	return ggFRTRange{lower, max(r.upper, other.upper), open}
}

func (r ggFRTRange) above(threshold ggFRTRange) (above, known bool) {
	if r.lower <= 0 || threshold.lower <= 0 {
		return false, false
	}
	if r.lower > threshold.upper || (r.open && r.lower == threshold.upper) {
		return true, true
	}
	return false, r.upper <= threshold.lower
}

func (r ggFRTRange) text() string {
	switch {
	case r.lower <= 0:
		return "未取得"
	case r.lower == ggFRTOpenBucketMs && r.open:
		return ">10 秒"
	case r.lower == r.upper:
		return fmt.Sprintf("%.2f 秒", r.lower/1000)
	default:
		return fmt.Sprintf("%.2f–%.2f 秒", r.lower/1000, r.upper/1000)
	}
}

// R-7 is monotone in each input. The quantiles of the lower and upper
// endpoints therefore bound the quantile of the channels' request P50s.
func ggFRTQuantile(values []ggFRTRange, q float64) ggFRTRange {
	if len(values) == 0 {
		return ggFRTRange{}
	}
	lower := append([]ggFRTRange(nil), values...)
	upper := make([]float64, len(values))
	for i, v := range values {
		upper[i] = v.upper
	}
	sort.Slice(lower, func(i, j int) bool {
		if lower[i].lower == lower[j].lower {
			return !lower[i].open && lower[j].open
		}
		return lower[i].lower < lower[j].lower
	})
	h := float64(len(lower)-1) * q
	i, fraction := int(h), h-float64(int(h))
	lo, open := lower[i].lower, lower[i].open
	if fraction > 0 {
		lo += (lower[i+1].lower - lo) * fraction
		open = open || lower[i+1].open
	}
	return ggFRTRange{lo, *ggQuantile(upper, q), open}
}

func ggFRTReference(v *ggMetrics, p ggPolicy) (ggFRTRange, string) {
	switch {
	case v.Comparison.Count < 2:
		return v.Baseline.frtRange, "自身正常分钟合并后的首字 P50"
	case v.Comparison.Count < p.PercentileChannels:
		return v.Comparison.peerFRT, "同组同模型其他渠道的首字 P50 中位数"
	default:
		return v.Comparison.medianFRT, "同组同模型可比渠道的首字 P50 中位数"
	}
}

func ggCompareFRT(metrics []*ggMetrics, p ggPolicy) {
	var speeds, baselines []ggFRTRange
	var means []float64
	for _, v := range metrics {
		if !ggEligibleFRT(v, p) {
			continue
		}
		speeds = append(speeds, ggP50(v.FRT))
		if v.Baseline.frtRange.lower > 0 {
			baselines = append(baselines, v.Baseline.frtRange)
		}
		if v.FRT.MeanCoverageComplete && v.FRT.MeanMs != nil {
			means = append(means, *v.FRT.MeanMs)
		}
	}
	median := ggFRTQuantile(speeds, .5)
	meanMedian := ggQuantile(means, .5)
	var p80, p90 ggFRTRange
	var meanP80, meanP90 *float64
	if len(speeds) >= p.PercentileChannels {
		p80, p90 = ggFRTQuantile(speeds, .8), ggFRTQuantile(speeds, .9)
	}
	if len(means) >= p.PercentileChannels {
		meanP80, meanP90 = ggQuantile(means, .8), ggQuantile(means, .9)
	}
	var groupBaseline ggFRTRange
	if len(baselines) == len(speeds) {
		groupBaseline = ggFRTQuantile(baselines, .5)
	}
	for _, v := range metrics {
		v.groupP50, v.groupNormalP50 = median, groupBaseline
		var peerSpeeds []ggFRTRange
		var peerMeans []float64
		for _, other := range metrics {
			if other.ChannelID == v.ChannelID || !ggEligibleFRT(other, p) {
				continue
			}
			peerSpeeds = append(peerSpeeds, ggP50(other.FRT))
			if other.FRT.MeanCoverageComplete && other.FRT.MeanMs != nil {
				peerMeans = append(peerMeans, *other.FRT.MeanMs)
			}
		}
		c := ggComparison{
			Count: len(speeds), MedianP50Ms: median.point(), medianFRT: median, peerFRT: ggFRTQuantile(peerSpeeds, .5),
			P50: meanMedian, PeerMedian: ggQuantile(peerMeans, .5), AboveMedianPct: ggRatioPct(v.FRT.MeanMs, meanMedian),
			Method: "少渠道：比较同组同模型其他渠道的首字 P50，并结合自身正常基准；R-7",
		}
		if len(speeds) >= p.PercentileChannels {
			c.p80FRT, c.p90FRT = p80, p90
			c.P80OfP50Ms, c.P90OfP50Ms = c.p80FRT.point(), c.p90FRT.point()
			c.Method = "同组同模型各渠道的首字 P50，每渠道一个值，R-7 线性插值"
		} else if len(speeds) < 2 {
			c.Method = "同类渠道不足；使用自身正常分钟合并后的首字 P50"
		}
		// These fields remain true mean-based reference figures for older
		// readers and reconciliation. They do not enter the speed rules.
		switch {
		case len(means) >= p.PercentileChannels:
			c.P80, c.P90 = meanP80, meanP90
			c.meanReference = meanMedian
		case len(means) >= 2:
			c.meanReference = c.PeerMedian
		default:
			c.meanReference = v.Baseline.MeanMs
		}
		if v.FRT.MeanMs != nil {
			for _, mean := range means {
				if mean <= *v.FRT.MeanMs {
					c.Position++
				}
			}
		}
		v.Comparison = c
		ref, _ := ggFRTReference(v, p)
		above, known := ggP50(v.FRT).above(ref.scale(p.FRTAttention))
		slowShare := v.Over5sPct
		if ref.lower >= 5000 {
			slowShare = v.Over10sPct
		}
		v.LongTail = known && !above && slowShare != nil && *slowShare > 0 && *slowShare < p.MinSlowShare
	}
}

func ggFRTRule(id string, actual, reference, threshold, recovery ggFRTRange, kind string, eligible bool) ggRuleResult {
	rule := ggRuleResult{
		ID: id, Actual: actual.point(), Comparison: reference.point(),
		Threshold: threshold.point(), ComparisonKind: kind,
		Reason: "缺少完整覆盖、有效首字样本或可比的正常基准，速度证据不足",
	}
	if !eligible || reference.lower <= 0 {
		return rule
	}
	hit, hitKnown := actual.above(threshold)
	recovered, recoveryKnown := recovery.above(actual)
	rule.Reason = fmt.Sprintf("典型首字（P50）%s；参照%s %s；触发线 %s", actual.text(), kind, reference.text(), threshold.text())
	if !hitKnown || !recoveryKnown {
		rule.Reason += "；开口桶区间跨越判慢或恢复阈值，速度证据不足"
		return rule
	}
	rule.Eligible, rule.Hit, rule.recovered = true, hit, recovered
	return rule
}

func ggEvaluateFRT(v *ggMetrics, p ggPolicy) (attention, severe, group ggRuleResult) {
	current := ggP50(v.FRT)
	reference, kind := ggFRTReference(v, p)
	recovery := reference.scale(p.RecoveryRatio)
	eligible := ggEligibleFRT(v, p)
	attention = ggFRTRule("frt_attention", current, reference, reference.scale(p.FRTAttention).maximum(v.Comparison.p80FRT), recovery, kind, eligible)
	severe = ggFRTRule("frt_severe", current, reference, reference.scale(p.FRTSevere).maximum(v.Comparison.p90FRT), recovery, kind, eligible)
	if v.Comparison.Count > 1 && v.Comparison.Count < p.PercentileChannels && v.Baseline.frtRange.lower <= 0 {
		severe.Eligible, severe.Hit, severe.recovered = false, false, false
		severe.Reason += "；少渠道且自身正常首字基准待建立，暂不形成暂停条件"
	}
	groupThreshold := v.groupNormalP50.scale(p.GroupSlow)
	groupHit, known := v.groupP50.above(groupThreshold)
	v.GroupSlow = known && groupHit
	group = ggRuleResult{
		ID: "group_slow", Actual: v.groupP50.point(), Comparison: v.groupNormalP50.point(),
		Threshold: groupThreshold.point(), ComparisonKind: "同一渠道集合此前正常首字 P50 的中位数",
		Reason: fmt.Sprintf("当前同组同模型各渠道首字 P50 的中位数 %s；同一渠道集合的正常基准 %s；触发线 %s", v.groupP50.text(), v.groupNormalP50.text(), groupThreshold.text()),
	}
	group.Eligible = eligible && reference.lower > 0 && v.Baseline.frtRange.lower > 0 && known
	group.Hit = group.Eligible && groupHit
	individuallyRecovered, recoveryKnown := recovery.above(current)
	group.recovered = group.Eligible && !groupHit && recoveryKnown && individuallyRecovered
	if !known {
		group.Reason += "；正常基准未建立或区间跨越阈值，速度证据不足"
	}
	return
}

func ggSpeedRule(id string) bool {
	return id == "frt_attention" || id == "frt_severe" || id == "group_slow"
}

func ggOwnP50Slow(v *ggMetrics, p ggPolicy) bool {
	hit, known := ggP50(v.FRT).above(v.Baseline.frtRange.scale(p.GroupSlow))
	return known && hit
}

// Six disjoint buckets, the exact over-3s count and the maximum. The count
// is the sum of the buckets, so it need not be stored twice in the control.
type ggFRTBuckets [8]int64

func ggMinuteFRTBuckets(a modelStatisticsTTFTAggregate) *ggFRTBuckets {
	return &ggFRTBuckets{a.ttft500, a.ttft1k, a.ttft2k, a.ttft5k, a.ttft10k, a.ttftInf, a.over3s, a.maxMs}
}

func (b ggFRTBuckets) observed() int64 {
	return b[0] + b[1] + b[2] + b[3] + b[4] + b[5]
}

func (b *ggFRTBuckets) merge(other ggFRTBuckets) {
	for i := 0; i < 7; i++ {
		b[i] += other[i]
	}
	b[7] = max(b[7], other[7])
}

func (b ggFRTBuckets) view() ModelFRTMetrics {
	return (modelFRTAggregate{hist: modelStatisticsTTFTAggregate{
		ttft500: b[0], ttft1k: b[1], ttft2k: b[2], ttft5k: b[3], ttft10k: b[4], ttftInf: b[5],
		over3s: b[6], maxMs: b[7], observed: b.observed(),
	}}).view(true)
}

func ggBaselineFRT(points []ggPoint, p ggPolicy) ModelFRTMetrics {
	if len(points) < p.BaselineMinutes {
		return ModelFRTMetrics{}
	}
	var merged ggFRTBuckets
	for _, pt := range points {
		if !pt.Complete || pt.Errors > 0 || pt.Pending > 0 {
			return ModelFRTMetrics{}
		}
		if pt.Requests > 0 && pt.Buckets == nil {
			// An old mean-only point may still prove pressure, but not speed.
			return ModelFRTMetrics{}
		}
		if pt.Buckets != nil {
			merged.merge(*pt.Buckets)
		}
	}
	if merged.observed() < int64(p.MinSamples) {
		return ModelFRTMetrics{}
	}
	return merged.view()
}

func ggBootstrapNormalMinutes(v *ggMetrics, p ggPolicy) []ggPoint {
	var candidates []ggPoint
	var speeds []ggFRTRange
	for _, pt := range v.minutes {
		if pt.At >= v.From || pt.At < v.From-int64(p.BaselineMinutes)*60 || !pt.Complete || pt.Errors > 0 || pt.Pending > 0 {
			continue
		}
		if pt.Requests == 0 || pt.Buckets != nil {
			candidates = append(candidates, pt)
		}
		if pt.Buckets != nil {
			if speed := ggP50(pt.Buckets.view()); speed.lower > 0 {
				speeds = append(speeds, speed)
			}
		}
	}
	cutoff := ggFRTQuantile(speeds, .5).scale(p.FRTAttention)
	normal := candidates[:0]
	for _, pt := range candidates {
		if pt.Requests == 0 {
			normal = append(normal, pt)
			continue
		}
		above, known := ggP50(pt.Buckets.view()).above(cutoff)
		if known && !above {
			normal = append(normal, pt)
		}
	}
	return normal
}
