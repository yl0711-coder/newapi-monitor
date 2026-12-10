package monitor

import (
	"encoding/base64"
	"encoding/json"
	"sort"
	"strings"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
)

type ggWindowMinuteReasons struct {
	reasons        []ggErrorReason
	read           int64 // Physical rows prove source coverage even for a repeated attempt.
	byReason       map[string]int
	ambiguousScope bool
	conflictRefs   []string // Once per attempt and reporting scope, independent of the physical read count.
}

func (v *ggMetrics) recordScopeConflicts(at int64, refs []string) {
	if at < v.From || len(refs) == 0 {
		return
	}
	if v.conflictMinutes == nil {
		v.conflictMinutes = make(map[string]int64)
	}
	for _, ref := range refs {
		v.conflictMinutes[ref] = at
	}
}

// Model totals have already been added to the channel. Drop overlapping
// attempts from the later minute so the channel and its trend agree.
func (v *ggMetrics) mergeModelScopeConflicts(model *ggMetrics, points map[int64]ggPoint) {
	if len(model.conflictMinutes) == 0 {
		return
	}
	if v.conflictMinutes == nil {
		v.conflictMinutes = make(map[string]int64)
	}
	for ref, at := range model.conflictMinutes {
		previous, found := v.conflictMinutes[ref]
		if !found {
			v.conflictMinutes[ref] = at
			continue
		}
		v.conflictMinutes[ref] = min(previous, at)
		duplicateAt := max(previous, at)
		pt := points[duplicateAt]
		pt.Pending--
		points[duplicateAt] = pt
		v.Pending--
	}
}

func (m *ggWindowMinuteReasons) add(why ggErrorReason, count int64, samples []ggErrorSample) {
	if count == 0 {
		return
	}
	key := ggErrorReasonKey(why)
	i, found := m.byReason[key]
	if !found {
		i = len(m.reasons)
		why.Count, why.DuplicateRows, why.Samples = 0, 0, nil
		m.reasons = append(m.reasons, why)
		m.byReason[key] = i
	}
	reason := &m.reasons[i]
	reason.Count += count
	for _, sample := range samples {
		if len(reason.Samples) >= 6 {
			break
		}
		duplicate := false
		for _, prior := range reason.Samples {
			if prior == sample || sample.RequestID != "" && prior.RequestID == sample.RequestID {
				duplicate = true
				break
			}
		}
		if !duplicate {
			reason.Samples = append(reason.Samples, sample)
		}
	}
}

type ggWindowAttempt struct {
	first         ggMinuteKey
	reason        *ggErrorReason
	samples       []ggErrorSample
	conflict      bool
	scopeConflict bool
	locations     map[ggMinuteKey][]ggErrorSample
}

// An earlier observation may lack a cause later recorded for the same
// attempt. Missing evidence alone cannot contradict an exact verdict.
func ggMissingAttemptCause(why ggErrorReason) bool {
	return why.Pending && why.Variant == "missing_evidence" && !IncidentResponsibility(why.ResponsibilityCode).AssignsBlame()
}

func (a *ggWindowAttempt) merge(k ggMinuteKey, why *ggErrorReason, samples []ggErrorSample) {
	current := a.reason
	if k != a.first {
		if a.locations == nil {
			a.locations = map[ggMinuteKey][]ggErrorSample{a.first: a.samples}
		}
		if len(a.locations[k]) == 0 {
			a.locations[k] = samples
		}
	}
	if k.ggMetricKey != a.first.ggMetricKey {
		a.scopeConflict = true
	}
	if k.ggMetricKey != a.first.ggMetricKey || current.Status != 0 && why.Status != 0 && current.Status != why.Status ||
		current.Code != "" && why.Code != "" && current.Code != why.Code {
		a.conflict = true
	} else if ggMissingAttemptCause(*current) && why.EvidenceLevel == observability.EvidenceExact {
		a.first, a.reason, a.samples = k, why, samples
		return
	} else if ggMissingAttemptCause(*why) && current.EvidenceLevel == observability.EvidenceExact {
		return
	} else if !ggCompatibleAttemptVerdict(*current, *why) {
		a.conflict = true
	} else if current.Code != why.Code {
		// Both observations establish the same 503 verdict. Keep the row
		// which recorded its code and the sample proving that code.
		if why.Code != "" {
			a.first, a.reason, a.samples = k, why, samples
		}
		return
	}
	if k.At < a.first.At || k.At == a.first.At && ggKey(k.ggMetricKey) < ggKey(a.first.ggMetricKey) {
		a.first, a.reason, a.samples = k, why, samples
	}
}

func ggDecodeStoredReasons(row GroupGovernanceErrorMinute) ([]ggStoredErrorReason, bool) {
	if len(row.ReasonsJSON) > 256*1024 || row.FailedRead < 0 || row.AnomalyRead < 0 || row.FailedRead > row.Failed || row.AnomalyRead > row.Anomaly {
		return nil, false
	}
	var reasons []ggStoredErrorReason
	if json.Unmarshal([]byte(row.ReasonsJSON), &reasons) != nil {
		return nil, false
	}
	var read int64
	for _, why := range reasons {
		if why.Count <= 0 || why.DuplicateRows < 0 || why.Attributed && why.Pending || !ggErrorReasonMetadataValid(why.ggErrorReason) ||
			int64(len(why.AttemptRefs)) > why.Count || len(why.SampleRefs) > 0 && len(why.SampleRefs) != len(why.Samples) {
			return nil, false
		}
		for _, ref := range why.AttemptRefs {
			decoded, err := base64.RawURLEncoding.DecodeString(ref)
			if err != nil || len(decoded) != 16 {
				return nil, false
			}
		}
		read += why.Count + why.DuplicateRows
	}
	return reasons, read == row.FailedRead+row.AnomalyRead
}

// Separate the current window from its history. A duplicate outside the
// selected window must never consume the only observation inside it.
func ggWindowAttemptReasons(rows []modelFRTRow, errors []GroupGovernanceErrorMinute, historyFrom, from, end int64) map[ggMinuteKey]*ggWindowMinuteReasons {
	type sourceCounts struct{ failed, anomaly int64 }
	counts := map[ggMinuteKey]sourceCounts{}
	for _, r := range rows {
		k := ggMinuteKey{ggMetricKey{strings.TrimSpace(r.Row.Group), strings.TrimSpace(r.Row.Model), r.Row.ChannelID}, r.BucketTs}
		c := counts[k]
		c.failed += r.Failed
		c.anomaly += r.Anomaly
		counts[k] = c
	}
	out := map[ggMinuteKey]*ggWindowMinuteReasons{}
	windows := [2]map[string]*ggWindowAttempt{{}, {}}
	for _, e := range errors {
		if e.Version != groupGovernanceErrorVersion || e.BucketTs < historyFrom || e.BucketTs >= end {
			continue
		}
		k := ggMinuteKey{ggMetricKey{e.Grp, e.Model, e.ChannelID}, e.BucketTs}
		c := counts[k]
		if e.Failed > c.failed || e.Anomaly > c.anomaly {
			continue
		}
		raw, valid := ggDecodeStoredReasons(e)
		if !valid {
			continue
		}
		minute := &ggWindowMinuteReasons{read: e.FailedRead + e.AnomalyRead, byReason: map[string]int{}}
		out[k] = minute
		attempts := windows[0]
		if e.BucketTs >= from {
			attempts = windows[1]
		}
		for i := range raw {
			why := &raw[i]
			samples := map[string][]ggErrorSample{}
			for j, sample := range why.Samples {
				ref := ""
				if j < len(why.SampleRefs) {
					ref = why.SampleRefs[j]
				}
				samples[ref] = append(samples[ref], sample)
			}
			minute.add(why.ggErrorReason, why.Count-int64(len(why.AttemptRefs)), samples[""])
			for _, ref := range why.AttemptRefs {
				prior := attempts[ref]
				if prior == nil {
					attempts[ref] = &ggWindowAttempt{first: k, reason: &why.ggErrorReason, samples: samples[ref]}
					continue
				}
				prior.merge(k, &why.ggErrorReason, samples[ref])
			}
		}
	}
	for _, attempts := range windows {
		// Stable source samples across publication, restart and unordered DB reads.
		refs := make([]string, 0, len(attempts))
		for ref := range attempts {
			refs = append(refs, ref)
		}
		sort.Strings(refs)
		for _, ref := range refs {
			a := attempts[ref]
			why := *a.reason
			if a.conflict {
				why = ggErrorReason{RuleID: logChainAttemptRuleID, RuleVersion: logChainUnifiedRuleVersion, Variant: "evidence_gap",
					FaultClass: observability.FaultTelemetryGap, EvidenceLevel: observability.EvidenceUnavailable,
					ResponsibilityCode: string(RespInsufficientEvidence), Responsibility: RespInsufficientEvidence.DisplayName(),
					Reason: "同一根请求和尝试存在不一致的错误证据，需核对该尝试的来源", Missing: []string{"consistent_attempt_evidence"}, Pending: true}
			}
			if a.scopeConflict {
				why.Reason = "同一请求尝试记录在多个渠道、分组或模型下，归属待核对"
				why.Missing = []string{"consistent_attempt_scope"}
				first := map[ggMetricKey]ggMinuteKey{}
				for k := range a.locations {
					out[k].ambiguousScope = true
					if prior, ok := first[k.ggMetricKey]; !ok || k.At < prior.At {
						first[k.ggMetricKey] = k
					}
				}
				for _, k := range first {
					out[k].conflictRefs = append(out[k].conflictRefs, ref)
					out[k].add(why, 1, a.locations[k])
				}
				continue
			}
			out[a.first].add(why, 1, a.samples)
		}
	}
	return out
}

func ggCompatibleAttemptVerdict(a, b ggErrorReason) bool {
	if a.Code != b.Code && !(a.Status == 503 && a.Attributed && (a.Code == "" || b.Code == "")) {
		return false
	}
	return a.RuleID == b.RuleID && a.RuleVersion == b.RuleVersion && a.Variant == b.Variant && a.FaultClass == b.FaultClass && a.ResponsibilityCode == b.ResponsibilityCode &&
		a.Status == b.Status && a.Attributed == b.Attributed && a.Pending == b.Pending && a.Capacity == b.Capacity && a.Unavailable == b.Unavailable
}

func ggScopeConflictWindows(metrics []*ggMetrics, p ggPolicy) []ggConflictWindow {
	var windows []ggConflictWindow
	for _, n := range []int{p.WindowMinutes, p.ExpandedMinutes} {
		w := ggConflictWindow{Minutes: n}
		refs := map[string]bool{}
		for _, m := range metrics {
			if m.WindowMinutes != n {
				continue
			}
			w.Requests += m.Requests
			w.Pending += m.Pending - m.ScopeConflicts
			for ref := range m.conflictMinutes {
				refs[ref] = true
			}
		}
		if len(refs) > 0 {
			w.Conflicts = int64(len(refs))
			w.Pending += w.Conflicts
			windows = append(windows, w)
		}
	}
	return windows
}
