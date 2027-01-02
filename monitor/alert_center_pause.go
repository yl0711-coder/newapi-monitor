package monitor

import (
	"fmt"
	"slices"
	"strings"
)

type acPauseScope struct {
	group string
	proof ggChannelEvidence
}

// Scope is a display string, not a parseable ID. Reconstruct the full set
// from published channel evidence and compare the sorted multiset, including
// collisions where both the group and model names contain slashes.
func acZoneGovernance(report *ggRealtimeReport) acBatch {
	invalid := acBatch{Status: "暂停建议的范围、窗口或承接依据不足"}
	if report.Status != "ready" && report.Status != "ok" {
		return invalid
	}
	channels := map[int][]acPauseScope{}
	for _, c := range report.Channels {
		for _, e := range c.Evidence {
			channels[c.ChannelID] = append(channels[c.ChannelID], acPauseScope{c.Group, e})
		}
	}
	b := acBatch{Through: report.Through, Status: "ok"}
	seen := map[int]bool{}
	for _, a := range report.Actions {
		if a.Kind != "pause" {
			continue
		}
		fact, ok := acPauseFact(a, channels[a.ChannelID], report.Through)
		if !ok || seen[a.ChannelID] {
			return invalid
		}
		seen[a.ChannelID] = true
		b.Facts = append(b.Facts, fact)
	}
	if report.PauseCount != len(b.Facts) {
		return invalid
	}
	b.Position = acRevision(b.Facts)
	return b
}

func acPauseFact(a ggAction, scope []acPauseScope, end int64) (acFact, bool) {
	if a.ChannelID <= 0 || len(a.Triggers) == 0 || len(scope) == 0 {
		return acFact{}, false
	}
	keys := map[string]acPauseScope{}
	var display, groups, models, causes, also, backups, identity []string
	start := end
	for _, v := range scope {
		e := v.proof
		if v.group == "" || e.Key == "" || e.Model == "" || e.From <= 0 || e.From >= e.To || e.To > end || keys[e.Key].group != "" {
			return acFact{}, false
		}
		keys[e.Key] = v
		identity = append(identity, wbJSON([]string{"scope", v.group, e.Model}))
		display = append(display, v.group+" / "+e.Model)
		groups = ggAppendUnique(groups, v.group)
		models = ggAppendUnique(models, e.Model)
		start = min(start, e.From)
		proven := false
		for _, alt := range e.Alternatives {
			if alt.ChannelID > 0 && alt.ChannelID != a.ChannelID && alt.Success > 0 && alt.Headroom > 0 {
				proven = true
				backups = ggAppendUnique(backups, fmt.Sprint(alt.ChannelID))
			}
		}
		if !proven {
			return acFact{}, false
		}
	}
	slices.Sort(display)
	if !slices.Equal(display, slices.Sorted(slices.Values(a.Scope))) {
		return acFact{}, false
	}
	for _, t := range a.Triggers {
		v, ok := keys[t.MetricKey]
		if !ok || !t.Rule.Active || !t.Rule.Eligible || t.ChannelID != a.ChannelID || t.Group != v.group || t.Model != v.proof.Model || t.From != v.proof.From || t.To != v.proof.To {
			return acFact{}, false
		}
		identity = append(identity, wbJSON([]string{"trigger", t.Group, t.Model}))
		causes = ggAppendUnique(causes, t.Group)
	}
	for _, g := range groups {
		if !slices.Contains(causes, g) {
			also = append(also, g)
		}
	}
	lines := []string{"触发分组 " + acLabels(causes)}
	if len(also) > 0 {
		lines = append(lines, "同时影响 "+acLabels(also))
	}
	lines = append(lines, "涉及模型 "+acLabels(models), "承接渠道 "+acLabels(backups)+" · 仅供管理员复核，未自动执行")
	title := fmt.Sprintf("分组 %s · 建议暂停渠道 %d %s", acLabels(groups), a.ChannelID, acSafeName(a.Triggers[0].ChannelName))
	slices.Sort(identity)
	summary := acSummary{Label: title, From: start, Lines: lines, Binding: wbDigest("ac/pause", append(identity, fmt.Sprint(a.ChannelID))...)}
	return acFact{Subject: fmt.Sprintf("渠道 %d", a.ChannelID), Stamp: end, Through: end, Hit: true, Evidence: wbJSON(summary)}, true
}

func acLabels(names []string) string {
	slices.Sort(names)
	labels := make([]string, 0, 12)
	for _, name := range names[:min(12, len(names))] {
		labels = append(labels, acSafeName(name))
	}
	if len(names) > 12 {
		labels = append(labels, fmt.Sprintf("等 %d 项", len(names)))
	}
	return strings.Join(labels, "、")
}
