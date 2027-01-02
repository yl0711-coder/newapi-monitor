package monitor

import (
	"slices"
	"sort"
	"strconv"
	"strings"
)

func acGovernance(r acRule, report *ggRealtimeReport) acBatch {
	b := acBatch{Status: "建议未就绪或配置、窗口、承接证据不足"}
	if report == nil || !report.AdviceReady || !report.ConfigReady || !report.RequestsComplete || report.Through <= 0 || report.Status == "stale" || report.Status == "deferred" {
		return b
	}
	if r.Zone == "governance" {
		return acZoneGovernance(report)
	}
	// Use the evidence stored with this publication. The transient Metrics
	// slice is absent when reloading a report from SQLite.
	type proof struct {
		group   string
		channel int
		metric  ggChannelEvidence
	}
	evidence := map[string]proof{}
	covered := map[string]bool{}
	for _, channel := range report.Channels {
		for _, e := range channel.Evidence {
			if e.Key == "" {
				continue
			}
			if e.From != 0 || e.To != 0 {
				if e.From <= 0 || e.To <= e.From || e.To > report.Through {
					continue
				}
				if channel.Group != "" && (r.Model == "" || r.Model == e.Model) && (r.Channel == "" || r.Channel == strconv.Itoa(channel.ChannelID)) {
					covered[channel.Group] = true
				}
			}
			evidence[e.Key] = proof{channel.Group, channel.ChannelID, e}
		}
	}
	seen := map[string]bool{}
	for _, a := range report.Actions {
		channel := strconv.Itoa(a.ChannelID)
		if a.Kind != "pause" || r.Channel != "" && r.Channel != channel {
			continue
		}
		if a.ChannelID <= 0 || len(a.Triggers) == 0 || len(a.Scope) == 0 {
			return acBatch{Status: b.Status}
		}
		relevant := slices.ContainsFunc(a.Scope, func(g string) bool { return acAllowed(r.Scope, g) })
		if !relevant {
			continue
		}
		valid := false
		otherModel := false
		var models, backups []string
		for _, t := range a.Triggers {
			if acAllowed(r.Scope, t.Group) {
				if r.Model != "" && t.Model != "" && r.Model != t.Model {
					otherModel = true
					continue
				}
				if t.From <= 0 || t.To <= t.From || t.To > report.Through || !t.Rule.Active || !t.Rule.Eligible || t.Group != "" && !slices.Contains(a.Scope, t.Group) {
					return acBatch{Status: b.Status}
				}
				p := evidence[t.MetricKey]
				e := p.metric
				if p.channel != 0 && p.channel != t.ChannelID || p.group != "" && p.group != t.Group || e.Model != "" && e.Model != t.Model || e.From != 0 && (e.From != t.From || e.To != t.To) {
					return acBatch{Status: b.Status}
				}
				var proven bool
				for _, alt := range e.Alternatives {
					if alt.ChannelID > 0 && alt.ChannelID != a.ChannelID && alt.Success > 0 && alt.Headroom > 0 {
						proven = true
						backups = ggAppendUnique(backups, strconv.Itoa(alt.ChannelID))
					}
				}
				if !proven || t.ChannelID != a.ChannelID || t.Model == "" || t.MetricKey == "" {
					return acBatch{Status: b.Status}
				}
				models = ggAppendUnique(models, t.Model)
				covered[t.Group] = true
				valid = true
			}
		}
		if !valid {
			if otherModel {
				continue
			}
			return acBatch{Status: b.Status}
		}
		scope := append([]string{}, a.Scope...)
		sort.Strings(scope)
		key := "渠道 " + channel + " / " + strings.Join(scope, "、")
		if a.Subtype != "channel" {
			key += " / " + a.Group
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		b.Facts = append(b.Facts, acFact{Subject: key, Stamp: report.Through, Through: report.Through, Hit: true, Evidence: "已发布暂停建议 · " + strings.Join(scope, "、") + " · 模型 " + strings.Join(models, "、") + " · 承接渠道 " + strings.Join(backups, "、") + " · 仅供人工复核"})
	}
	if r.Model != "" && len(covered) == 0 {
		return acBatch{Status: b.Status}
	}
	if r.Scope != "*" {
		for _, g := range acScope(r.Scope) {
			if !covered[g] {
				return acBatch{Status: b.Status}
			}
		}
	}
	b.Through = report.Through
	b.Status = "ok"
	return b
}
