package monitor

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
)

func TestGGAttemptRestoresExactCauseAfterMissingObservation(t *testing.T) {
	k := ggMinuteKey{ggMetricKey{"g", "m", 1}, 600}
	later := k
	later.At += 60
	weak := ggErrorReason{Pending: true, Variant: "missing_evidence", ResponsibilityCode: string(RespInsufficientEvidence)}
	strong := ggErrorReason{Variant: "service_unavailable", Status: 503, Attributed: true, ResponsibilityCode: string(RespUpstream), EvidenceLevel: observability.EvidenceExact}
	a := ggWindowAttempt{first: k, reason: &weak}
	a.merge(later, &strong, nil)
	a.merge(k, &weak, nil)
	if a.conflict || a.reason != &strong || a.first != later {
		t.Fatal("an incomplete observation replaced the exact bound cause", a)
	}
	weak.Status = 429
	a.merge(k, &weak, nil)
	if !a.conflict {
		t.Fatal("conflicting status was silently dropped")
	}
}

func TestGGWindowDeduplicatesBoundAttemptsAcrossMinutes(t *testing.T) {
	const end int64 = 6000
	type event struct {
		at      int64
		channel int
		attempt string
		status  int
	}
	events := []event{
		{5040, 1, "cross-boundary", 503}, {5100, 1, "cross-boundary", 503},
		{5760, 1, "retry-a", 503}, {5820, 1, "retry-a", 503}, {5820, 1, "retry-b", 503},
		{5880, 1, "conflict", 503}, {5940, 1, "conflict", 502},
		{5940, 1, "same-minute", 503}, {5940, 1, "same-minute", 502},
		{5880, 1, "changed-channel", 503}, {5940, 2, "changed-channel", 503},
	}
	m := newTestMonitor(t)
	byMinute := map[ggMinuteKey][]LogChainRow{}
	for i, e := range events {
		row := LogChainRow{ID: int64(i + 1), CreatedAt: e.at, ChannelID: int64(e.channel), Group: "g", ModelName: "m", Type: 5, RequestID: "sample-root",
			Content: "status_code=" + strconv.Itoa(e.status) + ", upstream unavailable", UpstreamStatusCode: e.status}
		row.DiagnosticFacts = logChainParseDiagnosticFacts("", `{"error_source":"upstream","attempt_id":"`+e.attempt+`"}`, "logs", e.at)
		k := ggMinuteKey{ggMetricKey{"g", "m", e.channel}, e.at}
		byMinute[k] = append(byMinute[k], row)
	}
	var rows []modelFRTRow
	for k, logs := range byMinute {
		b := CapacityUserMinuteSample{BucketTs: k.At, ChannelID: k.Channel, Grp: k.Group, ModelName: k.Model, Failed: int64(len(logs))}
		p := newGGErrorProjection([]CapacityUserMinuteSample{b})
		for _, r := range logs {
			f := logChainAttributeFaultWithEvidence(r, nil)
			if !f.Unified.GovernanceEligible {
				t.Fatal("input missing exact evidence", f.Unified)
			}
			p.observe(r, f)
			p.observe(r, f)
		}
		for i := 0; i < 2; i++ {
			if err := p.publish(m.storeDB, end); err != nil {
				t.Fatal(err)
			}
		}
		r := ggTestRow(k.At, k.Channel, 0, 0)
		r.Failed = int64(len(logs))
		rows = append(rows, r)
	}
	var stored []GroupGovernanceErrorMinute
	if err := m.storeDB.Order("bucket_ts DESC").Find(&stored).Error; err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{15, 30} {
		metrics := ggBuildWindowMetrics(rows, stored, []ChannelSnap{ggTestChannel(1), ggTestChannel(2)}, end, ggTestCoverage(end), groupGovernancePolicy(), n)
		var requests, eligible, pending, other int64
		for _, v := range metrics {
			if !v.RequestsComplete || v.ErrorsComplete || v.FaultRate != nil || v.ScopeConflicts != 1 {
				t.Fatal("channel with conflicting attempt has a complete fault rate", n, v.ChannelID)
			}
			requests += v.Requests
			eligible += v.Errors
			pending += v.Pending
			other += v.KnownOther
			for _, why := range v.Reasons {
				if why.Pending && (why.Variant != "evidence_gap" || why.ResponsibilityCode != string(RespInsufficientEvidence)) {
					t.Fatal("conflict was attributed", why)
				}
			}
			payload, err := json.Marshal(v)
			if err != nil || strings.Contains(string(payload), "attempt_refs") || strings.Contains(string(payload), "sample_refs") || strings.Contains(string(payload), ggAttemptDigest("sample-root", "retry-a")) {
				t.Fatal("local deduplication keys exposed in report")
			}
		}
		wantRequests := int64(len(events))
		if n == 15 {
			wantRequests--
		}
		if requests != wantRequests || eligible != 3 || pending != 4 || other != 0 {
			t.Fatalf("%dm requests=%d eligible=%d pending=%d other=%d", n, requests, eligible, pending, other)
		}
		report := ggRealtimeReport{Metrics: metrics}
		ggRecommend(&report, &ggControl{}, "config", groupGovernancePolicy())
		if len(report.ConflictWindows) != 1 || report.ConflictWindows[0] != (ggConflictWindow{Minutes: n, Requests: wantRequests, Pending: 3, Conflicts: 1}) || len(report.Channels) != 2 {
			t.Fatal("invalid window totals", report.ConflictWindows)
		}
		for _, c := range report.Channels {
			wantPending, wantErrors, wantRows := int64(3), int64(3), wantRequests-1
			if c.ChannelID == 2 {
				wantPending, wantErrors, wantRows = 1, 0, 1
			}
			if c.Requests != wantRows || c.Errors != wantErrors || c.Pending != wantPending || c.ScopeConflicts != 1 || c.FaultRate != nil || c.ErrorsComplete ||
				!strings.Contains(strings.Join(c.Decision.Gaps, " "), "归属冲突，渠道故障率不可计算") {
				t.Fatalf("%dm channel=%d rows=%d errors=%d pending=%d conflicts=%d complete=%t rate=%v gaps=%v", n, c.ChannelID, c.Requests, c.Errors, c.Pending, c.ScopeConflicts, c.ErrorsComplete, c.FaultRate, c.Decision.Gaps)
			}
			if payload, err := json.Marshal(c); err != nil || strings.Contains(string(payload), ggAttemptDigest("sample-root", "changed-channel")) {
				t.Fatal("channel report exposed an attempt reference", err)
			}
		}
	}
}

func TestGGScopeConflictDeduplicatesModelsInSameChannel(t *testing.T) {
	p := groupGovernancePolicy()
	const end int64 = 6000
	var rows []modelFRTRow
	var errors []GroupGovernanceErrorMinute
	for i, model := range []string{"m", "m2", "m"} {
		id := 1
		if i == 2 {
			id = 2
		}
		at := end - int64(i+1)*60
		r := ggTestRow(at, id, 0, 0)
		r.Row.Model, r.Failed = model, 1
		rows = append(rows, r)
		b, err := ggMarshalStoredErrorReasons([]ggErrorReason{{Count: 1, Attributed: true, Reason: "test cause", attemptRefs: []string{ggAttemptDigest("root", "attempt")}}})
		if err != nil {
			t.Fatal(err)
		}
		errors = append(errors, GroupGovernanceErrorMinute{BucketTs: at, Grp: "g", Model: model, ChannelID: id, Failed: 1, FailedRead: 1, Version: p.ErrorVersion, ReasonsJSON: string(b)})
	}
	report := ggRealtimeReport{Metrics: ggBuildMetrics(rows, errors, []ChannelSnap{ggTestChannel(1), ggTestChannel(2)}, end, ggTestCoverage(end), p)}
	ggRecommend(&report, &ggControl{}, "config", p)
	if len(report.ConflictWindows) != 2 || len(report.Channels) != 2 {
		t.Fatal(report.ConflictWindows, len(report.Channels))
	}
	for _, w := range report.ConflictWindows {
		if w.Conflicts != 1 || w.Pending != 1 || w.Requests != 3 {
			t.Fatal(w)
		}
	}
	for _, c := range report.Channels {
		var trendPending int64
		for _, pt := range c.Trend {
			trendPending += pt.Pending
		}
		if c.Pending != 1 || trendPending != 1 || c.Errors != 0 || c.FaultRate != nil || len(c.Reasons) != 1 || c.Reasons[0].Count != 1 {
			t.Fatal("model overlap inflated channel counts", c.ChannelID, c.Pending, trendPending, c.Reasons)
		}
	}
}

func TestGGOldAttemptScopePublicationAwaitsRebuild(t *testing.T) {
	m := newTestMonitor(t)
	now := time.Now().Unix()
	p := groupGovernancePolicy()
	p.ErrorVersion = 7
	old := ggRealtimeReport{Version: p.Version, Policy: p, Through: now - 60, Status: "ready", AdviceReady: true, Actions: []ggAction{{ID: "old"}}, Channels: []ggChannelMetrics{{ggMetrics: ggMetrics{ErrorsComplete: true, FaultRate: ggFloat(0)}}}}
	b, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&GroupGovernanceRealtimeState{ID: 1, ReportJSON: string(b), Generation: 1, UpdatedAt: now}).Error; err != nil {
		t.Fatal(err)
	}
	got, err := m.loadGroupGovernanceRealtime(context.Background())
	if err != nil || got.Status != "pending" || got.Through != old.Through || got.AdviceReady || len(got.Channels) > 0 || len(got.Actions) > 0 {
		t.Fatal(got, err)
	}
}

func TestGGV7ErrorRebuildAndPublication(t *testing.T) {
	m := ggPublicationFixture(t)
	ctx := t.Context()
	now := modelFRTTestNow
	end := customerHealthSourceFinalizedThrough(now)
	at := end - 60
	if err := m.storeDB.Model(&CapacityUserMinuteSample{}).Where("bucket_ts=?", at).Update("anomaly", 1).Error; err != nil {
		t.Fatal(err)
	}
	oldReason := ggErrorReason{RuleID: "LC-ATTEMPT-OUTCOME", RuleVersion: "2026-11-29.3", Variant: "timeout",
		FaultClass: observability.FaultTransportTimeout, EvidenceLevel: observability.EvidenceExact,
		ResponsibilityCode: string(RespUpstream), Attributed: true, Count: 1, attemptRefs: []string{ggAttemptDigest("fixture-root", "try-1")}}
	reasons, err := ggMarshalStoredErrorReasons([]ggErrorReason{oldReason})
	if err != nil {
		t.Fatal(err)
	}
	old := GroupGovernanceErrorMinute{BucketTs: at, ChannelID: 1, Grp: "g", Model: "m", Anomaly: 1, AnomalyRead: 1, Version: 7, ReasonsJSON: string(reasons), CapturedAt: at}
	if err := m.storeDB.Create(&old).Error; err != nil {
		t.Fatal(err)
	}
	// The older candidate remains for the next bounded pass.
	if err := m.storeDB.Create(&CapacityUserMinuteSample{BucketTs: at - 60, UserID: 1, ChannelID: 1, Grp: "g", ModelName: "m", Success: 1}).Error; err != nil {
		t.Fatal(err)
	}
	older := GroupGovernanceErrorMinute{BucketTs: at - 60, ChannelID: 1, Grp: "g", Model: "m", Version: 7, ReasonsJSON: "null"}
	if err := m.storeDB.Create(&older).Error; err != nil {
		t.Fatal(err)
	}
	report, err := m.readGroupGovernanceMetrics(ctx, now)
	if err != nil || len(report.Metrics) != 1 {
		t.Fatal(report.Metrics, err)
	}
	pre := report.Metrics[0]
	if pre.Pending != 1 || pre.Errors != 0 || pre.ErrorsComplete || pre.ErrorCapturedAt != 0 || len(pre.Reasons) != 0 {
		t.Fatalf("v7 minute counted before repair: %+v", pre)
	}

	// A stored report with actions can have no channel rows (old writer).
	// Its persisted control contains a frozen baseline admitted under v7.
	p := groupGovernancePolicy()
	p.ErrorVersion = 7
	var control ggControl
	ggRecommend(&report, &control, ggConfigurationKey([]GroupGovernanceGroup{{Grp: "g", Current: true}}), p)
	key := ggMemoryKey(&report.Metrics[0])
	mem := control.Metrics[key]
	mem.Last, mem.Frozen = end, true
	oldBaselineMinute := end - 7200
	mem.Normal = []ggPoint{{At: oldBaselineMinute, Complete: true}}
	mem.Rules["unavailable"] = ggRuleMemory{Last: end, Active: true, BeforeActive: true}
	control.Metrics[key] = mem
	report.Channels, report.Status, report.AdviceReady = []ggChannelMetrics{}, "ready", true
	report.Actions, report.AdjustmentCount = []ggAction{{ID: "old-v7"}}, 1
	pack := func(v any) []byte {
		t.Helper()
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		z, err := ggPackPublication(raw)
		if err != nil {
			t.Fatal(err)
		}
		return z
	}
	if err = m.storeDB.Create(&GroupGovernanceRealtimePublication{ID: 1, Generation: 8, UpdatedAt: now.Unix(), ReportGz: pack(report), ControlGz: pack(control)}).Error; err != nil {
		t.Fatal(err)
	}
	read, err := m.loadGroupGovernanceRealtime(ctx)
	if err != nil || read.Status != "pending" || read.Through != end || read.AdviceReady || len(read.Actions) != 0 || read.AdjustmentCount != 0 {
		t.Fatal("v7 actions still published", read, err)
	}

	m.prodDB = newFakeProdDB(t)
	const raw = `{"request_path":"/v1/responses","attempt_id":"try-1","error_source":"upstream","failure_stage":"redacted","transport_error":"upstream_timeout","stream_status":{"error_count":1,"response_status":"failed"}}`
	if _, err := m.prodDB.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,`group`,request_id,other,prompt_tokens,completion_tokens,quota,is_stream) VALUES(1,1,1,?,2,'m','g','fixture-root',?,1,0,50,1)", at, raw); err != nil {
		t.Fatal(err)
	}
	if err := m.rebuildGroupGovernanceErrorMinute(ctx, now.Unix()); err != nil {
		t.Fatal(err)
	}
	var versions []int
	if err := m.storeDB.Model(&GroupGovernanceErrorMinute{}).Order("bucket_ts asc").Pluck("version", &versions).Error; err != nil || len(versions) != 2 || versions[0] != 7 || versions[1] != groupGovernanceErrorVersion {
		t.Fatal("one pass must repair only the latest minute", versions, err)
	}
	if err := m.syncGroupGovernanceRealtime(ctx, now); err != nil {
		t.Fatal(err)
	}
	read, err = m.loadGroupGovernanceRealtime(ctx)
	if err != nil || read.Through != end || read.Policy.ErrorVersion != groupGovernanceErrorVersion || len(read.Channels) != 1 || len(read.Actions) != 0 {
		t.Fatal("republication", read, err)
	}
	channel := read.Channels[0]
	if channel.Errors != 0 || channel.Pending != 1 || len(channel.Reasons) != 1 || !channel.Reasons[0].Pending || channel.Reasons[0].ResponsibilityCode != string(RespInsufficientEvidence) || channel.Reasons[0].Attributed {
		t.Fatal("repaired timeout still attributed", channel.Reasons)
	}
	view, current := ggLoadPublication(t, m)
	var published ggRealtimeReport
	if err := json.Unmarshal(view.Report, &published); err != nil || len(published.Actions) != 0 || published.AdjustmentCount != 0 || published.Policy.ErrorVersion != groupGovernanceErrorVersion {
		t.Fatal("old recommendation survived in stored report", published.Actions, err)
	}
	memory, ok := current.Metrics[key]
	if !ok || current.ErrorVersion != groupGovernanceErrorVersion || memory.Last != end || memory.Rules["unavailable"].Active {
		t.Fatal("v7 control reused after refresh", memory, current.ErrorVersion)
	}
	for _, minute := range memory.Normal {
		if minute.At == oldBaselineMinute {
			t.Fatal("v7 baseline survived the rule change")
		}
	}
}

func TestGGConfirmed503SupplementalCode(t *testing.T) {
	m := newTestMonitor(t)
	const end int64 = 6000
	p := groupGovernancePolicy()
	for _, span := range []struct {
		name        string
		first, last int64
	}{
		{"same_minute", end - 60, end - 60},
		{"across_minutes", end - 120, end - 60},
	} {
		for _, tc := range []struct {
			name     string
			codes    []string
			wantCode string
			pending  int64
		}{
			{"missing_then_recorded", []string{"", "service_unavailable"}, "service_unavailable", 0},
			{"recorded_then_missing", []string{"service_unavailable", ""}, "service_unavailable", 0},
			{"same_code", []string{"service_unavailable", "service_unavailable"}, "service_unavailable", 0},
			{"different_codes", []string{"maintenance", "service_unavailable"}, "", 1},
			{"different_codes_reverse", []string{"service_unavailable", "maintenance"}, "", 1},
			{"missing_between_conflicting_codes", []string{"maintenance", "", "service_unavailable"}, "", 1},
		} {
			t.Run(span.name+"/"+tc.name, func(t *testing.T) {
				counts := map[int64]int64{}
				times := make([]int64, len(tc.codes))
				for i := range times {
					times[i] = span.last
					if i == 0 {
						times[i] = span.first
					}
					counts[times[i]]++
				}
				var facts []CapacityUserMinuteSample
				var rows []modelFRTRow
				for ts, count := range counts {
					facts = append(facts, CapacityUserMinuteSample{BucketTs: ts, ChannelID: 1, Grp: "g", ModelName: "m", Failed: count})
					r := ggTestRow(ts, 1, 0, 0)
					r.Failed = count
					rows = append(rows, r)
				}
				proj := newGGErrorProjection(facts)
				for i, code := range tc.codes {
					other := `{"attempt_id":"same-attempt","error_source":"upstream","status_code":503,"error_code":"` + code + `"}`
					row := customerHealthDiagnosticRow(LogChainRow{ID: int64(i + 1), CreatedAt: times[i], Type: 5, RequestID: "same-root", ChannelID: 1, Group: "g", ModelName: "m", Content: "status_code=503, upstream unavailable"}, other)
					row.DiagnosticFacts = logChainParseDiagnosticAcquisitionFacts(row.Content, other, "logs", times[i])
					f := logChainAttributeFaultWithEvidence(row, nil)
					if !f.Unified.GovernanceEligible || f.Unified.UpstreamStatus != 503 || f.Unified.ErrorCode != code || f.Unified.Variant != "service_unavailable" {
						t.Fatal("incorrect fixture verdict", f.Unified)
					}
					proj.observe(row, f)
					proj.observe(row, f)
				}
				if err := proj.publish(m.storeDB, end); err != nil {
					t.Fatal(err)
				}
				for _, order := range []string{"bucket_ts ASC", "bucket_ts DESC"} {
					var stored []GroupGovernanceErrorMinute
					if err := m.storeDB.Where("bucket_ts >= ? AND bucket_ts <= ?", span.first, span.last).Order(order).Find(&stored).Error; err != nil {
						t.Fatal(err)
					}
					var read int64
					for _, s := range stored {
						if s.Version != groupGovernanceErrorVersion {
							t.Fatal("obsolete projection", s.Version)
						}
						read += s.FailedRead
					}
					if read != int64(len(tc.codes)) {
						t.Fatal("lost physical coverage", read)
					}
					for _, n := range []int{15, 30} {
						report := ggRealtimeReport{Metrics: ggBuildWindowMetrics(rows, stored, []ChannelSnap{ggTestChannel(1)}, end, ggTestCoverage(end), p, n)}
						ggRecommend(&report, &ggControl{}, "fixture", p)
						c := report.Channels[0]
						wantRate := float64(1-tc.pending) * 100 / float64(read)
						if c.FaultRate == nil || *c.FaultRate != wantRate {
							t.Fatalf("%s/%dm rate=%v, want %v", order, n, c.FaultRate, wantRate)
						}
						if !c.ErrorsComplete || c.Requests != read || c.Errors != 1-tc.pending || c.Pending != tc.pending || c.KnownOther != 0 || len(c.Reasons) != 1 || c.Reasons[0].Count != 1 || c.Reasons[0].Code != tc.wantCode {
							t.Fatalf("%s/%dm requests=%d confirmed=%d pending=%d other=%d reasons=%v", order, n, c.Requests, c.Errors, c.Pending, c.KnownOther, c.Reasons)
						}
						why := c.Reasons[0]
						if tc.pending == 0 {
							if !why.Attributed || why.Status != 503 || why.Variant != "service_unavailable" || why.ResponsibilityCode != string(RespUpstream) || len(why.Samples) != 1 {
								t.Fatal("missing exact 503 cause", why)
							}
							if tc.codes[why.Samples[0].LogID-1] != tc.wantCode {
								t.Fatal("wrong evidence sample", why.Samples)
							}
						} else if why.Attributed || why.Variant != "evidence_gap" || why.ResponsibilityCode != string(RespInsufficientEvidence) {
							t.Fatal("code conflict was attributed", why)
						}
					}
				}
			})
		}
	}
}
