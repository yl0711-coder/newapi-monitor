package monitor

import (
	"encoding/json"
	"strconv"
	"testing"
)

func TestGGStatusSplitPreservesUnavailableRun(t *testing.T) {
	const end int64 = 6000
	var rows []modelFRTRow
	var minutes []GroupGovernanceErrorMinute
	for offset := int64(1); offset <= 2; offset++ {
		at := end - offset*60
		reasons := []ggErrorReason{{RuleID: "upstream_unavailable", Code: "gateway", Status: 502, Reason: "gateway error", Attributed: true, Unavailable: true, Count: 2, Samples: []ggErrorSample{{RequestID: strconv.FormatInt(at, 10) + "a"}}},
			{RuleID: "upstream_unavailable", Code: "gateway", Status: 503, Reason: "gateway error", Attributed: true, Unavailable: true, Count: 2, Samples: []ggErrorSample{{RequestID: strconv.FormatInt(at, 10) + "b"}}}}
		data, _ := json.Marshal(reasons)
		rows = append(rows, modelFRTRow{BucketTs: at, Failed: 4, Row: modelStatisticsRow{Group: "g", Model: "a", ChannelID: 1}})
		minutes = append(minutes, GroupGovernanceErrorMinute{BucketTs: at, ChannelID: 1, Grp: "g", Model: "a", Failed: 4, FailedRead: 4, Version: groupGovernanceErrorVersion, ReasonsJSON: string(data)})
	}
	channel := ggTestChannel(1)
	channel.Models = "a"
	metrics := ggBuildWindowMetrics(rows, minutes, []ChannelSnap{channel}, end, ggTestCoverage(end), groupGovernancePolicy(), 15)
	if len(metrics) != 1 || metrics[0].FailureRun.Attempts != 8 || metrics[0].FailureRun.Distinct != 4 {
		t.Fatalf("status split broke sustained proof: metrics=%d", len(metrics))
	}
}

func TestGGMixedHTTPStatusesKeepCountsAtEveryAggregation(t *testing.T) {
	const end int64 = 6000
	var rows []modelFRTRow
	var minutes []GroupGovernanceErrorMinute
	want := map[int]int64{502: 3, 503: 6, 504: 1, 524: 2}
	for mi, model := range []string{"a", "b"} {
		for offset := int64(1); offset <= 2; offset++ {
			at := end - offset*60
			batch := []CapacityUserMinuteSample{{BucketTs: at, ChannelID: 1, Grp: "g", ModelName: model, Failed: 3}}
			p := newGGErrorProjection(batch)
			statuses := []int{502, 503, 503}
			if mi == 1 && offset == 2 {
				statuses = []int{504, 524, 524}
			}
			for i, status := range statuses {
				r := LogChainRow{ID: at*10 + int64(mi*3+i), CreatedAt: at, Type: 5, ChannelID: 1, ModelName: model, Group: "g", Content: "status_code=" + strconv.Itoa(status) + ", upstream unavailable"}
				r.RequestID = strconv.FormatInt(r.ID, 10)
				r.DiagnosticFacts = logChainParseDiagnosticFacts("", `{"attempt_id":"attempt-1"}`, "logs", at)
				p.observe(r, logChainFault{Fault: faultUnknown})
			}
			k := ggMinuteKey{ggMetricKey{"g", model, 1}, at}
			var reasons []ggErrorReason
			for _, reason := range p.reasons[k] {
				reasons = append(reasons, *reason)
			}
			if len(reasons) != 2 {
				t.Fatalf("minute collapsed HTTP statuses: %+v", reasons)
			}
			data, _ := json.Marshal(reasons)
			minute := *p.rows[k]
			minute.ReasonsJSON = string(data)
			minutes = append(minutes, minute)
			rows = append(rows, modelFRTRow{BucketTs: at, Success: 20, Failed: 3, Row: modelStatisticsRow{Group: "g", Model: model, ChannelID: 1}})
		}
	}
	// Three gateway minutes and one timeout minute each contain three attempts.
	channel := ggTestChannel(1)
	channel.Models = "a,b"
	for _, n := range []int{15, 30} {
		metrics := ggBuildWindowMetrics(rows, minutes, []ChannelSnap{channel}, end, ggTestCoverage(end), groupGovernancePolicy(), n)
		counts := map[int]int64{}
		for _, metric := range metrics {
			if metric.Errors != 6 || metric.Requests != 46 {
				t.Fatalf("model totals changed: %+v", metric)
			}
			for _, reason := range metric.Reasons {
				counts[reason.Status] += reason.Count
			}
		}
		for status, count := range want {
			if counts[status] != count {
				t.Fatalf("%d minute window HTTP %d: %d, want %d", n, status, counts[status], count)
			}
		}
		report := ggRealtimeReport{Metrics: metrics}
		ggRecommend(&report, &ggControl{}, "config", groupGovernancePolicy())
		if len(report.Channels) != 1 || report.Channels[0].Errors != 12 || report.Channels[0].Requests != 92 {
			t.Fatalf("channel totals changed: %+v", report.Channels)
		}
		counts = map[int]int64{}
		for _, reason := range report.Channels[0].Reasons {
			counts[reason.Status] += reason.Count
		}
		for status, count := range want {
			if counts[status] != count {
				t.Fatalf("channel HTTP %d: %d, want %d", status, counts[status], count)
			}
		}
	}
}
