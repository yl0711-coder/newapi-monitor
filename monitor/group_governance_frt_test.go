package monitor

import (
	"context"
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestModelFRTStrictSlowShareAndOpenEdge(t *testing.T) {
	for _, tc := range []struct {
		name        string
		at10, open  int64
		wantOpenP95 bool
	}{
		{name: "exactly ten seconds is a closed bucket edge", at10: 2, open: 1},
		{name: "rank falls past the ten second edge", at10: 1, open: 2, wantOpenP95: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := []modelFRTRow{ggTestRow(0, 1, 17, 3000), ggTestRow(0, 1, tc.at10, 10000), ggTestRow(0, 1, tc.open, 10001)}
			metric := ggAggregate(rows).view(true)
			if metric.Observed == nil || *metric.Observed != 20 || metric.Over3s == nil || *metric.Over3s != 3 || *metric.Over3sPct != 15 {
				t.Fatal("a request at exactly 3s entered the slow count", metric)
			}
			if metric.P50Open || metric.P95Open != tc.wantOpenP95 || !tc.wantOpenP95 && *metric.P95Ms != 10000 {
				t.Fatal("quantile rank crossed the wrong bucket edge", metric)
			}
			wantMean := float64(17*3000+tc.at10*10000+tc.open*10001) / 20
			if metric.MeanMs == nil || *metric.MeanMs != wantMean {
				t.Fatal("display statistic changed the exact mean", metric)
			}
		})
	}
}

func TestGGP50SampleFloorSelectsFifteenOrThirtyMinutes(t *testing.T) {
	for _, n := range []int64{19, 20} {
		const end = 6000
		p := groupGovernancePolicy()
		rows := []modelFRTRow{ggTestRow(5940, 1, n, 1000), ggTestRow(4800, 1, 1, 3000)}
		v := ggBuildMetrics(rows, nil, []ChannelSnap{ggTestChannel(1)}, end, ggTestCoverage(end), p)[0]
		want := 15
		if n == 19 {
			want = 30
		}
		if v.WindowMinutes != want || v.FRT.Observed == nil || *v.FRT.Observed != 20 || !ggEligibleFRT(&v, p) {
			t.Fatal("15/30 minute population or 20-sample floor changed", n, v.WindowMinutes, v.FRT)
		}
	}
}

func TestGGP50LocalReportParityInBothCoverageBranches(t *testing.T) {
	for _, branch := range []struct {
		name        string
		independent bool
	}{{"capacity", false}, {"customer_health_source", true}} {
		t.Run(branch.name, func(t *testing.T) {
			now := modelFRTTestNow
			end := now.Unix()/60*60 - 120
			from := end - 15*60
			m := modelStatisticsWindowFixture(t, branch.independent, now, end, end, end)
			channel := ggTestChannel(1)
			if err := m.storeDB.Create(&channel).Error; err != nil {
				t.Fatal(err)
			}
			for i, input := range []struct{ count, ms int64 }{{20, 1000}, {1, 3000}, {1, 10001}} {
				r := ggTestRow(end-int64(i+1)*60, 1, input.count, input.ms)
				s := r.Row
				user := CapacityUserMinuteSample{BucketTs: r.BucketTs, UserID: 1, ChannelID: s.ChannelID, Grp: s.Group, ModelName: s.Model, Success: r.Success,
					Ttft1k: s.Ttft1k, Ttft5k: s.Ttft5k, TtftInf: s.TtftInf, TtftObserved: s.TtftObserved, TtftOver3s: s.TtftOver3s, TtftMaxMs: s.TtftMaxMs,
					FRTSumMs: &r.FRTSumMs, FRTSumObserved: r.FRTSumObserved, FRTSumVersion: frtSumSemanticsVersion}
				if err := m.storeDB.Create(&user).Error; err != nil {
					t.Fatal(err)
				}
				if !branch.independent {
					minute := MetricSample{BucketTs: r.BucketTs, ChannelID: s.ChannelID, Grp: s.Group, ModelName: s.Model, Success: r.Success,
						Ttft1k: s.Ttft1k, Ttft5k: s.Ttft5k, TtftInf: s.TtftInf, TtftObserved: s.TtftObserved, TtftOver3s: s.TtftOver3s, TtftMaxMs: s.TtftMaxMs}
					if err := m.storeDB.Create(&minute).Error; err != nil {
						t.Fatal(err)
					}
				}
			}
			if !branch.independent {
				if err := m.storeDB.Create(&GroupGovernanceMinuteCoverage{ID: 1, FromTs: end - 3600, ThroughTs: end, Version: stabilityTrafficClassificationVersion}).Error; err != nil {
					t.Fatal(err)
				}
			}
			ctx := context.Background()
			filter := ModelFRTFilter{ChannelID: &channel.ID}
			report, err := m.buildModelFRTSelected(ctx, modelDatesSelection(t, from, end, "exact"), filter, now)
			if err != nil || len(report.Channels) != 1 || !report.Coverage.Complete || report.ActualThroughTs != end {
				t.Fatal("local model FRT report unavailable", report.Coverage, err)
			}
			governance, err := m.readGroupGovernanceMetrics(ctx, now)
			if err != nil || len(governance.Metrics) != 1 || governance.Through != end {
				t.Fatal("local governance window unavailable", governance.Through, err)
			}
			got := report.Channels[0].FRT
			if !reflect.DeepEqual(got, governance.Metrics[0].FRT) || got.MeanMs == nil || *got.MeanMs != float64(33001)/22 || got.Over3s == nil || *got.Over3s != 1 {
				t.Fatal("both paths must keep the exact 22-sample population", got, governance.Metrics[0].FRT)
			}
		})
	}
}

func TestGGP50BaselineMergesNormalMinuteBuckets(t *testing.T) {
	p := groupGovernancePolicy()
	points := make([]ggPoint, p.BaselineMinutes)
	for i := range points {
		points[i] = ggPoint{At: int64(i+1) * 60, Requests: 1, Complete: true, Buckets: &ggFRTBuckets{0, 1, 0, 0, 0, 0, 0, 1000}}
	}
	points[0].Requests = 19
	points[0].Buckets = &ggFRTBuckets{19, 0, 0, 0, 0, 0, 0, 500}
	baseline := ggBaselineView(points, true, p)
	want := 500 + 500.0*(24-19)/29
	if baseline.P50Ms == nil || math.Abs(*baseline.P50Ms-want) > 1e-9 || baseline.MeanMs != nil || !baseline.Frozen {
		t.Fatalf("normal baseline did not merge distribution independently of mean: %+v", baseline)
	}
	points[0].Buckets = nil
	baseline = ggBaselineView(points, false, p)
	if baseline.P50Ms != nil || baseline.RPM == nil || *baseline.RPM != 48.0/30 {
		t.Fatalf("legacy point certified a P50 or lost pressure history: %+v", baseline)
	}
}

func TestGGP50OpenBucketCannotInventSlowdownOrRecovery(t *testing.T) {
	p := groupGovernancePolicy()
	v := ggTestMetrics(1, 16000)[0]
	if !v.FRT.P50Open {
		t.Fatal("fixture did not enter the open bucket")
	}
	v.FRT.MeanMs, v.FRT.MeanCoverageComplete = nil, false
	v.Baseline.frtRange = ggFRTRange{lower: 9000, upper: 9000}
	r, _, _ := ggEvaluateFRT(&v, p)
	if r.Eligible || r.Hit || r.recovered || !strings.Contains(r.Reason, "速度证据不足") {
		t.Fatalf("ambiguous open bucket supplied evidence: %+v", r)
	}
	v.Baseline.frtRange = ggFRTRange{lower: 7500, upper: 7500}
	r, _, _ = ggEvaluateFRT(&v, p)
	if !r.Eligible || !r.Hit || r.recovered || !strings.Contains(r.Reason, ">10 秒") {
		t.Fatalf("lower bound did not prove slowdown: %+v", r)
	}
	v.FRT.CoverageComplete = false
	r, _, _ = ggEvaluateFRT(&v, p)
	if r.Eligible || r.Hit || r.recovered {
		t.Fatal("coverage gap supplied speed evidence", r)
	}
	if above, known := (ggFRTRange{10000, 16000, true}).above(ggFRTRange{lower: 10000, upper: 10000}); !above || !known {
		t.Fatal("strict cutoff misclassified the open edge")
	}
}

func TestGGP50RuleMemorySkipsLegacySpeedStreaks(t *testing.T) {
	p := groupGovernancePolicy()
	r := ggRealtimeReport{Metrics: ggTestMetrics(5, 1000)}
	control := ggControl{}
	ggRecommend(&r, &control, "stable-config", p)
	key := ggMemoryKey(&r.Metrics[0])
	mem := control.Metrics[key]
	for id := range mem.Rules {
		if strings.Contains(id, "/") {
			delete(mem.Rules, id)
		}
	}
	mem.Rules["frt_attention"] = ggRuleMemory{Active: true, Last: 6000, History: []ggHit{{At: 5940, Hit: true}, {At: 6000, Hit: true}}}
	mem.Rules["pressure"] = ggRuleMemory{Active: true, Last: 5940, History: []ggHit{{At: 5940, Hit: true}}}
	mem.Rules["fault_attention"] = ggRuleMemory{Active: true, Last: 5940, History: []ggHit{{At: 5940, Hit: true}}}
	for i := range mem.Normal {
		mem.Normal[i].Buckets = nil
	}
	control.Metrics[key] = mem
	raw, err := json.Marshal(control)
	if err != nil {
		t.Fatal(err)
	}
	var upgraded ggControl
	if err = json.Unmarshal(raw, &upgraded); err != nil {
		t.Fatal(err)
	}
	r = ggRealtimeReport{Metrics: ggTestMetrics(5, 1000)}
	ggRecommend(&r, &upgraded, "stable-config", p)
	got := upgraded.Metrics[key]
	if _, legacy := got.Rules["frt_attention"]; legacy || got.Rules["frt_attention/"+ggFRTRuleVersion].Active {
		t.Fatal("active mean streak entered the P50 rule")
	}
	if !got.Rules["pressure"].Active || !got.Rules["fault_attention"].Active {
		t.Fatal("independent state was lost during a speed-only upgrade")
	}
	if r.Metrics[0].Baseline.P50Ms == nil || *r.Metrics[0].Baseline.P50Ms != 750 {
		t.Fatal("normal baseline not rebuilt from current local minute distributions", r.Metrics[0].Baseline)
	}
}

func TestGGP50RuleReplaySlowsAndRecoversOnClosedMinutes(t *testing.T) {
	p := groupGovernancePolicy()
	control := ggControl{}
	var channels []ChannelSnap
	for id := 1; id <= 5; id++ {
		channels = append(channels, ggTestChannel(id))
	}
	const start = int64(6000)
	const slowUntil = start + 15*60
	firstHit, activeAt, recoveredAt := int64(0), int64(0), int64(0)
	for end := start; end <= slowUntil+20*60; end += 60 {
		var rows []modelFRTRow
		for at := end - 3600; at < end; at += 60 {
			for id := 1; id <= 5; id++ {
				ms := int64(1000)
				if id == 5 && at >= start && at < slowUntil {
					ms = 4000
				}
				row := ggTestRow(at, id, 20, ms)
				if id == 5 && at == start-60 {
					row.Row.Ttft1k, row.Row.TtftInf, row.Row.TtftOver3s, row.Row.TtftMaxMs = 19, 1, 1, 200000
					row.FRTSumMs = 219000
				}
				rows = append(rows, row)
			}
		}
		r := ggRealtimeReport{Metrics: ggBuildMetrics(rows, nil, channels, end, ggTestCoverage(end), p)}
		ggRecommend(&r, &control, "baseline", p)
		for i := range r.Metrics {
			v := &r.Metrics[i]
			if v.ChannelID != 5 {
				continue
			}
			rule := ggFindRule(v, "frt_severe")
			if end == start && (rule.Hit || rule.Active || v.FRT.MeanMs == nil || *v.FRT.MeanMs <= *v.Comparison.P50*p.FRTSevere) {
				t.Fatal("an isolated tail should affect mean without causing a P50 speed hit", v.FRT, *rule)
			}
			if rule.Hit && firstHit == 0 {
				firstHit = end
				if rule.Active {
					t.Fatal("first hit immediately activated the sustained rule")
				}
			}
			if rule.Active && activeAt == 0 {
				activeAt = end
			}
			if activeAt > 0 && !rule.Active && recoveredAt == 0 {
				recoveredAt = end
				if rule.Recoveries != p.RecoveryMinutes {
					t.Fatal("slowdown cleared without sustained recovery", *rule)
				}
			}
		}
	}
	if firstHit <= start || activeAt < firstHit+60 || recoveredAt < slowUntil+int64(p.RecoveryMinutes)*60 {
		t.Fatalf("unexpected P50 rule transition: hit=%d active=%d recovered=%d", firstHit, activeAt, recoveredAt)
	}
	t.Logf("P50 rule replay: hit=%d active=%d recovered=%d", firstHit, activeAt, recoveredAt)
}
