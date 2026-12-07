package monitor

import (
	"context"
	"testing"

	analysis "github.com/yl0711-coder/newapi-monitor/internal/customeranalysis"
)

func TestCustomerAnalysisVerifiedMinuteHours(t *testing.T) {
	for _, name := range []string{"valid", "zero", "incomplete", "wrong_version", "projection", "requests", "tokens", "consume", "refund", "negative", "bad_hash", "pending_proof", "orphan_rows", "native_conflict", "unpublished", "missing_member"} {
		t.Run(name, func(t *testing.T) {
			m, r, day := newCustomerAnalysisFixture(t)
			r.rollups = map[int64]map[analysis.Window]analysis.Value{}
			must := func(e error) {
				t.Helper()
				if e != nil {
					t.Fatal(e)
				}
			}
			must(m.storeDB.AutoMigrate(&ChannelSnap{}))
			must(m.storeDB.Create(&MetricFinalizeState{ID: 1, CoverageFromTs: day, NextTs: day + 86400, SemanticsVersion: stabilityTrafficClassificationVersion}).Error)
			count := int64(3)
			if name == "zero" {
				count = 0
			}
			must(m.storeDB.Create(&CapacityUserMinuteSample{BucketTs: day + 60, UserID: 1, ChannelID: 1, Success: count, Tokens: 20, Quota: 100, RefundQuota: 30}).Error)
			must(m.storeDB.Create(&MetricSample{BucketTs: day + 60, ChannelID: 1, Success: count, Tokens: 20}).Error)
			must(m.storeDB.Create(&UsageDailyFact{DateTs: day, UserID: 1, Requests: count, PromptTokens: 20, ConsumeQuota: 100, RefundQuota: 30}).Error)
			switch name {
			case "incomplete":
				must(m.storeDB.Model(&MetricFinalizeState{}).Where("id=1").Update("coverage_from_ts", day+60).Error)
			case "wrong_version":
				must(m.storeDB.Model(&CapacityUserMinuteSample{}).Where("user_id=1").Update("traffic_class_version", -1).Error)
			case "projection":
				must(m.storeDB.Model(&MetricSample{}).Where("channel_id=1").Update("success", 99).Error)
			case "requests":
				must(m.storeDB.Model(&UsageDailyFact{}).Where("user_id=1").Update("requests", 4).Error)
			case "tokens":
				must(m.storeDB.Model(&UsageDailyFact{}).Where("user_id=1").Update("prompt_tokens", 21).Error)
			case "consume":
				must(m.storeDB.Model(&UsageDailyFact{}).Where("user_id=1").Update("consume_quota", 101).Error)
			case "refund":
				must(m.storeDB.Model(&UsageDailyFact{}).Where("user_id=1").Update("refund_quota", 31).Error)
			case "negative":
				must(m.storeDB.Model(&CapacityUserMinuteSample{}).Where("user_id=1").Update("quota", -1).Error)
			case "bad_hash", "pending_proof":
				seedAnalysisHour(t, m, 1, day+3600, nil)
				updates := map[string]any{"content_hash": "damaged"}
				if name == "pending_proof" {
					updates = map[string]any{"status": "pending", "completed_at": 0}
				}
				must(m.storeDB.Model(&UsageFactMemberHourState{}).Where("user_id=1").Updates(updates).Error)
			case "orphan_rows":
				must(m.storeDB.Create(&UsageHourFact{HourTs: day + 3600, DayTs: day, UserID: 1, Requests: 1}).Error)
			case "native_conflict":
				seedAnalysisHour(t, m, 1, day+3600, []UsageHourFact{{HourTs: day + 3600, DayTs: day, UserID: 1, Requests: 1}})
			case "unpublished":
				r.through = day + 23*3600
			case "missing_member":
				r.ids = []int64{1, 2}
			}
			p := singleAnalysisPlan("hour", day, day+3600)
			rows, e := r.readHours(context.Background(), p)
			must(e)
			v := rows[p.Pairs[0].Current]
			expected := name == "valid" || name == "zero"
			if v.Available != expected {
				t.Fatalf("available=%v expected=%v reason=%s", v.Available, expected, v.Reason)
			}
			if !expected {
				if v.Totals != nil {
					t.Fatal("unknown returned counters")
				}
				return
			}
			want := analysis.Totals{Requests: count, Tokens: 20, ConsumeQuota: 100, RefundQuota: 30}
			if v.Source != "verified_minute_rollup" || *v.Totals != want {
				t.Fatalf("rollup %+v", v)
			}
			empty := singleAnalysisPlan("hour", day+23*3600, day+86400)
			values, e := r.readHours(context.Background(), empty)
			must(e)
			if z := values[empty.Pairs[0].Current]; !z.Available || *z.Totals != (analysis.Totals{}) {
				t.Fatal("certified empty hour missing")
			}
			dims, e := r.periodBreakdown(context.Background(), p.Pairs[0].Current, []TrackedUser{{UserID: 1, Username: "synthetic"}}, "hour")
			must(e)
			if !dims.Summary.Available || *dims.Summary.Totals != want {
				t.Fatalf("dimensions inconsistent: %+v", dims)
			}
		})
	}
}
