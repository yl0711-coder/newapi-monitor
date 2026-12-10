package monitor

import (
	"encoding/json"
	"testing"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
)

func TestGGProjectionCarriesUnifiedReasonMetadata(t *testing.T) {
	row := LogChainRow{ID: 1, CreatedAt: 120, Type: 5, ChannelID: 7, Group: "g", ModelName: "m", Content: "status_code=502, bad gateway"}
	fault := logChainAttributeFaultWithEvidence(row, nil)
	projection := newGGErrorProjection([]CapacityUserMinuteSample{{BucketTs: 120, ChannelID: 7, Grp: "g", ModelName: "m", Failed: 1}})
	projection.observe(row, fault)
	key := ggMinuteKey{ggMetricKey{"g", "m", 7}, 120}
	var got *ggErrorReason
	for _, reason := range projection.reasons[key] {
		got = reason
	}
	if got == nil || got.FaultClass != observability.FaultUpstream5xx || got.EvidenceLevel == "" || got.ResponsibilityCode != string(RespUpstream) || got.RuleVersion != logChainUnifiedRuleVersion {
		t.Fatalf("统一元数据未进入治理投影: %+v", got)
	}
	if len(got.Missing) == 0 {
		t.Fatal("统一投影未保留缺失字段")
	}
	b, err := json.Marshal(got)
	if err != nil || len(b) == 0 {
		t.Fatal("治理原因无法序列化", err)
	}
}

func TestGGProjectionRejectsOldVersionInWindowCompleteness(t *testing.T) {
	reason, _ := json.Marshal([]ggErrorReason{{RuleID: "old", Reason: "旧规则", Responsibility: faultUpstream, Attributed: true, Count: 1}})
	rows := []modelFRTRow{ggTestRow(60, 1, 0, 1000)}
	rows[0].Failed = 1
	errors := []GroupGovernanceErrorMinute{{BucketTs: 60, ChannelID: 1, Grp: "g", Model: "m", Failed: 1, FailedRead: 1, Version: groupGovernanceErrorVersion - 1, ReasonsJSON: string(reason)}}
	metrics := ggBuildMetrics(rows, errors, []ChannelSnap{ggTestChannel(1)}, 120, ggTestCoverage(120), groupGovernancePolicy())
	if len(metrics) != 1 || metrics[0].ErrorsComplete {
		t.Fatalf("旧版本错误行未进入待重建状态: %+v", metrics)
	}
}

func TestGGReasonMetadataValidationRejectsPartialCurrentProjection(t *testing.T) {
	if ggErrorReasonMetadataValid(ggErrorReason{FaultClass: observability.FaultUpstream5xx, RuleVersion: logChainUnifiedRuleVersion}) {
		t.Fatal("部分统一元数据不应通过缓存校验")
	}
	if !ggErrorReasonMetadataValid(ggErrorReason{RuleID: "legacy", Count: 1}) {
		t.Fatal("完整旧格式应保留读取兼容")
	}
}
