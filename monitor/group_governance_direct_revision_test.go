package monitor

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
)

// TestGGDirect402ProjectionJSONKeepsThePublicReasonContract ensures the
// serialized diagnosis and governance projections carry the same owner,
// code, variant, and human-readable reason. Testing only the in-memory
// unified evidence would miss stale JSON cached by the API or after restart.
func TestGGDirect402ProjectionJSONKeepsThePublicReasonContract(t *testing.T) {
	cases := []struct {
		name, code, variant, reason, owner string
	}{
		{name: "platform user quota", code: "insufficient_user_quota", variant: "quota_insufficient", reason: "上游报告我方账号额度不足", owner: string(RespPlatform)},
		{name: "platform quota exceeded", code: "account_quota_exceeded", variant: "quota_exceeded", reason: "上游报告我方账号额度超限", owner: string(RespPlatform)},
		{name: "upstream balance", code: "insufficient_balance", variant: "balance", reason: "上游账号余额不足", owner: string(RespUpstream)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: tc.name, ChannelID: 7, UpstreamStatusCode: 402, Content: "status_code=402, " + tc.reason}, `{"attempt_id":"json-attempt","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402,"code":"`+tc.code+`","message":"`+tc.reason+`"}}`)
			fault := logChainAttributeFaultWithEvidence(row, nil)
			if fault.Unified == nil || fault.Diagnosis == nil {
				t.Fatalf("missing unified result: %+v", fault)
			}
			logChainApplyFault(&row, fault)
			if row.FaultReason != tc.reason || row.Diagnosis == nil || row.Diagnosis.Reason != tc.reason || row.FaultEvidence == nil || row.FaultEvidence.Reason != tc.reason {
				t.Fatalf("row projections did not share the current reason: row=%+v diagnosis=%+v evidence=%+v", row.FaultReason, row.Diagnosis, row.FaultEvidence)
			}
			projection, ok := ggErrorReasonFromUnified(fault.Unified)
			if !ok {
				t.Fatalf("unified result did not produce a governance projection: %+v", fault.Unified)
			}
			if !projection.Attributed || projection.ResponsibilityCode != tc.owner || projection.Variant != tc.variant || projection.Code != tc.code || projection.Reason != tc.reason {
				t.Fatalf("governance projection mismatch: %+v", projection)
			}
			for name, value := range map[string]any{
				"row":            row,
				"fault_evidence": fault.Unified,
				"diagnosis":      fault.Diagnosis,
				"governance":     projection,
			} {
				raw, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				text := string(raw)
				for _, want := range []string{tc.code, tc.variant, tc.reason, tc.owner} {
					if !strings.Contains(text, want) {
						t.Fatalf("%s JSON missing %q: %s", name, want, text)
					}
				}
			}
		})
	}
}

func TestGGDirectGeneric402And429RemainPending(t *testing.T) {
	for _, tc := range []struct {
		name, content, other string
		status               int
		class                observability.FaultClass
	}{
		{"generic 402", "status_code=402, payment required", `{"attempt_id":"attempt-1","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402}}`, 402, observability.FaultAuthQuotaAccount},
		{"generic 429", "status_code=429, too many requests", `{"attempt_id":"attempt-1","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":429}}`, 429, observability.FaultRateLimitCapacity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: "request-1", ChannelID: 7, UpstreamStatusCode: tc.status, Content: tc.content}, tc.other)
			fault := logChainAttributeFaultWithEvidence(row, nil)
			if fault.Unified == nil || fault.Unified.FaultClass != tc.class || fault.Unified.GovernanceEligible || fault.Unified.Responsibility != RespInsufficientEvidence {
				t.Fatalf("通用状态码不应进入渠道责任分子: %+v", fault.Unified)
			}
			if fault.Diagnosis == nil || fault.Diagnosis.CauseKnown {
				t.Fatalf("通用状态码不应生成确定诊断: %+v", fault.Diagnosis)
			}
			projection := newGGErrorProjection([]CapacityUserMinuteSample{{BucketTs: 0, ChannelID: 7, Grp: "", ModelName: "", Failed: 1}})
			projection.observe(row, fault)
			for _, reason := range projection.reasons[ggMinuteKey{ggMetricKey{"", "", 7}, 0}] {
				if reason.RuleID != fault.Diagnosis.RuleID || reason.RuleVersion != fault.Diagnosis.Version || reason.Pending == false {
					t.Fatalf("待判治理原因未复用统一规则身份: %+v diagnosis=%+v", reason, fault.Diagnosis)
				}
			}
		})
	}
}

func TestGGDirectDistinguishesPlatformAccountFromUpstream(t *testing.T) {
	upstream := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: "request-1", ChannelID: 7, UpstreamStatusCode: 402, Content: "status_code=402, insufficient account balance"}, `{"attempt_id":"attempt-1","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402,"message":"insufficient account balance"}}`)
	platformAccount := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: "request-2", ChannelID: 7, UpstreamStatusCode: 402, Content: "status_code=402, insufficient user quota"}, `{"attempt_id":"attempt-2","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402,"code":"insufficient_user_quota","message":"insufficient user quota"}}`)
	for _, tc := range []struct {
		name string
		row  LogChainRow
		want IncidentResponsibility
	}{
		{"upstream balance", upstream, RespUpstream},
		{"platform account code", platformAccount, RespPlatform},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fault := logChainAttributeFaultWithEvidence(tc.row, nil)
			if fault.Unified == nil || fault.Unified.Responsibility != tc.want || !fault.Unified.GovernanceEligible || fault.Unified.FaultClass != observability.FaultAuthQuotaAccount {
				t.Fatalf("责任语义未按同次证据区分: %+v", fault.Unified)
			}
			if fault.Diagnosis == nil || fault.Diagnosis.ResponsibilityCode != string(tc.want) || fault.Diagnosis.RuleID != fault.Unified.RuleID || fault.Diagnosis.Version != fault.Unified.RuleVersion {
				t.Fatalf("诊断未复用统一结果: diagnosis=%+v evidence=%+v", fault.Diagnosis, fault.Unified)
			}
		})
	}
}

func TestGGDirect402SeparatesQuotaAndBalanceOwnership(t *testing.T) {
	for _, tc := range []struct {
		name, content, other, variant, reason string
		owner                                 IncidentResponsibility
	}{
		{
			name: "platform insufficient user quota", content: "status_code=402, insufficient user quota",
			other:   `{"attempt_id":"attempt-u","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402,"code":"insufficient_user_quota","message":"insufficient user quota"}}`,
			variant: "quota_insufficient", reason: "上游报告我方账号额度不足", owner: RespPlatform,
		},
		{
			name: "platform account quota exceeded", content: "status_code=402, account quota exceeded",
			other:   `{"attempt_id":"attempt-q","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402,"code":"account_quota_exceeded","message":"account quota exceeded"}}`,
			variant: "quota_exceeded", reason: "上游报告我方账号额度超限", owner: RespPlatform,
		},
		{
			name: "upstream balance", content: "status_code=402, insufficient upstream account balance",
			other:   `{"attempt_id":"attempt-b","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402,"code":"insufficient_balance","message":"insufficient upstream account balance"}}`,
			variant: "balance", reason: "上游账号余额不足", owner: RespUpstream,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: tc.name, ChannelID: 7, UpstreamStatusCode: 402, Content: tc.content}, tc.other)
			fault := logChainAttributeFaultWithEvidence(row, nil)
			if fault.Unified == nil || !fault.Unified.GovernanceEligible || fault.Unified.Responsibility != tc.owner || fault.Unified.Variant != tc.variant || fault.Unified.Reason != tc.reason {
				t.Fatalf("402 ownership/variant mismatch: %+v", fault.Unified)
			}
			if fault.Unified.ErrorCode == "" {
				t.Fatalf("same-attempt error code was not retained: %+v", fault.Unified)
			}
			if fault.Diagnosis == nil || fault.Diagnosis.Reason != tc.reason || fault.Diagnosis.Variant != tc.variant || fault.Diagnosis.ResponsibilityCode != string(tc.owner) {
				t.Fatalf("diagnosis did not reuse the unified 402 result: diagnosis=%+v evidence=%+v", fault.Diagnosis, fault.Unified)
			}
		})
	}
}

func TestGGDirect402RefreshesLegacyDiagnosisReason(t *testing.T) {
	row := customerHealthDiagnosticRow(LogChainRow{
		Type: 5, RequestID: "legacy-402", ChannelID: 7, UpstreamStatusCode: 402,
		Content: "status_code=402, account quota exceeded",
	}, `{"attempt_id":"attempt-legacy","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402,"code":"account_quota_exceeded","message":"account quota exceeded"}}`)
	fault := logChainFault{
		Fault: faultOurs, Confidence: faultConfHigh, Reason: "上游账号余额不足",
		Diagnosis: &LogChainDiagnosis{
			RuleID: "GG-DIRECT-v2", Version: "2026-11-12.1", CauseKnown: true,
			Reason: "上游账号余额不足", Responsibility: "平台侧", ResponsibilityCode: string(RespPlatform),
		},
	}
	got := logChainAttachUnifiedFault(row, fault)
	if got.Unified == nil || got.Unified.Reason != "上游报告我方账号额度超限" || got.Unified.Variant != "quota_exceeded" || got.Unified.ErrorCode != "account_quota_exceeded" {
		t.Fatalf("旧诊断未被当前同次证据刷新: %+v", got.Unified)
	}
	if got.Fault != faultOurs || got.Confidence != faultConfHigh || got.Reason != got.Unified.Reason || got.Why != got.Unified.Basis {
		t.Fatalf("旧诊断刷新后 legacy fault projection 未同步: fault=%+v unified=%+v", got, got.Unified)
	}
	if got.Diagnosis == nil || got.Diagnosis.Reason != got.Unified.Reason || got.Diagnosis.Variant != got.Unified.Variant || got.Diagnosis.RuleID != got.Unified.RuleID || got.Diagnosis.Version != got.Unified.RuleVersion {
		t.Fatalf("旧诊断投影未同步: diagnosis=%+v evidence=%+v", got.Diagnosis, got.Unified)
	}
}

func TestGGDirect402RefreshesLegacyUnifiedProjection(t *testing.T) {
	row := customerHealthDiagnosticRow(LogChainRow{
		Type: 5, RequestID: "legacy-unified-402", ChannelID: 7, UpstreamStatusCode: 402,
		Content: "status_code=402, insufficient user quota",
	}, `{"attempt_id":"attempt-legacy-unified","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402,"code":"insufficient_user_quota","message":"insufficient user quota"}}`)
	fault := logChainFault{
		Fault: faultOurs, Confidence: faultConfHigh, Reason: "上游账号余额不足",
		Diagnosis: &LogChainDiagnosis{RuleID: logChainUnifiedDirectRuleID, Version: "2026-11-12.1", CauseKnown: true, Reason: "上游账号余额不足", ResponsibilityCode: string(RespPlatform)},
		Unified:   &logChainFaultEvidence{RuleID: logChainUnifiedDirectRuleID, RuleVersion: "2026-11-12.1", Direct: true, GovernanceEligible: true, Responsibility: RespPlatform, Variant: "balance", Reason: "上游账号余额不足", ErrorCode: "insufficient_user_quota"},
	}
	got := logChainAttachUnifiedFault(row, fault)
	if got.Unified == nil || got.Unified.RuleVersion != logChainUnifiedRuleVersion || got.Unified.Variant != "quota_insufficient" || got.Unified.Reason != "上游报告我方账号额度不足" {
		t.Fatalf("旧统一投影未刷新: %+v", got.Unified)
	}
	if got.Fault != faultOurs || got.Confidence != faultConfHigh || got.Reason != got.Unified.Reason || got.Diagnosis == nil || got.Diagnosis.Reason != got.Unified.Reason {
		t.Fatalf("旧统一投影刷新后多面原因未同步: fault=%+v diagnosis=%+v evidence=%+v", got, got.Diagnosis, got.Unified)
	}
}

func TestGGDirect402RefreshesLegacyBalanceReason(t *testing.T) {
	row := customerHealthDiagnosticRow(LogChainRow{
		Type: 5, RequestID: "legacy-balance-402", ChannelID: 7, UpstreamStatusCode: 402,
		Content: "status_code=402, insufficient upstream account balance",
	}, `{"attempt_id":"attempt-legacy-balance","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402,"code":"insufficient_balance","message":"insufficient upstream account balance"}}`)
	fault := logChainFault{
		Fault: faultOurs, Confidence: faultConfHigh, Why: "旧额度判断", Reason: "上游报告我方账号额度不足",
		Diagnosis: &LogChainDiagnosis{RuleID: logChainUnifiedDirectRuleID, Version: "2026-11-12.1", CauseKnown: true,
			Reason: "上游报告我方账号额度不足", ResponsibilityCode: string(RespPlatform)},
		Unified: &logChainFaultEvidence{RuleID: logChainUnifiedDirectRuleID, RuleVersion: "2026-11-12.1", Direct: true,
			GovernanceEligible: true, Responsibility: RespPlatform, Variant: "quota_insufficient", Reason: "上游报告我方账号额度不足", ErrorCode: "insufficient_balance"},
	}
	got := logChainAttachUnifiedFault(row, fault)
	if got.Unified == nil || got.Unified.RuleVersion != logChainUnifiedRuleVersion || got.Unified.Variant != "balance" || got.Unified.Reason != "上游账号余额不足" {
		t.Fatalf("旧余额诊断未刷新: %+v", got.Unified)
	}
	if got.Fault != faultUpstream || got.Confidence != faultConfHigh || got.Reason != got.Unified.Reason || got.Diagnosis == nil || got.Diagnosis.Reason != got.Unified.Reason || got.Diagnosis.ResponsibilityCode != string(RespUpstream) {
		t.Fatalf("旧余额诊断的 legacy 字段未同步: fault=%+v diagnosis=%+v evidence=%+v", got, got.Diagnosis, got.Unified)
	}
}

func TestGGDirect503UsesServiceVariantUnlessGatewayEvidenceExists(t *testing.T) {
	for _, tc := range []struct {
		name, content, other, variant, reason string
	}{
		{"generic service", "status_code=503, service unavailable", `{"attempt_id":"attempt-1","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":503,"message":"service unavailable"}}`, "service_unavailable", "上游服务不可用"},
		{"gateway semantic", "status_code=503, upstream gateway unavailable", `{"attempt_id":"attempt-2","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":503,"code":"gateway_error","message":"gateway unavailable"}}`, "gateway", "上游网关／调度失败"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: tc.name, ChannelID: 7, UpstreamStatusCode: 503, Content: tc.content}, tc.other)
			fault := logChainAttributeFaultWithEvidence(row, nil)
			if fault.Unified == nil || !fault.Unified.GovernanceEligible || fault.Unified.Variant != tc.variant || fault.Unified.Reason != tc.reason {
				t.Fatalf("503 变体或原因错误: %+v", fault.Unified)
			}
			if fault.Diagnosis == nil || fault.Diagnosis.Variant != tc.variant || fault.Diagnosis.RuleID != fault.Unified.RuleID || fault.Diagnosis.Version != fault.Unified.RuleVersion {
				t.Fatalf("诊断未复用 503 变体: diagnosis=%+v evidence=%+v", fault.Diagnosis, fault.Unified)
			}
		})
	}
}

func TestGGDirectVariantsRemainAlignedAcrossPendingAndEvidenceGaps(t *testing.T) {
	pending := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: "pending-402", ChannelID: 7, UpstreamStatusCode: 402, Content: "status_code=402, payment required"}, `{"attempt_id":"attempt-1","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402}}`)
	pendingFault := logChainAttributeFaultWithEvidence(pending, nil)
	if pendingFault.Unified == nil || pendingFault.Unified.Variant != "missing_evidence" || pendingFault.Diagnosis == nil || pendingFault.Diagnosis.Variant != "missing_evidence" {
		t.Fatalf("通用 402 未保留 missing_evidence: diagnosis=%+v evidence=%+v", pendingFault.Diagnosis, pendingFault.Unified)
	}

	for _, tc := range []struct {
		name, other string
	}{
		{"truncated", `{"attempt_id":"attempt-t","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":503,"message":"service unavailable"}}`},
		{"conflict", `{"attempt_id":"attempt-a","attempt_channel_id":"7","error_source":"upstream","error":{"attempt_id":"attempt-b","status_code":503,"message":"service unavailable"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: tc.name, ChannelID: 7, UpstreamStatusCode: 503, Content: "status_code=503, service unavailable"}, tc.other)
			if tc.name == "truncated" {
				row.DiagnosticFacts.Truncated = true
			}
			fault := logChainAttributeFaultWithEvidence(row, nil)
			if fault.Unified == nil || fault.Unified.Variant != "evidence_gap" || fault.Diagnosis == nil || fault.Diagnosis.Variant != "evidence_gap" {
				t.Fatalf("%s 未保留 evidence_gap: diagnosis=%+v evidence=%+v", tc.name, fault.Diagnosis, fault.Unified)
			}
		})
	}

	for _, tc := range []struct {
		status int
		other  string
		want   string
	}{
		{402, `{"attempt_id":"attempt-b","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":402,"message":"insufficient account balance"}}`, "balance"},
		{429, `{"attempt_id":"attempt-r","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":429,"message":"rate limit exceeded"}}`, "rate_limit"},
	} {
		row := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: "direct-" + tc.want, ChannelID: 7, UpstreamStatusCode: tc.status, Content: "status_code=" + strconv.Itoa(tc.status) + ", direct evidence"}, tc.other)
		fault := logChainAttributeFaultWithEvidence(row, nil)
		if fault.Unified == nil || fault.Unified.Variant != tc.want || fault.Diagnosis == nil || fault.Diagnosis.Variant != tc.want {
			t.Fatalf("直接判定未保留 %s: diagnosis=%+v evidence=%+v", tc.want, fault.Diagnosis, fault.Unified)
		}
	}
}

func TestGGInvalidResponsibilityCodeFallsBackToInsufficientEvidence(t *testing.T) {
	facts := &LogChainDiagnosticFacts{Fields: map[string]LogChainDiagnosticField{}}
	d := logChainDirectDiagnosis(LogChainRow{Type: 5, ChannelID: 7}, facts, ggErrorReason{
		RuleID: logChainUnifiedDirectRuleID, RuleVersion: logChainUnifiedRuleVersion, Variant: "service_unavailable",
		FaultClass: observability.FaultUpstream5xx, ResponsibilityCode: "invalid-responsibility", Status: 503, Reason: "上游服务不可用",
	}, observability.EvidenceExact)
	if d == nil || d.CauseKnown || d.ResponsibilityCode != string(RespInsufficientEvidence) || len(d.ResponsibleParties) != 1 || d.ResponsibleParties[0] != faultUnknown {
		t.Fatalf("非法责任码不应默认归责上游: %+v", d)
	}
}

func TestGGDirectEvidenceBoundaryKeepsDiagnosisPending(t *testing.T) {
	row := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: "request-1", ChannelID: 7, UpstreamStatusCode: 503, Content: "status_code=503, upstream unavailable"}, `{"attempt_id":"attempt-1","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":503,"message":"upstream unavailable"}}`)
	row.DiagnosticFacts.Truncated = true
	fault := logChainAttributeFaultWithEvidence(row, nil)
	if fault.Diagnosis == nil || fault.Diagnosis.CauseKnown || fault.Unified == nil || fault.Unified.GovernanceEligible || fault.Unified.EvidenceLevel != observability.EvidenceUnavailable {
		t.Fatalf("截断事实不应确定归责: diagnosis=%+v evidence=%+v", fault.Diagnosis, fault.Unified)
	}

	conflict := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: "request-2", ChannelID: 7, UpstreamStatusCode: 503, Content: "status_code=503, upstream unavailable"}, `{"attempt_id":"attempt-a","attempt_channel_id":"7","error_source":"upstream","error":{"attempt_id":"attempt-b","status_code":503,"message":"upstream unavailable"}}`)
	fault = logChainAttributeFaultWithEvidence(conflict, nil)
	if fault.Diagnosis == nil || fault.Diagnosis.CauseKnown || fault.Unified == nil || fault.Unified.GovernanceEligible {
		t.Fatalf("尝试冲突不应确定归责: diagnosis=%+v evidence=%+v", fault.Diagnosis, fault.Unified)
	}
}

func TestGGProjectionDeduplicatesOneAttemptAndKeepsRuleIdentity(t *testing.T) {
	row := customerHealthDiagnosticRow(LogChainRow{ID: 1, Type: 5, CreatedAt: 120, RequestID: "request-1", ChannelID: 7, Group: "g", ModelName: "m", UpstreamStatusCode: 503, Content: "status_code=503, upstream unavailable"}, `{"attempt_id":"attempt-1","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":503,"message":"upstream unavailable"}}`)
	fault := logChainAttributeFaultWithEvidence(row, nil)
	if fault.Unified == nil || fault.Diagnosis == nil || !fault.Unified.GovernanceEligible {
		t.Fatalf("fixture 未形成可治理统一结果: %+v", fault.Unified)
	}
	projection := newGGErrorProjection([]CapacityUserMinuteSample{{BucketTs: 120, ChannelID: 7, Grp: "g", ModelName: "m", Failed: 1}})
	projection.observe(row, fault)
	projection.observe(row, fault)
	key := ggMinuteKey{ggMetricKey{"g", "m", 7}, 120}
	if projection.rows[key].FailedRead != 1 {
		t.Fatalf("同一尝试被重复计数: %+v", projection.rows[key])
	}
	if len(projection.reasons[key]) != 1 {
		t.Fatalf("同一尝试产生多个治理原因: %+v", projection.reasons[key])
	}
	for _, reason := range projection.reasons[key] {
		if reason.Count != 1 || reason.RuleID != fault.Unified.RuleID || reason.RuleVersion != fault.Unified.RuleVersion || reason.Variant != fault.Unified.Variant {
			t.Fatalf("治理未复用统一规则身份: %+v evidence=%+v", reason, fault.Unified)
		}
	}
}
