package monitor

import (
	"strconv"
	"testing"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
)

func TestLogChainUnifiedFaultEvidenceUsesOneDirectVerdict(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		message    string
		wantClass  observability.FaultClass
		wantReason string
		capacity   bool
	}{
		{"gateway", 502, "gateway unavailable", observability.FaultUpstream5xx, "上游网关", false},
		{"service", 503, "service unavailable", observability.FaultUpstream5xx, "上游服务", false},
		{"timeout", 504, "origin timeout", observability.FaultTransportTimeout, "响应超时", false},
		{"edge timeout", 524, "origin timeout", observability.FaultTransportTimeout, "响应超时", false},
		{"rate limit", 429, "Concurrency limit exceeded", observability.FaultRateLimitCapacity, "并发", true},
		{"balance", 402, "insufficient account balance", observability.FaultAuthQuotaAccount, "余额", true},
		{"internal", 500, "internal server error", observability.FaultUpstream5xx, "内部错误", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := customerHealthDiagnosticRow(LogChainRow{
				ID: 1, Type: 5, CreatedAt: 120, RequestID: "request-1", ChannelID: 7,
				Content: "status_code=" + strconv.Itoa(tc.status) + ", " + tc.message,
			}, `{"attempt_id":"attempt-1","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":`+strconv.Itoa(tc.status)+`,"message":"`+tc.message+`"}}`)
			fault := logChainAttributeFaultWithEvidence(row, nil)
			if fault.Unified == nil {
				t.Fatal("统一判定结果未生成")
			}
			if fault.Unified.FaultClass != tc.wantClass || fault.Unified.Responsibility != RespUpstream ||
				fault.Unified.EvidenceLevel != observability.EvidenceExact || !fault.Unified.GovernanceEligible ||
				fault.Unified.Capacity != tc.capacity || fault.Unified.Reason == "" {
				t.Fatalf("统一判定不符合预期: %+v", fault.Unified)
			}
			if !containsAny(fault.Reason, tc.wantReason) {
				t.Fatalf("页面原因未保留直接判定: %q", fault.Reason)
			}
			if direct, ok := ggDirectChannelError(row, fault); !ok || direct.RuleID == "" || direct.Status != tc.status {
				t.Fatalf("治理未消费同一直接判定: %+v %v", direct, ok)
			}
		})
	}
}

func TestLogChainUnifiedFaultEvidenceKeepsConflictUnavailable(t *testing.T) {
	row := customerHealthDiagnosticRow(LogChainRow{
		Type: 5, RequestID: "request-1", ChannelID: 7, Content: "status_code=503, upstream unavailable",
	}, `{"attempt_id":"attempt-a","attempt_channel_id":"7","error_source":"upstream","error":{"attempt_id":"attempt-b","status_code":503,"message":"upstream unavailable"}}`)
	fault := logChainAttributeFaultWithEvidence(row, nil)
	if fault.Unified == nil || !fault.Unified.Conflict || fault.Unified.EvidenceLevel != observability.EvidenceUnavailable || fault.Unified.GovernanceEligible {
		t.Fatalf("尝试冲突未降为证据不足: %+v", fault.Unified)
	}
	if _, ok := ggDirectChannelError(row, fault); ok {
		t.Fatal("冲突尝试不能计入渠道直接错误")
	}
}

func TestLogChainUnifiedFaultEvidenceDoesNotAssignClientCancellationToUpstream(t *testing.T) {
	row := customerHealthDiagnosticRow(LogChainRow{
		Type: 5, RequestID: "request-1", ChannelID: 7, Content: "status_code=504, client deadline exceeded",
	}, `{"attempt_id":"attempt-a","attempt_channel_id":"7","error_source":"upstream","cancel_source":"client","error":{"status_code":504,"message":"client deadline exceeded"}}`)
	fault := logChainAttributeFaultWithEvidence(row, nil)
	if fault.Unified == nil || fault.Unified.Direct || fault.Unified.Responsibility != RespInsufficientEvidence || fault.Unified.GovernanceEligible {
		t.Fatalf("客户取消被错误归为上游: %+v", fault.Unified)
	}
}

func TestLogChainUnifiedFaultEvidenceKeepsGeneric500Unassigned(t *testing.T) {
	fault := logChainAttributeFaultWithEvidence(LogChainRow{
		Type: 5, RequestID: "request-1", ChannelID: 7, Content: "HTTP 500 internal server error",
	}, nil)
	if fault.Unified == nil || fault.Unified.Responsibility != RespInsufficientEvidence || fault.Unified.GovernanceEligible {
		t.Fatalf("缺少上游绑定的 500 不应定责: %+v", fault.Unified)
	}
}

func TestLogChainUnifiedFaultEvidenceClassifiesNon5xxByEvidence(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		content string
		code    string
		want    observability.FaultClass
	}{
		{"explicit upstream 408 timeout", 408, "status_code=408, channel:response_time_exceeded", "channel:response_time_exceeded", observability.FaultTransportTimeout},
		{"customer parameter 400", 400, "status_code=400, invalid request parameter", "", observability.FaultProtocolInvalid},
		{"model missing 404", 404, "status_code=404, model_not_found", "model_not_found", observability.FaultModelNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := LogChainRow{Type: 5, RequestID: "request-1", ChannelID: 7, UpstreamStatusCode: tc.status, Content: tc.content, UpstreamErrorCode: tc.code}
			fault := logChainAttributeFaultWithEvidence(row, nil)
			if fault.Unified == nil || fault.Unified.FaultClass != tc.want || fault.Unified.FaultClass == observability.FaultUpstream5xx {
				t.Fatalf("非 5xx 分类错误: %+v", fault.Unified)
			}
		})
	}
	for _, tc := range []struct {
		name, content string
		status        int
	}{
		{"generic 401", "status_code=401, unauthorized", 401},
		{"generic 403", "status_code=403, forbidden", 403},
		{"generic 408", "status_code=408, request timeout", 408},
		{"generic 429", "status_code=429, too many requests", 429},
		{"generic 402", "status_code=402, payment required", 402},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fault := logChainAttributeFaultWithEvidence(LogChainRow{Type: 5, RequestID: "request-1", ChannelID: 7, UpstreamStatusCode: tc.status, Content: tc.content}, nil)
			if fault.Unified == nil || fault.Unified.FaultClass == observability.FaultUpstream5xx {
				t.Fatalf("通用非 5xx 被错误分类为 upstream_5xx: %+v", fault.Unified)
			}
		})
	}
}

func TestLogChainUnifiedFaultEvidenceKeepsMissingAttemptAndTruncationPending(t *testing.T) {
	missingAttempt := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: "request-1", ChannelID: 7, Content: "request failed"}, `{"attempt_channel_id":"7","error_source":"upstream","error":{"status_code":503,"message":"service unavailable"}}`)
	fault := logChainAttributeFaultWithEvidence(missingAttempt, nil)
	if fault.Unified == nil || fault.Unified.Direct || fault.Unified.GovernanceEligible || fault.Unified.Responsibility == RespUpstream {
		t.Fatalf("缺少 attempt_id 仍被确定归责: %+v", fault.Unified)
	}

	truncated := customerHealthDiagnosticRow(LogChainRow{Type: 5, RequestID: "request-1", ChannelID: 7, Content: "status_code=503, service unavailable"}, `{"attempt_id":"attempt-1","attempt_channel_id":"7","error_source":"upstream","error":{"status_code":503,"message":"service unavailable"}}`)
	truncated.DiagnosticFacts.Truncated = true
	fault = logChainAttributeFaultWithEvidence(truncated, nil)
	if fault.Unified == nil || fault.Unified.EvidenceLevel != observability.EvidenceUnavailable || fault.Unified.GovernanceEligible {
		t.Fatalf("截断证据未降为待判: %+v", fault.Unified)
	}
}
