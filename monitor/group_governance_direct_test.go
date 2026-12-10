package monitor

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestGGDirectChannelErrorsWithoutRootCause(t *testing.T) {
	for _, tc := range []struct {
		content, code, want string
		capacity            bool
	}{
		{"status_code=502, bad response status code 502", "", "上游服务不可用", false},
		{"status_code=502, bad gateway", "", "上游网关／调度失败", false},
		{"status_code=503, upstream scheduler unavailable", "", "上游网关／调度失败", false},
		{"status_code=504, gateway timeout", "", "上游响应超时", false},
		{"status_code=524, origin timeout", "", "上游响应超时", false},
		{"status_code=429, Concurrency limit exceeded for account", "", "上游并发／限流限制", true},
		{"status_code=429, rate limit exceeded (TPM)", "rate_limit_exceeded", "上游并发／限流限制", true},
		{"status_code=402, insufficient upstream account balance", "insufficient_user_quota", "上游报告我方账号额度不足", true},
		{"status_code=402, account quota exceeded", "account_quota_exceeded", "上游报告我方账号额度超限", true},
		{"status_code=500, Internal server error", "", "上游内部错误", false},
		{"status_code=408, channel response timed out", "channel:response_time_exceeded", "上游响应超时", false},
	} {
		t.Run(tc.content, func(t *testing.T) {
			r := LogChainRow{ID: 1, Type: 5, CreatedAt: 120, ChannelID: 7, Group: "g", ModelName: "m", Content: tc.content, UpstreamErrorCode: tc.code, RequestID: "root", DiagnosticFacts: logChainParseDiagnosticFacts("", `{"attempt_id":"same-attempt"}`, "logs", 120)}
			fault := logChainFault{Fault: faultUnknown, Confidence: faultConfNone, Diagnosis: &LogChainDiagnosis{CauseKnown: false}}
			before := *fault.Diagnosis
			projection := newGGErrorProjection([]CapacityUserMinuteSample{{BucketTs: 120, ChannelID: 7, Grp: "g", ModelName: "m", Failed: 1}})
			projection.observe(r, fault)
			k := ggMinuteKey{ggMetricKey{"g", "m", 7}, 120}
			if projection.rows[k].FailedRead != 1 || len(projection.reasons[k]) != 1 {
				t.Fatal("denominator or single contribution changed", projection.rows[k])
			}
			for _, v := range projection.reasons[k] {
				if !v.Attributed || v.Pending || !v.Direct || v.Capacity != tc.capacity || v.Reason != tc.want || v.Count != 1 || v.Basis == "" || v.Source == "" {
					t.Fatal(v)
				}
			}
			if !reflect.DeepEqual(*fault.Diagnosis, before) || fault.Fault != faultUnknown {
				t.Fatal("governance mutated shared diagnosis")
			}
		})
	}
}

func TestGGDirectChannelErrorsExcludeUnprovenAndCustomerFailures(t *testing.T) {
	for _, tc := range []struct {
		name, content, other string
		channel              int64
		status               int
		customer             bool
	}{
		{"customer_rate", "Too many requests", `{"error_source":"platform","error_code":"user_rate_limit"}`, 7, 429, true},
		{"customer_balance", "insufficient user quota", `{"error_source":"platform"}`, 7, 402, true},
		{"global", "No available channel for model", `{}`, 7, 503, false},
		{"entry_timeout", "HTTP 504 gateway timeout", `{}`, 0, 504, false},
		{"unknown_500", "HTTP 500 Internal server error", `{}`, 7, 500, false},
		{"client_cancel", "status_code=504, client deadline exceeded", `{}`, 7, 504, false},
		{"customer_parameter", "status_code=500, invalid request parameter", `{}`, 7, 500, true},
		{"conflicting_status", "status_code=502, bad response", `{}`, 7, 503, false},
		{"retry_conflict", "status_code=503, upstream unavailable", `{"attempt_id":"a","error":{"attempt_id":"b","upstream_request_id":"up-b"}}`, 7, 503, false},
		{"attempt_conflict_without_provider_id", "status_code=503, upstream unavailable", `{"attempt_id":"a","error":{"attempt_id":"b","status_code":503}}`, 7, 503, false},
		{"unexplained_402", "status_code=402, payment required", `{}`, 7, 402, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := customerHealthDiagnosticRow(LogChainRow{Type: 5, Content: tc.content, ChannelID: tc.channel}, tc.other)
			r.UpstreamStatusCode = tc.status
			f := logChainFault{Fault: faultUnknown}
			if tc.customer {
				f.Fault, f.Confidence = faultDownstream, faultConfHigh
			}
			if v, ok := ggDirectChannelError(r, f); ok {
				t.Fatal("unproven error charged to channel", v)
			}
		})
	}
}

func TestGGDirectStructuredOriginAndAttemptBinding(t *testing.T) {
	for _, tc := range []struct{ other, want string }{
		{`{"attempt_id":"one","error_source":"upstream","status_code":429,"error":{"message":"Concurrency limit exceeded"}}`, "上游并发／限流限制"},
		{`{"attempt_id":"one","error_source":"upstream","status_code":402,"error":{"message":"Insufficient account balance"}}`, "上游账号余额不足"},
		{`{"attempt_id":"one","error_source":"upstream","status_code":429,"error":{"code":"rate_limit_exceeded"}}`, "上游并发／限流限制"},
	} {
		r := customerHealthDiagnosticRow(LogChainRow{Type: 5, ChannelID: 9, RequestID: "root"}, tc.other)
		v, ok := ggDirectChannelError(r, logChainFault{Fault: faultUnknown})
		if !ok || !v.Capacity || v.Reason != tc.want {
			t.Fatal("same-attempt structured error was omitted", v, ok)
		}
	}
	r := customerHealthDiagnosticRow(LogChainRow{Type: 5, ChannelID: 9, RequestID: "root"}, `{"attempt_id":"one","error_source":"upstream","status_code":503,"error":{"message":"service unavailable"}}`)
	v, ok := ggDirectChannelError(r, logChainFault{Fault: faultUnknown})
	if !ok || !v.Attributed || v.Status != 503 {
		t.Fatal(v, ok)
	}
	// Existing reliable diagnosis is a supplementary path, not a second count.
	f := logChainFault{Fault: faultUpstream, Confidence: faultConfHigh, Diagnosis: &LogChainDiagnosis{CauseKnown: true, ResponsibleParties: []string{faultUpstream}, Reason: "known", RuleID: "LC-test"}}
	p := newGGErrorProjection([]CapacityUserMinuteSample{{ChannelID: 9, Failed: 1}})
	p.observe(r, f)
	for _, reasons := range p.reasons {
		for _, reason := range reasons {
			b, _ := json.Marshal(reason)
			if reason.Count != 1 || !reason.Direct {
				t.Fatal(string(b))
			}
		}
	}
}
