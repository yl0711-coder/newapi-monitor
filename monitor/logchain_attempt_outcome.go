package monitor

import (
	"strings"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
)

// An observed phase and a responsible party are independent. Missing attempt
// identity still permits displaying a row's own phase, never a channel charge.
func logChainAttemptOutcome(r LogChainRow, f *LogChainDiagnosticFacts, class observability.FaultClass, variant, reason, layer string, party IncidentResponsibility, known bool, missing ...string) *LogChainDiagnosis {
	level := observability.EvidenceCorrelated
	bound := r.RequestID != "" && f.value("attempt_id") != ""
	if !bound {
		party = RespInsufficientEvidence
	}
	if bound && known {
		level = observability.EvidenceExact
	}
	if !known {
		level = observability.EvidenceUnavailable
	}
	d := &LogChainDiagnosis{RuleID: logChainAttemptRuleID, Version: logChainUnifiedRuleVersion,
		FaultClass: string(class), Variant: variant, Reason: reason, Basis: reason, ErrorLayer: layer,
		CauseKnown: known, Confidence: faultConfNone, EvidenceLevel: string(level), Profile: "attempt",
		ResponsibilityCode: string(party), Responsibility: logChainResponsibilityLabel(party),
		ResponsibleParties: []string{logChainLegacyFaultForResponsibility(string(party))},
		ActionOwners:       []string{faultOurs}, Action: "按本次请求与尝试核对应用流和入口证据"}
	if known {
		d.Confidence = faultConfHigh
	}
	for _, key := range missing {
		if f.fieldMissing(key) {
			d.Missing = append(d.Missing, LogChainDiagnosticMissing{Field: key, Reason: "当前日志缺少同次尝试证据", RecordAt: logChainDiagnosticRecordAt(key)})
		}
	}
	return d
}

var logChainAttemptHTTPRules = func() []logChainDiagnosticRule {
	var out []logChainDiagnosticRule
	for _, rule := range logChainDiagnosticRules {
		if rule.Profile == "attempt" {
			out = append(out, rule)
		}
	}
	return out
}()

func logChainSpecificAttemptError(r LogChainRow, f *LogChainDiagnosticFacts) *LogChainDiagnosis {
	if r.Type != 5 {
		return nil
	}
	status := logChainFaultEvidenceStatus(r, f)
	for _, rule := range logChainAttemptHTTPRules {
		if status != rule.Status {
			continue
		}
		match := rule.re.MatchString(r.UpstreamErrorCode) || rule.re.MatchString(r.Content) || rule.re.MatchString(f.value("error_code"))
		for _, e := range f.Errors {
			if e.AttemptID != "" && e.AttemptID != f.value("attempt_id") {
				continue
			}
			match = match || rule.re.MatchString(e.Code) || rule.re.MatchString(e.Message)
		}
		if !match {
			continue
		}
		class := observability.FaultRouteNoChannel
		if rule.Status == 400 {
			class = observability.FaultThinkingSignatureInvalid
		}
		return logChainAttemptOutcome(r, f, class, rule.ID, rule.Reason, "本次错误响应", RespInsufficientEvidence, true, rule.RequiredFields...)
	}
	return nil
}

func logChainAttemptStreamDiagnosis(r LogChainRow, f *LogChainDiagnosticFacts) *LogChainDiagnosis {
	stage, transport := strings.ToLower(f.value("failure_stage")), strings.ToLower(f.value("transport_error"))
	cancel := strings.ToLower(f.value("cancel_source"))
	upstream := logChainDiagnosticIDOwner(f.value("error_source"))
	party := RespInsufficientEvidence
	if upstream == "upstream" || upstream == "upstream_relay" || upstream == "model_provider" {
		party = RespUpstream
	}
	gone := r.EndReason == logChainClientGoneEndReason || f.value("stream_end_reason") == logChainClientGoneEndReason
	clientCancel := logChainProtocolHas([]string{cancel}, "client", "downstream", "client_cancel", "client_cancelled", "client_canceled")
	platformCancel := logChainProtocolHas([]string{cancel}, "platform", "server", "newapi", "server_deadline", "platform_deadline")
	edgeClosed := r.EdgeEvidenceVerified && r.EdgeEvidence != nil && r.EdgeEvidence.Status == 499
	if platformCancel && (gone || edgeClosed) {
		return logChainAttemptOutcome(r, f, observability.FaultUnknown, "evidence_gap", "日志同时记录连接断开与平台取消，先后顺序和原因待核对", "取消来源", RespInsufficientEvidence, false, "failure_stage", "transport_error")
	}
	var protocol *LogChainDiagnosis
	if r.Type == 2 {
		protocol = logChainProtocolDiagnosis(r, f)
	}
	timeout := logChainTimeoutPhase(transport) != ""
	reset := logChainTransportReset(transport)
	if !clientCancel && (timeout || reset) {
		if platformCancel {
			party = RespInsufficientEvidence
		}
		// A server's own timer proves when it stopped waiting. Only a named
		// upstream origin and bound attempt can additionally assign responsibility.
		var class observability.FaultClass
		var variant, reason string
		stageKnown := true
		switch {
		case reset && (f.value("produced_content") == "true" || f.value("received_first_content") == "true"):
			class, variant, reason = observability.FaultStreamInterruptedMidstream, "midstream_reset", "已记录部分内容，随后流连接被重置"
		case timeout && (f.value("produced_content") == "true" || f.value("received_first_content") == "true") && (transport == "stream_idle_timeout" || transport == "idle_timeout" || stage == "stream_idle"):
			class, variant, reason = observability.FaultStreamInterruptedMidstream, "midstream_idle_timeout", "已记录部分内容，随后流空闲超时"
		case timeout && f.value("received_response_headers") == "true" && f.value("received_first_event") == "false":
			class, variant, reason = observability.FaultStreamFirstEventSlow, "first_event_timeout", "已收到响应头，等待首个可用事件超时"
		case timeout && f.value("received_first_event") == "true" && f.value("received_first_content") == "false":
			class, variant, reason = observability.FaultTextFirstContentSlow, "first_content_timeout", "已收到首事件，等待首个可用内容超时"
		case timeout && (stage == "await_response_headers" || stage == "wait_response_headers" || stage == "response_headers") && f.value("received_response_headers") != "true":
			class, variant, reason = observability.FaultTransportTimeout, "response_header_timeout", "服务端等待上游响应头超时"
		case timeout:
			class, variant, reason = observability.FaultTransportTimeout, "timeout", "当次传输记录超时，具体阶段待核对"
			stageKnown = logChainKnownForwardStage(stage)
		case reset:
			class, variant, reason = observability.FaultTransportConnect, "connection_reset", "当次传输记录连接重置，具体阶段待核对"
			stageKnown = logChainKnownForwardStage(stage)
		}
		if !stageKnown {
			party = RespInsufficientEvidence
		}
		return logChainAttemptOutcome(r, f, class, variant, reason, "转发传输", party, stageKnown, "attempt_id", "failure_stage", "error_source")
	}
	if protocol != nil {
		return protocol
	}

	if clientCancel && !timeout && !reset {
		return logChainAttemptOutcome(r, f, observability.FaultClientGone, "client_cancel", "当次取消来源明确记录为客户端", "客户端取消", RespClient, true, "attempt_id")
	}
	if platformCancel && !timeout && !reset {
		return logChainAttemptOutcome(r, f, observability.FaultUnknown, "platform_cancel", "当次取消来源明确记录为平台", "平台取消", RespPlatform, true, "attempt_id")
	}
	if !clientCancel && !platformCancel && !gone && !edgeClosed {
		if f.value("received_response_headers") == "true" && f.value("received_first_event") == "false" && r.UseTimeKnown && r.UseTime > logChainClientGoneNormalMaxSec && !logChainCompletedOutcome.matches(f) {
			return logChainAttemptOutcome(r, f, observability.FaultStreamFirstEventSlow, "first_event_wait", "已收到响应头，本行结束时仍未记录首个可用事件；总耗时超过 3 秒，具体等待阶段待核对", "等待首事件", RespInsufficientEvidence, false, "failure_stage", "transport_error")
		}
		return nil
	}
	if r.EdgeEvidenceVerified && r.EdgeEvidence != nil && (r.EdgeEvidence.Status >= 500 || r.EdgeEvidence.UpstreamStatus >= 500) {
		return nil
	}

	why := logChainClientGoneFault(r)
	return logChainAttemptOutcome(r, f, observability.FaultUnknown, "missing_evidence", why.Why, "连接结束", RespInsufficientEvidence, false, "cancel_source", "failure_stage", "transport_error")
}
