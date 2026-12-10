package monitor

import (
	"strconv"
	"strings"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
)

const (
	logChainUnifiedDirectRuleID = "UNIFIED-DIRECT-UPSTREAM-STATUS-v1"
	logChainUnifiedRuleVersion  = "2026-11-29.3"
	logChainAttemptRuleID       = "LC-ATTEMPT-OUTCOME"
)

// logChainFaultEvidence is the shared, request-scoped verdict consumed by
// customer troubleshooting and group governance. The legacy Fault,
// FaultConfidence and Chinese responsibility text remain separate presentation
// fields so old pages and persisted projections keep their existing wording.
type logChainFaultEvidence struct {
	SchemaVersion      string                      `json:"schema_version"`
	RuleVersion        string                      `json:"rule_version"`
	FaultClass         observability.FaultClass    `json:"fault_class"`
	Responsibility     IncidentResponsibility      `json:"responsibility"`
	EvidenceLevel      observability.EvidenceLevel `json:"evidence_level"`
	Confidence         string                      `json:"confidence,omitempty"`
	RequestID          string                      `json:"request_id,omitempty"`
	AttemptID          string                      `json:"attempt_id,omitempty"`
	RetryAttempt       string                      `json:"retry_attempt,omitempty"`
	ChannelID          int64                       `json:"channel_id,omitempty"`
	UpstreamStatus     int                         `json:"upstream_status,omitempty"`
	ErrorCode          string                      `json:"error_code,omitempty"`
	ErrorType          string                      `json:"error_type,omitempty"`
	ErrorSource        string                      `json:"error_source,omitempty"`
	FailureStage       string                      `json:"failure_stage,omitempty"`
	TransportError     string                      `json:"transport_error,omitempty"`
	CancelSource       string                      `json:"cancel_source,omitempty"`
	UpstreamHost       string                      `json:"upstream_host,omitempty"`
	ForwardPath        string                      `json:"forward_path,omitempty"`
	RequestMethod      string                      `json:"request_method,omitempty"`
	UpstreamRequestID  string                      `json:"upstream_request_id,omitempty"`
	Source             string                      `json:"source,omitempty"`
	EventType          string                      `json:"event_type,omitempty"`
	EvidenceSchema     string                      `json:"evidence_schema,omitempty"`
	ErrorOriginalBytes int64                       `json:"error_original_bytes,omitempty"`
	ErrorTruncated     bool                        `json:"error_truncated,omitempty"`
	Conflict           bool                        `json:"conflict,omitempty"`
	ConflictReason     string                      `json:"conflict_reason,omitempty"`
	Missing            []string                    `json:"missing,omitempty"`
	RuleID             string                      `json:"rule_id,omitempty"`
	Variant            string                      `json:"variant,omitempty"`
	Reason             string                      `json:"reason,omitempty"`
	Basis              string                      `json:"basis,omitempty"`
	Direct             bool                        `json:"direct,omitempty"`
	Capacity           bool                        `json:"capacity,omitempty"`
	Unavailable        bool                        `json:"unavailable,omitempty"`
	GovernanceEligible bool                        `json:"governance_eligible,omitempty"`
}

type logChainDirectVerdict struct {
	reason    ggErrorReason
	diagnosis *LogChainDiagnosis
	level     observability.EvidenceLevel
	eligible  bool
	ok        bool
}

// logChainDirectChannelVerdict checks the source, status and attempt once for both consumers.
func logChainDirectChannelVerdict(r LogChainRow, facts *LogChainDiagnosticFacts, fault logChainFault) logChainDirectVerdict {
	reason, ok := logChainSameAttemptUpstreamError(r, facts, fault)
	if !ok {
		return logChainDirectVerdict{}
	}
	level := observability.EvidenceCorrelated
	bound := facts != nil && facts.value("attempt_id") != "" && r.RequestID != ""
	if logChainDirectEvidenceBlocked(r, facts) {
		level = observability.EvidenceUnavailable
	} else if bound {
		level = observability.EvidenceExact
	}
	verdict := logChainDirectVerdict{reason: reason, level: level, ok: true,
		eligible: bound && level == observability.EvidenceExact && IncidentResponsibility(reason.ResponsibilityCode).AssignsBlame()}
	verdict.diagnosis = logChainDirectDiagnosis(r, facts, reason, level)
	return verdict
}

// ggDirectChannelError is the compatibility adapter used by existing
// governance callers and tests. A populated verdict is reused as is.
func ggDirectChannelError(r LogChainRow, fault logChainFault) (ggErrorReason, bool) {
	fault = logChainAttachUnifiedFault(r, fault)
	return ggErrorReasonFromUnified(fault.Unified)
}

func ggErrorReasonFromUnified(e *logChainFaultEvidence) (ggErrorReason, bool) {
	if e == nil || !e.Direct || !e.GovernanceEligible {
		return ggErrorReason{}, false
	}
	responsibility := logChainNormalizeResponsibility(e.Responsibility)
	return ggErrorReason{
		Direct: e.Direct, Source: e.Source, Basis: e.Basis, Status: e.UpstreamStatus,
		FaultClass: e.FaultClass, EvidenceLevel: e.EvidenceLevel, ResponsibilityCode: string(responsibility),
		Missing: append([]string(nil), e.Missing...), RuleVersion: e.RuleVersion,
		RuleID: e.RuleID, Variant: e.Variant, Code: e.ErrorCode, Reason: e.Reason, Responsibility: string(responsibility),
		Attributed: responsibility.AssignsBlame(), Pending: !responsibility.AssignsBlame(),
		Unavailable: e.Unavailable, Capacity: e.Capacity,
	}, true
}

func logChainNormalizeResponsibility(r IncidentResponsibility) IncidentResponsibility {
	if !r.Valid() {
		return RespInsufficientEvidence
	}
	return r
}

func logChainDirectDiagnosis(r LogChainRow, facts *LogChainDiagnosticFacts, reason ggErrorReason, level observability.EvidenceLevel) *LogChainDiagnosis {
	if r.ChannelID <= 0 {
		return nil
	}
	responsibility := logChainNormalizeResponsibility(IncidentResponsibility(reason.ResponsibilityCode))
	causeKnown := level == observability.EvidenceExact || level == observability.EvidenceCorrelated
	if !responsibility.AssignsBlame() {
		causeKnown = false
	}
	parties := []string{faultUpstream}
	if responsibility == RespPlatform {
		parties = []string{faultOurs}
	} else if responsibility == RespClient {
		parties = []string{faultDownstream}
	} else if !causeKnown {
		parties = []string{faultUnknown}
	}
	responsibilityText := logChainResponsibilityLabel(responsibility)
	if !causeKnown {
		responsibilityText = logChainResponsibilityLabel(RespInsufficientEvidence)
	}
	d := &LogChainDiagnosis{
		RuleID:        logChainUnifiedDirectRuleID,
		Version:       logChainUnifiedRuleVersion,
		FaultClass:    string(reason.FaultClass),
		EvidenceLevel: string(level),
		ResponsibilityCode: string(func() IncidentResponsibility {
			if causeKnown {
				return responsibility
			}
			return RespInsufficientEvidence
		}()),
		Variant:            reason.Variant,
		Reason:             reason.Reason,
		CauseKnown:         causeKnown,
		Confidence:         faultConfNone,
		Responsibility:     responsibilityText,
		ResponsibleParties: parties,
		ErrorLayer:         "同一请求行记录的上游响应",
		Action:             "保留本次渠道、请求尝试和上游响应证据，按该渠道继续核对",
		ActionOwners:       []string{faultOurs, faultUpstream},
		Profile:            "upstream",
		Variables:          map[string]string{"http_status": strconv.Itoa(reason.Status), "channel_id": strconv.FormatInt(r.ChannelID, 10)},
		Missing:            []LogChainDiagnosticMissing{},
	}
	if causeKnown {
		d.Confidence = faultConfHigh
	}
	if facts != nil {
		for _, item := range []struct{ key, variable string }{
			{"attempt_id", "attempt_id"}, {"retry_attempt", "retry_attempt"}, {"upstream_request_id", "upstream_request_id"},
		} {
			if value := facts.value(item.key); value != "" {
				d.Variables[item.variable] = value
			}
		}
		if facts.value("error_response") == "" && len(facts.Errors) == 0 {
			d.Missing = append(d.Missing, LogChainDiagnosticMissing{Field: "error_response", Reason: "已确认渠道和上游状态，但具体响应正文未记录", RecordAt: logChainDiagnosticRecordAt("error_response")})
		}
	}
	return d
}

func logChainDirectEvidenceBlocked(r LogChainRow, facts *LogChainDiagnosticFacts) bool {
	if facts == nil || (!r.statisticsClassification && (facts.ParseFailed || logChainProtocolConflict(facts))) || facts.Truncated || strings.EqualFold(facts.value("error_truncated"), "true") || facts.identityConflict() || logChainFaultAttemptConflict(facts) || r.DiagnosticConflict || r.diagnosticAttemptAmbiguous {
		return true
	}
	return logChainAttemptChannelConflict(r, facts)
}

func logChainAttemptChannelConflict(r LogChainRow, facts *LogChainDiagnosticFacts) bool {
	if channel := strings.TrimSpace(facts.value("attempt_channel_id")); r.ChannelID > 0 && channel != "" && channel != strconv.FormatInt(r.ChannelID, 10) {
		return true
	}
	for _, attempt := range facts.Attempts {
		if id := facts.value("attempt_id"); id != "" && attempt.ID != id {
			continue
		}
		if r.ChannelID > 0 && attempt.ChannelID > 0 && attempt.ChannelID != r.ChannelID {
			return true
		}
	}
	return false
}

func logChainDiagnosisEvidenceBoundary(r LogChainRow, facts *LogChainDiagnosticFacts, d *LogChainDiagnosis) *LogChainDiagnosis {
	if d == nil || !logChainDirectEvidenceBlocked(r, facts) {
		return d
	}
	copy := *d
	copy.DocumentLines = append([]int(nil), d.DocumentLines...)
	copy.ResponsibleParties = []string{faultUnknown}
	copy.ActionOwners = []string{faultOurs}
	copy.Missing = append([]LogChainDiagnosticMissing(nil), d.Missing...)
	copy.CauseKnown = false
	copy.FaultClass = string(observability.FaultTelemetryGap)
	copy.Confidence = faultConfNone
	copy.Responsibility = RespInsufficientEvidence.DisplayName()
	copy.ResponsibilityCode = string(RespInsufficientEvidence)
	copy.EvidenceLevel = string(observability.EvidenceUnavailable)
	copy.Variant = "evidence_gap"
	copy.Conflict = true
	copy.Reason = "请求事实解析不完整或存在矛盾，当前责任待判"
	if copy.ConflictReason == "" {
		copy.ConflictReason = "请求事实存在截断、身份、尝试或渠道冲突，不能生成确定诊断"
	}
	return &copy
}

func logChainLegacyFaultForResponsibility(code string) string {
	switch IncidentResponsibility(code) {
	case RespPlatform:
		return faultOurs
	case RespClient, RespUserConfig:
		return faultDownstream
	case RespUpstream:
		return faultUpstream
	default:
		return faultUnknown
	}
}

func logChainDirectPendingDiagnosis(r LogChainRow, facts *LogChainDiagnosticFacts, status int) *LogChainDiagnosis {
	class := observability.FaultUnknown
	variant := "missing_evidence"
	missingField := "upstream_error_evidence"
	if status == 402 {
		class = observability.FaultAuthQuotaAccount
		missingField = "balance_or_quota_evidence"
	} else if status == 429 {
		class = observability.FaultRateLimitCapacity
		missingField = "capacity_limit_evidence"
	}
	d := &LogChainDiagnosis{RuleID: logChainUnifiedDirectRuleID, Version: logChainUnifiedRuleVersion,
		FaultClass: string(class), EvidenceLevel: string(observability.EvidenceUnavailable), ResponsibilityCode: string(RespInsufficientEvidence), Variant: variant,
		DocumentLines: []int{}, Reason: "已记录上游 HTTP 状态，但同次尝试缺少可确认的余额、额度或限流证据", CauseKnown: false, Confidence: faultConfNone,
		Responsibility: RespInsufficientEvidence.DisplayName(), ResponsibleParties: []string{faultUnknown}, ErrorLayer: "同次尝试的上游响应",
		Action: "补齐同次尝试的脱敏错误码或限制字段后再判定责任", ActionOwners: []string{faultOurs, faultUpstream}, Profile: "upstream",
		Variables: map[string]string{"http_status": strconv.Itoa(status), "channel_id": strconv.FormatInt(r.ChannelID, 10)},
		Missing:   []LogChainDiagnosticMissing{{Field: missingField, Reason: "通用状态码不足以确认余额或容量责任", RecordAt: logChainDiagnosticRecordAt(missingField)}}}
	if facts != nil {
		if attempt := facts.value("attempt_id"); attempt != "" {
			d.Variables["attempt_id"] = attempt
		}
	}
	return d
}

func logChainAttachUnifiedFault(r LogChainRow, f logChainFault) logChainFault {
	facts := logChainRowDiagnosticFacts(r)
	var direct logChainDirectVerdict
	isAttempt := f.Diagnosis != nil && f.Diagnosis.RuleID == logChainAttemptRuleID
	if !isAttempt {
		direct = logChainDirectChannelVerdict(r, facts, f)
	}
	// A persisted direct projection can predate the current rule wording.
	// Rebuild it from the same-attempt evidence and replace the old diagnosis
	// before applying shared fields. This keeps the legacy row fields and all
	// serialized projections on one current reason.
	legacyDirect := f.Unified != nil && f.Unified.RuleID == logChainUnifiedDirectRuleID && f.Unified.RuleVersion != logChainUnifiedRuleVersion
	if legacyDirect && direct.ok {
		f.Unified = nil
		if direct.diagnosis != nil {
			f.Diagnosis = direct.diagnosis
			isAttempt = false
		}
	}
	if direct.ok {
		f.Fault = logChainLegacyFaultForResponsibility(direct.reason.ResponsibilityCode)
		f.Why = direct.reason.Basis
		f.Reason = direct.reason.Reason
		f.Confidence = faultConfNone
		if direct.diagnosis != nil && direct.diagnosis.CauseKnown {
			f.Confidence = faultConfHigh
		}
	}
	if f.Diagnosis == nil && direct.diagnosis != nil {
		f.Diagnosis = direct.diagnosis
	}
	if f.Unified == nil {
		f.Unified = logChainBuildFaultEvidence(r, f, facts, direct)
	}
	if isAttempt {
		d, e := f.Diagnosis, f.Unified
		e.EvidenceLevel = observability.EvidenceLevel(d.EvidenceLevel)
		e.Responsibility = logChainNormalizeResponsibility(IncidentResponsibility(d.ResponsibilityCode))
		e.GovernanceEligible = e.EvidenceLevel == observability.EvidenceExact && e.Responsibility == RespUpstream && e.AttemptID != "" && e.RequestID != "" && r.ChannelID > 0 && !e.Conflict
		e.Direct = e.GovernanceEligible
		e.Conflict = e.Conflict || d.Conflict
		if d.ConflictReason != "" {
			e.ConflictReason = d.ConflictReason
		}
	}
	if f.Diagnosis != nil {
		// Governance receives a value copy of logChainFault, but Diagnosis is a
		// pointer. Clone it before adding shared fields so projection does not
		// mutate the caller's troubleshooting snapshot.
		diagnosis := *f.Diagnosis
		diagnosis.DocumentLines = append([]int(nil), diagnosis.DocumentLines...)
		diagnosis.ResponsibleParties = append([]string(nil), diagnosis.ResponsibleParties...)
		diagnosis.ActionOwners = append([]string(nil), diagnosis.ActionOwners...)
		diagnosis.Missing = append([]LogChainDiagnosticMissing(nil), diagnosis.Missing...)
		if diagnosis.Variables != nil {
			diagnosis.Variables = map[string]string{}
			for key, value := range f.Diagnosis.Variables {
				diagnosis.Variables[key] = value
			}
		}
		f.Diagnosis = &diagnosis
		logChainApplyFaultEvidence(f.Diagnosis, *f.Unified)
	}
	// FaultEvidence is the shared source of truth for the public reason. Keep
	// the legacy row field synchronized so list, detail, copy and governance
	// serialization cannot diverge after a cache refresh or restart.
	if f.Unified != nil && f.Unified.Reason != "" {
		f.Reason = f.Unified.Reason
		if f.Diagnosis != nil {
			f.Diagnosis.Reason = f.Unified.Reason
		}
	}
	return f
}

func logChainBuildFaultEvidence(r LogChainRow, f logChainFault, facts *LogChainDiagnosticFacts, direct logChainDirectVerdict) *logChainFaultEvidence {
	code := strings.TrimSpace(r.UpstreamErrorCode)
	if code == "" {
		code = facts.value("error_code")
	}
	if code == "" {
		for _, item := range facts.Errors {
			if item.Code != "" && (facts.value("attempt_id") == "" || item.AttemptID == "" || item.AttemptID == facts.value("attempt_id")) {
				code = item.Code
				break
			}
		}
	}
	status := logChainFaultEvidenceStatus(r, facts)
	errorType := logChainFirstNonEmpty(r.UpstreamErrorType, facts.value("error_type"))
	if errorType == "" {
		for _, item := range facts.Errors {
			if item.Type != "" && (facts.value("attempt_id") == "" || item.AttemptID == "" || item.AttemptID == facts.value("attempt_id")) {
				errorType = item.Type
				break
			}
		}
	}
	fc := logChainFaultClass(r, f, facts, code, status, direct)
	level := direct.level
	if level == "" {
		level = logChainFaultEvidenceLevel(r, f, facts)
	}
	if logChainDirectEvidenceBlocked(r, facts) {
		level = observability.EvidenceUnavailable
		fc = observability.FaultTelemetryGap
	}
	resp := logChainResponsibility(f, fc, level, facts, direct)
	missing := logChainFaultMissing(r, facts, f.Diagnosis)
	conflict := logChainDirectEvidenceBlocked(r, facts)
	conflictReason := ""
	if conflict {
		conflictReason = "请求标识、尝试或来源证据存在冲突，不能把弱证据升级为确定责任"
	}
	upstreamID := facts.value("upstream_request_id")
	if upstreamID == "" && r.UpstreamMatch != nil && r.UpstreamMatch.Confidence == correlateExact {
		upstreamID = r.UpstreamMatch.UpstreamRequestID
	}
	source := logChainFirstNonEmpty(direct.reason.Source, facts.value("error_source"))
	if source == "" {
		for _, item := range facts.Errors {
			if item.Origin != "" && (facts.value("attempt_id") == "" || item.AttemptID == "" || item.AttemptID == facts.value("attempt_id")) {
				source = item.Origin
				break
			}
		}
	}
	eligible := direct.ok && direct.eligible && level != observability.EvidenceUnavailable && resp.AssignsBlame()
	ruleID := firstDiagnosisRule(f.Diagnosis, direct)
	if direct.ok && direct.reason.RuleID != "" {
		ruleID = direct.reason.RuleID
	}
	ruleVersion := logChainUnifiedRuleVersion
	if direct.ok && direct.reason.RuleVersion != "" {
		ruleVersion = direct.reason.RuleVersion
	}
	variant := direct.reason.Variant
	if conflict {
		// Truncation and identity/attempt/channel conflicts are evidence gaps,
		// even when an older diagnosis carried a concrete variant.
		variant = "evidence_gap"
	} else if variant == "" && f.Diagnosis != nil {
		variant = f.Diagnosis.Variant
	}
	if variant == "" && level == observability.EvidenceUnavailable {
		variant = "evidence_gap"
	}
	// A legacy row can carry a stale human-readable reason while the current
	// same-attempt evidence has a newer, more specific 402 classification. The
	// shared verdict is authoritative whenever it was produced successfully.
	reason := strings.TrimSpace(f.Reason)
	basis := strings.TrimSpace(f.Why)
	if direct.ok {
		if direct.reason.Reason != "" {
			reason = direct.reason.Reason
		}
		if direct.reason.Basis != "" {
			basis = direct.reason.Basis
		}
	}
	return &logChainFaultEvidence{
		SchemaVersion: observability.SchemaVersion, RuleVersion: ruleVersion, FaultClass: fc, Responsibility: resp, EvidenceLevel: level,
		Confidence: f.Confidence, RequestID: r.RequestID, AttemptID: facts.value("attempt_id"), RetryAttempt: facts.value("retry_attempt"),
		ChannelID: r.ChannelID, UpstreamStatus: status, ErrorCode: code, ErrorType: errorType,
		ErrorSource: facts.value("error_source"), FailureStage: facts.value("failure_stage"), TransportError: facts.value("transport_error"),
		CancelSource: facts.value("cancel_source"), UpstreamHost: facts.value("actual_upstream_host"), ForwardPath: facts.value("forward_path"),
		RequestMethod: facts.value("request_method"), UpstreamRequestID: upstreamID, Source: source, EventType: facts.value("event_type"),
		EvidenceSchema: facts.value("evidence_schema"), ErrorOriginalBytes: parseInt64(facts.value("error_original_bytes")),
		ErrorTruncated: facts.Truncated || strings.EqualFold(facts.value("error_truncated"), "true"), Conflict: conflict, ConflictReason: conflictReason,
		Missing: missing, RuleID: ruleID, Variant: variant, Reason: reason, Basis: basis, Direct: direct.ok && level != observability.EvidenceUnavailable, Capacity: direct.reason.Capacity,
		Unavailable: direct.reason.Unavailable, GovernanceEligible: eligible,
	}
}

func logChainApplyFaultEvidence(d *LogChainDiagnosis, e logChainFaultEvidence) {
	if e.Variant != "" {
		d.Variant = e.Variant
	}
	if e.Direct {
		d.RuleID, d.Version = e.RuleID, e.RuleVersion
		d.Reason = e.Reason
		d.CauseKnown = e.Responsibility.AssignsBlame() && e.EvidenceLevel != observability.EvidenceUnavailable
		d.Confidence = faultConfNone
		if d.CauseKnown {
			d.Confidence = faultConfHigh
		}
		d.Responsibility = logChainResponsibilityLabel(e.Responsibility)
		d.ResponsibleParties = []string{faultUnknown}
		switch e.Responsibility {
		case RespUpstream:
			d.ResponsibleParties = []string{faultUpstream}
		case RespPlatform:
			d.ResponsibleParties = []string{faultOurs}
		case RespClient:
			d.ResponsibleParties = []string{faultDownstream}
		}
	}
	d.SchemaVersion, d.FaultClass, d.EvidenceLevel = e.SchemaVersion, string(e.FaultClass), string(e.EvidenceLevel)
	d.ResponsibilityCode = string(e.Responsibility)
	d.RequestID, d.AttemptID, d.RetryAttempt, d.ChannelID = e.RequestID, e.AttemptID, e.RetryAttempt, e.ChannelID
	d.UpstreamStatus, d.ErrorCode, d.ErrorType, d.ErrorSource = e.UpstreamStatus, e.ErrorCode, e.ErrorType, e.ErrorSource
	d.FailureStage, d.TransportError, d.CancelSource = e.FailureStage, e.TransportError, e.CancelSource
	d.EventType, d.EvidenceSchema, d.ErrorOriginalBytes, d.ErrorTruncated = e.EventType, e.EvidenceSchema, e.ErrorOriginalBytes, e.ErrorTruncated
	d.Conflict, d.ConflictReason = e.Conflict, e.ConflictReason
}

func logChainResponsibilityLabel(r IncidentResponsibility) string {
	switch r {
	case RespUpstream:
		return "上游侧"
	case RespPlatform:
		return "平台侧"
	case RespClient:
		return "客户端"
	case RespUserConfig:
		return "客户配置或额度"
	default:
		return r.DisplayName()
	}
}

func logChainFaultClass(r LogChainRow, f logChainFault, facts *LogChainDiagnosticFacts, code string, status int, direct logChainDirectVerdict) observability.FaultClass {
	if f.Diagnosis != nil && f.Diagnosis.FaultClass != "" {
		if class := observability.FaultClass(f.Diagnosis.FaultClass); class.Valid() {
			return class
		}
	}
	// Protocol failures are stronger than a later EOF or client_gone marker.
	// They describe the response contract, while responsibility still remains
	// unknown until a same-attempt layer or upstream cause is recorded.
	if logChainProtocolHas(facts.ProtocolResults, "failed") || logChainProtocolHas(facts.ProtocolEvents, "response.failed") {
		return observability.FaultProtocolInvalid
	}
	if logChainProtocolHas(facts.ProtocolResults, "incomplete") || logChainProtocolHas(facts.ProtocolEvents, "response.incomplete") {
		return observability.FaultResponsesIncomplete
	}
	if logChainProtocolRefused(facts) {
		return observability.FaultSemanticQuality
	}
	if cancel := strings.ToLower(strings.TrimSpace(facts.value("cancel_source"))); containsAny(cancel, "client", "downstream") {
		return observability.FaultClientGone
	}
	if direct.ok && direct.reason.FaultClass != "" {
		return direct.reason.FaultClass
	}
	lower := strings.ToLower(code + " " + r.Content + " " + f.Reason)
	if strings.Contains(lower, "no available channel") || strings.Contains(lower, "no available upstream") {
		return observability.FaultRouteNoChannel
	}
	confirmedUpstream := logChainConfirmedUpstreamStatus(r, f, facts, status)
	if strings.Contains(lower, "response_time_exceeded") && (direct.ok || confirmedUpstream) {
		return observability.FaultTransportTimeout
	}
	if containsAny(lower, "insufficient_user_quota", "account_quota_exceeded") && (confirmedUpstream || f.Fault == faultOurs) {
		return observability.FaultAuthQuotaAccount
	}
	if strings.Contains(lower, "concurrency_limited") && (confirmedUpstream || f.Fault == faultOurs) {
		return observability.FaultRateLimitCapacity
	}
	if confirmedUpstream && (status == 500 || status == 502 || status == 503) {
		return observability.FaultUpstream5xx
	}
	if status == 404 && containsAny(lower, "model_not_found", "model does not exist", "model not found") {
		return observability.FaultModelNotFound
	}
	if status == 400 && f.Fault == faultDownstream && containsAny(lower, "invalid", "parameter", "request body") {
		return observability.FaultProtocolInvalid
	}
	if (status == 401 || status == 403) && f.Fault == faultOurs && containsAny(lower, "invalid api key", "invalid api token", "invalid credentials", "密钥无效", "令牌无效") {
		return observability.FaultAuthQuotaAccount
	}
	if status == 408 && confirmedUpstream && containsAny(lower, "timeout", "timed out", "response_time_exceeded") {
		return observability.FaultTransportTimeout
	}
	if f.Fault == faultDownstream && logChainVerifiedClientDisconnect(r) {
		return observability.FaultClientGone
	}
	if facts.Truncated || f.Fault == faultUnknown && status == 0 && r.UpstreamMatch == nil && strings.TrimSpace(facts.value("error_source")) == "" {
		return observability.FaultTelemetryGap
	}
	return observability.FaultUnknown
}

func logChainConfirmedUpstreamStatus(r LogChainRow, f logChainFault, facts *LogChainDiagnosticFacts, status int) bool {
	if f.Fault != faultUpstream || status <= 0 {
		return false
	}
	if r.UpstreamMatch != nil && r.UpstreamMatch.Confidence == correlateExact {
		return true
	}
	source := logChainDiagnosticIDOwner(facts.value("error_source"))
	if source != "upstream" && source != "upstream_relay" && source != "model_provider" {
		return false
	}
	level := logChainFaultEvidenceLevel(r, f, facts)
	return level == observability.EvidenceExact || level == observability.EvidenceCorrelated
}

func logChainResponsibility(f logChainFault, fc observability.FaultClass, level observability.EvidenceLevel, facts *LogChainDiagnosticFacts, direct logChainDirectVerdict) IncidentResponsibility {
	if cancel := strings.ToLower(strings.TrimSpace(facts.value("cancel_source"))); containsAny(cancel, "client", "downstream") {
		return RespInsufficientEvidence
	}
	if direct.ok {
		responsibility := logChainNormalizeResponsibility(IncidentResponsibility(direct.reason.ResponsibilityCode))
		if responsibility == RespInsufficientEvidence {
			return responsibility
		}
		if level == observability.EvidenceExact || level == observability.EvidenceCorrelated {
			return responsibility
		}
		return RespInsufficientEvidence
	}
	source := strings.ToLower(strings.TrimSpace(facts.value("error_source")))
	upstreamLinked := source == "upstream" || source == "upstream_relay" || source == "model_provider" || direct.ok
	indicates := upstreamLinked && (f.Fault == faultUpstream || direct.ok)
	platform := f.Fault == faultOurs
	if ggDirectPlatformAccountCode(facts.value("error_code")) || ggDirectPlatformAccountCode(facts.value("error_source")) {
		platform = true
	}
	if platform && (fc == observability.FaultAuthQuotaAccount || fc == observability.FaultRateLimitCapacity) &&
		(level == observability.EvidenceExact || level == observability.EvidenceCorrelated) {
		return RespPlatform
	}
	resp, err := DecideResponsibilityChecked(ResponsibilityInput{FaultClass: fc, EvidenceLevel: level, UpstreamEvidenceLinked: upstreamLinked, UpstreamEvidenceIndicatesUpstreamCause: indicates, PlatformCauseConfirmed: platform, ClientDirectTelemetry: f.Fault == faultDownstream})
	if err == nil && resp != RespInsufficientEvidence {
		return resp
	}
	switch f.Fault {
	case faultUpstream:
		if level == observability.EvidenceExact || level == observability.EvidenceCorrelated {
			return RespUpstream
		}
	case faultOurs:
		if level == observability.EvidenceExact || level == observability.EvidenceCorrelated {
			return RespPlatform
		}
	case faultDownstream:
		if level == observability.EvidenceExact || level == observability.EvidenceCorrelated {
			return RespClient
		}
	case faultUnknown:
		if level != observability.EvidenceUnavailable {
			return RespUnknown
		}
	}
	return RespInsufficientEvidence
}

func logChainFaultEvidenceLevel(r LogChainRow, f logChainFault, facts *LogChainDiagnosticFacts) observability.EvidenceLevel {
	if facts.identityConflict() || facts.Truncated || strings.EqualFold(facts.value("error_truncated"), "true") {
		return observability.EvidenceUnavailable
	}
	if r.UpstreamMatch != nil {
		switch r.UpstreamMatch.Confidence {
		case correlateExact:
			return observability.EvidenceExact
		case correlateProbable:
			return observability.EvidenceCorrelated
		}
	}
	if f.Diagnosis != nil && f.Diagnosis.CauseKnown {
		return observability.EvidenceInferred
	}
	return observability.EvidenceUnavailable
}

func logChainFaultMissing(r LogChainRow, facts *LogChainDiagnosticFacts, d *LogChainDiagnosis) []string {
	seen := map[string]bool{}
	var out []string
	add := func(field string) {
		if field != "" && !seen[field] {
			seen[field] = true
			out = append(out, field)
		}
	}
	if d != nil {
		for _, item := range d.Missing {
			add(item.Field)
		}
	}
	if facts.ParseFailed {
		add("parse_failed")
	}
	if facts.value("attempt_id") == "" {
		add("attempt_id")
	}
	if r.RequestID == "" {
		add("request_id")
	}
	if r.ChannelID <= 0 {
		add("channel_id")
	}
	if facts.value("error_source") == "" {
		add("error_source")
	}
	if facts.fieldMissing("failure_stage") {
		add("failure_stage")
	}
	if facts.Truncated || strings.EqualFold(facts.value("error_truncated"), "true") {
		add("error_truncated")
	}
	return out
}

func logChainFaultEvidenceStatus(r LogChainRow, facts *LogChainDiagnosticFacts) int {
	// Only the response logger or explicitly identified provider-hop fields
	// can attest an HTTP status. A JSON error can arrive after the headers.
	status := r.UpstreamStatusCode
	content := strings.TrimSpace(r.Content)
	observations := []string{facts.value("upstream_http_status")}
	if logChainFaultFromUpstream(content) {
		if m := logChainStatusCodeRe.FindStringSubmatch(content); len(m) == 2 {
			observations = append(observations, m[1])
		}
	}
	switch logChainDiagnosticIDOwner(facts.value("error_source")) {
	case "upstream", "upstream_relay", "model_provider":
		observations = append(observations, facts.value("response_status"))
	}
	for _, observation := range observations {
		n, ok := logChainHTTPStatus(observation)
		if !ok {
			continue
		}
		if status != 0 && status != n {
			return 0
		}
		status = n
	}
	status, _ = logChainUpstreamLayerStatus(status, facts.value("layer_statuses"))
	return status
}

func logChainFaultAttemptConflict(facts *LogChainDiagnosticFacts) bool {
	if facts == nil {
		return false
	}
	current := strings.TrimSpace(facts.value("attempt_id"))
	seen := map[string]bool{}
	if current != "" {
		anchor, conflict := facts.policyAnchor(current)
		if conflict || anchor != nil && facts.value("retry_attempt") != "" && facts.value("retry_attempt") != strconv.FormatInt(anchor.Ordinal, 10) {
			return true
		}
	} else {
		for _, attempt := range facts.Attempts {
			if id := strings.TrimSpace(attempt.ID); id != "" {
				seen[id] = true
			}
		}
	}
	for _, item := range facts.Errors {
		if id := strings.TrimSpace(item.AttemptID); id != "" {
			seen[id] = true
			if current != "" && current != id {
				return true
			}
		}
	}
	return current == "" && len(seen) > 1
}

func firstDiagnosisRule(d *LogChainDiagnosis, direct logChainDirectVerdict) string {
	if d != nil {
		return d.RuleID
	}
	if direct.diagnosis != nil {
		return direct.diagnosis.RuleID
	}
	return ""
}
func parseInt64(value string) int64 {
	n, _ := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	return n
}

func logChainSameAttemptUpstreamError(r LogChainRow, facts *LogChainDiagnosticFacts, fault logChainFault) (ggErrorReason, bool) {
	no := ggErrorReason{}
	if r.ChannelID <= 0 || fault.Fault == faultDownstream && fault.Confidence == faultConfHigh || logChainVerifiedClientDisconnect(r) {
		return no, false
	}
	if facts == nil || facts.identityConflict() || logChainFaultAttemptConflict(facts) || logChainAttemptChannelConflict(r, facts) {
		return no, false
	}
	text := strings.ToLower(strings.TrimSpace(r.Content))
	cancel := strings.ToLower(strings.TrimSpace(facts.value("cancel_source")))
	if containsAny(text, "client canceled", "client cancelled", "client deadline", "customer deadline", "no available channel", "cpu overloaded", "database error") ||
		containsAny(cancel, "client", "downstream") || containsAny(strings.ToLower(facts.value("error_source")), "platform", "newapi", "customer", "downstream") {
		return no, false
	}
	rootOwner := logChainDiagnosticIDOwner(facts.value("error_source"))
	if rootOwner == "platform" {
		return no, false
	}
	contentUpstream := logChainFaultFromUpstream(strings.TrimSpace(r.Content))
	status, source := logChainFaultEvidenceStatus(r, facts), ""
	if status < 400 || status > 599 {
		return no, false
	}
	if contentUpstream {
		source = "logs.content:status_code"
	}
	attempts := map[string]bool{}
	code := strings.ToLower(r.UpstreamErrorCode + " " + facts.value("error_code"))
	if ggDirectClientOrPlatformCode(code) {
		return no, false
	}
	platformAccountCode := ggDirectPlatformAccountCode(code)
	upstreamErrorSeen := false
	for _, e := range facts.Errors {
		if e.AttemptID != "" {
			attempts[e.AttemptID] = true
		}
		if current := facts.value("attempt_id"); current != "" && e.AttemptID != "" && current != e.AttemptID {
			return no, false
		}
		origin := logChainDiagnosticIDOwner(e.Origin)
		if origin != "upstream" && origin != "upstream_relay" && origin != "model_provider" {
			continue
		}
		upstreamErrorSeen = true
		if source == "" {
			source = e.Source + ":" + e.Path
		}
		// Structured same-attempt errors can carry the only concrete limit or
		// balance message. Consult them only after origin and identity checks.
		text += " " + strings.ToLower(e.Message)
		code += " " + strings.ToLower(e.Code)
		platformAccountCode = platformAccountCode || ggDirectPlatformAccountCode(e.Code+" "+e.Message)
	}
	if len(attempts) > 1 && facts.value("attempt_id") == "" {
		return no, false
	}
	if source == "" {
		if owner := logChainDiagnosticIDOwner(facts.value("error_source")); owner == "upstream" || owner == "upstream_relay" || owner == "model_provider" {
			source = facts.Fields["error_source"].Source
			if source == "" {
				source = "diagnostic:error_source"
			}
		}
	}
	if source == "" {
		return no, false
	}
	boundAttempt := strings.TrimSpace(facts.value("attempt_id")) != "" ||
		strings.TrimSpace(facts.value("retry_attempt")) != "" ||
		facts.value("response_binding") == "validated_request_attempt"
	boundAttempt = boundAttempt || len(attempts) == 1 || len(facts.Attempts) == 1 && facts.Attempts[0].ChannelID == r.ChannelID && facts.Attempts[0].ID != ""
	upstreamSource := rootOwner == "upstream" || rootOwner == "upstream_relay" || rootOwner == "model_provider" || upstreamErrorSeen || contentUpstream
	if (rootOwner == "upstream" || rootOwner == "upstream_relay" || rootOwner == "model_provider" || upstreamErrorSeen) && !boundAttempt && !contentUpstream {
		return no, false
	}
	balanceEvidence := ggDirectBalanceEvidence(text, code)
	capacityEvidence := ggDirectCapacityEvidence(text, code)
	if status == 402 && (!upstreamSource || !balanceEvidence) {
		return no, false
	}
	if status == 429 && (!upstreamSource || !capacityEvidence) {
		return no, false
	}
	responsibility := RespUpstream
	if platformAccountCode {
		responsibility = RespPlatform
	}
	d := ggErrorReason{RuleID: logChainUnifiedDirectRuleID, RuleVersion: logChainUnifiedRuleVersion, Code: r.UpstreamErrorCode, Status: status, Direct: true, Attributed: true, Responsibility: string(responsibility), ResponsibilityCode: string(responsibility), Source: source,
		Basis: "同次日志明确记录上游来源，并绑定渠道 #" + strconv.FormatInt(r.ChannelID, 10)}
	return logChainDirectStatusReason(d, facts, text, code)
}

func logChainUpstreamLayerStatus(status int, layers string) (int, bool) {
	for _, part := range strings.FieldsFunc(layers, func(r rune) bool { return r == ';' || r == ',' || r == ' ' }) {
		key, value, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		switch strings.ToLower(key) {
		case "upstream", "provider", "model_provider":
			n, valid := logChainHTTPStatus(value)
			if !valid {
				continue
			}
			if status != 0 && status != n {
				return 0, false
			}
			status = n
		}
	}
	return status, true
}

func logChainDirectStatusReason(d ggErrorReason, facts *LogChainDiagnosticFacts, text, code string) (ggErrorReason, bool) {
	switch d.Status {
	case 502:
		d.Variant = "gateway"
		d.FaultClass = observability.FaultUpstream5xx
		d.Reason = "上游服务不可用"
		if ggDirectGatewayEvidence(facts, text, code) {
			d.Reason = "上游网关／调度失败"
		}
	case 503:
		d.Variant = "service_unavailable"
		d.FaultClass = observability.FaultUpstream5xx
		d.Reason = "上游服务不可用"
		if ggDirectGatewayEvidence(facts, text, code) {
			d.Variant = "gateway"
			d.Reason = "上游网关／调度失败"
		}
	case 504, 524:
		d.Variant = "timeout"
		d.FaultClass = observability.FaultTransportTimeout
		d.Reason = "上游响应超时"
	case 429:
		d.Variant = "rate_limit"
		d.FaultClass = observability.FaultRateLimitCapacity
		d.Reason = "上游并发／限流限制"
		d.Capacity = true
	case 402:
		d.FaultClass = observability.FaultAuthQuotaAccount
		d.Capacity = true
		// The HTTP status only identifies the account/quota layer. Preserve the
		// source code's distinction between our account quota and an upstream
		// account's balance. Generic 402 remains balance evidence and keeps the
		// old variant for stored rows and page consumers.
		switch {
		case ggDirectAccountQuotaCode(text+" "+code, "account_quota_exceeded"):
			d.Variant = "quota_exceeded"
			if d.Responsibility == string(RespPlatform) {
				d.Reason = "上游报告我方账号额度超限"
			} else {
				d.Reason = "上游账号额度超限"
			}
		case ggDirectAccountQuotaCode(text+" "+code, "insufficient_user_quota"):
			d.Variant = "quota_insufficient"
			if d.Responsibility == string(RespPlatform) {
				d.Reason = "上游报告我方账号额度不足"
			} else {
				d.Reason = "上游账号额度不足"
			}
		default:
			d.Variant = "balance"
			d.Reason = "上游账号余额不足"
		}
	case 500:
		d.Variant = "internal"
		d.FaultClass = observability.FaultUpstream5xx
		d.Reason = "上游内部错误"
	default:
		if !strings.Contains(code, "channel:response_time_exceeded") {
			return ggErrorReason{}, false
		}
		d.Variant = "timeout"
		d.FaultClass = observability.FaultTransportTimeout
		d.Reason = "上游响应超时"
	}
	return d, true
}

func ggDirectBalanceEvidence(text, code string) bool {
	value := strings.ToLower(text + " " + code)
	return containsAny(value, "balance", "credit", "quota", "余额", "额度", "account overdue", "account is overdue", "prepaid", "precharge", "insufficient account", "insufficient_quota", "quota_exceeded", "credit_exhausted", "balance_insufficient")
}

// ggDirectAccountQuotaCode identifies explicit account-owned quota codes. The
// code must be present in the same attempt's structured evidence or response
// text before the ownership-specific wording is used.
func ggDirectAccountQuotaCode(value, wanted string) bool {
	value = strings.ToLower(value)
	wanted = strings.ToLower(strings.TrimSpace(wanted))
	return wanted != "" && containsAny(value, wanted, strings.ReplaceAll(wanted, "_", " "))
}

func ggDirectCapacityEvidence(text, code string) bool {
	value := strings.ToLower(text + " " + code)
	return containsAny(value, "concurrency", "concurrent", "rpm", "tpm", "rate limit", "rate_limit", "rate-limited", "throttl", "overloaded", "pending requests", "account restriction", "account limit", "账号限制", "限流", "并发", "limit exceeded")
}

func ggDirectGatewayEvidence(facts *LogChainDiagnosticFacts, text, code string) bool {
	evidence := text + " " + code
	if facts != nil {
		for _, key := range []string{"failure_stage", "transport_error", "error_type", "error_response", "layer_statuses", "event_type"} {
			evidence += " " + strings.ToLower(facts.value(key))
		}
	}
	return containsAny(evidence, "gateway", "scheduler", "scheduling", "网关", "调度")
}

func ggDirectPlatformAccountCode(value string) bool {
	value = strings.ToLower(value)
	return containsAny(value, "insufficient_user_quota", "insufficient user quota", "user:concurrency_limited", "user_concurrency_limited", "account_quota_exceeded", "account quota exceeded")
}

func ggDirectClientOrPlatformCode(value string) bool {
	value = strings.ToLower(value)
	return containsAny(value, "array_above_max_length", "invalid_value", "no_available_channel", "no_available_upstream", "cpu_overloaded", "database_error", "user_rate_limit")
}
