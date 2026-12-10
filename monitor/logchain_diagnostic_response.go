package monitor

import (
	"encoding/json"
	"html"
	"regexp"
	"strconv"
	"strings"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
)

var logChainDiagnosticHTTPBody = regexp.MustCompile(`(?is)^bad response status code ([45][0-9]{2}),\s*body:\s*(<!doctype html\b.*|<html\b.*|\{.*\})$`)
var logChainDiagnosticHTMLTitle = regexp.MustCompile(`(?is)<title\b[^>]*>([^<]{1,1000})</title\s*>`)
var logChainDiagnosticChannelError = regexp.MustCompile(`(?s)^channel error \(channel #([0-9]+), status code: ([45][0-9]{2})\): (.*)$`)
var logChainDiagnosticErrorRecord = regexp.MustCompile(`(?s)^record error log: userId=([0-9]+), channelId=([0-9]+), modelName=([^,]*), tokenName=[^,]*, content=(.*)$`)
var logChainDiagnosticGenericResponse = regexp.MustCompile(`^status_code=([45][0-9]{2}),\s*bad response status code ([45][0-9]{2})$`)

// Parse only the verified NewAPI response logger grammar. Retain the title as
// an error object operand, never HTML scripts, reflected request data or a body.
// This adapter is confined to administrator acquisition and its diagnosis.
func logChainDiagnosticCaptureResponse(f *LogChainDiagnosticFacts, text, source, path string, at int64, ctx logChainDiagnosticContext) bool {
	if match := logChainDiagnosticChannelError.FindStringSubmatch(text); len(match) > 0 {
		f.put("diagnostic_log_role", "channel_error", source+":"+path, at, "request")
		f.put("attempt_channel_id", match[1], source+":"+path, at, "request")
		f.put("response_status", match[2], source+":"+path, at, "request")
	}
	if match := logChainDiagnosticErrorRecord.FindStringSubmatch(text); len(match) > 0 {
		f.put("diagnostic_log_role", "error_record", source+":"+path, at, "request")
		if source == "cloudwatch:newapi" && path == "content" {
			f.put("attempt_user_id", match[1], source+":"+path, at, "request")
		}
		f.put("attempt_channel_id", match[2], source+":"+path, at, "request")
		f.put("attempt_model", match[3], source+":"+path, at, "request")
	}
	match := logChainDiagnosticHTTPBody.FindStringSubmatch(text)
	if len(match) == 0 {
		return false
	}
	if strings.HasPrefix(strings.TrimSpace(match[2]), "{") {
		var object map[string]json.RawMessage
		if json.Unmarshal([]byte(match[2]), &object) != nil || object["error"] == nil {
			return false
		}
		// The object is the logger's quoted response body. Its own root is
		// not NewAPI metadata (including response_status and attempt_id).
		body := map[string]json.RawMessage{"error": object["error"]}
		for _, key := range []string{"upstream_request_id", "provider_request_id", "model_provider_request_id", "upstream_relay_request_id"} {
			if id, ok := object[key]; ok {
				body[key] = id
			}
		}
		envelope, err := json.Marshal(body)
		if err != nil {
			return false
		}
		extra := logChainParseDiagnosticAcquisitionFacts("", string(envelope), source, at)
		if extra.identityConflict() {
			return false
		}
		for key, value := range extra.Fields {
			f.Fields[key] = value
		}
		f.mergeRequestIDs(extra)
		status, _ := strconv.Atoi(match[1])
		for _, item := range extra.Errors {
			item.Status = status
			item.Origin = "upstream"
			item.AttemptID = ctx.attempt
			f.Errors = append(f.Errors, item)
		}
		f.put("diagnostic_log_role", "upstream_response", source+":"+path, at, "request")
		f.put("upstream_http_status", match[1], source+":"+path+".response_logger", at, "request")
		f.put("response_status", match[1], source+":"+path, at, "request")
		f.put("error_source", "upstream", source+":"+path+".response_logger", at, "request")
		return true
	}
	title := logChainDiagnosticHTMLTitle.FindStringSubmatch(match[2])
	if len(title) == 0 {
		return false
	}
	status, _ := strconv.Atoi(match[1])
	summary := logChainDiagnosticSafeText(html.UnescapeString(strings.TrimSpace(title[1])), 512)
	f.put("diagnostic_log_role", "upstream_response", source+":"+path, at, "request")
	f.put("upstream_http_status", match[1], source+":"+path+".response_logger", at, "request")
	f.put("response_status", match[1], source+":"+path, at, "request")
	f.put("error_response", summary, source+":"+path+".html.title", at, "request")
	f.put("error_source", "upstream", source+":"+path+".response_logger", at, "request")
	f.Errors = append(f.Errors, LogChainDiagnosticError{Message: summary, Status: status, Origin: "upstream", AttemptID: ctx.attempt, Source: source, Path: path + ".html.title", ObservedAt: at})
	return true
}

func logChainDiagnosticGenericWrapper(text string) (int, bool) {
	if match := logChainDiagnosticChannelError.FindStringSubmatch(text); len(match) > 0 {
		text = strings.TrimSpace(match[3])
	} else if match := logChainDiagnosticErrorRecord.FindStringSubmatch(text); len(match) > 0 {
		text = strings.TrimSpace(match[4])
	}
	match := logChainDiagnosticGenericResponse.FindStringSubmatch(text)
	if len(match) == 0 || match[1] != match[2] {
		return 0, false
	}
	status, _ := strconv.Atoi(match[1])
	return status, true
}

func logChainDiagnosticResponseCause(r LogChainRow, f *LogChainDiagnosticFacts) *LogChainDiagnosis {
	// Only a captured, subsequently bound response title can enter this path.
	title := strings.ToLower(f.value("error_response"))
	if f.identityConflict() || f.value("response_binding") == "" || f.value("error_source") != "upstream" || f.value("response_status") != "403" || !strings.Contains(title, "access denied") || !strings.Contains(title, "used cloudflare to restrict access") {
		return nil
	}
	d := &LogChainDiagnosis{RuleID: "LC-EVIDENCE-CF-ACCESS-v1", Version: "2026-11-13.1", CauseKnown: true, Confidence: faultConfHigh,
		Reason: "上游站点的 Cloudflare 访问策略拒绝请求", Responsibility: "待查", ResponsibleParties: []string{faultUnknown},
		ErrorLayer: "当次上游站点的 Cloudflare 访问控制", Profile: "upstream", Basis: "同次响应日志的 HTML title：" + f.value("error_response") + "；具体触发策略及责任方仍需上游核验",
		Action: "平台人员携同次证据引用向上游核对访问策略及出口限制，补记 attempt_id 和上游响应请求标识后用新请求验证", ActionOwners: []string{faultOurs, faultUpstream}, Missing: []LogChainDiagnosticMissing{}}
	for _, field := range []string{"attempt_id", "upstream_request_id", "actual_upstream_host"} {
		if f.value(field) == "" && !(field == "upstream_request_id" && f.hasUpstreamIdentity()) {
			d.Missing = append(d.Missing, LogChainDiagnosticMissing{Field: field, Reason: "用于核对策略和责任；已记录访问拒绝原因", RecordAt: logChainDiagnosticRecordAt(field)})
		}
	}
	return d
}

// Direct status conclusions are deliberately narrower than the shared fault
// table.  A status code by itself only says where the request stopped; this
// path additionally requires the administrator acquisition to prove the
// channel and the individual retry attempt, and to mark the response as an
// upstream observation.  That keeps platform/client 5xx and an unlabelled
// root request in the existing "待查" path while making a same-attempt
// channel response immediately useful to customer troubleshooting.
func logChainDiagnosticDirectUpstreamStatus(r LogChainRow, f *LogChainDiagnosticFacts) *LogChainDiagnosis {
	if (r.Type != 5 && (r.Type != 2 || f == nil || f.value("attempt_id") == "")) || r.ChannelID <= 0 || f == nil {
		return nil
	}
	if logChainDirectEvidenceBlocked(r, f) {
		status := logChainFaultEvidenceStatus(r, f)
		if status == 0 {
			return nil
		}
		d := &LogChainDiagnosis{RuleID: logChainUnifiedDirectRuleID, Version: logChainUnifiedRuleVersion,
			FaultClass: string(observability.FaultUnknown), EvidenceLevel: string(observability.EvidenceUnavailable),
			ResponsibilityCode: string(RespInsufficientEvidence), Variant: "evidence_gap", DocumentLines: []int{},
			Reason: "已记录上游 HTTP 状态，但请求事实存在冲突或截断，当前不能确定责任", CauseKnown: false, Confidence: faultConfNone,
			Responsibility: RespInsufficientEvidence.DisplayName(), ResponsibleParties: []string{faultUnknown},
			ErrorLayer: "同一请求的上游响应证据", Action: "保留原始证据并补齐同次尝试、渠道和完整响应字段",
			ActionOwners: []string{faultOurs}, Profile: "upstream",
			Variables: map[string]string{"http_status": strconv.Itoa(status), "channel_id": strconv.FormatInt(r.ChannelID, 10)},
			Missing:   []LogChainDiagnosticMissing{{Field: "attempt_id", Reason: "冲突或截断后无法确认本次响应属于哪个尝试", RecordAt: logChainDiagnosticRecordAt("attempt_id")}}}
		return d
	}
	verdict := logChainDirectChannelVerdict(r, f, logChainFault{Fault: faultUnknown})
	if !verdict.ok || verdict.diagnosis == nil {
		status := logChainFaultEvidenceStatus(r, f)
		owner := logChainDiagnosticIDOwner(f.value("error_source"))
		if status == 402 || status == 429 {
			if owner == "upstream" || owner == "upstream_relay" || owner == "model_provider" || logChainFaultFromUpstream(strings.TrimSpace(r.Content)) {
				return logChainDirectPendingDiagnosis(r, f, status)
			}
		}
		return nil
	}
	return verdict.diagnosis
}
