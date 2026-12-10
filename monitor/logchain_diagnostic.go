package monitor

// Customer troubleshooting only. The shared SQL classification and portal log
// schemas deliberately do not consume this catalogue or these admin fields.
import (
	_ "embed"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
)

//go:embed logchain_diagnostic_rules.json
var logChainDiagnosticRulesJSON []byte

type logChainDiagnosticRule struct {
	ID             string   `json:"id"`
	Version        string   `json:"version"`
	DocumentLines  []int    `json:"document_lines"`
	Status         int      `json:"status"`
	Pattern        string   `json:"pattern"`
	Priority       int      `json:"priority"`
	Profile        string   `json:"profile"`
	Reason         string   `json:"reason"`
	Responsibility string   `json:"responsibility"`
	Action         string   `json:"action"`
	RequiredFields []string `json:"required_fields"`
	CauseKnown     bool     `json:"cause_known"`
	re             *regexp.Regexp
}

var logChainDiagnosticRules = func() []logChainDiagnosticRule {
	var rules []logChainDiagnosticRule
	if err := json.Unmarshal(logChainDiagnosticRulesJSON, &rules); err != nil {
		panic(err)
	}
	for i := range rules {
		rules[i].re = regexp.MustCompile(rules[i].Pattern)
	}
	return rules
}()

type LogChainDiagnosticField struct {
	Value      string `json:"value"`
	Source     string `json:"source"`
	ObservedAt int64  `json:"observed_at"`
	Scope      string `json:"scope"` // request or current_config; never interchangeable
	workerRef  string // exact bound event that supplied this operand
}

type LogChainDiagnosticError struct {
	Message       string `json:"message,omitempty"`
	Code          string `json:"code,omitempty"`
	Type          string `json:"type,omitempty"`
	Param         string `json:"param,omitempty"`
	Status        int    `json:"status,omitempty"`
	PayloadStatus int    `json:"payload_status,omitempty"`
	Source        string `json:"source"`
	Path          string `json:"path"`
	ObservedAt    int64  `json:"observed_at"`
	AttemptID     string `json:"attempt_id,omitempty"`
	Origin        string `json:"origin,omitempty"`
}

type LogChainDiagnosticFacts struct {
	// A closed enum from the publication for this exact source input. It can
	// reject incompatible live evidence but cannot establish a live origin.
	savedErrorOwner          LogChainDiagnosticField
	retainedProviderConflict bool
	Attempts                 []LogChainDiagnosticAttempt        `json:"attempts,omitempty"`
	Fields                   map[string]LogChainDiagnosticField `json:"fields"`
	Errors                   []LogChainDiagnosticError          `json:"errors,omitempty"`
	// Protocol values are retained separately from Fields because one request
	// can carry both stream_status and stream_delivery objects. Keeping the
	// values as a bounded set prevents the first JSON key encountered from
	// hiding a later, stronger protocol signal.
	ProtocolResults          []string                      `json:"protocol_results,omitempty"`
	ProtocolEvents           []string                      `json:"protocol_events,omitempty"`
	ProtocolIncomplete       []string                      `json:"protocol_incomplete,omitempty"`
	ProtocolRejectReasons    []string                      `json:"protocol_reject_reasons,omitempty"`
	ProtocolClaudeReasons    []string                      `json:"protocol_claude_reasons,omitempty"`
	ParseFailed              bool                          `json:"parse_failed,omitempty"`
	SignalConflict           bool                          `json:"signal_conflict,omitempty"`
	CustomerIdentityConflict bool                          `json:"customer_identity_conflict,omitempty"`
	Truncated                bool                          `json:"truncated,omitempty"`
	RequestIDs               []LogChainDiagnosticRequestID `json:"request_ids,omitempty"`
	RequestIDsTruncated      bool                          `json:"request_ids_truncated,omitempty"`
}

type LogChainDiagnosticMissing struct {
	Field         string                           `json:"field"`
	Reason        string                           `json:"reason"`
	RecordAt      string                           `json:"record_at"`
	Sources       []cloudWatchLogSourceID          `json:"sources,omitempty"`
	SourceResults map[cloudWatchLogSourceID]string `json:"source_results,omitempty"`
	Status        string                           `json:"status,omitempty"`
	AvailableFrom string                           `json:"available_from,omitempty"`
}

type LogChainDiagnosis struct {
	RuleID             string                      `json:"rule_id"`
	Version            string                      `json:"version"`
	SchemaVersion      string                      `json:"schema_version,omitempty"`
	FaultClass         string                      `json:"fault_class,omitempty"`
	EvidenceLevel      string                      `json:"evidence_level,omitempty"`
	ResponsibilityCode string                      `json:"responsibility_code,omitempty"`
	Variant            string                      `json:"variant,omitempty"`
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
	EventType          string                      `json:"event_type,omitempty"`
	EvidenceSchema     string                      `json:"evidence_schema,omitempty"`
	ErrorOriginalBytes int64                       `json:"error_original_bytes,omitempty"`
	ErrorTruncated     bool                        `json:"error_truncated,omitempty"`
	Conflict           bool                        `json:"conflict,omitempty"`
	ConflictReason     string                      `json:"conflict_reason,omitempty"`
	DocumentLines      []int                       `json:"document_lines"`
	Reason             string                      `json:"reason"`
	CauseKnown         bool                        `json:"cause_known"`
	Confidence         string                      `json:"confidence,omitempty"`
	Responsibility     string                      `json:"responsibility"`
	ResponsibleParties []string                    `json:"responsible_parties"`
	ErrorLayer         string                      `json:"error_layer"`
	Action             string                      `json:"action"`
	ActionOwners       []string                    `json:"action_owners"`
	Basis              string                      `json:"basis"`
	Missing            []LogChainDiagnosticMissing `json:"missing"`
	Variables          map[string]string           `json:"variables,omitempty"`
	Profile            string                      `json:"profile"`
}

const logChainDiagnosticMaxText = 16 * 1024

var logChainDiagnosticSecret = regexp.MustCompile(`(?i)(authorization|cookie|set-cookie|password|api[-_ ]?key|access[-_ ]?token|refresh[-_ ]?token|\btoken|\bsession(?:[-_ ]?(?:id|key|secret))?|aws_(?:secret_access_key|access_key_id|session_token)|hmac[-_ ]?key|dsn|secret)["']?\s*[:=]\s*["']?(?:bearer\s+)?[^\s,;"'}]+`)
var logChainDiagnosticPayload = regexp.MustCompile(`(?is)(?:prompt|input|messages|completion|response_text)["']?\s*[:=]\s*(?:"[^"\r\n]*"|'[^'\r\n]*'|\[[^\r\n]*|\{[^\r\n]*)`)
var logChainDiagnosticReflectedSchema = regexp.MustCompile(`(?is)(unexpected constant value:)\s*[\[{].*`)
var logChainDiagnosticURL = regexp.MustCompile(`https?://[^\s"'<>]+`)
var logChainDiagnosticStatus = regexp.MustCompile(`(?i)(?:status_code\s*=|status\s*=|HTTP\s+|status code\s+)([1-5][0-9]{2})`)
var logChainDiagnosticPath = regexp.MustCompile(`(?i)(?:path=|(?:^|[\s,:]))((?:messages|input|tools|response_format)(?:\[[0-9]+\]|\.[a-zA-Z_0-9]+)+)`)
var logChainDiagnosticNumbers = []*regexp.Regexp{
	regexp.MustCompile(`(?i)cpu overloaded.{0,40}current\s*[:=]?\s*(?P<resource_current>[0-9.]+)%?[,; ]+threshold\s*[:=]?\s*(?P<resource_limit>[0-9.]+)%?`),
	regexp.MustCompile(`(?:用户)?剩余额度[:： ]*[$＄]?\s*(?P<balance>-?[0-9.]+)`),
	regexp.MustCompile(`(?:需要)?预扣费额度[:： ]*[$＄]?\s*(?P<precharge>[0-9.]+)`),
	regexp.MustCompile(`(?i)\breset\s+(?P<reset_at>[0-9T:.Z+-]+)`),
	regexp.MustCompile(`请求体\s*(?P<request_body_bytes>[0-9]+)\s*字节`),
}

func logChainDiagnosticSafeText(s string, max int) string {
	if len(s) > logChainDiagnosticMaxText {
		s = s[:logChainDiagnosticMaxText]
	}
	s = strings.ToValidUTF8(s, "")
	// Strip URL credentials before the email/secret patterns can corrupt the
	// authority. The remaining host and path are needed for route diagnosis.
	s = logChainDiagnosticURL.ReplaceAllStringFunc(s, func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil {
			return "<url>"
		}
		u.User, u.RawQuery, u.Fragment = nil, "", ""
		return u.String()
	})
	s = logChainDiagnosticSecret.ReplaceAllString(s, "$1=<redacted>")
	s = problemBearerPattern.ReplaceAllString(s, "Bearer <redacted>")
	s = problemKeyPattern.ReplaceAllString(s, "<credential>")
	s = problemEmailPattern.ReplaceAllString(s, "<email>")
	s = problemIPv4Pattern.ReplaceAllString(s, "<ip>")
	s = logChainDiagnosticPayload.ReplaceAllString(s, "<request-content-redacted>")
	s = logChainDiagnosticReflectedSchema.ReplaceAllString(s, "$1 <schema-value-redacted>")
	runes := []rune(s)
	if len(runes) > max {
		s = string(runes[:max]) + "…"
	}
	return s
}

// Only allowlisted metadata is retained. No request/response content bodies,
// headers, credentials or arbitrary JSON objects are copied into admin fields.
var logChainDiagnosticAliases = map[string]string{
	"request_path": "request_path", "path": "request_path", "request_method": "request_method", "method": "request_method",
	"upstream_request_id": "upstream_request_id", "provider_request_id": "model_provider_request_id",
	"model_provider_request_id": "model_provider_request_id", "upstream_relay_request_id": "upstream_relay_request_id",
	"forward_path": "forward_path", "upstream_path": "forward_path", "actual_forward_path": "forward_path",
	"upstream_host": "actual_upstream_host", "actual_upstream_host": "actual_upstream_host", "upstream_url": "actual_upstream_url",
	"location": "location", "model_mapping": "model_mapping", "upstream_model_name": "upstream_model", "model": "model", "model_name": "model",
	"group": "group", "account_capability": "account_capability", "supported_endpoints": "supported_endpoints", "supported_models": "supported_models",
	"request_length": "request_length", "request_body_bytes": "request_body_bytes", "body_bytes": "request_body_bytes", "request_body_limit": "request_body_limit",
	"error_source": "error_source", "error_param": "error_param", "error_code": "error_code", "error_type": "error_type",
	"parameter_values": "parameter_values", "parameter_limits": "parameter_limits", "schema_constraints": "schema_constraints", "tool_pairing": "tool_pairing",
	"original_account": "original_account", "original_route": "original_route", "previous_response_id": "continuation_id", "continuation_id": "continuation_id",
	"limit_subject": "limit_subject", "account_id": "account_id", "balance": "balance", "user_quota": "balance", "precharge": "precharge", "pre_consume_quota": "precharge",
	"limit": "limit", "reset_at": "reset_at", "retry_after": "reset_at", "input_tokens": "input_tokens", "limit_tokens": "limit_tokens",
	"connect_ms": "connect_ms", "first_byte_ms": "first_byte_ms", "total_ms": "total_ms", "end_reason": "stream_end_reason",
	// Stream and administrative protocol facts are kept in the customer
	// troubleshooting projection. They are intentionally allow-listed here so
	// an arbitrary JSON key cannot become a diagnostic fact by accident.
	"response_status": "response_status", "terminal_event_type": "terminal_event_type",
	"incomplete_reason": "incomplete_reason", "reject_reason": "reject_reason",
	"claude_stop_reason": "claude_stop_reason", "stream_end_reason": "stream_end_reason",
	"response_status_source": "response_status_source", "http_status_source": "response_status_source",
	"received_response_headers": "received_response_headers", "response_headers_received": "received_response_headers", "headers_received": "received_response_headers",
	"received_first_event": "received_first_event", "first_event_received": "received_first_event",
	"received_first_content": "received_first_content", "first_content_received": "received_first_content", "content_received": "received_first_content",
	"produced_content": "produced_content", "has_content": "produced_content",
	"retry_attempt": "retry_attempt", "attempt_id": "attempt_id", "node": "node", "policy_rule": "policy_rule", "resource_current": "resource_current", "resource_limit": "resource_limit",
	"route_config_error": "route_config_error", "status_code": "layer_statuses",
}

// Request/attempt telemetry added by the source relay is administrator-only;
// it must not expand the continuous fault classification parser implicitly.
var logChainAcquisitionAliases = map[string]string{
	"attempt_channel_id": "attempt_channel_id", "channel_id": "attempt_channel_id",
	"first_event_ms": "first_event_ms", "first_content_ms": "first_content_ms", "last_content_ms": "last_content_ms",
	"edge_http_status": "edge_http_status", "newapi_http_status": "newapi_http_status", "upstream_http_status": "upstream_http_status",
	"failure_stage": "failure_stage", "transport_error": "transport_error", "cancel_source": "cancel_source",
	"stream_end_reason": "stream_end_reason", "response_status": "response_status", "terminal_event_type": "terminal_event_type",
	"incomplete_reason": "incomplete_reason", "reject_reason": "reject_reason", "claude_stop_reason": "claude_stop_reason",
	"actual_upstream_url": "actual_upstream_url",
	"upstream_status":     "layer_statuses", "provider_status": "layer_statuses",
	"response_status_source": "response_status_source", "http_status_source": "response_status_source",
	"received_response_headers": "received_response_headers", "response_headers_received": "received_response_headers", "headers_received": "received_response_headers",
	"received_first_event": "received_first_event", "first_event_received": "received_first_event",
	"received_first_content": "received_first_content", "first_content_received": "received_first_content", "content_received": "received_first_content",
	"produced_content": "produced_content", "has_content": "produced_content",
	"attempt_count": "retry_attempt", "attempt": "retry_attempt",
	"evidence_schema": "evidence_schema", "event_type": "event_type",
	"error_truncated": "error_truncated", "error_original_bytes": "error_original_bytes", "error_digest": "error_digest",
}

func logChainDiagnosticFieldAlias(key string, acquisition bool) string {
	if f := logChainDiagnosticAliases[key]; f != "" {
		return f
	}
	if acquisition {
		return logChainAcquisitionAliases[key]
	}
	return ""
}

func logChainDiagnosticScalar(v any) string {
	switch v := v.(type) {
	case string:
		return v
	case json.Number:
		return string(v)
	case bool:
		return strconv.FormatBool(v)
	}
	return ""
}

func (f *LogChainDiagnosticFacts) put(key, value, source string, at int64, scope string) {
	if strings.TrimSpace(value) == "" {
		return
	}
	if f.Fields == nil {
		f.Fields = map[string]LogChainDiagnosticField{}
	}
	if key == "request_path" || key == "forward_path" || key == "location" {
		if u, err := url.Parse(value); err == nil {
			u.User, u.RawQuery, u.Fragment = nil, "", ""
			value = u.String()
		}
	}
	f.mergeField(key, LogChainDiagnosticField{Value: logChainDiagnosticSafeText(value, 1024), Source: source, ObservedAt: at, Scope: scope})
}

func appendLogChainProtocolValue(dst *[]string, value string) {
	value = strings.TrimSpace(strings.ToLower(value))
	if value == "" {
		return
	}
	for _, existing := range *dst {
		if existing == value {
			return
		}
	}
	if len(*dst) < 8 {
		*dst = append(*dst, logChainDiagnosticSafeText(value, 128))
	}
}

func logChainDiagnosticMetadata(key string, v any) string {
	switch key {
	case "supported_endpoints", "supported_models":
		if values, ok := v.([]any); ok {
			var out []string
			for i, value := range values {
				if i >= 32 {
					break
				}
				if s := logChainDiagnosticScalar(value); s != "" {
					out = append(out, logChainDiagnosticSafeText(s, 128))
				}
			}
			return strings.Join(out, ",")
		}
	case "model_mapping", "parameter_limits", "schema_constraints", "tool_pairing", "parameter_values":
		if values, ok := v.(map[string]any); ok {
			keys := make([]string, 0, len(values))
			for k := range values {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			var out []string
			for _, k := range keys {
				if len(out) >= 16 {
					break
				}
				if containsAny(strings.ToLower(k), "content", "prompt", "message", "secret", "password", "token_key", "authorization", "cookie") {
					continue
				}
				if key == "parameter_values" && !containsAny(k, "thinking", "temperature", "max_tokens", "top_p", "reasoning_effort", "output_config.effort", "parallel_tool_calls") {
					continue
				}
				if s := logChainDiagnosticScalar(values[k]); s != "" {
					out = append(out, logChainDiagnosticSafeText(k, 128)+"="+logChainDiagnosticSafeText(s, 128))
				}
			}
			return strings.Join(out, "; ")
		}
	}
	return ""
}

// HTTP logger metadata and numeric status operands inside response bodies
// have different provenance, even when their values happen to agree.
func logChainDiagnosticHTTPStatusKey(key, path string) bool {
	switch key {
	case "statuscode", "status_code", "response_status", "upstream_status", "provider_status":
		return path == "content" || path == "other" || path == "content.other"
	}
	return false
}

func logChainDiagnosticPayloadStatusPath(path string) bool {
	if strings.HasPrefix(path, "content.other.") {
		path = strings.TrimPrefix(path, "content.")
	}
	switch path {
	case "content.error", "other.error", "content.response", "other.response",
		"content.error_response", "other.error_response", "content.error_response.error", "other.error_response.error",
		"content.response_body.error", "other.response_body.error", "content.response.error", "other.response.error":
		return true
	}
	return false
}

func (f *LogChainDiagnosticFacts) value(key string) string {
	if f == nil {
		return ""
	}
	v := f.Fields[key]
	// Legacy diagnostic callers read the protocol enum through response_status.
	// An explicitly recorded HTTP status always has priority.
	if key == "response_status" && v.Scope != "request" {
		v = f.Fields["protocol_response_status"]
	}
	if v.Scope != "request" {
		return ""
	}
	return v.Value
}

func logChainParseDiagnosticFacts(content, other, source string, at int64) *LogChainDiagnosticFacts {
	return logChainParseDiagnosticFactsMode(content, other, source, at, false, nil)
}

// Extra delivery payloads are administrator troubleshooting evidence. Keep
// the shared customer-maintenance classification parser's input boundary.
func logChainParseDiagnosticAcquisitionFacts(content, other, source string, at int64) *LogChainDiagnosticFacts {
	return logChainParseDiagnosticFactsMode(content, other, source, at, true, nil)
}

type logChainDiagnosticParser struct {
	facts       *LogChainDiagnosticFacts
	source      string
	at          int64
	acquisition bool
}

func (p logChainDiagnosticParser) parseText(text, path string, depth int, ctx logChainDiagnosticContext) {
	f, source, at, acquisition := p.facts, p.source, p.at, p.acquisition
	if depth > 16 || len(f.Errors) >= 24 {
		f.Truncated = true
		f.RequestIDsTruncated = true
		return
	}
	if len(text) > logChainDiagnosticMaxText {
		text = text[:logChainDiagnosticMaxText]
		f.Truncated = true
		f.RequestIDsTruncated = true
	}
	text = strings.TrimSpace(text)
	if acquisition {
		if match := logChainDiagnosticStreamEnd.FindStringSubmatch(logChainDiagnosticAttemptText(text)); len(match) == 3 && match[1] == "done" {
			if inner, err := strconv.Unquote(match[2]); err == nil && strings.TrimSpace(inner) == "" {
				f.put("stream_end_reason", "done", source+":"+path, at, "request")
				f.put("diagnostic_log_role", "stream_end", source+":"+path, at, "request")
				return
			}
		}
	}
	if ctx.owner == "unknown" && logChainFaultFromUpstream(text) {
		ctx.owner = "upstream"
	}
	if acquisition && path == "content" && logChainDiagnosticCaptureResponse(f, text, source, path, at, ctx) {
		return
	}
	// Decode JSON strings/wrappers, including JSON after a status/log prefix.
	candidates := []string{text}
	if start := strings.IndexByte(text, '{'); start > 0 {
		candidates = append(candidates, text[start:])
	}
	for _, candidate := range candidates {
		dec := json.NewDecoder(strings.NewReader(candidate))
		dec.UseNumber()
		var v any
		if dec.Decode(&v) == nil {
			if acquisition && source == "cloudwatch:newapi" && path == "content" {
				ctx.embeddedWorkerText = depth != 0 || candidate != text || strings.TrimSpace(candidate[dec.InputOffset():]) != ""
			}
			if object, ok := v.(map[string]any); ok && acquisition && source == "cloudwatch:newapi" && path == "content" && depth == 0 && candidate == text && strings.TrimSpace(candidate[dec.InputOffset():]) == "" {
				for _, key := range []string{"user_id", "userId", "uid"} {
					if id, err := strconv.ParseInt(logChainDiagnosticScalar(object[key]), 10, 64); err == nil && id > 0 {
						f.put("attempt_user_id", strconv.FormatInt(id, 10), source+":content."+key, at, "request")
					}
				}
			}
			if candidate != text {
				// Preserve the wrapper before its nested message, without
				// copying arbitrary JSON request bodies into diagnostic facts.
				prefix := strings.TrimSpace(text[:len(text)-len(candidate)])
				f.Errors = append(f.Errors, LogChainDiagnosticError{Message: logChainDiagnosticSafeText(prefix, 4096), Source: source, Path: path, AttemptID: ctx.attempt, Origin: ctx.owner})
				f.parseParentheticalIDs(prefix, source+":"+path, at, ctx)
			}
			p.visit(v, path, depth+1, ctx)
			if tail := strings.TrimSpace(candidate[dec.InputOffset():]); tail != "" {
				p.parseText(tail, path+".suffix", depth+1, ctx)
			}
			return
		}
	}
	// A malformed structured event has no trustworthy operands. Treat it
	// as a parser gap and never retain its undecoded payload as an error.
	if acquisition && strings.HasPrefix(text, "{") {
		f.ParseFailed = true
		return
	}
	// Escaped JSON/text may have been wrapped by more than one relay.
	if strings.Contains(text, `\"`) || strings.Contains(text, `\u`) {
		if unquoted, err := strconv.Unquote(`"` + text + `"`); err == nil && unquoted != text {
			p.parseText(unquoted, path, depth+1, ctx)
			return
		}
		text = strings.NewReplacer(`\"`, `"`, `\u003e`, ">", `\u003c`, "<", `\n`, " ", `\t`, " ").Replace(text)
	}
	if text != "" {
		f.parseParentheticalIDs(text, source+":"+path, at, ctx)
		f.Errors = append(f.Errors, LogChainDiagnosticError{Message: logChainDiagnosticSafeText(text, 4096), Source: source, Path: path, AttemptID: ctx.attempt, Origin: ctx.owner})
	}
}

func (p logChainDiagnosticParser) visit(v any, path string, depth int, ctx logChainDiagnosticContext) {
	f, source, at, acquisition := p.facts, p.source, p.at, p.acquisition
	if depth > 16 || len(f.Errors) >= 24 {
		f.Truncated = true
		f.RequestIDsTruncated = true
		return
	}
	switch x := v.(type) {
	case string:
		p.parseText(x, path, depth+1, ctx)
	case map[string]any:
		if a := logChainDiagnosticScalar(x["attempt_id"]); a != "" {
			ctx.attempt = a
		}
		if owner := logChainDiagnosticIDOwner(logChainDiagnosticScalar(x["error_source"])); owner != "unknown" {
			ctx.owner = owner
		}
		e := LogChainDiagnosticError{Source: source, Path: path, AttemptID: ctx.attempt, Origin: ctx.owner}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			v := x[k]
			key := strings.ToLower(k)
			scalar := logChainDiagnosticScalar(v)
			if owner, identity := logChainDiagnosticStructuredIDOwner(key, path, source, ctx.owner); identity {
				if ctx.embeddedWorkerText && path == "content" && (key == "request_id" || key == "requestid") {
					owner = ctx.owner
				}
				f.addRequestID(scalar, owner, source+":"+path+"."+k, at, ctx.attempt, key != "request_id" && key != "requestid")
			}
			if field := logChainDiagnosticFieldAlias(key, acquisition); field != "" && !(acquisition && source == "logs" && logChainRowTerminalField(field, path)) {
				if key == "path" && !strings.HasPrefix(scalar, "/") {
					field = "error_param"
				}
				if scalar == "" {
					scalar = logChainDiagnosticMetadata(key, v)
				}
				// A nested retry's attempt must not become the row's attempt.
				currentAttempt := f.value("attempt_id")
				if (currentAttempt == "" || ctx.attempt == "" || ctx.attempt == currentAttempt) && (field != "attempt_id" || path == "content" || path == "other") {
					if field == "layer_statuses" {
						if _, ok := logChainHTTPStatus(scalar); !ok || !logChainDiagnosticHTTPStatusKey(key, path) {
							field = ""
						} else if key == "provider_status" || key == "upstream_status" {
							f.captureProtocolField("upstream_http_status", key, scalar, path, source, at)
						}
					}
					if field != "" && !f.captureProtocolField(field, key, scalar, path, source, at) {
						f.put(field, scalar, source+":"+path+"."+k, at, "request")
					}
				}
			}
			switch key {
			case "request_policy":
				if acquisition {
					f.captureAttemptPolicy(v, source+":"+path+"."+k, at)
				}
			case "code", "error_code":
				e.Code = logChainDiagnosticSafeText(scalar, 128)
			case "type", "error_type":
				e.Type = logChainDiagnosticSafeText(scalar, 128)
			case "param", "error_param":
				e.Param = logChainDiagnosticSafeText(scalar, 256)
				if current := f.value("attempt_id"); current == "" || ctx.attempt == "" || current == ctx.attempt {
					f.put("error_param", scalar, source+":"+path+"."+k, at, "request")
				}
			case "statuscode", "status_code", "response_status", "upstream_status", "provider_status", "status":
				if n, ok := logChainHTTPStatus(scalar); ok {
					if logChainDiagnosticHTTPStatusKey(key, path) {
						e.Status = n
					} else if logChainDiagnosticPayloadStatusPath(path) {
						e.PayloadStatus = n
					}
				}
			case "message", "msg", "error_message":
				if scalar != "" {
					p.parseText(scalar, path+"."+k, depth+1, ctx)
				}
			case "end_error", "errors":
				if acquisition {
					p.visit(v, path+"."+k, depth+1, ctx)
				}
			case "error", "exterror", "cause", "inner_error", "error_response", "response_body", "response", "body", "data", "other", "admin_info", "diagnostic", "stream_status", "stream_delivery", "route_snapshot", "request_snapshot":
				if raw, ok := v.(string); acquisition && ok && key == "other" && path == "content" && source == "cloudwatch:newapi" && strings.TrimSpace(raw) != "" && !json.Valid([]byte(raw)) {
					f.ParseFailed = true
					continue
				}
				if _, structured := v.(map[string]any); structured && (key == "error" || key == "error_response" || key == "response_body") {
					f.put("error_response", "已记录结构化错误对象，详见错误证据", source+":"+path+"."+k, at, "request")
				}
				p.visit(v, path+"."+k, depth+1, ctx)
			}
		}
		if e.Code != "" || e.Type != "" || e.Param != "" || e.Status > 0 || e.PayloadStatus > 0 {
			f.Errors = append(f.Errors, e)
		}
	case []any:
		for i, v := range x {
			if i >= 8 {
				f.Truncated = true
				f.RequestIDsTruncated = true
				break
			}
			p.visit(v, fmt.Sprintf("%s[%d]", path, i), depth+1, ctx)
		}
	}
}

func logChainParseDiagnosticFactsMode(content, other, source string, at int64, acquisition bool, projected *logChainPageProtocol) *LogChainDiagnosticFacts {
	f := &LogChainDiagnosticFacts{Fields: map[string]LogChainDiagnosticField{}}
	p := logChainDiagnosticParser{f, source, at, acquisition}
	ctx := logChainDiagnosticContext{owner: "unknown"}
	if source == "upstream_error_logs" || logChainFaultFromUpstream(strings.TrimSpace(content)) {
		ctx.owner = "upstream"
	}
	if projected != nil {
		projected.apply(f, at)
	}
	// Root metadata binds content to the current attempt regardless of JSON key order.
	if other != "" && (len(other) <= logChainDiagnosticMaxText || projected == nil && acquisition && source == "logs") {
		var meta map[string]logChainRawField
		if err := json.Unmarshal([]byte(other), &meta); err == nil {
			if projected == nil && acquisition && source == "logs" {
				f.captureRowProtocol(meta, at)
			}
			if len(other) <= logChainDiagnosticMaxText {
				var ownerValue string
				_ = json.Unmarshal(meta["attempt_id"], &ctx.attempt)
				_ = json.Unmarshal(meta["error_source"], &ownerValue)
				if owner := logChainDiagnosticIDOwner(ownerValue); owner != "unknown" {
					ctx.owner = owner
				}
			}
		}
	}
	f.put("attempt_id", ctx.attempt, source+":other.attempt_id", at, "request")
	p.parseText(content, "content", 0, ctx)
	if strings.TrimSpace(other) != "" {
		var x any
		dec := json.NewDecoder(strings.NewReader(other))
		dec.UseNumber()
		if len(other) > logChainDiagnosticMaxText {
			f.Truncated, f.RequestIDsTruncated = true, true
		} else if dec.Decode(&x) != nil || strings.TrimSpace(other[dec.InputOffset():]) != "" {
			f.ParseFailed = true
		} else {
			p.visit(x, "other", 0, ctx)
		}
	}
	for i := range f.Errors {
		f.Errors[i].ObservedAt = at
		e := f.Errors[i]
		if current := f.value("attempt_id"); current != "" && e.AttemptID != "" && current != e.AttemptID {
			continue
		}
		f.put("error_code", e.Code, e.Source+":"+e.Path, at, "request")
		for _, re := range logChainDiagnosticNumbers {
			if values := re.FindStringSubmatch(e.Message); values != nil {
				for i, key := range re.SubexpNames() {
					if i > 0 && key != "" {
						f.put(key, values[i], source+":"+e.Path, at, "request")
					}
				}
			}
		}
		f.put("error_type", e.Type, e.Source+":"+e.Path, at, "request")
		if m := logChainDiagnosticPath.FindStringSubmatch(e.Message); len(m) > 1 {
			f.put("error_param", m[1], source+":"+e.Path, at, "request")
		}
	}
	if v := f.value("actual_upstream_url"); v != "" {
		if u, err := url.Parse(v); err == nil && u.Host != "" {
			f.put("actual_upstream_host", u.Host, source+":upstream_url", at, "request")
			f.put("forward_path", u.Path, source+":upstream_url", at, "request")
		}
	}
	f.resolveRequestIDs(f.value("request_id"))
	return f
}

func logChainRowDiagnosticFacts(r LogChainRow) *LogChainDiagnosticFacts {
	f := r.DiagnosticFacts
	if f == nil {
		f = logChainParseDiagnosticFacts(r.Content, "", "logs.content", r.CreatedAt)
	}
	// Return a copy: investigation retries and list responses can share snapshots.
	out := logChainCloneDiagnosticFacts(f)
	if len(out.Errors) == 0 && r.Content != "" {
		extra := logChainParseDiagnosticFacts(r.Content, "", "logs.content", r.CreatedAt)
		out.Errors = extra.Errors
		out.mergeRequestIDs(extra)
		out.mergeProtocolValues(extra)
	}
	if r.EndError != "" {
		if len(out.Errors) < 48 {
			extra := logChainParseDiagnosticFacts(r.EndError, "", "logs.other.stream_status.end_error", r.CreatedAt)
			seen := make(map[LogChainDiagnosticError]bool, len(out.Errors))
			for _, e := range out.Errors {
				seen[e] = true
			}
			for _, e := range extra.Errors {
				if !seen[e] && len(out.Errors) < 48 {
					out.Errors = append(out.Errors, e)
					seen[e] = true
				}
			}
			out.mergeRequestIDs(extra)
			out.mergeProtocolValues(extra)
			for k, v := range extra.Fields {
				if _, exists := out.Fields[k]; !exists {
					out.Fields[k] = v
				}
			}
		}
	}
	out.put("request_path", r.RequestPath, "logs.other.request_path", r.CreatedAt, "request")
	out.put("model", r.ModelName, "logs.model_name", r.CreatedAt, "request")
	out.put("group", r.Group, "logs.group", r.CreatedAt, "request")
	out.put("upstream_model", r.UpstreamModelName, "logs.other.upstream_model_name", r.CreatedAt, "request")
	if r.IsModelMapped && r.ModelName != "" && r.UpstreamModelName != "" {
		out.put("model_mapping", r.ModelName+" -> "+r.UpstreamModelName, "logs.model_name+logs.other.upstream_model_name", r.CreatedAt, "request")
	}
	out.put("error_code", r.UpstreamErrorCode, "logs.other.error_code", r.CreatedAt, "request")
	out.put("error_type", r.UpstreamErrorType, "logs.other.error_type", r.CreatedAt, "request")
	if r.UpstreamStatusCode > 0 {
		out.put("upstream_http_status", strconv.Itoa(r.UpstreamStatusCode), "logs.other.status_code", r.CreatedAt, "request")
	} else if content := strings.TrimSpace(r.Content); logChainFaultFromUpstream(content) {
		if m := logChainStatusCodeRe.FindStringSubmatch(content); len(m) == 2 {
			out.put("upstream_http_status", m[1], "logs.content:status_code", r.CreatedAt, "request")
		}
	}
	out.put("stream_end_reason", r.EndReason, "logs.other.stream_status", r.CreatedAt, "request")
	if r.UseTimeKnown {
		out.put("total_ms", strconv.FormatInt(r.UseTime*1000, 10), "logs.use_time", r.CreatedAt, "request")
	}
	if len(out.Attempts) != 0 {
		if selected, ok := logChainDiagnosticPolicyAttempt(r, out); ok {
			out.mergePolicyObservation(selected)
		}
	}
	out.addRequestID(r.RequestID, "platform", "logs.request_id", r.CreatedAt, out.value("attempt_id"), true)
	out.resolveRequestIDs(r.RequestID)
	return out
}

func logChainProtocolFactsFromDiagnostic(f *LogChainDiagnosticFacts) *LogChainProtocolFacts {
	if f == nil {
		return nil
	}
	first := func(values []string) string {
		if len(values) == 0 {
			return ""
		}
		return values[0]
	}
	protocol := &LogChainProtocolFacts{
		ResponseStatus:       first(f.ProtocolResults),
		TerminalEventType:    first(f.ProtocolEvents),
		IncompleteReason:     first(f.ProtocolIncomplete),
		RejectReason:         first(f.ProtocolRejectReasons),
		ClaudeStopReason:     first(f.ProtocolClaudeReasons),
		StreamEndReason:      f.value("stream_end_reason"),
		FailureStage:         f.value("failure_stage"),
		TransportError:       f.value("transport_error"),
		CancelSource:         f.value("cancel_source"),
		LayerStatuses:        f.value("layer_statuses"),
		UpstreamRequestID:    f.value("upstream_request_id"),
		ResponseStatusSource: f.value("response_status_source"),
		EdgeHTTPStatus:       f.value("edge_http_status"),
		NewAPIHTTPStatus:     f.value("newapi_http_status"),
		RootEdgeHTTPStatus:   f.value("root_edge_http_status"),
		RootNewAPIHTTPStatus: f.value("root_newapi_http_status"),
		ParseFailed:          f.ParseFailed,
		IdentityConflict:     f.CustomerIdentityConflict || f.retainedProviderConflict,
		Truncated:            f.Truncated || f.value("error_truncated") == "true",
		AttemptConflict:      logChainFaultAttemptConflict(f),
	}
	if status := logChainFaultEvidenceStatus(LogChainRow{}, f); status != 0 {
		protocol.UpstreamHTTPStatus = strconv.Itoa(status)
	}
	for _, id := range f.RequestIDs {
		switch id.Status {
		case "conflict":
			protocol.IdentityConflict = true
		case "ambiguous":
			protocol.IdentityConflict = protocol.IdentityConflict || !f.RequestIDsTruncated
		case "retry_conflict":
			protocol.AttemptConflict = true
		}
	}
	protocol.Conflict = logChainProtocolConflict(f) || f.identityConflict() || protocol.AttemptConflict
	if protocol.Conflict {
		protocol.UpstreamRequestID = ""
	} else if !protocol.ParseFailed && !protocol.Truncated {
		protocol.recordBoundUpstreamError(f)
	}
	if protocol.ResponseStatus != "" {
		lower := strings.ToLower(protocol.ResponseStatus)
		if lower == "completed" || lower == "complete" || lower == "failed" || lower == "incomplete" || lower == "ok" || lower == "error" {
			protocol.ProtocolResult = protocol.ResponseStatus
		}
	}
	if protocol.ProtocolResult == "" {
		switch protocol.TerminalEventType {
		case "response.completed", "response.failed", "response.incomplete":
			protocol.ProtocolResult = strings.TrimPrefix(protocol.TerminalEventType, "response.")
		}
	}
	boolField := func(key string) *bool {
		value, err := strconv.ParseBool(f.value(key))
		if err != nil {
			return nil
		}
		return &value
	}
	timing := func(key string) *int64 {
		n, err := strconv.ParseInt(f.value(key), 10, 64)
		if err != nil || n < 0 {
			return nil
		}
		return &n
	}
	protocol.FirstByteMS = timing("first_byte_ms")
	protocol.FirstEventMS = timing("first_event_ms")
	protocol.FirstContentMS = timing("first_content_ms")
	protocol.LastContentMS = timing("last_content_ms")
	protocol.ReceivedResponseHeaders = boolField("received_response_headers")
	protocol.ReceivedFirstEvent = boolField("received_first_event")
	protocol.ReceivedFirstContent = boolField("received_first_content")
	protocol.ProducedContent = boolField("produced_content")
	if protocol.ResponseStatus != "" && protocol.ResponseStatusSource == "" {
		if field, ok := f.Fields["protocol_response_status"]; ok && field.Scope == "request" {
			protocol.ResponseStatusSource = field.Source
		}
	}
	if *protocol == (LogChainProtocolFacts{}) {
		return nil
	}
	return protocol
}

func logChainFirstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func logChainDiagnosticParties(label string) []string {
	var out []string
	if strings.Contains(label, "客户") {
		out = append(out, "downstream")
	}
	if strings.Contains(label, "平台") {
		out = append(out, "ours")
	}
	if strings.Contains(label, "上游") {
		out = append(out, "upstream")
	}
	if containsAny(strings.ToLower(label), "网络", "cdn", "网关") {
		out = append(out, "network")
	}
	if len(out) == 0 {
		out = append(out, "unknown")
	}
	return out
}

func logChainDiagnosticRecordAt(field string) string {
	switch field {
	case "actual_upstream_host", "forward_path", "model_mapping", "account_capability", "supported_endpoints", "supported_models", "original_account", "original_route", "account_id", "retry_attempt", "attempt_id", "route_config_error":
		return "NewAPI 转发/重试层：按 Request ID 和 attempt_id 记录请求发生时的 " + field + " 快照（去除凭据）"
	case "error_response", "error_code", "error_type", "error_param", "upstream_request_id", "location", "parameter_limits", "schema_constraints", "reset_at":
		return "NewAPI 上游响应适配层：按 Request ID 和 attempt_id 记录脱敏的 " + field + "；保留内部错误结构与上游请求标识"
	case "request_body_bytes", "request_body_limit", "parameter_values", "tool_pairing", "continuation_id", "input_tokens", "limit_tokens":
		return "客户端/入口校验层：记录 " + field + " 的诊断摘要与限制值；不记录提示词、工具正文或密钥"
	case "balance", "precharge", "limit", "limit_subject":
		return "计费/限流决策层：记录当次 " + field + "，并区分客户、平台账号与上游账号"
	case "request_length", "connect_ms", "first_byte_ms", "total_ms", "layer_statuses", "node":
		return "Nginx 与 NewAPI 各跳分别记录 " + field + "、层名和时间；request_length 是入口整包字节，不是请求体字节"
	default:
		return "NewAPI 请求日志 other 中按 Request ID 和 attempt_id 记录 " + field + " 及采集时间"
	}
}

func logChainDiagnose(r LogChainRow) *LogChainDiagnosis {
	if r.Type != 2 && r.Type != 5 {
		return nil
	}
	f := logChainRowDiagnosticFacts(r)
	if !r.statisticsClassification && f.CustomerIdentityConflict {
		return logChainAttemptOutcome(r, f, observability.FaultTelemetryGap, "evidence_gap", "同一根请求和尝试的业务日志与 Worker 事件记录了不同客户，已排除该事件，责任待判", "客户身份校验", RespInsufficientEvidence, false)
	}
	if !r.statisticsClassification {
		if d := logChainSpecificAttemptError(r, f); d != nil {
			return logChainDiagnosisEvidenceBoundary(r, f, d)
		}
	}
	if specific := logChainDiagnosticResponseCause(r, f); specific != nil {
		return logChainDiagnosisEvidenceBoundary(r, f, specific)
	}
	if direct := logChainDiagnosticDirectUpstreamStatus(r, f); direct != nil {
		return logChainDiagnosisEvidenceBoundary(r, f, direct)
	}
	if !r.statisticsClassification {
		if d := logChainAttemptStreamDiagnosis(r, f); d != nil {
			return logChainDiagnosisEvidenceBoundary(r, f, d)
		}
	}
	if r.Type != 5 && len(r.AnomalyTags) == 0 {
		return nil
	}
	best, captures, text := logChainMatchCatalogue(r, f)
	// No catalogue match: retain the existing source-gated message/code path.
	if best == nil {
		for _, rule := range logChainFaultMessageRules {
			if rule.pattern.MatchString(r.Content) && (rule.requireUpstream == nil || *rule.requireUpstream == logChainFaultFromUpstream(r.Content)) {
				return nil
			}
		}
		return logChainDiagnosisEvidenceBoundary(r, f, logChainDiagnosticSpecificCode(r, f))
	}
	// Specific catalogue semantics retain precedence. A generic wrapper must
	// not hide a reliable, same-attempt error code already understood by us.
	if !best.CauseKnown || best.Priority < 100 {
		if specific := logChainDiagnosticSpecificCode(r, f); specific != nil {
			return logChainDiagnosisEvidenceBoundary(r, f, specific)
		}
	}
	return logChainDiagnosisEvidenceBoundary(r, f, logChainCatalogueDiagnosis(r, f, best, captures, text))
}

func logChainMatchCatalogue(r LogChainRow, f *LogChainDiagnosticFacts) (*logChainDiagnosticRule, []string, string) {
	var texts []string
	statuses := map[int]bool{}
	if r.UpstreamStatusCode > 0 {
		statuses[r.UpstreamStatusCode] = true
	}
	for _, m := range logChainDiagnosticStatus.FindAllStringSubmatch(r.Content, 8) {
		n, _ := strconv.Atoi(m[1])
		statuses[n] = true
	}
	for _, e := range f.Errors {
		if attempt := f.value("attempt_id"); attempt != "" && e.AttemptID != "" && attempt != e.AttemptID {
			continue
		}
		texts = append(texts, e.Message, e.Code, e.Type)
		if e.Status > 0 {
			statuses[e.Status] = true
		}
	}
	texts = append(texts, f.value("error_code"), f.value("error_type"))
	text := strings.ReplaceAll(strings.Join(texts, "\n"), "`", "")
	var best *logChainDiagnosticRule
	var captures []string
	score := -1
	for i := range logChainDiagnosticRules {
		rule := &logChainDiagnosticRules[i]
		if rule.Profile == "attempt" {
			continue
		}
		if rule.Priority < 100 && len(statuses) > 0 && !statuses[rule.Status] {
			continue
		}
		match := rule.re.FindStringSubmatch(text)
		if match == nil {
			continue
		}
		s := rule.Priority*1000 + len(rule.Pattern)
		if statuses[rule.Status] {
			s += 500
		}
		if s > score {
			best, captures, score = rule, match, s
		}
	}
	return best, captures, text
}

func logChainCatalogueDiagnosis(r LogChainRow, f *LogChainDiagnosticFacts, best *logChainDiagnosticRule, captures []string, text string) *LogChainDiagnosis {
	d := &LogChainDiagnosis{RuleID: best.ID, Version: best.Version, DocumentLines: append([]int(nil), best.DocumentLines...), Reason: best.Reason, CauseKnown: best.CauseKnown, Responsibility: best.Responsibility, ResponsibleParties: logChainDiagnosticParties(best.Responsibility), Action: best.Action, Profile: best.Profile, Variables: map[string]string{}, Missing: []LogChainDiagnosticMissing{}, ErrorLayer: "日志未明确记录错误产生层"}
	for i, key := range best.re.SubexpNames() {
		if i > 0 && key != "" && i < len(captures) && captures[i] != "" {
			value := captures[i]
			if best.ID == "LC-119" && key == "forward_path" {
				value = logChainDiagnosticActualPath(value)
			}
			if value != "" {
				d.Variables[key] = value
				f.put(key, value, "logs.error_text:"+best.ID, r.CreatedAt, "request")
			}
		}
	}
	if best.ID == "LC-119" {
		if path := d.Variables["forward_path"]; path != "" {
			d.Reason = "通道不支持 " + path
		}
	}
	if containsAny(text, "advisor_tool_result") && best.DocumentLines[0] == 7 {
		d.Reason = "消息块类型 advisor_tool_result 不在接口支持的类型集合内"
		d.Profile = "parameter"
	}
	if source := f.value("error_source"); source != "" {
		d.ErrorLayer = source
	} else if strings.HasPrefix(r.Content, "status_code=") {
		d.ErrorLayer = "NewAPI 记录的上游响应（不等同于责任方）"
	}
	if best.Profile == "platform" && f.value("error_source") == "" && !strings.HasPrefix(r.Content, "status_code=") {
		d.ErrorLayer = "平台网关/运行或计费服务"
	}
	if strings.Contains(strings.ToLower(text), "cloudflare") {
		d.ErrorLayer = "上游源站与 CDN 之间"
	}
	d.ActionOwners = append([]string(nil), d.ResponsibleParties...)
	if len(d.ActionOwners) == 1 && d.ActionOwners[0] == "unknown" {
		d.ActionOwners = []string{"ours"}
	}
	if containsAny(best.Action, "切流", "配置", "查该", "核对上游", "平台侧充值", "补账号", "扩容", "联系上游") {
		d.ActionOwners = []string{"ours"}
	}
	if strings.Contains(best.Action, "联系上游") {
		d.ActionOwners = append(d.ActionOwners, "upstream")
	}
	// Values come from this request, never the examples in the document.
	for _, key := range []string{"balance", "precharge", "resource_current", "resource_limit", "reset_at", "request_body_bytes", "error_param"} {
		if value := f.value(key); value != "" {
			d.Variables[key] = value
		}
	}
	if len(d.Variables) > 0 {
		keys := make([]string, 0, len(d.Variables))
		for k := range d.Variables {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var vals []string
		for _, k := range keys {
			if best.ID == "LC-119" && k == "forward_path" {
				continue
			}
			vals = append(vals, k+"="+d.Variables[k])
		}
		if len(vals) > 0 {
			d.Reason += "（" + strings.Join(vals, "，") + "）"
		}
	}
	if best.Status == 404 && best.Priority < 100 {
		logChainRefine404(d, f)
	}
	d.Basis = fmt.Sprintf("清单 %s，原始行 %v，规则版本 %s；命中错误语义：%s", best.ID, best.DocumentLines, best.Version, logChainDiagnosticSafeText(captures[0], 400))
	for _, key := range best.RequiredFields {
		if key == "error_response" && len(f.Errors) > 0 && d.CauseKnown {
			continue
		}
		if !f.fieldMissing(key) || (key == "upstream_request_id" && f.hasUpstreamIdentity()) {
			continue
		}
		reason := "当前请求日志及已关联证据未记录；不能用当前配置补作历史事实"
		if key == "upstream_request_id" {
			reason = f.identityMissingReason()
		}
		d.Missing = append(d.Missing, LogChainDiagnosticMissing{Field: key, Reason: reason, RecordAt: logChainDiagnosticRecordAt(key)})
	}
	return d
}

func logChainProtocolDiagnosis(r LogChainRow, f *LogChainDiagnosticFacts) *LogChainDiagnosis {
	if f == nil {
		return nil
	}
	base := &LogChainDiagnosis{
		RuleID:             logChainAttemptRuleID,
		Version:            logChainUnifiedRuleVersion,
		FaultClass:         string(observability.FaultUnknown),
		EvidenceLevel:      string(observability.EvidenceCorrelated),
		ResponsibilityCode: string(RespInsufficientEvidence),
		CauseKnown:         false,
		Confidence:         faultConfNone,
		Responsibility:     RespInsufficientEvidence.DisplayName(),
		ResponsibleParties: []string{faultUnknown},
		ErrorLayer:         "响应协议层",
		Action:             "保留协议事实，并按同次尝试补齐失败阶段、分层状态和上游响应证据",
		ActionOwners:       []string{faultOurs, faultUpstream},
		Basis:              "logs.other 中记录了协议终态，尚未取得可确认责任方的同次尝试证据",
		Missing:            []LogChainDiagnosticMissing{},
		Variables:          map[string]string{},
		Profile:            "protocol",
	}
	switch {
	case logChainFailedOutcome.matches(f):
		base.FaultClass = string(observability.FaultProtocolInvalid)
		base.Variant = "response_failed"
		base.Reason = "响应协议明确报告 failed"
	case logChainIncompleteOutcome.matches(f):
		base.FaultClass = string(observability.FaultResponsesIncomplete)
		base.Variant = "response_incomplete"
		base.Reason = "响应未完成 · 原因未记录"
		if len(f.ProtocolIncomplete) != 0 {
			base.Reason = "响应未完成 · " + strings.Join(f.ProtocolIncomplete, " / ")
		}
		if logChainProtocolIncompleteIsNormalLimit(f) {
			base.Variant = "incomplete_output_limit"
			base.Reason = "响应协议明确报告 incomplete，记录原因为正常输出上限"
		}
	case logChainProtocolRefused(f):
		base.FaultClass = string(observability.FaultSemanticQuality)
		base.Variant = "refusal"
		base.Reason = "管理员日志明确记录模型拒绝"
	default:
		return nil
	}
	for _, field := range []string{"attempt_id", "error_source", "failure_stage", "upstream_request_id"} {
		if f.fieldMissing(field) && !(field == "upstream_request_id" && f.hasUpstreamIdentity()) {
			base.Missing = append(base.Missing, LogChainDiagnosticMissing{Field: field, Reason: "尚缺同次尝试的归因证据", RecordAt: logChainDiagnosticRecordAt(field)})
		}
	}
	if value := f.value("protocol_response_status"); value != "" {
		base.Variables["response_status"] = value
	}
	if f.value("terminal_event_type") != "" {
		base.Variables["terminal_event_type"] = f.value("terminal_event_type")
	}
	if f.value("incomplete_reason") != "" {
		base.Variables["incomplete_reason"] = f.value("incomplete_reason")
	}
	if f.value("reject_reason") != "" {
		base.Variables["reject_reason"] = f.value("reject_reason")
	}
	if f.value("claude_stop_reason") != "" {
		base.Variables["claude_stop_reason"] = f.value("claude_stop_reason")
	}
	return base
}

func logChainDiagnosticActualPath(raw string) string {
	raw = strings.TrimRight(raw, "\"'`.,;:)]}，。；：）】")
	u, err := url.Parse(raw)
	if err != nil || !strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, "//") || u.Host != "" || u.Path == "" {
		return ""
	}
	return logChainDiagnosticSafeText(u.EscapedPath(), 1024)
}

func logChainRefine404(d *LogChainDiagnosis, f *LogChainDiagnosticFacts) {
	host, path := f.value("actual_upstream_host"), f.value("forward_path")
	if host == "" || path == "" {
		return
	}
	if issue := f.value("route_config_error"); issue != "" && issue != "false" {
		d.Reason = "实际转发地址配置错误：" + issue
		d.Responsibility = "平台侧"
		d.ResponsibleParties = []string{"ours"}
		d.CauseKnown = true
		d.ActionOwners = []string{"ours"}
		d.Action = "按请求时的实际上游主机和转发路径修正渠道地址或路径映射，再核验该端点"
		return
	}
	if endpoints := f.value("supported_endpoints"); endpoints != "" {
		found := false
		for _, p := range strings.FieldsFunc(endpoints, func(r rune) bool { return r == ',' || r == ';' || r == ' ' }) {
			if p == path {
				found = true
			}
		}
		if !found {
			d.Reason = "实际上游不支持本次转发接口：" + host + path
			d.Responsibility = "平台侧/上游"
			d.ResponsibleParties = []string{"ours", "upstream"}
			d.CauseKnown = true
			d.ActionOwners = []string{"ours"}
			d.Action = "将该请求路由到支持此端点的渠道/账号，或按已记录的能力列表修正接口路径"
		}
	}
	notFound := containsAny(strings.ToLower(f.value("error_code")), "model_not_found", "resource_not_found")
	for _, e := range f.Errors {
		notFound = notFound || containsAny(strings.ToLower(e.Code), "model_not_found", "resource_not_found")
	}
	if !d.CauseKnown && notFound {
		d.Reason = "实际上游未找到请求的模型或资源：" + host + path
		d.CauseKnown = true
		d.Responsibility = "待查"
		d.ResponsibleParties = []string{"unknown"}
		d.ActionOwners = []string{"ours", "upstream"}
		d.Action = "核对请求时的模型映射、资源标识与上游资源清单；原因已知，配置责任仍需核对"
	}
}

func logChainDiagnosisFault(d *LogChainDiagnosis) logChainFault {
	fault := strings.Join(d.ResponsibleParties, "+")
	confidence := faultConfHigh
	if d.Confidence != "" {
		confidence = d.Confidence
	}
	if !d.CauseKnown {
		confidence = faultConfNone
	}
	return logChainFault{Fault: fault, Confidence: confidence, Why: d.Basis, Reason: d.Reason, Diagnosis: d}
}

func (r *LogChainRow) refreshDiagnosticFacts() {
	r.DiagnosticFacts = logChainRowDiagnosticFacts(*r)
	r.ProtocolFacts = logChainProtocolFactsFromDiagnostic(r.DiagnosticFacts)
}

func logChainApplyFault(r *LogChainRow, f logChainFault) {
	// The unified projection is the canonical reason once it exists. Keep the
	// legacy row field and the versioned diagnosis on that same value so a
	// refreshed or restarted row cannot expose an older 402 explanation in one
	// surface and the current explanation in another.
	reason := f.Reason
	if f.Unified != nil && f.Unified.Reason != "" {
		reason = f.Unified.Reason
	}
	if reason == "" && f.Diagnosis != nil {
		reason = f.Diagnosis.Reason
	}
	f.Reason = reason
	if f.Unified != nil {
		f.Unified.Reason = reason
	}
	if f.Diagnosis != nil {
		diagnosis := *f.Diagnosis
		diagnosis.Reason = reason
		f.Diagnosis = &diagnosis
	}
	r.Fault, r.FaultConfidence, r.FaultWhy, r.FaultReason = f.Fault, f.Confidence, f.Why, reason
	r.Diagnosis = f.Diagnosis
	r.FaultEvidence = f.Unified
	r.refreshDiagnosticFacts()
	if r.Diagnosis != nil {
		// A row may retain the same diagnosis in the list and investigation
		// snapshots. Acquisition state belongs to this row only.
		diagnosis := *r.Diagnosis
		diagnosis.Missing = append([]LogChainDiagnosticMissing(nil), diagnosis.Missing...)
		r.Diagnosis = &diagnosis
		for i := range r.Diagnosis.Missing {
			gap := &r.Diagnosis.Missing[i]
			gap.Sources = logChainDiagnosticFieldSources(gap.Field)
			gap.SourceResults = nil
			gap.Status = "not_queried"
			gap.AvailableFrom = "Monitor 从现有来源精确补查；完整查询仍未记录的字段无法还原，保留缺项，不以当前配置代替当时事实"
		}
	}
}

func logChainDiagnosticJoinKey(r LogChainRow) string {
	f := logChainRowDiagnosticFacts(r)
	if f.identityConflict() {
		return ""
	}
	keys := map[string]bool{}
	for _, id := range f.RequestIDs {
		if id.Owner == "platform" {
			continue
		}
		if id.Status != "bound" {
			return ""
		}
		keys[id.Value] = true
	}
	if len(keys) == 1 {
		for key := range keys {
			if f.identityNamespaceCollision(key) {
				return ""
			}
			return key
		}
	}
	return ""
}

func logChainWithExactUpstreamDiagnostic(r LogChainRow) LogChainRow {
	m := r.UpstreamMatch
	if m == nil || m.Confidence != correlateExact || m.JoinKey == "" || logChainDiagnosticJoinKey(r) != m.JoinKey {
		return r
	}
	f := logChainRowDiagnosticFacts(r)
	extra := logChainParseDiagnosticFacts(m.UpstreamContent, "", "upstream_error_logs", m.UpstreamCreatedAt)
	if a, b := f.value("attempt_id"), extra.value("attempt_id"); a != "" && b != "" && a != b {
		return r
	}
	if _, conflict := logChainDiagnosticIdentityRelation(f, extra); conflict {
		return r
	}
	if m.UpstreamErrorCode != "" {
		extra.Errors = append(extra.Errors, LogChainDiagnosticError{Code: m.UpstreamErrorCode, Type: m.UpstreamErrorType, Source: "upstream_error_logs", Path: "other.error_code", Origin: "upstream", ObservedAt: m.UpstreamCreatedAt, AttemptID: extra.value("attempt_id")})
	}
	seen := make(map[LogChainDiagnosticError]bool, len(f.Errors))
	for _, e := range f.Errors {
		seen[e] = true
	}
	for _, e := range extra.Errors {
		if seen[e] {
			continue
		}
		if len(f.Errors) >= 64 {
			f.Truncated = true
			break
		}
		f.Errors = append(f.Errors, e)
		seen[e] = true
	}
	for key, v := range extra.Fields {
		if old, ok := f.Fields[key]; !ok || (old.Scope == "current_config" && v.Scope == "request") {
			f.Fields[key] = v
		}
	}
	f.mergeRequestIDs(extra)
	// The relay's own request ID is not the provider ID used as JoinKey.
	f.addRequestID(m.UpstreamRequestID, "upstream_relay", "upstream_error_logs.request_id", m.UpstreamCreatedAt, f.value("attempt_id"), true)
	f.resolveRequestIDs(r.RequestID)
	r.DiagnosticFacts = f
	return r
}
