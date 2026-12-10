package monitor

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

const logChainClaudeRefusalReason = "claude_stop_reason=refusal"

// SQL reads these literal paths before pagination. Read the same string
// values independently of the recursive parser's error and depth budgets.
var logChainProtocolRowPaths = [...]struct{ group, key string }{
	{"stream_status", "response_status"}, {"stream_status", "incomplete_reason"},
	{"stream_delivery", "terminal_event_type"}, {"stream_delivery", "incomplete_reason"},
	{"admin_info", "reject_reason"}, {"", "claude_stop_reason"},
}

const logChainPageEnumLimit = 64 // All recognized wire values are shorter.

// Compute the fixed paths on the already selected page. The same database
// that filters the row resolves duplicate JSON keys and escaped field names.
func logChainPageProtocolSQL() string {
	values := make([]string, 0, len(logChainProtocolRowPaths))
	for _, field := range logChainProtocolRowPaths {
		path := "$."
		if field.group != "" {
			path += field.group + "."
		}
		value := logChainValidProtocolEnumSQL("c_other", path+field.key)
		// CHAR(n) in a normalization operand can yield a MySQL binary
		// string, which JSON_ARRAY must receive as character data.
		values = append(values, "CAST(SUBSTR("+value+",1,"+strconv.Itoa(logChainPageEnumLimit)+") AS CHAR)")
	}
	return "CASE WHEN JSON_VALID(c_other) THEN CAST(JSON_ARRAY(" + strings.Join(values, ",") + ") AS CHAR) ELSE 'null' END"
}

type logChainPageProtocol struct{ values []string }

func (p *logChainPageProtocol) decode(raw string) error {
	if err := json.Unmarshal([]byte(raw), &p.values); err != nil || p.values != nil && len(p.values) != len(logChainProtocolRowPaths) {
		return errors.New("invalid fixed-path log protocol projection")
	}
	return nil
}

func (p logChainPageProtocol) apply(f *LogChainDiagnosticFacts, at int64) {
	for i, value := range p.values {
		field := logChainProtocolRowPaths[i]
		path := "other"
		if field.group != "" {
			path += "." + field.group
		}
		if len(value) >= logChainPageEnumLimit {
			value = "unknown" // A clipped value must never be a recognized prefix.
		}
		f.captureProtocolField(field.key, field.key, value, path, "logs", at)
	}
}

// Borrow JSON field slices only during this call. Large irrelevant siblings
// are skipped without copying their raw bytes into a second object tree.
type logChainRawField []byte

func (r *logChainRawField) UnmarshalJSON(b []byte) error {
	*r = b
	return nil
}

func (f *LogChainDiagnosticFacts) captureRowProtocol(root map[string]logChainRawField, at int64) {
	var group string
	var nested map[string]logChainRawField
	for _, field := range logChainProtocolRowPaths {
		fields, path := root, "other"
		if field.group != "" {
			if field.group != group {
				group, nested = field.group, nil
				raw := root[group]
				if len(raw) > 0 && raw[0] == '{' {
					_ = json.Unmarshal(raw, &nested)
				}
			}
			fields, path = nested, path+"."+group
		}
		raw := fields[field.key]
		var value string
		if len(raw) > 0 && raw[0] == '"' && json.Unmarshal(raw, &value) == nil {
			f.captureProtocolField(field.key, field.key, value, path, "logs", at)
		}
	}
}

func logChainRowTerminalField(field, path string) bool {
	switch field {
	case "response_status":
		return path != "other" // The root numeric field is separate HTTP evidence.
	case "incomplete_reason", "terminal_event_type", "reject_reason", "claude_stop_reason":
		return true
	}
	return false
}

// The source SQL selects protocol outcomes only at these paths. Metadata from
// arbitrary nested request/response bodies must not become row-level evidence.
func logChainProtocolFieldAt(key, path string) bool {
	switch key {
	case "response_status":
		return path == "other.stream_status" || path == "other"
	case "terminal_event_type":
		return path == "other.stream_delivery"
	case "incomplete_reason":
		return path == "other.stream_status" || path == "other.stream_delivery"
	case "reject_reason":
		return path == "other.admin_info"
	case "claude_stop_reason":
		return path == "other"
	case "failure_stage", "transport_error", "cancel_source", "stream_end_reason",
		"response_status_source", "received_response_headers", "received_first_event",
		"received_first_content", "produced_content", "first_byte_ms", "first_event_ms",
		"first_content_ms", "last_content_ms", "edge_http_status", "newapi_http_status", "upstream_http_status":
		return path == "other" || path == "other.stream_status" || path == "other.stream_delivery"
	}
	return true
}

func logChainWorkerMetadataPath(path string) string {
	if path == "content.other" || strings.HasPrefix(path, "content.other.") {
		return strings.TrimPrefix(path, "content.")
	}
	return "other" + strings.TrimPrefix(path, "content")
}

func logChainHTTPStatus(raw string) (int, bool) {
	code, err := strconv.Atoi(raw)
	return code, err == nil && len(raw) == 3 && code >= 100 && code <= 599
}

// A protocol error may appear after HTTP headers have already been sent.
// Its payload status is not evidence of a new HTTP response from that hop.
func (p *LogChainProtocolFacts) recordBoundUpstreamError(f *LogChainDiagnosticFacts) {
	attempt := f.value("attempt_id")
	if attempt == "" {
		return
	}
	var codes, types, statuses []string
	for _, e := range f.Errors {
		if e.AttemptID != attempt || (e.Origin != "upstream" && e.Origin != "model_provider" && e.Origin != "upstream_relay") {
			continue
		}
		path := strings.TrimSuffix(e.Path, ".message")
		if e.Status < 400 && e.PayloadStatus == 0 && !strings.HasSuffix(path, ".error") && !strings.HasSuffix(path, ".error_response") {
			continue
		}
		if path != "other" && path != "content" && !logChainDiagnosticPayloadStatusPath(path) {
			continue
		}
		p.UpstreamErrorRecorded = true
		if e.PayloadStatus != 0 {
			statuses = appendUniqueBounded(statuses, strconv.Itoa(e.PayloadStatus), 2)
		}
		if len(e.Code) <= 96 && logChainDiagnosticIDValue.MatchString(e.Code) {
			codes = appendUniqueBounded(codes, e.Code, 2)
		}
		if len(e.Type) <= 96 && logChainDiagnosticIDValue.MatchString(e.Type) {
			types = appendUniqueBounded(types, e.Type, 2)
		}
	}
	if len(codes) == 1 {
		p.UpstreamErrorCode = codes[0]
	}
	if len(types) == 1 {
		p.UpstreamErrorType = types[0]
	}
	if len(statuses) == 1 {
		p.UpstreamErrorStatus, _ = strconv.Atoi(statuses[0])
	}
}

// These fields carry small enumerations or numbers, never provider text,
// prompts, HTTP bodies or headers. Unknown enum values retain a gap.
func (f *LogChainDiagnosticFacts) captureProtocolField(field, sourceKey, value, path, source string, at int64) bool {
	metadataPath := path
	if source == "cloudwatch:newapi" && (path == "content" || strings.HasPrefix(path, "content.")) {
		metadataPath = logChainWorkerMetadataPath(path)
	}
	if !logChainProtocolFieldAt(field, metadataPath) {
		return true
	}
	if logChainRowTerminalField(field, metadataPath) {
		// The source SQL accepts the six ASCII whitespace characters at
		// either edge. Enum spellings themselves are ASCII.
		value = strings.Trim(value, " \t\n\v\f\r")
		for i := 0; i < len(value); i++ {
			if value[i] >= 0x80 {
				value = "unknown"
				break
			}
		}
	} else {
		value = strings.TrimSpace(value)
	}
	value = strings.ToLower(value)
	switch field {
	case "response_status":
		if metadataPath == "other.stream_status" {
			switch value {
			case "completed", "failed", "incomplete", "in_progress", "queued", "cancelled":
				appendLogChainProtocolValue(&f.ProtocolResults, value)
				f.put("protocol_response_status", value, source+":"+path+"."+sourceKey, at, "request")
				return true
			default:
				return true
			}
		} else if _, ok := logChainHTTPStatus(value); !ok {
			return true
		}
	case "terminal_event_type":
		if !logChainKnownTerminalEvent(value) {
			return true
		}
		appendLogChainProtocolValue(&f.ProtocolEvents, value)
	case "incomplete_reason", "reject_reason", "claude_stop_reason":
		// Do not persist a free-text reject reason. Keep a neutral marker for
		// a nonempty unknown enum so it cannot mask conflicting reasons.
		switch value {
		case "":
			return true
		case logChainClaudeRefusalReason:
			if field != "reject_reason" {
				value = "unknown"
			}
		case "max_output_tokens", "max_output_tokens_reached", "max_completion_tokens", "output_limit", "output_limit_reached", "max_tokens", "length",
			"content_filter", "stream_idle_timeout", "idle_timeout", "upstream_reset", "server_error", "refusal", "policy_block", "end_turn", "stop_sequence", "tool_use", "pause_turn":
		default:
			value = "unknown"
		}
		switch field {
		case "incomplete_reason":
			appendLogChainProtocolValue(&f.ProtocolIncomplete, value)
		case "reject_reason":
			appendLogChainProtocolValue(&f.ProtocolRejectReasons, value)
		case "claude_stop_reason":
			appendLogChainProtocolValue(&f.ProtocolClaudeReasons, value)
		}
	case "received_response_headers", "received_first_event", "received_first_content", "produced_content":
		switch value {
		case "1", "true":
			value = "true"
		case "0", "false":
			value = "false"
		default:
			return true
		}
	case "first_byte_ms", "first_event_ms", "first_content_ms", "last_content_ms":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n < 0 {
			return true
		}
		value = strconv.FormatInt(n, 10)
	case "edge_http_status", "newapi_http_status", "upstream_http_status":
		if _, ok := logChainHTTPStatus(value); !ok {
			return true
		}
	case "cancel_source":
		value = logChainTransportOperand(value)
		switch value {
		case "downstream", "client_cancel", "client_cancelled", "client_canceled":
			value = "client"
		case "newapi", "server":
			value = "platform"
		case "provider":
			value = "upstream"
		}
	case "failure_stage", "transport_error":
		value = logChainTransportOperand(value)
	default:
		return false
	}
	f.put(field, value, source+":"+path+"."+sourceKey, at, "request")
	return true
}

func logChainKnownForwardStage(value string) bool {
	switch value {
	case "dns", "tcp", "tls", "connect", "connection", "resolve", "dns_lookup", "tcp_connect", "tls_handshake",
		"await_response_headers", "wait_response_headers", "response_headers", "first_event", "first_content",
		"stream", "read", "write", "stream_idle", "midstream", "stream_read":
		return true
	}
	return false
}

// Equivalent spellings from different loggers can describe the same failure.
// The downstream write stage is valid telemetry but cannot prove an upstream timeout.
func logChainFailureStage(value string) string {
	switch value {
	case "resolve", "dns_lookup":
		return "dns"
	case "tcp_connect":
		return "tcp"
	case "tls_handshake":
		return "tls"
	case "connection":
		return "connect"
	case "wait_response_headers", "response_headers":
		return "await_response_headers"
	case "downstream_write":
		return value
	}
	if logChainKnownForwardStage(value) {
		return value
	}
	return ""
}

func (f *LogChainDiagnosticFacts) fieldMissing(key string) bool {
	value := f.value(key)
	return value == "" || key == "failure_stage" && logChainFailureStage(value) == ""
}

func logChainTransferObservation(key string) bool {
	switch key {
	case "failure_stage", "transport_error", "error_source", "cancel_source":
		return true
	default:
		return logChainDeliveryMilestone(key)
	}
}

func logChainDeliveryMilestone(key string) bool {
	switch key {
	case "received_response_headers", "received_first_event", "received_first_content", "produced_content":
		return true
	}
	return false
}

// Reduce a bound event to facts about the completed attempt. A negative
// snapshot at start/response cannot establish that the milestone was still
// absent at failure. A positive observation remains true for the attempt.
func (f *LogChainDiagnosticFacts) retainAttemptObservations(phase string) {
	delete(f.Fields, "worker_event_phase")
	f.SignalConflict = f.SignalConflict || f.transferMilestonesConflict()
	if phase != "start" && phase != "response" || len(f.ProtocolEvents) != 0 ||
		!f.fieldMissing("failure_stage") || logChainTimeoutPhase(f.value("transport_error")) != "" {
		return
	}
	for _, status := range f.ProtocolResults {
		if status != "in_progress" && status != "queued" {
			return
		}
	}
	f.ProtocolResults = nil
	delete(f.Fields, "protocol_response_status")
	for key, field := range f.Fields {
		if logChainDeliveryMilestone(key) && field.Value == "false" {
			delete(f.Fields, key)
		}
	}
}

// Generic timeouts can corroborate an explicit timer without selecting its stage.
func logChainTimeoutPhase(transport string) string {
	switch transport {
	case "dial_timeout":
		return "connect"
	case "response_header_timeout":
		return "await_response_headers"
	case "first_event_timeout":
		return "first_event"
	case "first_content_timeout":
		return "first_content"
	case "stream_idle_timeout", "idle_timeout":
		return "stream_idle"
	case "upstream_response_timeout", "gateway_timeout", "upstream_timeout", "timeout",
		"deadline_exceeded", "context deadline exceeded", "i/o timeout":
		return "timeout"
	}
	return ""
}

func logChainErrorOwner(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "client", "downstream", "user", "customer":
		return "client"
	default:
		return logChainDiagnosticIDOwner(value)
	}
}

func logChainUpstreamOwnerRefines(broad, specific string) bool {
	return broad == "upstream" && (specific == "upstream_relay" || specific == "model_provider")
}

func logChainOwnersConflict(left, right string) bool {
	a, b := logChainErrorOwner(left), logChainErrorOwner(right)
	return a != "unknown" && b != "unknown" && a != b &&
		!logChainUpstreamOwnerRefines(a, b) && !logChainUpstreamOwnerRefines(b, a)
}

// Each exact event is compared to the same retained operand, even when an
// earlier live event supplied only a broader, compatible upstream namespace.
func logChainSavedOwnerConflict(source, observed *LogChainDiagnosticFacts) bool {
	if source == nil {
		return false
	}
	return logChainOwnersConflict(source.savedErrorOwner.Value, observed.value("error_source"))
}

func logChainTransportReset(transport string) bool {
	switch transport {
	case "upstream_reset", "upstream_reset_after_response_started", "connection_reset", "connection reset by peer", "econnreset":
		return true
	}
	return false
}

// Plain EOF records an end without naming its cause. Compare explicit
// transport failures, retaining a specific timer when a generic one agrees.
func logChainTransportCause(transport string) (cause, phase string) {
	if phase := logChainTimeoutPhase(transport); phase != "" {
		return "timeout", phase
	}
	if logChainTransportReset(transport) {
		return "reset", ""
	}
	switch transport {
	case "connection_refused", "econnrefused":
		return "connection_refused", ""
	case "context canceled", "context cancelled":
		return "cancelled", ""
	case "tls_error", "dns_error", "broken_pipe":
		return transport, ""
	default:
		return "", ""
	}
}

// Keep the first request observation and its provenance. A valid stage can
// fill an invalid one. Disagreement between usable observations stays sticky.
func (f *LogChainDiagnosticFacts) mergeField(key string, next LogChainDiagnosticField) {
	old, exists := f.Fields[key]
	if !exists || old.Scope == "current_config" && next.Scope == "request" {
		f.Fields[key] = next
		return
	}
	if !logChainTransferObservation(key) || next.Scope != "request" {
		return
	}
	switch key {
	case "failure_stage":
		prev, stage := logChainFailureStage(old.Value), logChainFailureStage(next.Value)
		if stage == "" {
			return
		}
		if prev != "" && prev != stage {
			f.SignalConflict = true
		}
		if prev == "" || old.Scope == "saved_diagnosis" {
			f.Fields[key] = next
		}
	case "error_source":
		prev, owner := logChainErrorOwner(old.Value), logChainErrorOwner(next.Value)
		if owner == "unknown" {
			return // Unknown cannot displace a saved comparison operand.
		}
		if logChainOwnersConflict(prev, owner) {
			f.SignalConflict = true
		}
		if old.Scope == "saved_diagnosis" || prev == "unknown" || logChainUpstreamOwnerRefines(prev, owner) {
			f.Fields[key] = next
		} else if old.Scope == "request" && prev == owner && old.workerRef == "" && next.workerRef != "" {
			// A bound Worker can confirm the owner already recorded by SQL.
			old.workerRef = next.workerRef
			f.Fields[key] = old
		}
	case "cancel_source":
		prev, owner := logChainPublishedCancelOwner(old.Value), logChainPublishedCancelOwner(next.Value)
		if prev != "" && owner != "" && prev != owner {
			f.SignalConflict = true
		}
		if old.Scope == "saved_diagnosis" || prev == "" && owner != "" {
			f.Fields[key] = next
		}
	case "transport_error":
		prev, prevPhase := logChainTransportCause(old.Value)
		cause, phase := logChainTransportCause(next.Value)
		if prev != "" && cause != "" && prev != cause ||
			prev == "timeout" && cause == "timeout" && prevPhase != "timeout" && phase != "timeout" && prevPhase != phase {
			f.SignalConflict = true
		}
		if old.Scope == "saved_diagnosis" || prev == "" && cause != "" || prevPhase == "timeout" && phase != "" && phase != "timeout" {
			f.Fields[key] = next
		}
	default:
		if old.Value != next.Value {
			f.SignalConflict = true
		} else if old.Scope == "saved_diagnosis" {
			f.Fields[key] = next
		}
	}
}

func logChainKnownTerminalEvent(value string) bool {
	switch value {
	case "response.completed", "response.failed", "response.incomplete", "message_stop", "error", "done":
		return true
	}
	return false
}

func (f *LogChainDiagnosticFacts) transferMilestonesConflict() bool {
	// A publication is bound to the exact input. Its observations may veto
	// contradictory evidence on refresh, but value() excludes them from joins.
	observed := func(key string) string {
		v := f.Fields[key]
		if v.Scope == "request" || v.Scope == "saved_diagnosis" {
			return v.Value
		}
		return ""
	}
	headers, event, content := observed("received_response_headers"), observed("received_first_event"), observed("received_first_content")
	produced := observed("produced_content") == "true"
	hasContent := content == "true" || produced
	// A terminal wire event proves an event was observed, even when it
	// carried no content. A response_status alone is not a wire event.
	hasEvent := event == "true" || hasContent || len(f.ProtocolEvents) != 0 || logChainKnownTerminalEvent(observed("terminal_event_type"))
	if headers == "false" && hasEvent || event == "false" && hasEvent || content == "false" && produced {
		return true
	}
	stage := logChainFailureStage(observed("failure_stage"))
	phase := logChainTimeoutPhase(observed("transport_error"))
	if phase != "" && logChainPublishedCancelOwner(observed("cancel_source")) == "client" {
		switch logChainDiagnosticIDOwner(observed("error_source")) {
		case "upstream", "upstream_relay", "model_provider":
			return true
		}
	}
	// A broad stream/read stage can contain several distinct timers.
	if phase != "" && phase != "timeout" {
		switch stage {
		case "dns", "tcp", "tls", "connect":
			if phase != "connect" {
				return true
			}
		case "downstream_write", "await_response_headers", "first_event", "first_content", "stream_idle":
			if phase != stage {
				return true
			}
		}
		stage = phase
	}
	switch stage {
	case "dns", "tcp", "tls", "connect", "await_response_headers":
		return headers == "true" || hasEvent || logChainCompletedOutcome.matches(f)
	case "first_event":
		return headers == "false" || hasEvent
	case "first_content":
		return headers == "false" || event == "false" || hasContent
	}
	return false
}

// Diagnostic metadata can contain arbitrary provider messages despite its key.
// Retain the known wire values and make unrecognized text explicit.
func logChainTransportOperand(value string) string {
	if logChainKnownForwardStage(value) {
		return value
	}
	switch value {
	case "", "client", "downstream", "client_cancel", "client_cancelled", "client_canceled", "client_gone",
		"platform", "server", "newapi", "server_deadline", "platform_deadline", "upstream", "provider",
		"downstream_write",
		"upstream_response_timeout", "gateway_timeout", "upstream_timeout", "stream_idle_timeout", "idle_timeout",
		"first_event_timeout", "first_content_timeout", "timeout", "deadline_exceeded", "context deadline exceeded",
		"context canceled", "context cancelled", "i/o timeout", "response_header_timeout", "upstream_reset",
		"upstream_reset_after_response_started", "connection_reset", "connection reset by peer", "econnreset",
		"connection_refused", "econnrefused", "dial_timeout", "tls_error", "dns_error", "broken_pipe", "eof":
		return value
	}
	return "unknown"
}

func logChainProtocolConflict(f *LogChainDiagnosticFacts) bool {
	if f == nil {
		return false
	}
	if f.SignalConflict || f.transferMilestonesConflict() || len(f.ProtocolResults) > 1 || len(f.ProtocolEvents) > 1 || len(f.ProtocolIncomplete) > 1 ||
		len(f.ProtocolRejectReasons) > 1 || len(f.ProtocolClaudeReasons) > 1 {
		return true
	}
	if len(f.ProtocolResults) == 1 && len(f.ProtocolEvents) == 1 && strings.HasPrefix(f.ProtocolEvents[0], "response.") {
		return f.ProtocolResults[0] != strings.TrimPrefix(f.ProtocolEvents[0], "response.")
	}
	return false
}
