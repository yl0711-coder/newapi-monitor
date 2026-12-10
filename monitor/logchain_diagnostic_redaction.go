package monitor

import (
	"slices"
	"sort"
	"strings"
)

// Versioned responses expose an HMAC row reference. Collect all three raw
// identity namespaces before projecting either the row or the task summary.
func logChainInvestigationRedactor(result logChainInvestigationResult) func(string) string {
	ids := map[string]bool{}
	var collectFacts func(*LogChainDiagnosticFacts)
	collectFacts = func(f *LogChainDiagnosticFacts) {
		if f == nil {
			return
		}
		for k, field := range f.Fields {
			if logChainPrivateDiagnosticID(k) {
				ids[field.Value] = true
			}
		}
		for _, id := range f.RequestIDs {
			ids[id.Value], ids[id.AttemptID] = true, true
		}
		for _, e := range f.Errors {
			ids[e.AttemptID] = true
		}
		for _, a := range f.Attempts {
			ids[a.ID] = true
			collectFacts(a.Facts)
		}
	}
	collectDiagnosis := func(d *LogChainDiagnosis) {
		if d != nil {
			ids[d.RequestID], ids[d.AttemptID] = true, true
			for k, value := range d.Variables {
				if logChainPrivateDiagnosticID(k) {
					ids[value] = true
				}
			}
		}
	}
	collectDiagnosis(result.Summary.Diagnosis)
	for _, r := range result.Requests {
		ids[r.RequestID] = true
		collectFacts(logChainRowDiagnosticFacts(r))
		collectDiagnosis(r.Diagnosis)
		if e := r.FaultEvidence; e != nil {
			ids[e.RequestID], ids[e.AttemptID], ids[e.UpstreamRequestID] = true, true, true
		}
		if p := r.ProtocolFacts; p != nil {
			ids[p.UpstreamRequestID] = true
		}
		if m := r.UpstreamMatch; m != nil {
			ids[m.UpstreamRequestID], ids[m.JoinKey] = true, true
		}
	}
	for _, group := range result.Evidence {
		for _, e := range group.Evidence {
			ids[e.OneAPIRequestID] = true
			collectFacts(e.Diagnostic)
		}
	}
	delete(ids, "")
	byFirst := make(map[byte][]string)
	for id := range ids {
		byFirst[id[0]] = append(byFirst[id[0]], id)
	}
	for _, group := range byFirst {
		sort.Slice(group, func(i, j int) bool { return len(group[i]) > len(group[j]) })
	}
	return func(s string) string {
		var out strings.Builder
		last := 0
		for i := 0; i < len(s); i++ {
			if i > 0 && logChainIDWordByte(s[i-1]) {
				continue
			}
			for _, id := range byFirst[s[i]] {
				end := i + len(id)
				if !strings.HasPrefix(s[i:], id) || end < len(s) && logChainIDWordByte(s[end]) {
					continue
				}
				out.WriteString(s[last:i])
				out.WriteString("<identity-ref>")
				last, i = end, end-1
				break
			}
		}
		if last == 0 {
			return s
		}
		out.WriteString(s[last:])
		return out.String()
	}
}

func logChainIDWordByte(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '_' || b == '-'
}

// Preserve closed telemetry values when an ID coincides with an enum.
// Source-provided text still goes through identity-boundary redaction.
func logChainRedactedOperand(key, value string, redact func(string) string) string {
	masked := redact(value)
	if masked == value {
		return value
	}
	switch key {
	case "cancel_source", "transport_error", "failure_stage":
		return logChainTransportOperand(value)
	case "received_response_headers", "received_first_event", "received_first_content", "produced_content":
		if value == "true" || value == "false" {
			return value
		}
	case "response_status", "protocol_response_status", "terminal_event_type", "incomplete_reason", "reject_reason", "claude_stop_reason":
		// Variables can also come from a diagnosis. Only bypass text redaction
		// for a value that the protocol parser itself recognizes.
		field := key
		if field == "protocol_response_status" {
			field = "response_status"
		}
		if field == "response_status" {
			if _, ok := logChainHTTPStatus(value); ok {
				return value
			}
		}
		for _, spec := range logChainProtocolRowPaths {
			if field != spec.key {
				continue
			}
			path := "other"
			if spec.group != "" {
				path += "." + spec.group
			}
			var observed LogChainDiagnosticFacts
			observed.captureProtocolField(field, field, value, path, "logs", 0)
			if observed.value(key) == value || field == "response_status" && observed.value("protocol_response_status") == value {
				return value
			}
			break
		}
	case "stream_end_reason":
		switch value {
		case "done", "eof", "client_gone", "timeout", "scanner_error", "panic", "ping_fail":
			return value
		}
	}
	return masked
}

func logChainPrivateDiagnosticID(k string) bool {
	switch k {
	case "request_id", "attempt_id", "upstream_request_id", "upstream_relay_request_id", "model_provider_request_id", "provider_request_id":
		return true
	}
	return false
}

func logChainSafeDiagnosis(d *LogChainDiagnosis, redact func(string) string) *LogChainDiagnosis {
	if d == nil {
		return nil
	}
	out := *d
	out.RequestID, out.AttemptID = "", ""
	out.RetryAttempt = redact(d.RetryAttempt)
	out.Reason, out.Basis, out.Action = redact(d.Reason), redact(d.Basis), redact(d.Action)
	out.ConflictReason, out.ErrorLayer = redact(d.ConflictReason), redact(d.ErrorLayer)
	out.ErrorCode, out.ErrorType, out.ErrorSource = redact(d.ErrorCode), redact(d.ErrorType), redact(d.ErrorSource)
	out.FailureStage, out.TransportError, out.CancelSource = logChainTransportOperand(d.FailureStage), logChainTransportOperand(d.TransportError), logChainTransportOperand(d.CancelSource)
	out.EventType, out.EvidenceSchema = redact(d.EventType), redact(d.EvidenceSchema)
	out.Variables = make(map[string]string, len(d.Variables))
	for k, v := range d.Variables {
		if !logChainPrivateDiagnosticID(k) {
			out.Variables[k] = logChainRedactedOperand(k, v, redact)
		}
	}
	out.Missing = append([]LogChainDiagnosticMissing(nil), d.Missing...)
	for i := range out.Missing {
		m := &out.Missing[i]
		m.Reason, m.RecordAt, m.AvailableFrom = redact(m.Reason), redact(m.RecordAt), redact(m.AvailableFrom)
	}
	return &out
}

// The task retains original evidence for retries and request association. Only
// the diagnostic copy embedded in an HTTP response is projected here.
func logChainPublicInvestigationEvidence(groups []logChainCloudWatchEvidence, redact func(string) string) []logChainCloudWatchEvidence {
	view := slices.Clone(groups)
	for i := range view {
		rows := slices.Clone(view[i].Evidence)
		for j := range rows {
			rows[j].Diagnostic = logChainSafeDiagnosticFacts(rows[j].Diagnostic, redact)
		}
		view[i].Evidence = rows
	}
	return view
}

func logChainSafeDiagnosticFacts(f *LogChainDiagnosticFacts, redact func(string) string) *LogChainDiagnosticFacts {
	if f == nil {
		return nil
	}
	out := logChainCloneDiagnosticFacts(f)
	for k, v := range out.Fields {
		if logChainPrivateDiagnosticID(k) || k == "attempt_user_id" {
			delete(out.Fields, k)
			continue
		}
		v.Value, v.Source = logChainRedactedOperand(k, v.Value, redact), redact(v.Source)
		out.Fields[k] = v
	}
	for i := range out.Errors {
		e := &out.Errors[i]
		e.AttemptID = ""
		e.Message, e.Code, e.Type, e.Param = redact(e.Message), redact(e.Code), redact(e.Type), redact(e.Param)
		e.Path, e.Source = redact(e.Path), redact(e.Source)
	}
	for i := range out.RequestIDs {
		id := &out.RequestIDs[i]
		id.Value, id.AttemptID = "", ""
		id.Source, id.Reason = redact(id.Source), redact(id.Reason)
	}
	for i := range out.Attempts {
		a := &out.Attempts[i]
		a.ID, a.Source = "", redact(a.Source)
		a.Facts = logChainSafeDiagnosticFacts(a.Facts, redact)
	}
	return out
}
