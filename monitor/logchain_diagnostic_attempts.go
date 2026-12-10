package monitor

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
)

// A routing-policy ordinal is retained as an ordinal, never fabricated into
// an upstream request ID or a globally unique attempt_id.
type LogChainDiagnosticAttempt struct {
	Ordinal    int64                    `json:"ordinal"`
	ChannelID  int64                    `json:"channel_id"`
	ID         string                   `json:"attempt_id,omitempty"`
	Source     string                   `json:"source"`
	ObservedAt int64                    `json:"observed_at"`
	Facts      *LogChainDiagnosticFacts `json:"facts,omitempty"`
}

func (f *LogChainDiagnosticFacts) captureAttemptPolicy(value any, source string, at int64) {
	list, ok := value.([]any)
	if !ok {
		return
	}
	for _, v := range list {
		if len(f.Attempts) >= 32 {
			f.Truncated = true
			return
		}
		m, ok := v.(map[string]any)
		if !ok {
			continue
		}
		n, _ := strconv.ParseInt(logChainDiagnosticScalar(m["attempt"]), 10, 64)
		channel, _ := strconv.ParseInt(logChainDiagnosticScalar(m["channel_id"]), 10, 64)
		if n <= 0 || channel <= 0 {
			continue
		}
		// Parse only the selected event's allowlisted diagnostic fields. The
		// recursive input cannot contain another policy tree.
		metadata := map[string]any{}
		for _, key := range []string{"attempt_id", "upstream_request_id", "relay_request_id", "upstream_relay_request_id", "provider_request_id", "model_provider_request_id", "error_source", "error_code", "error_type", "upstream_http_status", "provider_status", "error", "error_response", "forward_path", "actual_upstream_host", "failure_stage", "transport_error", "cancel_source", "error_truncated"} {
			if x, exists := m[key]; exists {
				metadata[key] = x
			}
		}
		for key, value := range m {
			if logChainTransferObservation(logChainAcquisitionAliases[strings.ToLower(key)]) {
				metadata[key] = value
			}
		}
		encoded, err := json.Marshal(metadata)
		if err != nil {
			continue
		}
		facts := logChainParseDiagnosticAcquisitionFacts("", string(encoded), source, at)
		f.Attempts = append(f.Attempts, LogChainDiagnosticAttempt{Ordinal: n, ChannelID: channel, ID: logChainDiagnosticScalar(m["attempt_id"]), Source: source, ObservedAt: at, Facts: facts})
	}
}

// Ordinals are routing metadata. Only an explicit attempt ID selects an entry.
// Validate the ID's channel and ordinal before reading any nested observations.
func (f *LogChainDiagnosticFacts) policyAnchor(id string) (anchor *LogChainDiagnosticAttempt, conflict bool) {
	for i := range f.Attempts {
		a := &f.Attempts[i]
		if a.ID != id {
			continue
		}
		if anchor != nil && (a.ChannelID != anchor.ChannelID || a.Ordinal != anchor.Ordinal) {
			return anchor, true
		}
		anchor = a
	}
	if anchor != nil {
		for _, a := range f.Attempts {
			if a.ChannelID == anchor.ChannelID && a.Ordinal == anchor.Ordinal && a.ID != id {
				return anchor, true
			}
		}
	}
	return anchor, false
}

// A partial policy may veto a published cause only with an observed
// contradiction. An unlabelled slot or an omitted tail cannot prove one.
func (f *LogChainDiagnosticFacts) explicitPolicyRouteConflict(r LogChainRow) bool {
	id := r.DiagnosticFacts.value("attempt_id")
	if id == "" || r.ChannelID <= 0 {
		return false
	}
	ordinal := parseInt64(r.DiagnosticFacts.value("retry_attempt"))
	matched := false
	for _, a := range f.Attempts {
		if a.ID == id {
			if a.ChannelID != r.ChannelID || ordinal > 0 && a.Ordinal != ordinal {
				return true
			}
			matched, ordinal = true, a.Ordinal
		}
	}
	if matched {
		for _, a := range f.Attempts {
			if a.ChannelID == r.ChannelID && a.Ordinal == ordinal && a.ID != "" && a.ID != id {
				return true
			}
		}
	}
	return false
}

func logChainDiagnosticPolicyAttempt(r LogChainRow, f *LogChainDiagnosticFacts) (*LogChainDiagnosticFacts, bool) {
	id := r.DiagnosticFacts.value("attempt_id")
	if id == "" || r.ChannelID <= 0 || f == nil {
		return nil, false
	}
	anchor, conflict := f.policyAnchor(id)
	if anchor == nil {
		return nil, false
	}
	out := &LogChainDiagnosticFacts{Fields: map[string]LogChainDiagnosticField{}}
	out.put("attempt_id", id, anchor.Source, anchor.ObservedAt, "request")
	if conflict {
		for _, a := range f.Attempts {
			if a.ID == id && a.ChannelID == r.ChannelID {
				out.SignalConflict = true
				return out, true
			}
		}
		return nil, false
	}
	if anchor.ChannelID != r.ChannelID {
		return nil, false
	}
	ordinal := strconv.FormatInt(anchor.Ordinal, 10)
	if expected := r.DiagnosticFacts.value("retry_attempt"); expected != "" && expected != ordinal {
		out.SignalConflict = true
		return out, true
	}
	out.put("retry_attempt", ordinal, anchor.Source, anchor.ObservedAt, "request")
	for _, a := range f.Attempts {
		if a.ID == id && a.Facts != nil {
			out.mergePolicyObservation(a.Facts)
		}
	}
	out.resolveRequestIDs(r.RequestID)
	out.SignalConflict = out.SignalConflict || out.identityConflict()
	return out, true
}

// A Worker may report its own attempt and also attach the whole routing
// policy. Only that attempt can inherit observations from the envelope.
func logChainWorkerPolicyAttempt(r LogChainRow, envelope *LogChainDiagnosticFacts) (*LogChainDiagnosticFacts, bool) {
	selected, ok := logChainDiagnosticPolicyAttempt(r, envelope)
	id := envelope.value("attempt_id")
	if id == "" || id != r.DiagnosticFacts.value("attempt_id") {
		if ok {
			// A matching child in a partial policy cannot establish that the
			// omitted records agree. Keep the limits without importing sibling facts.
			selected.Truncated = selected.Truncated || envelope.Truncated
			selected.ParseFailed = selected.ParseFailed || envelope.ParseFailed
			selected.RequestIDsTruncated = selected.RequestIDsTruncated || envelope.RequestIDsTruncated
		}
		return selected, ok
	}
	if !ok {
		if anchor, _ := envelope.policyAnchor(id); anchor != nil {
			// This explicitly identified attempt contradicts the row's channel.
			envelope.SignalConflict = true
		}
	} else {
		envelope.mergePolicyObservation(selected)
	}
	envelope.Attempts = nil
	envelope.resolveRequestIDs(r.RequestID)
	return envelope, true
}

func (f *LogChainDiagnosticFacts) mergePolicyObservation(extra *LogChainDiagnosticFacts) {
	f.mergeRequestIDs(extra)
	f.mergeProtocolValues(extra)
	for key, next := range extra.Fields {
		// resolveRequestIDs reconciles explicit IDs in their own namespaces.
		if _, identity := logChainDiagnosticIDFields[key]; identity {
			continue
		}
		if old := f.value(key); !logChainTransferObservation(key) && old != "" && old != next.Value {
			f.SignalConflict = true
			continue
		}
		f.mergeField(key, next)
	}
	for _, e := range extra.Errors {
		if !slices.Contains(f.Errors, e) {
			if len(f.Errors) >= 64 {
				f.Truncated = true
				break
			}
			f.Errors = append(f.Errors, e)
		}
	}
	// All selected entries describe this attempt. A true body-truncation
	// observation must survive a false flag from another record of it.
	f.Truncated = f.Truncated || extra.Truncated || strings.EqualFold(extra.value("error_truncated"), "true")
}
