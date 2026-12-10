package monitor

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
)

func protocolRow(t *testing.T, other string) LogChainRow {
	t.Helper()
	r := LogChainRow{Type: 2, IsStream: true, RequestPath: "/v1/responses", CompletionTokens: 12, RequestID: "root-1"}
	r.DiagnosticFacts = logChainParseDiagnosticAcquisitionFacts("", other, "logs", 100)
	r.DiagnosticFacts = logChainRowDiagnosticFacts(r)
	r.ProtocolFacts = logChainProtocolFactsFromDiagnostic(r.DiagnosticFacts)
	return r
}

func hasProtocolTag(tags []string, want string) bool {
	for _, tag := range tags {
		if tag == want {
			return true
		}
	}
	return false
}

func TestLogChainProtocolFailedIsVisibleWithEOFAndBilling(t *testing.T) {
	r := protocolRow(t, `{"stream_status":{"response_status":"failed","end_reason":"eof","error_count":0},"billing_source":"wallet"}`)
	tags := logChainAnomalyTags(r, 20)
	if !hasProtocolTag(tags, anomalyResponseFailed) {
		t.Fatalf("failed protocol result must be listed, tags=%v", tags)
	}
	if strings.Count(strings.Join(tags, ","), anomalyResponseFailed) != 1 {
		t.Fatalf("a row must carry one failed tag, tags=%v", tags)
	}
	if !strings.Contains(logChainAnomalySQL(anomalyErrAnom), "response_status") {
		t.Fatalf("default anomaly SQL must include protocol failure")
	}
}

func TestLogChainProtocolIncompleteNormalLimitStaysOutOfDefault(t *testing.T) {
	const other = `{"stream_status":{"response_status":"incomplete","incomplete_reason":"max_output_tokens","end_reason":"eof"}}`
	r := protocolRow(t, other)
	tags := logChainAnomalyTags(r, 0)
	if !hasProtocolTag(tags, "incomplete_output_limit") {
		t.Fatalf("normal output limit should remain visible as its own tag, tags=%v", tags)
	}
	if hasProtocolTag(tags, anomalyResponseIncomplete) {
		t.Fatalf("normal output limit must not be a default incomplete anomaly, tags=%v", tags)
	}
	m := newLogChainExecMonitor(t, []logChainSeedRow{{ID: 1, CreatedAt: 100, Type: 2, IsStream: 1, CompletionTokens: 12, Quota: 20, Other: other}})
	for _, tc := range []struct {
		scope string
		rows  int
	}{{anomalyErrAnom, 0}, {anomalyResponseIncomplete, 1}} {
		rows, more, err := m.queryLogChain(context.Background(), logChainScope{FromTs: 99, ToTs: 101, Anomaly: tc.scope, Limit: 10}, nil)
		if err != nil || more || len(rows) != tc.rows {
			t.Fatalf("scope=%s rows=%d (want %d) more=%v err=%v", tc.scope, len(rows), tc.rows, more, err)
		}
		if len(rows) == 1 && (rows[0].ID != 1 || !hasProtocolTag(rows[0].AnomalyTags, "incomplete_output_limit")) {
			t.Fatalf("scope=%s wrong row id=%d tags=%v", tc.scope, rows[0].ID, rows[0].AnomalyTags)
		}
	}
}

func TestLogChainProtocolRefusalHasDedicatedTag(t *testing.T) {
	r := protocolRow(t, `{"admin_info":{"reject_reason":"claude_stop_reason=refusal"},"stream_status":{"end_reason":"eof"}}`)
	tags := logChainAnomalyTags(r, 0)
	if !hasProtocolTag(tags, anomalyRefusal) {
		t.Fatalf("refusal must enter the default list and dedicated filter, tags=%v", tags)
	}
	if !strings.Contains(logChainAnomalySQL(anomalyRefusal), "reject_reason") || !strings.Contains(logChainAnomalySQL(anomalyRefusal), "claude_stop_reason") {
		t.Fatal("refusal SQL must require the documented admin rejection marker")
	}
	for _, raw := range []string{`{"admin_info":{"reject_reason":"refusal"}}`, `{"claude_stop_reason":"refusal"}`} {
		row := protocolRow(t, raw)
		if logChainProtocolRefused(row.DiagnosticFacts) || hasProtocolTag(logChainAnomalyTags(row, 0), anomalyRefusal) {
			t.Fatal("unversioned rejection alias was attributed to the model")
		}
	}
}

func TestLogChainFRTAndObservedTimings(t *testing.T) {
	const frt = 407
	for _, tc := range []struct {
		name, other string
		observed    bool
	}{
		{"FRT only", `{"frt":407,"stream_status":{"response_status":"completed"}}`, false},
		{"independent observations", `{"frt":407,"stream_delivery":{"first_byte_ms":0,"first_event_ms":35,"first_content_ms":58,"last_content_ms":510}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newLogChainExecMonitor(t, []logChainSeedRow{{ID: 1, CreatedAt: 100, Type: 2, IsStream: 1, Other: tc.other, RequestID: "timing-root"}})
			rows, _, err := m.queryLogChain(context.Background(), logChainScope{FromTs: 99, ToTs: 101, RequestID: "timing-root", Limit: 5}, nil)
			if err != nil || len(rows) != 1 {
				t.Fatalf("exact page: %d rows, err %v", len(rows), err)
			}
			r := rows[0]
			p := r.ProtocolFacts
			if r.FirstByteMs != frt || p == nil {
				t.Fatal("FRT or protocol lost")
			}
			if !tc.observed {
				if p.FirstByteMS != nil || p.FirstEventMS != nil || p.FirstContentMS != nil || p.LastContentMS != nil {
					t.Fatal("FRT filled a missing phase")
				}
			} else if p.FirstByteMS == nil || *p.FirstByteMS != 0 || p.FirstEventMS == nil || *p.FirstEventMS != 35 || p.FirstContentMS == nil || *p.FirstContentMS != 58 || p.LastContentMS == nil || *p.LastContentMS != 510 {
				t.Fatalf("independent timing lost: %+v", p)
			}
		})
	}
}

func TestLogChainCancelOwnerComparison(t *testing.T) {
	for _, tc := range []struct {
		other    string
		conflict bool
	}{
		{"downstream", false}, {"platform", true}, {"unknown", false},
	} {
		t.Run(tc.other, func(t *testing.T) {
			combined := protocolRow(t, `{"attempt_id":"try-1","cancel_source":"client","stream_status":{"cancel_source":"`+tc.other+`"}}`)
			left := protocolRow(t, `{"attempt_id":"try-1","cancel_source":"client"}`)
			right := protocolRow(t, `{"attempt_id":"try-1","cancel_source":"`+tc.other+`"}`)
			left.DiagnosticFacts.mergeProtocolValues(right.DiagnosticFacts)
			for _, r := range []LogChainRow{combined, left} {
				fault := logChainAttributeFaultWithEvidence(r, nil)
				if r.DiagnosticFacts.SignalConflict != tc.conflict || fault.Unified == nil || fault.Unified.Conflict != tc.conflict || (tc.conflict && (fault.Diagnosis.CauseKnown || fault.Unified.GovernanceEligible)) {
					t.Fatalf("owner=%s signal=%v evidence=%+v", tc.other, r.DiagnosticFacts.SignalConflict, fault.Unified)
				}
			}
		})
	}
}

func TestLogChainProtocolConflictDoesNotInventHTTPStatus(t *testing.T) {
	r := protocolRow(t, `{"stream_status":{"response_status":"failed"},"route_snapshot":{"status":503},"admin_info":{"status":418}}`)
	if r.ProtocolFacts == nil || r.ProtocolFacts.ResponseStatus != "failed" {
		t.Fatalf("protocol result missing: %+v", r.ProtocolFacts)
	}
	if r.DiagnosticFacts.value("layer_statuses") != "" {
		t.Fatalf("generic route/admin status must not become HTTP status: %+v", r.DiagnosticFacts.Fields)
	}
}

func TestLogChainProtocolFailureWinsOverClientGone(t *testing.T) {
	r := protocolRow(t, `{"stream_status":{"response_status":"failed","end_reason":"client_gone","error_count":0},"cancel_source":"client"}`)
	r.EndReason = logChainClientGoneEndReason
	r.UseTime = 20
	r.UseTimeKnown = true
	fault := logChainAttributeFaultWithEvidence(r, nil)
	if fault.Unified == nil || fault.Unified.FaultClass != observability.FaultProtocolInvalid {
		t.Fatalf("protocol failure must remain stronger than a later client_gone marker: %+v", fault.Unified)
	}
	if fault.Unified.Responsibility == RespClient || fault.Unified.GovernanceEligible {
		t.Fatalf("client cancellation must not replace protocol failure or create a governance attribution: %+v", fault.Unified)
	}
	if !hasProtocolTag(logChainAnomalyTags(r, 0), anomalyResponseFailed) {
		t.Fatalf("response.failed must remain visible when client_gone is also present")
	}
}

func TestLogChainProtocolIncompleteTimeoutIsNotOutputLimit(t *testing.T) {
	r := protocolRow(t, `{"stream_status":{"response_status":"incomplete","incomplete_reason":"stream_idle_timeout","end_reason":"eof"}}`)
	if tags := logChainAnomalyTags(r, 0); !hasProtocolTag(tags, anomalyResponseIncomplete) || hasProtocolTag(tags, "incomplete_output_limit") {
		t.Fatalf("non-limit incomplete must use the response incomplete classification: %v", tags)
	}
	fault := logChainAttributeFaultWithEvidence(r, nil)
	if fault.Unified == nil || fault.Unified.FaultClass != observability.FaultResponsesIncomplete {
		t.Fatalf("incomplete protocol result must be retained in the shared verdict: %+v", fault.Unified)
	}
}

func TestLogChainProtocolUnboundMultipleAttemptsRemainUnavailable(t *testing.T) {
	r := LogChainRow{Type: 5, RequestID: "root-1", ChannelID: 7, Content: "request failed", DiagnosticFacts: &LogChainDiagnosticFacts{
		Fields: map[string]LogChainDiagnosticField{
			"error_source": {Value: "upstream", Source: "test", Scope: "request"},
		},
		Errors: []LogChainDiagnosticError{
			{AttemptID: "attempt-a", Origin: "upstream", Status: 503, Message: "service unavailable"},
			{AttemptID: "attempt-b", Origin: "upstream", Status: 502, Message: "gateway unavailable"},
		},
	}}
	fault := logChainAttributeFaultWithEvidence(r, nil)
	if fault.Unified == nil || !fault.Unified.Conflict || fault.Unified.EvidenceLevel != observability.EvidenceUnavailable || fault.Unified.GovernanceEligible {
		t.Fatalf("unbound multiple attempts must remain evidence-unavailable: %+v", fault.Unified)
	}
	if fault.Unified.Variant != "evidence_gap" && fault.Unified.Variant != "missing_evidence" {
		t.Fatalf("unbound attempt conflict must expose an evidence-gap variant: %+v", fault.Unified)
	}
}

func TestLogChainProtocolIdentityConflictRemainsPending(t *testing.T) {
	r := LogChainRow{Type: 5, RequestID: "root-1", ChannelID: 7, Content: "status_code=503, service unavailable", UpstreamStatusCode: 503}
	r.DiagnosticFacts = &LogChainDiagnosticFacts{
		Fields: map[string]LogChainDiagnosticField{
			"attempt_id":   {Value: "attempt-a", Source: "test", Scope: "request"},
			"error_source": {Value: "upstream", Source: "test", Scope: "request"},
		},
		RequestIDs: []LogChainDiagnosticRequestID{{Value: "root-1", Owner: "upstream", Explicit: true, Source: "logs.other.upstream_request_id"}},
	}
	fault := logChainAttributeFaultWithEvidence(r, nil)
	if fault.Unified == nil || !fault.Unified.Conflict || fault.Unified.EvidenceLevel != observability.EvidenceUnavailable || fault.Unified.GovernanceEligible {
		t.Fatalf("identity conflict must not produce a determined diagnosis: %+v", fault.Unified)
	}
}

func TestLogChainProtocolBoundPhaseAndGovernance(t *testing.T) {
	for _, tc := range []struct {
		name, fields, variant string
		class                 observability.FaultClass
		owner                 IncidentResponsibility
		eligible              bool
	}{
		{"upstream header timeout", `"error_source":"upstream","received_response_headers":false,"failure_stage":"await_response_headers","transport_error":"upstream_response_timeout"`, "response_header_timeout", observability.FaultTransportTimeout, RespUpstream, true},
		{"server deadline", `"received_response_headers":false,"failure_stage":"await_response_headers","transport_error":"deadline_exceeded","cancel_source":"server_deadline"`, "response_header_timeout", observability.FaultTransportTimeout, RespInsufficientEvidence, false},
		{"20 second disconnect", `"stream_status":{"end_reason":"client_gone","end_error":"context canceled"}`, "missing_evidence", observability.FaultUnknown, RespInsufficientEvidence, false},
		{"first event wait without timeout", `"received_response_headers":true,"received_first_event":false`, "first_event_wait", observability.FaultStreamFirstEventSlow, RespInsufficientEvidence, false},
		{"first event timeout", `"received_response_headers":true,"received_first_event":false,"transport_error":"first_event_timeout"`, "first_event_timeout", observability.FaultStreamFirstEventSlow, RespInsufficientEvidence, false},
		{"first content timeout", `"received_first_event":true,"received_first_content":false,"transport_error":"first_content_timeout"`, "first_content_timeout", observability.FaultTextFirstContentSlow, RespInsufficientEvidence, false},
		{"idle after content", `"received_first_content":true,"error_source":"upstream","transport_error":"stream_idle_timeout"`, "midstream_idle_timeout", observability.FaultStreamInterruptedMidstream, RespUpstream, true},
		{"reset after content", `"produced_content":true,"error_source":"upstream","transport_error":"upstream_reset"`, "midstream_reset", observability.FaultStreamInterruptedMidstream, RespUpstream, true},
		{"explicit client", `"cancel_source":"client"`, "client_cancel", observability.FaultClientGone, RespClient, false},
		{"platform also cancelled", `"cancel_source":"platform","stream_status":{"end_reason":"client_gone"}`, "evidence_gap", observability.FaultUnknown, RespInsufficientEvidence, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := protocolRow(t, `{"attempt_id":"try-a",`+tc.fields+`}`)
			r.ChannelID, r.UseTime, r.UseTimeKnown, r.CreatedAt = 7, 20, true, 120
			f := logChainAttributeFaultWithEvidence(r, logChainAnomalyTags(r, 8))
			if f.Unified == nil || f.Diagnosis == nil || f.Unified.Variant != tc.variant || f.Unified.FaultClass != tc.class || f.Unified.Responsibility != tc.owner || f.Unified.GovernanceEligible != tc.eligible || f.Diagnosis.Variant != f.Unified.Variant || f.Diagnosis.ResponsibilityCode != string(tc.owner) {
				t.Fatalf("diagnosis=%+v unified=%+v", f.Diagnosis, f.Unified)
			}
			p := newGGErrorProjection([]CapacityUserMinuteSample{{BucketTs: 120, ChannelID: 7, Anomaly: 1}})
			p.observe(r, f)
			p.observe(r, f)
			k := ggMinuteKey{ggMetricKey{"", "", 7}, 120}
			if p.rows[k].AnomalyRead != 1 || len(p.reasons[k]) != 1 {
				t.Fatalf("duplicate observation %+v", p.rows[k])
			}
			for _, why := range p.reasons[k] {
				if why.Count != 1 || why.Attributed != tc.eligible || why.Variant != f.Unified.Variant || why.EvidenceLevel != f.Unified.EvidenceLevel || why.RuleID != f.Unified.RuleID {
					t.Fatalf("governance=%+v, unified=%+v", why, f.Unified)
				}
			}
		})
	}
}

func TestLogChainProtocolErrorWordingIsStatusSpecific(t *testing.T) {
	for _, tc := range []struct {
		status        int
		text, variant string
	}{
		{503, "original_route_unavailable", "original_route_unavailable"}, {400, "missing original thinking blocks", "missing_original_thinking_blocks"},
		{400, "original_route_unavailable", ""}, {503, "missing original thinking blocks", ""}, {400, "invalid parameter", ""}, {503, "service unavailable", ""},
	} {
		r := LogChainRow{Type: 5, ChannelID: 7, RequestID: "root", Content: tc.text, UpstreamStatusCode: tc.status}
		f := logChainAttributeFaultWithEvidence(r, nil)
		if f.Unified == nil {
			t.Fatal("missing verdict")
		}
		if tc.variant == "" {
			if f.Unified.RuleID == logChainAttemptRuleID {
				t.Fatal("unrelated error matched", tc)
			}
			continue
		}
		if f.Unified.Variant != tc.variant || f.Unified.GovernanceEligible || f.Unified.Responsibility == RespClient {
			t.Fatalf("unexpected attribution: %+v", f.Unified)
		}
	}
}

func TestLogChainProtocolSeparateRowsForOneAttemptCloseTheSourceCount(t *testing.T) {
	r := protocolRow(t, `{"attempt_id":"try-a","error_source":"upstream","produced_content":true,"transport_error":"upstream_reset"}`)
	r.ID, r.ChannelID, r.CreatedAt = 11, 7, 120
	p := newGGErrorProjection([]CapacityUserMinuteSample{{BucketTs: 120, ChannelID: 7, Anomaly: 2}})
	f := logChainAttributeFaultWithEvidence(r, nil)
	p.observe(r, f)
	r.ID++
	p.observe(r, f)
	p.observe(r, f)
	k := ggMinuteKey{ggMetricKey{"", "", 7}, 120}
	if p.rows[k].AnomalyRead != 2 || len(p.reasons[k]) != 1 {
		t.Fatalf("source row coverage changed %+v", p.rows[k])
	}
	for _, reason := range p.reasons[k] {
		if reason.Count != 1 || reason.DuplicateRows != 1 || !reason.Attributed {
			t.Fatalf("confirmed attempts %+v", reason)
		}
	}
}

func TestLogChainProtocolScopedOperandsAndUnknowns(t *testing.T) {
	r := protocolRow(t, `{"attempt_id":"one","admin_info":{"status":402,"reject_reason":"claude_stop_reason=refusal"},"route_snapshot":{"status_code":503,"response_status":"failed","terminal_event_type":"response.failed","cancel_source":"client"},"stream_delivery":{"terminal_event_type":"response.completed","first_byte_ms":0,"first_event_ms":17,"first_content_ms":20,"last_content_ms":125,"received_response_headers":true,"received_first_event":"false","received_first_content":"invalid","produced_content":false,"edge_http_status":200,"newapi_http_status":200,"upstream_http_status":202},"stream_status":{"end_reason":"eof"}}`)
	p := r.ProtocolFacts
	if p == nil || p.ProtocolResult != "completed" || p.RejectReason != logChainClaudeRefusalReason || p.CancelSource != "" || p.LayerStatuses != "" || p.EdgeHTTPStatus != "200" || p.NewAPIHTTPStatus != "200" || p.UpstreamHTTPStatus != "202" {
		t.Fatal("unscoped fields leaked into the protocol projection", p)
	}
	if p.FirstByteMS == nil || *p.FirstByteMS != 0 || p.FirstEventMS == nil || *p.FirstEventMS != 17 || p.FirstContentMS == nil || *p.FirstContentMS != 20 || p.LastContentMS == nil || *p.LastContentMS != 125 {
		t.Fatal("explicit timings lost", p)
	}
	if p.ReceivedResponseHeaders == nil || !*p.ReceivedResponseHeaders || p.ReceivedFirstEvent == nil || *p.ReceivedFirstEvent || p.ReceivedFirstContent != nil || p.ProducedContent == nil || *p.ProducedContent {
		t.Fatal("unknown, zero and absent markers were conflated", p)
	}
	for _, tc := range []struct {
		other                      string
		parse, truncated, conflict bool
	}{
		{`{"stream_status":`, true, false, false},
		{strings.Repeat("x", logChainDiagnosticMaxText+1), false, true, true},
		{`{"cancel_source":"platform","stream_status":{"cancel_source":"client"}}`, false, false, true},
		{`{"stream_status":{"response_status":"failed"},"stream_delivery":{"terminal_event_type":"response.completed"}}`, false, false, true},
	} {
		f := logChainParseDiagnosticAcquisitionFacts("", tc.other, "logs", 100)
		p := logChainProtocolFactsFromDiagnostic(f)
		if p == nil || p.ParseFailed != tc.parse || p.Truncated != tc.truncated || p.Conflict != tc.conflict {
			t.Fatalf("incorrect evidence flags %+v", p)
		}
	}
}

func TestLogChainProtocolWorkerAndCompactRoundTrip(t *testing.T) {
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	parser, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	event := `{"request_id":"private-root","attempt_id":"private-attempt","provider_request_id":"private-provider","stream_delivery":{"terminal_event_type":"response.failed","received_first_event":true,"received_first_content":false,"first_event_ms":0},"Authorization":"private-bearer","Cookie":"private-cookie","prompt":"private-prompt"}`
	entry, err := parser.parse(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, TimestampMS: 100000, Message: event})
	if err != nil || entry.Diagnostic == nil || entry.OneAPIIDHMAC == "" {
		t.Fatalf("worker event not parsed: %v", err)
	}
	r := LogChainRow{Type: 2, RequestID: "private-root", DiagnosticFacts: entry.Diagnostic}
	r.ProtocolFacts = logChainProtocolFactsFromDiagnostic(r.DiagnosticFacts)
	if r.ProtocolFacts == nil || r.ProtocolFacts.ProtocolResult != "failed" || r.ProtocolFacts.UpstreamRequestID != "private-provider" {
		t.Fatal("missing worker facts", r.ProtocolFacts)
	}
	logChainApplyFault(&r, logChainAttributeFaultWithEvidence(r, nil))
	pub, err := m.compactLogChainDiagnosis(r, nil, 100)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(pub)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"private-root", "private-attempt", "private-provider", "private-bearer", "private-cookie", "private-prompt"} {
		if strings.Contains(string(b), forbidden) {
			t.Fatal("private source value persisted")
		}
	}
	var decoded logChainSavedDiagnosis
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatal(err)
	}
	page := LogChainRow{Type: 2, RequestID: "private-root"}
	applyLogChainSavedDiagnosis(&page, decoded)
	p := page.ProtocolFacts
	if p == nil || p.ProtocolResult != "failed" || p.TerminalEventType != "response.failed" || p.UpstreamRequestID != "" ||
		p.ReceivedFirstEvent == nil || !*p.ReceivedFirstEvent || p.ReceivedFirstContent == nil || *p.ReceivedFirstContent || p.FirstEventMS == nil || *p.FirstEventMS != 0 {
		t.Fatal("compact page lost explicit protocol evidence", p)
	}
	// The same terminal event cannot also report that the attempt saw no event.
	contradictory := strings.Replace(event, `"received_first_event":true`, `"received_first_event":false`, 1)
	entry, err = parser.parse(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, TimestampMS: 100000, Message: contradictory})
	if err != nil || entry.Diagnostic == nil {
		t.Fatal("conflict fixture did not parse", err)
	}
	r = LogChainRow{Type: 2, RequestID: "private-root", DiagnosticFacts: entry.Diagnostic}
	verdict := logChainAttributeFaultWithEvidence(r, nil)
	if verdict.Diagnosis == nil || !verdict.Diagnosis.Conflict || verdict.Diagnosis.CauseKnown || verdict.Unified == nil || verdict.Unified.GovernanceEligible {
		t.Fatal("terminal error event attributed despite an explicit negative first-event observation")
	}
}

func TestLogChainProtocolMalformedWorkerEventRetainsOnlyFailureReference(t *testing.T) {
	parser := newCloudWatchParserForTest(t, false)
	parser.customerDiagnostics = true
	input := cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, TimestampMS: 100000, LogStream: "worker", EventID: "event-1",
		Message: `{"request_id":"unit-request","stream_delivery":{"terminal_event_type":"response.failed"},"prompt":"private-malformed"`}
	batch := cloudWatchEvidenceBatch{Source: input.Source}
	parser.appendEvidence(&batch, input)
	if batch.ParseFailed != 1 || len(batch.Evidence) != 0 || len(batch.Failures) != 1 || batch.Failures[0].EventRef == "" || batch.Failures[0].ParserVersion != "customer-worker_newapi-v4" || batch.Failures[0].Format != "json_object" || batch.Failures[0].MessageBytes != len(input.Message) {
		t.Fatalf("malformed input failed to produce a bounded failure reference: %+v", batch.Failures)
	}
	b, err := json.Marshal(batch)
	if err != nil || strings.Contains(string(b), "private-malformed") {
		t.Fatal("unparsed worker payload was retained")
	}
	redacted := logChainDiagnosticSafeText("token=private-token session_id=private-session Authorization: Bearer private-header", 512)
	if strings.Contains(redacted, "private-") {
		t.Fatal("credential remained in diagnostic text")
	}
}

func TestLogChainProtocolOnlyProjectsBoundUpstreamError(t *testing.T) {
	p := protocolRow(t, `{"attempt_id":"one","error_source":"upstream","stream_status":{"response_status":"failed"},"error":{"status":502,"code":"stream_reset","type":"server_error","message":"upstream reset"}}`).ProtocolFacts
	if p == nil || !p.UpstreamErrorRecorded || p.UpstreamErrorCode != "stream_reset" || p.UpstreamErrorType != "server_error" || p.UpstreamHTTPStatus != "" {
		t.Fatalf("bound error metadata lost or became an HTTP response: %+v", p)
	}
	for _, tc := range []struct {
		other                             string
		attemptConflict, identityConflict bool
	}{
		{`{"error_source":"upstream","error":{"code":"stream_reset"}}`, false, false},
		{`{"attempt_id":"one","error_source":"platform","error":{"code":"stream_reset"}}`, false, false},
		{`{"attempt_id":"one","error_source":"upstream","error":{"attempt_id":"two","code":"stream_reset"}}`, true, false},
		{`{"attempt_id":"one","upstream_request_id":"root-1","error_source":"upstream","error":{"code":"stream_reset"}}`, false, true},
	} {
		p := protocolRow(t, tc.other).ProtocolFacts
		if p == nil {
			if tc.attemptConflict || tc.identityConflict {
				t.Fatal("conflict flags absent")
			}
			continue
		}
		if p.UpstreamErrorRecorded || p.UpstreamErrorCode != "" || p.AttemptConflict != tc.attemptConflict || p.IdentityConflict != tc.identityConflict {
			t.Fatalf("incorrect attempt/identity evidence: %+v", p)
		}
	}
}

func TestLogChainProtocolProviderHTTPAndPayloadStatus(t *testing.T) {
	for _, tc := range []struct {
		name, httpField, httpValue, variant string
		status                              int
		eligible                            bool
	}{
		{"headers 200", `"upstream_http_status":200,`, "200", "response_failed", 200, false},
		{"headers missing", "", "", "response_failed", 0, false},
		{"upstream HTTP 502", `"upstream_http_status":502,`, "502", "gateway", 502, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := protocolRow(t, `{`+tc.httpField+`"attempt_id":"attempt-one","error_source":"upstream","stream_status":{"response_status":"failed","end_reason":"eof"},"error":{"status":502,"code":"stream_reset"}}`)
			r.ID, r.ChannelID, r.CreatedAt = 11, 7, 120
			r.AnomalyTags = logChainAnomalyTags(r, 1)
			fault := logChainAttributeFaultWithEvidence(r, r.AnomalyTags)
			logChainApplyFault(&r, fault)
			p, d, e := r.ProtocolFacts, r.Diagnosis, r.FaultEvidence
			if !hasProtocolTag(r.AnomalyTags, anomalyResponseFailed) || p.ProtocolResult != "failed" || p.UpstreamHTTPStatus != tc.httpValue || p.UpstreamErrorStatus != 502 {
				t.Fatalf("protocol: %+v tags=%v", p, r.AnomalyTags)
			}
			if d == nil || e == nil || d.UpstreamStatus != tc.status || e.UpstreamStatus != tc.status || d.Variant != tc.variant || e.Variant != tc.variant || e.GovernanceEligible != tc.eligible || d.CauseKnown != tc.eligible {
				t.Fatalf("diagnosis=%+v evidence=%+v", d, e)
			}
			projection := newGGErrorProjection([]CapacityUserMinuteSample{{BucketTs: 120, ChannelID: 7, Anomaly: 1}})
			projection.observe(r, fault)
			reasons := projection.reasons[ggMinuteKey{ggMetricKey{"", "", 7}, 120}]
			if len(reasons) != 1 {
				t.Fatal("missing governance evidence", reasons)
			}
			for _, reason := range reasons {
				if reason.Count != 1 || reason.Attributed != tc.eligible || reason.Pending == tc.eligible || reason.Status != tc.status || reason.Variant != tc.variant {
					t.Fatalf("governance: %+v", reason)
				}
				t.Logf("provider HTTP=%q; payload=502; protocol=%s; variant=%s; attributed=%t pending=%t", p.UpstreamHTTPStatus, p.ProtocolResult, reason.Variant, reason.Attributed, reason.Pending)
			}
		})
	}
}

func TestLogChainProtocolFilteredRetryKeepsRootIngressSeparate(t *testing.T) {
	m := newTestMonitor(t)
	defer m.Close()
	enableTestNginxEvidence(t, m)
	m.cfg.NginxEvidenceMode = "verified"
	failed := protocolRow(t, `{"attempt_id":"failure","cancel_source":"platform","stream_status":{"response_status":"failed"}}`)
	later := protocolRow(t, `{"attempt_id":"retry","stream_status":{"response_status":"completed"}}`)
	failed.ID, failed.ChannelID, failed.CreatedAt = 1, 11, 112
	failed.AnomalyTags = logChainAnomalyTags(failed, 20)
	later.ID, later.ChannelID, later.CreatedAt = 2, 12, 112
	event := NginxRequestEvidence{EventID: "successful-root", EventMS: 112000, Status: 200, UpstreamStatus: 200, UpstreamAttempts: 1,
		OneAPIIDHMAC: nginxEvidenceIDHMAC(m.cfg.NginxEvidenceHMACKey, "oneapi-request-id", failed.RequestID), HMACKeyID: m.cfg.NginxEvidenceHMACKeyID}
	if err := m.nginxEvidenceDB.Create(&event).Error; err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{200, 499, 502, 504} {
		if err := m.nginxEvidenceDB.Model(&NginxRequestEvidence{}).Where("event_id = ?", event.EventID).Update("status", status).Error; err != nil {
			t.Fatal(err)
		}
		for _, rows := range [][]LogChainRow{{failed, later}, {failed}} {
			if err := m.attachNginxEvidence(context.Background(), rows); err != nil {
				t.Fatal(err)
			}
			logChainRefreshFaults(rows)
			p := rows[0].ProtocolFacts
			if p.ProtocolResult != "failed" || p.EdgeHTTPStatus != "" || p.NewAPIHTTPStatus != "" || p.UpstreamHTTPStatus != "" ||
				p.RootEdgeHTTPStatus != strconv.Itoa(status) || p.RootNewAPIHTTPStatus != "200" || rows[0].EdgeEvidence != nil || rows[0].EdgeEvidenceVerified ||
				rows[0].FaultEvidence.Variant != "response_failed" || rows[0].FaultEvidence.GovernanceEligible {
				t.Fatalf("visible rows=%d mixed different retry and root observations: %+v", len(rows), p)
			}
		}
	}
}

func TestLogChainProtocolNginx499RequiresExplicitAttempt(t *testing.T) {
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	row := protocolRow(t, `{"attempt_id":"first","cancel_source":"platform","stream_status":{"response_status":"failed"}}`)
	row.UserID, row.ChannelID, row.ID = 7, 11, 1
	code := 499
	for _, tc := range []struct {
		name, attempt string
		user          int64
		root, bound   bool
		variant       string
	}{
		{"root only", "", 7, true, false, "response_failed"},
		{"other attempt", "second", 7, true, false, "response_failed"},
		{"other root customer", "", 9, false, false, "response_failed"},
		{"exact attempt", "first", 7, true, true, "evidence_gap"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := cloudWatchStructuredEvidence{Source: cwSourceWorkerNginx, Kind: cwEvidenceNginxAccess, EventMS: 112000, EventRef: "fixture-edge", Status: &code, UpstreamStatuses: []int{200},
				HMACKeyID: m.cfg.CloudWatchEvidenceHMACKeyID, EvidenceLevel: "exact", OneAPIIDHMAC: m.investigationDigest("oneapi-request-id", row.RequestID), UserID: &tc.user}
			if tc.attempt != "" {
				e.Diagnostic = logChainParseDiagnosticAcquisitionFacts("", `{"attempt_id":"`+tc.attempt+`","attempt_channel_id":"11"}`, "cloudwatch:nginx", 112)
			}
			task := logChainInvestigationResult{Requests: []LogChainRow{row}, Evidence: []logChainCloudWatchEvidence{{Source: e.Source, Evidence: []cloudWatchStructuredEvidence{e}}}, SourceStatus: []logChainCloudWatchSourceStatus{{Source: e.Source, Status: "found"}}}
			m.rediagnoseInvestigationRequests(&task)
			got := task.Requests[0]
			if (got.ProtocolFacts.RootEdgeHTTPStatus == "499") != tc.root || (got.ProtocolFacts.EdgeHTTPStatus == "499") != tc.bound || (got.RootEdgeEvidence != nil) != tc.root || (got.EdgeEvidence != nil) != tc.bound || got.EdgeEvidenceVerified != tc.bound ||
				got.diagnosticBoundRefs[e.EventRef] != tc.bound || got.FaultEvidence.Variant != tc.variant || got.FaultEvidence.GovernanceEligible {
				t.Fatalf("root=%+v attempt=%+v verdict=%+v", got.RootEdgeEvidence, got.EdgeEvidence, got.FaultEvidence)
			}
		})
	}
}
