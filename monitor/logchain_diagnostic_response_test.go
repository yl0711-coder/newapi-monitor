package monitor

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"
)

func TestCustomerDiagnosticMultilineResponseRequiresUniqueAttemptEmission(t *testing.T) {
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	id := "20261112000000000000000000000000"
	row := LogChainRow{ID: 91, Type: 5, UserID: 900, ChannelID: 42, ModelName: "fixture-model", CreatedAt: 1794480372, RequestID: id, Content: "status_code=403, bad response status code 403", UpstreamStatusCode: 403}
	logChainApplyFault(&row, logChainAttributeFaultWithEvidence(row, nil))
	p, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	messages := []string{
		`bad response status code 403, body: <!doctype html>` + "\n" + `<html><head><title>Access denied | upstream.example used Cloudflare to restrict access | Cloudflare</title><script>secret=do-not-keep</script></head></html>`,
		`channel error (channel #42, status code: 403): status_code=403, bad response status code 403`,
		`record error log: userId=900, channelId=42, modelName=fixture-model, tokenName=private, content=status_code=403, bad response status code 403`,
	}
	var events []cloudWatchStructuredEvidence
	for i, message := range messages {
		e, err := p.parse(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: "event-" + strconv.Itoa(i), LogStream: "new-api/one-task", TimestampMS: row.CreatedAt*1000 + 539,
			Message: `[ERR] 2026/11/12 - 18:46:12 | ` + id + ` | ` + message})
		if err != nil || e.OneAPIIDHMAC != m.investigationDigest("oneapi-request-id", id) {
			t.Fatal("multiline event lost its real root identity", e, err)
		}
		e.EvidenceLevel = "exact"
		events = append(events, e)
	}
	encoded, _ := json.Marshal(events[0].Diagnostic)
	if strings.Contains(string(encoded), "do-not-keep") || strings.Contains(string(encoded), "<script>") {
		t.Fatal("HTML payload retained instead of bounded diagnostic operands")
	}
	run := func(input []cloudWatchStructuredEvidence, partial bool) LogChainRow {
		result := logChainInvestigationResult{Requests: []LogChainRow{row}, Evidence: []logChainCloudWatchEvidence{{Source: cwSourceWorkerNewAPI, Evidence: input}}, SourceStatus: []logChainCloudWatchSourceStatus{{Source: cwSourceWorkerNewAPI, Status: "found", Partial: partial}}}
		m.rediagnoseInvestigationRequests(&result)
		return result.Requests[0]
	}
	resolved := run(events, false)
	if resolved.Diagnosis == nil || resolved.Diagnosis.CauseKnown || resolved.DiagnosticFacts.value("response_binding") != "" {
		t.Fatal("coincident legacy emissions were bound without an attempt ID")
	}
	if resolved.DiagnosticFacts.value("attempt_id") != "" || resolved.DiagnosticFacts.hasUpstreamIdentity() {
		t.Fatal("source attempt/provider ID fabricated from an emission cluster")
	}
	// Preserve all root candidates and successful stream evidence. They are
	// context, not a second error response or permission to overwrite failure.
	success := row
	success.ID, success.Type, success.ChannelID, success.CreatedAt = 92, 2, 195, row.CreatedAt+1
	success.Content, success.UpstreamStatusCode, success.DiagnosticFacts, success.Diagnosis = "", 0, nil, nil
	done, err := p.parse(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: "done", LogStream: "new-api/one-task", TimestampMS: success.CreatedAt * 1000,
		Message: `[SYS] 2026/11/12 - 18:46:13 | ` + id + ` | stream ended: reason=done end_error="", received=10`})
	if err != nil {
		t.Fatal(err)
	}
	done.EvidenceLevel = "exact"
	mixed := logChainInvestigationResult{Requests: []LogChainRow{row, success}, Evidence: []logChainCloudWatchEvidence{{Source: cwSourceWorkerNewAPI, Evidence: append(append([]cloudWatchStructuredEvidence(nil), events...), done)}}, SourceStatus: []logChainCloudWatchSourceStatus{{Source: cwSourceWorkerNewAPI, Status: "found"}}}
	m.rediagnoseInvestigationRequests(&mixed)
	if len(mixed.Requests) != 2 || len(mixed.Evidence[0].Evidence) != 4 || mixed.Requests[0].Diagnosis.CauseKnown || mixed.Requests[1].DiagnosticFacts.value("error_response") != "" {
		t.Fatal("retry replaced or contaminated failed attempt", mixed.Requests)
	}
	peer := row
	peer.ID = 93
	ambiguous := mixed
	ambiguous.Requests = []LogChainRow{row, peer, success}
	m.rediagnoseInvestigationRequests(&ambiguous)
	if ambiguous.Requests[0].Diagnosis.CauseKnown || ambiguous.Requests[1].Diagnosis.CauseKnown {
		t.Fatal("same-channel attempts without identity were forced unique")
	}
	for _, scenario := range []string{"partial", "missing_record", "another_stream", "another_time", "another_channel", "another_body"} {
		t.Run(scenario, func(t *testing.T) {
			copy := append([]cloudWatchStructuredEvidence(nil), events...)
			switch scenario {
			case "missing_record":
				copy = copy[:2]
			case "another_stream":
				copy[2].StreamRef = "different-stream"
			case "another_time":
				copy[2].EventMS++
			case "another_channel":
				copy[1].Diagnostic = logChainCloneDiagnosticFacts(copy[1].Diagnostic)
				copy[1].Diagnostic.Fields["attempt_channel_id"] = LogChainDiagnosticField{Value: "43", Scope: "request"}
			case "another_body":
				other := copy[0]
				other.EventRef = "another-response"
				copy = append(copy, other)
			}
			if got := run(copy, scenario == "partial"); got.Diagnosis.CauseKnown {
				t.Fatal("unproven attempt acquired a concrete diagnosis", got.Diagnosis)
			}
		})
	}
	row.DiagnosticFacts = logChainParseDiagnosticFacts(row.Content, `{"attempt_id":"attempt-1"}`, "logs", row.CreatedAt)
	events[0].Diagnostic.put("attempt_id", "attempt-1", "newapi", row.CreatedAt, "request")
	proven := run(events, false)
	if proven.Diagnosis == nil || !proven.Diagnosis.CauseKnown || proven.Diagnosis.RuleID != "LC-EVIDENCE-CF-ACCESS-v1" {
		t.Fatal("exact attempt-bound response lost its independently recorded cause", proven.Diagnosis)
	}
	if investigationNeedsCloudFront(logChainInvestigationInput{}, []LogChainRow{row}) || !investigationNeedsCloudFront(logChainInvestigationInput{CloudFrontRequestID: "explicit"}, []LogChainRow{row}) {
		t.Fatal("source selection ignored minimum evidence or explicit edge request")
	}
}

func TestDiagnosticNormalDoneIsNotAnErrorResponse(t *testing.T) {
	for _, text := range []string{`stream ended: reason=done end_error="", received=1`, `[SYS] 2026/11/12 - 18:46:13 | 20261112000000000000000000000000 | stream ended: reason=done end_error="", received=1`} {
		if got := logChainDiagnosticAttemptError(LogChainDiagnosticError{Message: text}); got != "" {
			t.Fatalf("normal done counted as error: %q", got)
		}
	}
	if got := logChainDiagnosticAttemptError(LogChainDiagnosticError{Message: `stream ended: reason=timeout end_error="upstream timeout", received=1`}); got != "upstream timeout" {
		t.Fatal("real stream error lost", got)
	}
}

func TestCustomerDiagnosticDirectUpstreamStatusIsAttemptScoped(t *testing.T) {
	field := func(value string) LogChainDiagnosticField {
		return LogChainDiagnosticField{Value: value, Source: "cloudwatch:newapi", ObservedAt: 100, Scope: "request"}
	}
	for _, tc := range []struct {
		status int
		want   string
		code   string
	}{
		{502, "上游服务不可用", ""}, {503, "上游服务", ""}, {504, "上游响应超时", ""},
		{524, "上游响应超时", ""}, {429, "上游并发", "rate_limit_exceeded"}, {402, "余额", "insufficient_account_balance"}, {500, "上游内部错误", ""},
	} {
		r := LogChainRow{Type: 5, ChannelID: 97, UpstreamStatusCode: tc.status, RequestID: "platform-req"}
		r.DiagnosticFacts = &LogChainDiagnosticFacts{Fields: map[string]LogChainDiagnosticField{
			"attempt_id":         field("attempt-a"),
			"attempt_channel_id": field("97"),
			"error_source":       field("upstream"),
			"response_status":    field(strconv.Itoa(tc.status)),
		}}
		if tc.code != "" {
			r.DiagnosticFacts.Fields["error_code"] = field(tc.code)
		}
		d := logChainDiagnose(r)
		if d == nil || !d.CauseKnown || d.RuleID != logChainUnifiedDirectRuleID || d.Version != logChainUnifiedRuleVersion || d.Responsibility != "上游侧" || !strings.Contains(d.Reason, tc.want) {
			t.Fatalf("status %d was not directly classified: %+v", tc.status, d)
		}
		if len(d.Missing) != 1 || d.Missing[0].Field != "error_response" || !strings.Contains(d.Missing[0].Reason, "具体响应正文未记录") {
			t.Fatalf("status %d did not retain missing response body: %+v", tc.status, d.Missing)
		}
	}
	wrongChannel := LogChainRow{Type: 5, ChannelID: 195, UpstreamStatusCode: 502, DiagnosticFacts: &LogChainDiagnosticFacts{Fields: map[string]LogChainDiagnosticField{
		"attempt_id": field("attempt-a"), "attempt_channel_id": field("97"), "error_source": field("upstream"), "response_status": field("502"),
	}}}
	if d := logChainDiagnose(wrongChannel); d != nil && d.CauseKnown {
		t.Fatal("evidence from channel 97 crossed into channel 195")
	}
	platform := wrongChannel
	platform.ChannelID = 97
	platform.DiagnosticFacts = &LogChainDiagnosticFacts{Fields: map[string]LogChainDiagnosticField{
		"attempt_id": field("attempt-a"), "attempt_channel_id": field("97"), "error_source": field("platform"), "response_status": field("502"),
	}}
	if d := logChainDiagnose(platform); d != nil && d.CauseKnown {
		t.Fatal("platform status was classified as upstream")
	}
}

func TestDiagnosticJSONResponseKeepsOnlyErrorOperands(t *testing.T) {
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	p, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	root := "20261112000000000000000000000000"
	for _, status := range []int{402, 403, 429, 500, 502, 503, 504, 524} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			message := `[ERR] 2026/11/12 - 18:46:12 | ` + root + ` | bad response status code ` + strconv.Itoa(status) + `, body: {"error":{"code":"fixture_error","type":"upstream_error","message":"account refused","param":"model"},"api_key":"never-retain-this-secret","prompt":"never-retain-this-prompt"}`
			e, err := p.parse(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: "json", LogStream: "new-api/task", TimestampMS: 1794480372539, Message: message})
			if err != nil {
				t.Fatal(err)
			}
			if e.Diagnostic == nil || e.Diagnostic.value("diagnostic_log_role") != "upstream_response" || e.Diagnostic.value("response_status") != strconv.Itoa(status) || e.Diagnostic.value("error_response") == "" {
				t.Fatal("JSON response fields unavailable", e.Diagnostic)
			}
			data, _ := json.Marshal(e.Diagnostic)
			if strings.Contains(string(data), "never-retain") {
				t.Fatal("unallowlisted response content retained")
			}
			found := false
			for _, er := range e.Diagnostic.Errors {
				found = found || er.Code == "fixture_error" && er.Type == "upstream_error" && er.Param == "model" && er.Status == status
			}
			if !found {
				t.Fatal("error object operands lost", e.Diagnostic.Errors)
			}
		})
	}
}

// Reuse the bounded actual 403 lookup. Reparse its retained application messages
// with original timestamp/stream equality, including the formerly unparsed root
// prefix; no production lookup or additional response body is needed.
func TestCustomerDiagnosticRetained403ResponseReplay(t *testing.T) {
	file := os.Getenv("CUSTOMER_403_CAPTURE")
	if file == "" {
		t.Skip("bounded retained 403 capture not supplied")
	}
	b, err := os.ReadFile(file)
	if err != nil || len(b) > 1<<20 {
		t.Fatal(err)
	}
	var capture struct {
		Result logChainInvestigationResult `json:"result"`
	}
	if err := json.Unmarshal(b, &capture); err != nil || len(capture.Result.Requests) != 1 {
		t.Fatal("invalid retained result", err)
	}
	result := capture.Result
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	row := result.Requests[0]
	p, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	var replay []cloudWatchStructuredEvidence
	for _, group := range result.Evidence {
		if group.Source != cwSourceWorkerNewAPI {
			continue
		}
		for _, e := range group.Evidence {
			if e.Diagnostic == nil || len(e.Diagnostic.Errors) == 0 {
				continue
			}
			message := e.Diagnostic.Errors[0].Message
			if !strings.HasPrefix(message, "[ERR]") {
				// Existing exact wrapper evidence has already had its log header
				// stripped by the old parser. Its source binding is preserved.
				if e.EvidenceLevel != "exact" || e.OneAPIIDHMAC == "" {
					t.Fatal("wrapper has no original source binding")
				}
				message = `[ERR] 2026/11/12 - 18:46:12 | ` + row.RequestID + ` | ` + message
			}
			next, err := p.parse(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: e.EventRef, LogStream: e.StreamRef, TimestampMS: e.EventMS, Message: message})
			if err != nil {
				t.Fatal(err)
			}
			next.EvidenceLevel = "exact"
			replay = append(replay, next)
		}
	}
	result.Evidence = []logChainCloudWatchEvidence{{Source: cwSourceWorkerNewAPI, Evidence: replay}}
	m.rediagnoseInvestigationRequests(&result)
	got := result.Requests[0]
	if len(replay) != 3 || got.Diagnosis == nil || got.Diagnosis.CauseKnown {
		t.Fatal("legacy response without an attempt ID supplied a cause", got.Diagnosis)
	}
	if err := m.saveLogChainDiagnoses(context.Background(), &result, 1); err != nil {
		t.Fatal("recorded cause cannot be persisted", err)
	}
	t.Logf("retained_log_id=%d application_error_events=%d rule=%s cause_known=%v responsibility=%s", row.ID, len(replay), got.Diagnosis.RuleID, got.Diagnosis.CauseKnown, got.Diagnosis.Responsibility)
}
