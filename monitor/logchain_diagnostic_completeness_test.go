package monitor

import (
	"encoding/json"
	"testing"
)

func diagnosticTestJSON(t *testing.T, value any) string {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestCustomerDiagnosticStructuredErrorAndTruncatedPayload(t *testing.T) {
	for _, truncated := range []bool{false, true} {
		// Synthetic parser boundary, not a promise that production records
		// these optional fields. Actual source formats have separate replays.
		event := map[string]any{
			"request_id": "example-root", "attempt_id": "example-root-attempt-2",
			"channel_id": 12, "error_source": "upstream_relay",
			"forward_path": "/v1/chat/completions", "provider_status": 400,
			"error": map[string]any{"code": "array_above_max_length", "message": "request failed", "param": "input[6].content"},
		}
		event["error_truncated"] = truncated
		facts := logChainParseDiagnosticAcquisitionFacts(diagnosticTestJSON(t, event), "", "cloudwatch:newapi", 100)
		if facts.value("attempt_id") != "example-root-attempt-2" || facts.value("forward_path") != "/v1/chat/completions" || (facts.value("error_truncated") == "true") != truncated {
			t.Fatal("existing structured error fields not adapted", facts)
		}
		row := LogChainRow{Type: 5, RequestID: "example-root", Content: "request failed", DiagnosticFacts: facts}
		logChainApplyFault(&row, logChainAttributeFaultWithEvidence(row, nil))
		if row.Diagnosis == nil || (truncated && row.Diagnosis.CauseKnown) || (!truncated && (!row.Diagnosis.CauseKnown || row.Fault != faultDownstream)) {
			t.Fatal("specific structured error lost or truncated evidence was upgraded", row.Diagnosis, row.Fault)
		}
		row.Diagnosis.Missing = []LogChainDiagnosticMissing{{Field: "connect_ms"}}
		evidence := cloudWatchStructuredEvidence{Source: cwSourceWorkerNewAPI, OneAPIIDHMAC: "ref", EvidenceLevel: "exact", Diagnostic: facts}
		logChainDiagnosticAcquisitionResult(&row, []cloudWatchStructuredEvidence{evidence}, []logChainCloudWatchSourceStatus{{Source: cwSourceWorkerNewAPI, Status: "found"}}, "ref", "", 1)
		want := "not_recorded_in_queried_evidence"
		if truncated {
			want = "source_payload_truncated"
		}
		if row.Diagnosis.Missing[0].SourceResults[cwSourceWorkerNewAPI] != want || (!truncated && !row.Diagnosis.CauseKnown) || (truncated && row.Diagnosis.CauseKnown) {
			t.Fatal("truncation evidence boundary changed unexpectedly", row.Diagnosis)
		}
	}
}

func TestCustomerDiagnosticMissingRequiresCompleteSource(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    logChainCloudWatchSourceStatus
		want string
	}{
		{"complete", logChainCloudWatchSourceStatus{Status: "found"}, "not_recorded_in_queried_evidence"},
		{"parse", logChainCloudWatchSourceStatus{Status: "found", ParseFailed: 1}, "source_parse_incomplete"},
		{"partial", logChainCloudWatchSourceStatus{Status: "found", Partial: true}, "source_query_incomplete"},
		{"truncated", logChainCloudWatchSourceStatus{Status: "found", Truncated: true}, "source_query_truncated"},
		{"unrun", logChainCloudWatchSourceStatus{Status: "skipped", Partial: true}, "source_query_incomplete"},
		{"timeout", logChainCloudWatchSourceStatus{Status: "timeout"}, "source_query_timeout"},
		{"timeout_prefix", logChainCloudWatchSourceStatus{Status: "timeout", Partial: true}, "source_query_timeout"},
		{"denied_prefix", logChainCloudWatchSourceStatus{Status: "access_denied", Partial: true}, "source_query_access_denied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound := logChainParseDiagnosticFacts("", `{"attempt_id":"try-a"}`, "logs", 100)
			r := LogChainRow{DiagnosticFacts: bound, Diagnosis: &LogChainDiagnosis{CauseKnown: true, Reason: "已确定原因", Missing: []LogChainDiagnosticMissing{{Field: "error_response"}}}}
			tc.s.Source = cwSourceWorkerNewAPI
			e := cloudWatchStructuredEvidence{Source: cwSourceWorkerNewAPI, EvidenceLevel: "exact", OneAPIIDHMAC: "ref", Diagnostic: bound}
			logChainDiagnosticAcquisitionResult(&r, []cloudWatchStructuredEvidence{e}, []logChainCloudWatchSourceStatus{tc.s}, "ref", "", 1)
			if got := r.Diagnosis.Missing[0]; got.Status != tc.want || got.SourceResults[cwSourceWorkerNewAPI] != tc.want {
				t.Fatalf("got %+v, want %s", got, tc.want)
			}
			if !r.Diagnosis.CauseKnown || r.Diagnosis.Reason != "已确定原因" {
				t.Fatal("unrelated failed parsing erased known cause")
			}
		})
	}
}

func TestCustomerDiagnosticMissingRequiresBoundAttempt(t *testing.T) {
	for _, tc := range []struct {
		name, attempt, key, want string
		at                       int64
		rows                     int
		partial                  bool
	}{
		{"same_attempt", "a", "key", "not_recorded_in_queried_evidence", 100000, 1, false},
		{"other_attempt_without_field", "b", "key", "identity_or_attempt_not_proven", 100000, 1, false},
		{"unbound_multiple_rows", "", "key", "identity_or_attempt_not_proven", 100000, 2, false},
		{"same_root_time_single_row_is_not_attempt_proof", "", "key", "identity_or_attempt_not_proven", 100000, 1, false},
		{"unbound_outside_time", "", "key", "identity_or_attempt_not_proven", 90000, 1, false},
		{"wrong_key", "a", "old-key", "identity_or_attempt_not_proven", 100000, 1, false},
		{"partial_other_attempt", "b", "key", "source_query_incomplete", 100000, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := LogChainRow{RequestID: "root", CreatedAt: 100, DiagnosticFacts: logChainParseDiagnosticFacts("", `{"attempt_id":"a"}`, "logs", 100),
				Diagnosis: &LogChainDiagnosis{CauseKnown: true, Reason: "已有具体原因", Missing: []LogChainDiagnosticMissing{{Field: "error_response"}}}}
			e := cloudWatchStructuredEvidence{Source: cwSourceWorkerNewAPI, OneAPIIDHMAC: "ref", HMACKeyID: tc.key, EvidenceLevel: "exact", EventMS: tc.at,
				Diagnostic: logChainParseDiagnosticFacts("", diagnosticTestJSON(t, map[string]string{"attempt_id": tc.attempt}), "cloudwatch:newapi", 100)}
			status := logChainCloudWatchSourceStatus{Source: cwSourceWorkerNewAPI, Status: "found", Partial: tc.partial}
			logChainDiagnosticAcquisitionResult(&row, []cloudWatchStructuredEvidence{e}, []logChainCloudWatchSourceStatus{status}, "ref", "key", tc.rows)
			if got := row.Diagnosis.Missing[0]; got.Status != tc.want || got.SourceResults[cwSourceWorkerNewAPI] != tc.want {
				t.Fatalf("got %+v, want %s", got, tc.want)
			}
			if !row.Diagnosis.CauseKnown || row.Diagnosis.Reason != "已有具体原因" {
				t.Fatal("identity gap erased the original known cause")
			}
		})
	}
}
