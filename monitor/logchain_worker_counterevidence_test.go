package monitor

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestLogChainWorkerMixedEvidencePublication(t *testing.T) {
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	enableInvestigationAudit(t, m)
	if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
		t.Fatal(err)
	}
	parser, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	const root = "202612060900101234567898268d9d6qStage"
	const raw = `{"attempt_id":"try-1","retry_attempt":1,"stream_status":{"end_reason":"eof"}}`
	const attempt = `"attempt_id":"try-1","channel_id":7,"retry_attempt":1,`
	event := func(ref, fields string) cloudWatchStructuredEvidence {
		t.Helper()
		msg := "[ERR] 2026/12/06 - 09:00:00 | " + root + " | relay error {" + fields + "}"
		e, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: ref, TimestampMS: 110000, Message: msg})
		if err != nil || e.EventRef == "" || e.Diagnostic == nil {
			t.Fatal("invalid fixture event", ref, err)
		}
		return e
	}
	original := event("original", attempt+`"error_source":"upstream","failure_stage":"await_response_headers","received_response_headers":false,"transport_error":"response_header_timeout"`)
	owner := event("platform", attempt+`"error_source":"platform"`)
	headers := event("response", attempt+`"received_response_headers":true`)
	agree := event("agrees", attempt+`"error_source":"upstream"`)
	provider := event("provider", attempt+`"error_source":"provider"`)
	relay := event("relay", attempt+`"error_source":"relay"`)
	neutral := event("neutral", `"attempt_id":"try-1"`)
	sibling := event("retry", `"attempt_id":"try-2","channel_id":8,"retry_attempt":2,"error_source":"platform"`)
	entries, _ := logChainWorkerFullPolicyFixture()
	entries[0] = `{"attempt":1,"channel_id":7,"attempt_id":"try-1"}`
	platformChild := `{"attempt":1,"channel_id":7,"attempt_id":"try-1","error_source":"platform"}`
	policy := func(ref string, children []string) cloudWatchStructuredEvidence {
		return event(ref, `"admin_info":{"request_policy":[`+strings.Join(children, ",")+"]}")
	}
	hidden := policy("hidden", append(slices.Clone(entries), platformChild))
	partial := policy("partial", slices.Insert(slices.Clone(entries), 1, platformChild))
	after32 := func(prefix string, tail ...cloudWatchStructuredEvidence) []cloudWatchStructuredEvidence {
		var batch []cloudWatchStructuredEvidence
		for i := 1; i <= 32; i++ {
			batch = append(batch, event(fmt.Sprintf("%s-neutral-%d", prefix, i), `"attempt_id":"try-1"`))
		}
		return append(batch, tail...)
	}
	for i, tc := range []struct {
		name  string
		batch []cloudWatchStructuredEvidence
		proof []string
	}{
		{"owner_then_cutoff", []cloudWatchStructuredEvidence{owner, hidden}, []string{owner.EventRef}},
		{"cutoff_then_owner", []cloudWatchStructuredEvidence{hidden, owner}, []string{owner.EventRef}},
		{"headers_then_cutoff", []cloudWatchStructuredEvidence{headers, hidden}, []string{headers.EventRef}},
		{"cutoff_then_headers", []cloudWatchStructuredEvidence{hidden, headers}, []string{headers.EventRef}},
		{"only_in_partial", []cloudWatchStructuredEvidence{partial}, nil},
		{"partial_and_agreement", []cloudWatchStructuredEvidence{partial, agree}, nil},
		{"agreement_and_partial", []cloudWatchStructuredEvidence{agree, partial}, nil},
		{"other_attempt", []cloudWatchStructuredEvidence{sibling, hidden}, nil},
		{"complete_events_disagree", []cloudWatchStructuredEvidence{provider, hidden, relay}, []string{provider.EventRef, relay.EventRef}},
		{"neutral_first", []cloudWatchStructuredEvidence{neutral, provider, hidden, relay}, []string{provider.EventRef, relay.EventRef}},
		{"neutral_last", []cloudWatchStructuredEvidence{relay, hidden, provider, neutral}, []string{provider.EventRef, relay.EventRef}},
		{"owner_at_33", after32("next-owner", owner), []string{owner.EventRef}},
		{"headers_at_33", after32("next-headers", headers), []string{headers.EventRef}},
		{"owner_at_33_with_cutoff", after32("mixed-owner", owner, hidden), []string{owner.EventRef}},
		{"headers_after_cutoff", after32("mixed-headers", hidden, headers), []string{headers.EventRef}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := func() LogChainRow {
				r := LogChainRow{ID: int64(i + 1), Type: 2, ChannelID: 7, RequestID: root, CreatedAt: 100, UseTime: 20, UseTimeKnown: true,
					DiagnosticFacts: logChainParseDiagnosticAcquisitionFacts("", raw, "logs", 100)}
				r.diagnosticInputHash = m.logChainDiagnosticInput(r, raw)
				return r
			}
			read := func() LogChainRow {
				t.Helper()
				rows := []LogChainRow{row()}
				if err := m.attachSavedLogChainDiagnoses(t.Context(), rows); err != nil {
					t.Fatal(err)
				}
				return rows[0]
			}
			oldBatch := []cloudWatchStructuredEvidence{original}
			largeBatch := len(tc.batch) > 32
			if largeBatch {
				oldBatch = after32("old", original)
			}
			first := workerRootFixtureTask(m, row(), oldBatch...)
			if len(first.Requests[0].diagnosticBoundRefs) != len(oldBatch) {
				t.Fatal("expected every fixture observation to bind before the evidence limit")
			}
			if err := m.saveLogChainDiagnoses(t.Context(), &first, 1); err != nil {
				t.Fatal(err)
			}
			old := read()
			if old.DiagnosticVersion == "" || old.Diagnosis == nil || !old.Diagnosis.CauseKnown || old.Diagnosis.ResponsibilityCode != string(RespUpstream) {
				t.Fatal("missing initial upstream verdict")
			}
			if largeBatch {
				var initial logChainDiagnosticPublication
				var saved logChainSavedDiagnosis
				if err := m.storeDB.Where("reference=?", m.logChainDiagnosticReference(old)).First(&initial).Error; err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal([]byte(initial.Body), &saved); err != nil || len(saved.EvidenceRefs) != 32 ||
					saved.verifiedWorkerOperandRef("error_source") != original.EventRef || saved.verifiedWorkerOperandRef("received_response_headers") != original.EventRef {
					t.Fatal("the only origin of the saved owner and header observation was lost at item 33", err)
				}
			}
			next := workerRootFixtureTask(m, old, tc.batch...)
			if largeBatch && len(next.Requests[0].diagnosticBoundRefs) != len(tc.batch) {
				t.Fatal("expected every refresh fixture event to bind")
			}
			revoke := len(tc.proof) > 0
			check := func(step string, r LogChainRow) {
				t.Helper()
				if r.Diagnosis == nil || r.FaultEvidence == nil || r.Diagnosis.CauseKnown == revoke || r.Diagnosis.Conflict != revoke {
					t.Fatal(step, "wrong conclusion")
				}
				if revoke && (r.Diagnosis.ResponsibilityCode != string(RespInsufficientEvidence) || r.FaultEvidence.GovernanceEligible) ||
					!revoke && r.Diagnosis.ResponsibilityCode != string(RespUpstream) {
					t.Fatal(step, "wrong responsibility")
				}
				t.Logf("%s version=%s known=%v conflict=%v owner=%s", step, r.DiagnosticVersion, r.Diagnosis.CauseKnown, r.Diagnosis.Conflict, r.Diagnosis.ResponsibilityCode)
			}
			check("before_save", next.Requests[0])
			if err := m.saveLogChainDiagnoses(t.Context(), &next, 2); err != nil {
				t.Fatal(err)
			}
			check("after_save", next.Requests[0])
			now := read()
			check("fresh_row", now)
			if (old.DiagnosticVersion != now.DiagnosticVersion) != revoke || now.DiagnosticVersion != next.Requests[0].DiagnosticVersion || now.DiagnosticConflict != revoke {
				t.Fatal("wrong publication version")
			}
			var record logChainDiagnosticPublication
			if err := m.storeDB.Where("reference=?", m.logChainDiagnosticReference(now)).First(&record).Error; err != nil {
				t.Fatal(err)
			}
			var saved logChainSavedDiagnosis
			if err := json.Unmarshal([]byte(record.Body), &saved); err != nil {
				t.Fatal(err)
			}
			expected := append(slices.Clone(tc.proof), original.EventRef)
			for _, ref := range expected {
				if !slices.Contains(saved.EvidenceRefs, ref) {
					t.Fatal("missing the actual evidence for the original verdict or its counterexample")
				}
			}
			if !largeBatch && len(saved.EvidenceRefs) != len(expected) || largeBatch && (len(saved.EvidenceRefs) > 32 || slices.Contains(saved.EvidenceRefs, hidden.EventRef)) {
				t.Fatal("the publication did not retain the evidence for its verdict")
			}
		})
	}
}
