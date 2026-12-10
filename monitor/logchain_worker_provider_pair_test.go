package monitor

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
)

func TestLogChainWorkerProviderPairWitnesses(t *testing.T) {
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	parser, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	const root = "202612060900101234567898268d9d6qStage"
	const raw = `{"attempt_id":"try-1","stream_status":{"end_reason":"eof"}}`
	sourceRow := func() LogChainRow {
		r := LogChainRow{ID: 1, RequestID: root, ChannelID: 7, Type: 2, CreatedAt: 100, UseTime: 20, UseTimeKnown: true,
			DiagnosticFacts: logChainParseDiagnosticAcquisitionFacts("", raw, "logs", 100)}
		r.diagnosticInputHash = m.logChainDiagnosticInput(r, raw)
		return r
	}
	event := func(ref, attempt, fields string) cloudWatchStructuredEvidence {
		t.Helper()
		msg := "[ERR] 2026/12/06 - 09:00:00 | " + root + ` | relay error {"attempt_id":"` + attempt + `"` + fields + "}"
		e, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: ref, TimestampMS: 110000, Message: msg})
		if err != nil || e.Diagnostic == nil || !validSHA256Hex(e.EventRef) {
			t.Fatal("invalid fixture", ref, err)
		}
		return e
	}
	const betaID = `,"provider_request_id":"fixture-provider-beta"`
	a := event("alpha", "try-1", `,"provider_request_id":"fixture-provider-alpha"`)
	b := event("beta", "try-1", betaID)
	timeout := event("timeout", "try-1", `,"failure_stage":"await_response_headers","transport_error":"response_header_timeout","error_source":"upstream"`)
	partial := event("partial", "try-1", `,"error_truncated":true`)
	var neutral []cloudWatchStructuredEvidence
	for i := 0; i < 32; i++ {
		neutral = append(neutral, event(fmt.Sprintf("neutral-%d", i), "try-1", ""))
	}
	for _, tc := range []struct {
		name                string
		events              []cloudWatchStructuredEvidence
		pair, known, padded bool
	}{
		{"small", []cloudWatchStructuredEvidence{a, b}, true, false, false},
		{"after_32", []cloudWatchStructuredEvidence{a, b}, true, false, true},
		{"after_32_reverse", []cloudWatchStructuredEvidence{b, a}, true, false, true},
		{"mixed", []cloudWatchStructuredEvidence{a, partial, b}, true, false, true},
		{"sibling", []cloudWatchStructuredEvidence{a, event("sibling", "try-2", betaID)}, false, true, true},
		{"another_namespace", []cloudWatchStructuredEvidence{a, event("relay", "try-1", `,"relay_request_id":"fixture-provider-beta"`)}, false, true, true},
		{"partial_beta", []cloudWatchStructuredEvidence{a, event("weak-beta", "try-1", betaID+`,"error_truncated":true`)}, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var batch []cloudWatchStructuredEvidence
			if tc.padded {
				batch = slices.Clone(neutral)
			}
			batch = append(batch, timeout)
			batch = append(batch, tc.events...)
			task := workerRootFixtureTask(m, sourceRow(), batch...)
			row := task.Requests[0]
			pair := row.peerWorkerProviderRefs()
			if (len(pair) > 0) != tc.pair || len(row.diagnosticProviderConflictRefs) != 0 ||
				row.Diagnosis == nil || row.FaultEvidence == nil || row.Diagnosis.CauseKnown != tc.known {
				t.Fatal("incorrect live provider comparison or verdict")
			}
			if tc.pair && (row.FaultEvidence.GovernanceEligible || !row.Diagnosis.Conflict || row.Diagnosis.ResponsibilityCode != string(RespInsufficientEvidence)) ||
				tc.known && row.Diagnosis.ResponsibilityCode != string(RespUpstream) {
				t.Fatal("incorrect provider responsibility")
			}
			p, err := m.compactLogChainDiagnosis(row, flattenInvestigationEvidence(task.Evidence), 1)
			if err != nil || len(p.EvidenceRefs) > 32 {
				t.Fatal("invalid compact publication", err)
			}
			if p.Conflict != tc.pair {
				t.Fatal("an incomplete or unrelated provider was accepted as publishable counterevidence")
			}
			if tc.pair && (!p.Conflict || !slices.Contains(p.EvidenceRefs, a.EventRef) || !slices.Contains(p.EvidenceRefs, b.EventRef) ||
				!slices.Contains(pair, a.EventRef) || !slices.Contains(pair, b.EventRef) || slices.Contains(p.EvidenceRefs, partial.EventRef)) {
				t.Fatal("the complete pair did not survive the reference limit")
			}
			body, err := json.Marshal(p)
			if err != nil || len(body) > 8192 {
				t.Fatal("publication exceeds storage budget", err)
			}
		})
	}
	t.Run("published_alpha_and_beta_after_32_other_counterexamples", func(t *testing.T) {
		enableInvestigationAudit(t, m)
		if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
			t.Fatal(err)
		}
		first := workerRootFixtureTask(m, sourceRow(), timeout, a)
		if err := m.saveLogChainDiagnoses(t.Context(), &first, 1); err != nil {
			t.Fatal(err)
		}
		loaded := []LogChainRow{sourceRow()}
		if err := m.attachSavedLogChainDiagnoses(t.Context(), loaded); err != nil || loaded[0].DiagnosticVersion == "" || !loaded[0].Diagnosis.CauseKnown {
			t.Fatal("expected the prior known publication", err)
		}
		weak := event("weak-beta", "try-1", betaID+`,"error_truncated":true`)
		for i, batch := range [][]cloudWatchStructuredEvidence{{a, weak}, {weak, a}} {
			control := workerRootFixtureTask(m, loaded[0], batch...)
			if err := m.saveLogChainDiagnoses(t.Context(), &control, int64(i+2)); err != nil {
				t.Fatal(err)
			}
			check := []LogChainRow{sourceRow()}
			if err := m.attachSavedLogChainDiagnoses(t.Context(), check); err != nil || check[0].DiagnosticConflict ||
				check[0].DiagnosticVersion != loaded[0].DiagnosticVersion || !check[0].Diagnosis.CauseKnown || check[0].Diagnosis.ResponsibilityCode != string(RespUpstream) {
				t.Fatal("a partial beta alone displaced the published alpha", err)
			}
		}
		var current []cloudWatchStructuredEvidence
		for i := 0; i < 32; i++ {
			current = append(current, event(fmt.Sprintf("opposite-owner-%d", i), "try-1", `,"error_source":"platform"`))
		}
		current = append(current, b, event("duplicate-beta", "try-1", betaID))
		next := workerRootFixtureTask(m, loaded[0], current...)
		r := next.Requests[0]
		if len(r.diagnosticBoundRefs) != len(current) || len(r.currentProviderCounterRefs()) != 1 || len(r.diagnosticProviderConflictRefs) != 2 {
			t.Fatal("expected exactly one bound counterexample for the prior provider")
		}
		if err := m.saveLogChainDiagnoses(t.Context(), &next, 4); err != nil {
			t.Fatal(err)
		}
		latest := []LogChainRow{sourceRow()}
		if err := m.attachSavedLogChainDiagnoses(t.Context(), latest); err != nil || !latest[0].DiagnosticConflict ||
			latest[0].Diagnosis.CauseKnown || latest[0].FaultEvidence.GovernanceEligible || latest[0].DiagnosticVersion == loaded[0].DiagnosticVersion {
			t.Fatal("the complete contradiction did not supersede the known publication", err)
		}
		var record logChainDiagnosticPublication
		if err := m.storeDB.Where("reference=?", m.logChainDiagnosticReference(latest[0])).First(&record).Error; err != nil {
			t.Fatal(err)
		}
		var saved logChainSavedDiagnosis
		if err := json.Unmarshal([]byte(record.Body), &saved); err != nil || len(saved.EvidenceRefs) != 32 ||
			!slices.Contains(saved.EvidenceRefs[:2], a.EventRef) || !slices.Contains(saved.EvidenceRefs[:2], b.EventRef) {
			t.Fatal("the original and new provider witnesses were displaced by other complete counterexamples", err)
		}
	})
}
