package monitor

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

func TestLogChainWorkerPolicyEnvelope(t *testing.T) {
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	parser, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	const root = "202612060900101234567898268d9d6qStage"
	const entries = `"admin_info":{"request_policy":[{"attempt":1,"channel_id":7,"attempt_id":"try-1","provider_request_id":"provider-child","error_source":"upstream","failure_stage":"await_response_headers","transport_error":"upstream_timeout"},{"attempt":2,"channel_id":8,"attempt_id":"try-2","cancel_source":"client"}]}`
	platform, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: "counter-owner", TimestampMS: 101000,
		Message: "[ERR] 2026/12/06 - 09:00:00 | " + root + ` | relay end {"attempt_id":"try-1","error_source":"platform"}`})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, envelope                           string
		identityConflict, partial, truncateChild bool
	}{
		{name: "same_id_conflicting_provider", envelope: `"attempt_id":"try-1","provider_request_id":"provider-envelope"`, identityConflict: true},
		{name: "same_id_matching_provider", envelope: `"attempt_id":"try-1","provider_request_id":"provider-child"`},
		{name: "sibling_envelope", envelope: `"attempt_id":"try-2","provider_request_id":"provider-envelope","cancel_source":"client"`},
		{name: "no_envelope_identity", envelope: `"provider_request_id":"provider-envelope"`},
		{name: "sibling_body_truncated", envelope: `"attempt_id":"try-2","error_truncated":true`},
		{name: "unidentified_body_truncated", envelope: `"error_truncated":true`},
		{name: "current_body_truncated", envelope: `"attempt_id":"try-1","error_truncated":true`, partial: true},
		{name: "selected_body_truncated", envelope: `"attempt_id":"try-1","error_truncated":false`, partial: true, truncateChild: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := LogChainRow{ID: 1, Type: 2, ChannelID: 7, RequestID: root, CreatedAt: 100,
				DiagnosticFacts: logChainParseDiagnosticAcquisitionFacts("", `{"attempt_id":"try-1"}`, "logs", 100)}
			policy := entries
			if tc.truncateChild {
				policy = strings.Replace(entries, `"attempt_id":"try-1"`, `"attempt_id":"try-1","error_truncated":true`, 1)
			}
			body := "[ERR] 2026/12/06 - 09:00:00 | " + root + " | relay error {" + tc.envelope + "," + policy + "}"
			e, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: "fixture-event", TimestampMS: 100000, Message: body})
			if err != nil {
				t.Fatal(err)
			}
			task := workerRootFixtureTask(m, r, e)
			got := task.Requests[0]
			d, u := got.Diagnosis, got.FaultEvidence
			known := !tc.identityConflict && !tc.partial
			if !got.diagnosticBoundRefs[e.EventRef] || d == nil || u == nil || d.Conflict == known ||
				d.CauseKnown != known || u.GovernanceEligible != known || got.DiagnosticFacts.incompleteWorkerObservation() != tc.partial {
				t.Fatalf("bound=%v diagnosis=%+v evidence=%+v", got.diagnosticBoundRefs[e.EventRef], d, u)
			}
			if !known {
				if d.ResponsibilityCode != string(RespInsufficientEvidence) || got.DiagnosticFacts.identityConflict() != tc.identityConflict {
					t.Fatal("conflicting envelope and child identities did not block attribution")
				}
			} else if d.Variant != "response_header_timeout" || d.ResponsibilityCode != string(RespUpstream) || got.DiagnosticFacts.value("model_provider_request_id") != "provider-child" {
				t.Fatal("sibling envelope affected selected attempt")
			}
			if (len(got.diagnosticObservedProviders) > 0) != known {
				t.Fatal("provider operand completeness disagrees with the selected attempt")
			}
			if !tc.identityConflict {
				got.Diagnosis.Missing = []LogChainDiagnosticMissing{{Field: "connect_ms"}}
				logChainDiagnosticAcquisitionResult(&got, flattenInvestigationEvidence(task.Evidence), task.SourceStatus, e.OneAPIIDHMAC, e.HMACKeyID, 1)
				gap := got.Diagnosis.Missing[0].SourceResults[cwSourceWorkerNewAPI]
				if tc.partial && gap != "source_payload_truncated" || !tc.partial && gap != "not_recorded_in_queried_evidence" {
					t.Fatalf("wrong selected-attempt missing-field status: %s", gap)
				}
				pair := workerRootFixtureTask(m, r, e, platform)
				refs := logChainCompleteWorkerCounterRefs(pair.Requests[0], flattenInvestigationEvidence(pair.Evidence))
				if refs[e.EventRef] != known || refs[platform.EventRef] != known {
					t.Fatal("counterevidence considered the wrong attempt's body truncation")
				}
			}
			if tc.name == "sibling_body_truncated" {
				e.Diagnostic = logChainCloneDiagnosticFacts(e.Diagnostic)
				e.Diagnostic.ParseFailed, e.Diagnostic.Truncated, e.Diagnostic.RequestIDsTruncated = true, true, true
				selected := logChainBoundAttemptObservation(r, e)
				if selected == nil || !selected.ParseFailed || !selected.Truncated || !selected.RequestIDsTruncated {
					t.Fatal("selected attempt lost the global record completeness flags")
				}
			}
		})
	}
}

func logChainWorkerFullPolicyFixture() ([]string, string) {
	const first = `{"attempt":1,"channel_id":7,"attempt_id":"try-1","provider_request_id":"provider-first","error_source":"upstream","failure_stage":"await_response_headers","transport_error":"upstream_timeout"}`
	const conflict = `{"attempt":1,"channel_id":7,"attempt_id":"try-1","provider_request_id":"provider-second"}`
	complete := []string{first}
	for ordinal := 2; ordinal <= 32; ordinal++ {
		complete = append(complete, fmt.Sprintf(`{"attempt":%d,"channel_id":8,"attempt_id":"sibling-%d"}`, ordinal, ordinal))
	}
	return complete, conflict
}

func TestLogChainWorkerPolicyTruncation(t *testing.T) {
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	parser, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	const root = "202612060900101234567898268d9d6qStage"
	complete, conflict := logChainWorkerFullPolicyFixture()
	for _, envelope := range []struct{ name, fields string }{
		{"root_policy", ""}, {"sibling_policy", `"attempt_id":"sibling-2","cancel_source":"client",`},
		{"current_policy", `"attempt_id":"try-1",`},
	} {
		for _, tc := range []struct {
			name            string
			entries         []string
			conflictVisible bool
		}{
			{"complete_at_32", complete, false},
			{"conflict_at_2", slices.Insert(slices.Clone(complete), 1, conflict), true},
			{"conflict_at_33", append(slices.Clone(complete), conflict), false},
		} {
			t.Run(envelope.name+"/"+tc.name, func(t *testing.T) {
				r := LogChainRow{ID: 1, Type: 2, ChannelID: 7, RequestID: root, CreatedAt: 100,
					DiagnosticFacts: logChainParseDiagnosticAcquisitionFacts("", `{"attempt_id":"try-1"}`, "logs", 100)}
				body := "[ERR] 2026/12/06 - 09:00:00 | " + root + " | relay error {" + envelope.fields +
					`"admin_info":{"request_policy":[` + strings.Join(tc.entries, ",") + "]}}"
				event, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: "fixture-policy", TimestampMS: 100000, Message: body})
				if err != nil || event.Diagnostic == nil || len(event.Diagnostic.Attempts) != 32 {
					t.Fatal("expected 32 retained policy entries", err)
				}
				got := workerRootFixtureTask(m, r, event).Requests[0]
				f, d, u := got.DiagnosticFacts, got.Diagnosis, got.FaultEvidence
				truncated := len(tc.entries) > 32
				if f == nil || d == nil || u == nil || !got.diagnosticBoundRefs[event.EventRef] || event.Diagnostic.Truncated != truncated || f.Truncated != truncated {
					t.Fatal("selected attempt lost the policy's completeness or its evidence reference")
				}
				if f.explicitAttemptIDConflict() != tc.conflictVisible {
					t.Fatal("visible provider disagreement and omitted evidence must be distinguishable")
				}
				if truncated {
					if d.CauseKnown || u.GovernanceEligible || d.ResponsibilityCode != string(RespInsufficientEvidence) {
						t.Fatal("incomplete policy assigned responsibility")
					}
					if !tc.conflictVisible && logChainPublicationConflict(got, f, []cloudWatchStructuredEvidence{event}) {
						t.Fatal("an omitted record was treated as positive evidence against a published cause")
					}
				} else if !d.CauseKnown || !u.GovernanceEligible || d.ResponsibilityCode != string(RespUpstream) {
					t.Fatal("complete selected policy did not establish the upstream cause")
				}
			})
		}
	}
}

func TestLogChainWorkerProviderConflictPublication(t *testing.T) {
	const root = "202612060900101234567898268d9d6qStage"
	fixture := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	parser, err := fixture.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	parse := func(t *testing.T, ref, fields string) cloudWatchStructuredEvidence {
		t.Helper()
		msg := "[ERR] 2026/12/06 - 09:00:00 | " + root + " | relay error {" + fields + "}"
		e, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: ref, TimestampMS: 110000, Message: msg})
		if err != nil || e.Diagnostic == nil || e.EventRef == "" {
			t.Fatal("invalid fixture event", err)
		}
		return e
	}
	policy := func(entries []string) string {
		return `"admin_info":{"request_policy":[` + strings.Join(entries, ",") + "]}"
	}
	complete, conflict := logChainWorkerFullPolicyFixture()
	channelConflict := strings.Replace(complete[0], `"channel_id":7`, `"channel_id":8`, 1)
	const identity = `"channel_id":7,"retry_attempt":1,"attempt_id":"try-1"`
	const alpha = `,"provider_request_id":"provider-alpha"`
	const firstTimeout = identity + alpha + `,"error_source":"upstream","failure_stage":"await_response_headers","transport_error":"response_header_timeout"`
	const beta = `,"provider_request_id":"provider-beta"`
	const sibling = `"channel_id":7,"retry_attempt":1,"attempt_id":"try-2"`
	for _, tc := range []struct {
		name, source, first, next       string
		providerConflict, routeConflict bool
		padding                         int
		removeOrigin                    bool
	}{
		{name: "visible conflict at 2", source: identity, first: policy(complete), next: policy(slices.Insert(slices.Clone(complete), 1, conflict)), providerConflict: true},
		{name: "omitted conflict at 33", source: identity, first: policy(complete), next: policy(append(slices.Clone(complete), conflict))},
		{name: "visible channel conflict at 2", source: identity, first: policy(complete), next: policy(slices.Insert(slices.Clone(complete), 1, channelConflict)), routeConflict: true},
		{name: "omitted channel conflict at 33", source: identity, first: policy(complete), next: policy(append(slices.Clone(complete), channelConflict))},
		{name: "provider only after restart", source: identity + alpha, first: firstTimeout, next: identity + beta, providerConflict: true},
		{name: "worker only changes", source: identity, first: firstTimeout, next: identity + beta, providerConflict: true},
		{name: "provider and counterexample at event 33", source: identity, first: firstTimeout, next: identity + beta, providerConflict: true, padding: 32},
		{name: "provider and counterexample at event 50", source: identity, first: firstTimeout, next: identity + beta, providerConflict: true, padding: 49},
		{name: "comparison missing its origin", source: identity, first: firstTimeout, next: identity + beta, removeOrigin: true},
		{name: "worker only matches", source: identity, first: firstTimeout, next: identity + alpha},
		{name: "sibling provider differs", source: identity, first: firstTimeout, next: sibling + beta},
		{name: "different namespace", source: identity, first: firstTimeout, next: identity + `,"relay_request_id":"provider-beta"`},
		{name: "truncated provider differs", source: identity, first: firstTimeout, next: identity + beta + `,"error_truncated":true`},
		{name: "missing provider", source: identity, first: firstTimeout, next: identity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := newFakeProdDB(t)
			if _, err := source.Exec("INSERT INTO logs(id,created_at,type,channel_id,request_id,is_stream,other) VALUES(1,100,2,7,?,1,?)", root, "{"+tc.source+`,"stream_status":{"end_reason":"eof"}}`); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "publication.db")
			open := func() (*Monitor, func()) {
				t.Helper()
				db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
				if err != nil {
					t.Fatal(err)
				}
				pool, err := db.DB()
				if err != nil {
					t.Fatal(err)
				}
				return &Monitor{cfg: fixture.cfg, storeDB: db}, func() {
					if err := pool.Close(); err != nil {
						t.Fatal(err)
					}
				}
			}
			rawRow := func(m *Monitor) LogChainRow {
				t.Helper()
				raw := source.QueryRow("SELECT " + logChainSourceColumns("", false) + " FROM logs WHERE id=1")
				r, err := m.decodeLogChainSourceRow(raw.Scan, false, false, 0)
				if err != nil || r.Diagnosis != nil || r.DiagnosticVersion != "" || r.diagnosticInputHash == "" {
					t.Fatal("expected a fresh undecorated SQL row", err)
				}
				return r
			}
			reload := func(m *Monitor) LogChainRow {
				t.Helper()
				rows := []LogChainRow{rawRow(m)}
				if err := m.attachSavedLogChainDiagnoses(t.Context(), rows); err != nil {
					t.Fatal(err)
				}
				return rows[0]
			}
			a, b := parse(t, "earlier", tc.first), parse(t, "later", tc.next)
			padded := func(label string, e cloudWatchStructuredEvidence) []cloudWatchStructuredEvidence {
				var events []cloudWatchStructuredEvidence
				for i := 0; i < tc.padding; i++ {
					events = append(events, parse(t, fmt.Sprintf("%s-neutral-%d", label, i), identity))
				}
				return append(events, e)
			}
			revoke := tc.providerConflict || tc.routeConflict
			oldVersion, newVersion := "", ""
			func() {
				m, closeDB := open()
				defer closeDB()
				if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
					t.Fatal(err)
				}
				task := workerRootFixtureTask(m, rawRow(m), padded("first", a)...)
				if err := m.saveLogChainDiagnoses(t.Context(), &task, 1); err != nil {
					t.Fatal(err)
				}
				r := task.Requests[0]
				if r.Diagnosis == nil || !r.Diagnosis.CauseKnown || r.Diagnosis.ResponsibilityCode != string(RespUpstream) || r.DiagnosticVersion == "" {
					t.Fatal("complete first lookup did not publish an upstream verdict")
				}
				oldVersion = r.DiagnosticVersion
				if tc.removeOrigin {
					var publication logChainDiagnosticPublication
					if err := m.storeDB.Where("reference=?", r.DiagnosticRef).First(&publication).Error; err != nil {
						t.Fatal(err)
					}
					var saved logChainSavedDiagnosis
					if err := json.Unmarshal([]byte(publication.Body), &saved); err != nil || len(saved.ProviderProofs) != 1 {
						t.Fatal("expected the initial bound proof", err)
					}
					for scope, proof := range saved.ProviderProofs {
						proof.Ref = strings.Repeat("0", 64)
						saved.ProviderProofs[scope] = proof
					}
					body, err := json.Marshal(saved)
					if err != nil {
						t.Fatal(err)
					}
					if err := m.storeDB.Model(&publication).Update("body", string(body)).Error; err != nil {
						t.Fatal(err)
					}
				}
			}()
			func() {
				m, closeDB := open()
				defer closeDB()
				r := reload(m)
				if r.DiagnosticVersion != oldVersion || r.Diagnosis == nil || !r.Diagnosis.CauseKnown {
					t.Fatal("previous verdict missing after reopening")
				}
				if len(r.diagnosticSavedProviders) != 1 && !tc.removeOrigin || tc.removeOrigin && len(r.diagnosticSavedProviders) != 0 {
					t.Fatal("only a comparison backed by the bound Worker event may be restored")
				}
				wire, err := json.Marshal(m.investigationResponse(logChainInvestigationResult{Requests: []LogChainRow{r}}))
				if err != nil {
					t.Fatal(err)
				}
				for scope, proof := range r.diagnosticSavedProviders {
					if len(scope) != 64 || len(proof.Digest) != 64 || proof.Ref != a.EventRef ||
						strings.Contains(string(wire), scope) || strings.Contains(string(wire), proof.Digest) {
						t.Fatal("private comparison or provenance boundary failed")
					}
				}
				if tc.source == identity && (r.DiagnosticFacts.hasUpstreamIdentity() || r.ProtocolFacts.UpstreamRequestID != "") {
					t.Fatal("a retained comparison was projected as a live provider identity")
				}
				task := workerRootFixtureTask(m, r, padded("refresh", b)...)
				r = task.Requests[0]
				wantBound := !strings.HasPrefix(tc.next, sibling)
				if r.diagnosticBoundRefs[b.EventRef] != wantBound || (r.DiagnosticFacts.explicitAttemptIDConflict() || r.DiagnosticFacts.retainedProviderConflict) != tc.providerConflict ||
					b.Diagnostic.explicitPolicyRouteConflict(r) != tc.routeConflict {
					t.Fatal("bound provider or route evidence did not match the observed prefix")
				}
				if err := m.saveLogChainDiagnoses(t.Context(), &task, 2); err != nil {
					t.Fatal(err)
				}
				newVersion = task.Requests[0].DiagnosticVersion
			}()
			m, closeDB := open()
			defer closeDB()
			r := reload(m)
			if r.Diagnosis == nil || r.DiagnosticVersion == "" || r.DiagnosticVersion != newVersion || (newVersion != oldVersion) != revoke ||
				r.Diagnosis.CauseKnown == revoke || r.DiagnosticConflict != revoke {
				t.Fatal("reopened publication lost its verdict or version")
			}
			if revoke && (r.Diagnosis.ResponsibilityCode != string(RespInsufficientEvidence) || r.FaultEvidence == nil || r.FaultEvidence.GovernanceEligible) ||
				!revoke && r.Diagnosis.ResponsibilityCode != string(RespUpstream) {
				t.Fatal("incorrect responsibility after restart")
			}
			var publication logChainDiagnosticPublication
			if err := m.storeDB.Where("reference=?", r.DiagnosticRef).First(&publication).Error; err != nil {
				t.Fatal(err)
			}
			var saved logChainSavedDiagnosis
			if err := json.Unmarshal([]byte(publication.Body), &saved); err != nil {
				t.Fatal(err)
			}
			addedNamespace := tc.name == "different namespace"
			if addedNamespace && len(saved.ProviderProofs) != 2 {
				t.Fatal("later relay ID must remain separate from the provider ID")
			}
			if !slices.Contains(saved.EvidenceRefs, a.EventRef) || slices.Contains(saved.EvidenceRefs, b.EventRef) != (revoke || addedNamespace) || tc.padding > 0 && len(saved.EvidenceRefs) != 32 {
				t.Fatal("persisted references do not explain the retained verdict")
			}
			if strings.Contains(publication.Body, "provider-alpha") || strings.Contains(publication.Body, "provider-beta") {
				t.Fatal("publication contains a raw Worker identity")
			}
			t.Logf("old_version=%s new_version=%s conflict=%v known=%v evidence_refs=%d", oldVersion, newVersion, r.DiagnosticConflict, r.Diagnosis.CauseKnown, len(saved.EvidenceRefs))
		})
	}
}

func TestLogChainPolicySelectsCurrentAttempt(t *testing.T) {
	const root = "fixture-root"
	const upstream = `"error_source":"upstream","failure_stage":"await_response_headers","transport_error":"upstream_timeout"`
	const first = `{"attempt":1,"attempt_id":"try-1","channel_id":7,"provider_request_id":"provider-first",` + upstream + `}`
	const second = `{"attempt":2,"attempt_id":"try-2","channel_id":8,"provider_request_id":"provider-second","cancel_source":"client"}`
	row := func(head, entries string, channel int64) LogChainRow {
		raw := "{" + head + `,"admin_info":{"request_policy":[` + entries + "]}}"
		return LogChainRow{ID: 1, Type: 2, ChannelID: channel, CreatedAt: 100, RequestID: root,
			DiagnosticFacts: logChainParseDiagnosticAcquisitionFacts("", raw, "logs", 100)}
	}
	const anchor = `"attempt_id":"try-1"`
	for _, tc := range []struct {
		name, head, entries, provider, variant string
		channel                                int64
		party                                  IncidentResponsibility
	}{
		{"standalone", anchor + "," + upstream, first, "provider-first", "response_header_timeout", 7, RespUpstream},
		{"append_retry", anchor + "," + upstream, first + "," + second, "provider-first", "response_header_timeout", 7, RespUpstream},
		{"prepend_retry", anchor + "," + upstream, second + "," + first, "provider-first", "response_header_timeout", 7, RespUpstream},
		{"only_in_selected_entry", anchor, first + "," + second, "provider-first", "response_header_timeout", 7, RespUpstream},
		{"second_row", `"attempt_id":"try-2"`, first + "," + second, "provider-second", "client_cancel", 8, RespClient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := row(tc.head, tc.entries, tc.channel)
			f := logChainRowDiagnosticFacts(r)
			if f.value("model_provider_request_id") != tc.provider {
				t.Fatal("selected provider identity missing")
			}
			for _, id := range f.RequestIDs {
				if id.Owner == "model_provider" && id.Value != tc.provider {
					t.Fatal("a sibling provider ID reached the selected attempt")
				}
			}
			fault := logChainAttributeFaultWithEvidence(r, r.AnomalyTags)
			d, e := fault.Diagnosis, fault.Unified
			if d == nil || e == nil || !d.CauseKnown || d.Conflict || e.Conflict || d.Variant != tc.variant || d.ResponsibilityCode != string(tc.party) || e.GovernanceEligible != (tc.party == RespUpstream) {
				t.Fatalf("unexpected selected conclusion: %+v / %+v", d, e)
			}
		})
	}
	for _, tc := range []struct{ name, head, other string }{
		{"same_id_different_channel", anchor, strings.Replace(first, `"channel_id":7`, `"channel_id":8`, 1)},
		{"same_route_slot_two_ids", anchor, strings.Replace(first, "try-1", "try-2", 1)},
		{"same_id_two_providers", anchor, strings.Replace(first, "provider-first", "provider-second", 1)},
		{"source_and_selected_provider_disagree", anchor + `,"provider_request_id":"provider-from-row"`, second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, entries := range []string{first + "," + tc.other, tc.other + "," + first} {
				r := row(tc.head+","+upstream, entries, 7)
				fault := logChainAttributeFaultWithEvidence(r, r.AnomalyTags)
				d, e := fault.Diagnosis, fault.Unified
				if d == nil || e == nil || !d.Conflict || !e.Conflict || d.CauseKnown || e.GovernanceEligible || d.ResponsibilityCode != string(RespInsufficientEvidence) {
					t.Fatalf("conflicting selected attempt attributed: %+v / %+v", d, e)
				}
			}
		})
	}
	t.Run("ordinal_and_channel_without_id", func(t *testing.T) {
		r := row(`"retry_attempt":1`, first+","+second, 7)
		f := logChainRowDiagnosticFacts(r)
		if f.value("attempt_id") != "" || f.hasUpstreamIdentity() || f.value("failure_stage") != "" {
			t.Fatal("ordinal and channel alone supplied a child identity or stage")
		}
	})
}
