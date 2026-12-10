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

func TestLogChainDirectProviderWitnessAfterRestart(t *testing.T) {
	fixture := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	parser, err := fixture.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	const root = "202612060900101234567898268d9d6qStage"
	const alpha = `,"provider_request_id":"fixture-original-provider"`
	const beta = `,"provider_request_id":"fixture-different-provider"`
	const policy = `,"admin_info":{"request_policy":[{"attempt":1,"attempt_id":"try-1","channel_id":7,"provider_request_id":"fixture-different-provider"}]}`
	event := func(ref, attempt, fields string) cloudWatchStructuredEvidence {
		t.Helper()
		msg := "[ERR] 2026/12/06 - 09:00:00 | " + root + ` | relay error {"channel_id":7,"retry_attempt":1,"attempt_id":"` + attempt + `"` + fields + "}"
		e, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: ref, TimestampMS: 110000, Message: msg})
		if err != nil || e.Diagnostic == nil || !validSHA256Hex(e.EventRef) {
			t.Fatal("invalid fixture", ref, err)
		}
		return e
	}
	b := event("different", "try-1", beta)
	within := event("outer-and-child", "try-1", alpha+policy)
	sibling := event("sibling", "try-2", beta)
	relay := event("other-namespace", "try-1", `,"relay_request_id":"fixture-relay"`)
	neutral := event("neutral", "try-1", "")
	peerA := event("agreeing-alpha", "try-1", alpha)
	repeatedB := event("padding-0", "try-1", beta)
	const damaged = `,"other":"{bad"`
	malformed := event("broken-other", "try-1", damaged)
	malformedB := event("broken-beta", "try-1", beta+damaged)
	if !malformed.Diagnostic.ParseFailed || !malformedB.Diagnostic.ParseFailed {
		t.Fatal("expected a real parser failure in otherwise identifiable Worker records")
	}
	for _, tc := range []struct {
		name, sqlIDs, padding string
		tail                  []cloudWatchStructuredEvidence
		want                  []string
	}{
		{"sql_and_worker", alpha, "", []cloudWatchStructuredEvidence{b}, []string{b.EventRef}},
		{"worker_envelope_and_selected_policy", "", "", []cloudWatchStructuredEvidence{within}, []string{within.EventRef}},
		{"both_and_other_evidence", alpha, "opposite_owner", []cloudWatchStructuredEvidence{sibling, relay, b, within}, []string{b.EventRef, within.EventRef}},
		{"sql_after_identity_limit", alpha, "unowned_ids", []cloudWatchStructuredEvidence{b}, []string{b.EventRef}},
		{"worker_policy_after_identity_limit", "", "unowned_ids", []cloudWatchStructuredEvidence{within}, []string{within.EventRef}},
		{"repeat_sql_conflict_and_worker_pair", alpha, "repeat_provider", []cloudWatchStructuredEvidence{event("extra-beta", "try-1", beta), peerA, within}, []string{repeatedB.EventRef, within.EventRef}},
		{"prior_then_broken_and_sql_witness", alpha, "", []cloudWatchStructuredEvidence{malformed, b}, []string{b.EventRef}},
		{"prior_then_worker_witness_and_broken", "", "", []cloudWatchStructuredEvidence{within, malformed}, []string{within.EventRef}},
		{"prior_then_only_broken_beta", alpha, "", []cloudWatchStructuredEvidence{malformedB}, nil},
		{"source_already_conflicted", alpha + policy, "", []cloudWatchStructuredEvidence{neutral}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newFakeProdDB(t)
			raw := `{"channel_id":7,"retry_attempt":1,"attempt_id":"try-1"` + tc.sqlIDs +
				`,"failure_stage":"await_response_headers","transport_error":"response_header_timeout","error_source":"upstream","stream_status":{"end_reason":"eof"}}`
			if _, err := db.Exec("INSERT INTO logs(id,created_at,type,channel_id,request_id,is_stream,other) VALUES(1,100,2,7,?,1,?)", root, raw); err != nil {
				t.Fatal(err)
			}
			row := func(m *Monitor) LogChainRow {
				t.Helper()
				record := db.QueryRow("SELECT " + logChainSourceColumns("", false) + " FROM logs WHERE id=1")
				r, err := m.decodeLogChainSourceRow(record.Scan, false, false, 0)
				if err != nil || r.DiagnosticVersion != "" || r.Diagnosis != nil {
					t.Fatal("expected original undecorated SQL row", err)
				}
				return r
			}
			path := filepath.Join(t.TempDir(), "witness.db")
			open := func() (*Monitor, func()) {
				t.Helper()
				store, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
				if err != nil {
					t.Fatal(err)
				}
				conn, err := store.DB()
				if err != nil {
					t.Fatal(err)
				}
				return &Monitor{cfg: fixture.cfg, storeDB: store}, func() {
					if err := conn.Close(); err != nil {
						t.Error(err)
					}
				}
			}
			version := ""
			prior := ""
			mixed := slices.ContainsFunc(tc.tail, func(e cloudWatchStructuredEvidence) bool { return e.Diagnostic.ParseFailed })
			sourceConflict := tc.sqlIDs == alpha+policy
			expectConflict := len(tc.want) > 0 || sourceConflict
			func() {
				writer, closeDB := open()
				defer closeDB()
				if err := writer.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
					t.Fatal(err)
				}
				input := []LogChainRow{row(writer)}
				if mixed {
					initial := workerRootFixtureTask(writer, input[0])
					if err := writer.saveLogChainDiagnoses(t.Context(), &initial, 1); err != nil {
						t.Fatal(err)
					}
					if err := writer.attachSavedLogChainDiagnoses(t.Context(), input); err != nil || input[0].DiagnosticVersion == "" ||
						input[0].Diagnosis == nil || !input[0].Diagnosis.CauseKnown || input[0].Diagnosis.ResponsibilityCode != string(RespUpstream) {
						t.Fatal("expected a valid prior upstream verdict", err)
					}
					prior = input[0].DiagnosticVersion
				}
				var events []cloudWatchStructuredEvidence
				for i := 0; i < 32; i++ {
					fields := ""
					switch tc.padding {
					case "opposite_owner":
						fields = `,"error_source":"platform"`
					case "unowned_ids":
						fields = fmt.Sprintf(`,"error":{"request_id":"unowned-%d"}`, i)
					case "repeat_provider":
						fields = beta
					}
					events = append(events, event(fmt.Sprintf("padding-%d", i), "try-1", fields))
				}
				events = append(events, tc.tail...)
				task := workerRootFixtureTask(writer, input[0], events...)
				r := task.Requests[0]
				if mixed && (!r.DiagnosticFacts.ParseFailed || len(r.diagnosticCounterRefs) != len(tc.want) ||
					r.diagnosticCounterRefs[malformed.EventRef] || r.diagnosticCounterRefs[malformedB.EventRef]) {
					t.Fatal("mixed batch used a neutral or failed record as counterevidence")
				}
				if tc.padding == "unowned_ids" && (!r.DiagnosticFacts.RequestIDsTruncated || len(r.DiagnosticFacts.RequestIDs) != 32 ||
					r.DiagnosticFacts.explicitProviderDisagreement("try-1") ||
					!slices.ContainsFunc(events[0].Diagnostic.RequestIDs, func(id LogChainDiagnosticRequestID) bool { return id.Owner == "unknown" && id.Value == "unowned-0" })) {
					t.Fatal("expected 32 retained candidates with the decisive values missing from the merged list")
				}
				independentSQL, refs := logChainDirectProviderWitnesses(r, r.DiagnosticFacts, flattenInvestigationEvidence(task.Evidence))
				if independentSQL != sourceConflict || len(refs) != len(tc.want) {
					t.Fatal("unrelated observation reported as proof")
				}
				for _, ref := range tc.want {
					if !slices.Contains(refs, ref) || !r.diagnosticBoundRefs[ref] {
						t.Fatal("missing exact originating event")
					}
				}
				if err := writer.saveLogChainDiagnoses(t.Context(), &task, 2); err != nil {
					t.Fatal(err)
				}
				version = task.Requests[0].DiagnosticVersion
			}()
			reader, closeDB := open()
			defer closeDB()
			rows := []LogChainRow{row(reader)}
			if err := reader.attachSavedLogChainDiagnoses(t.Context(), rows); err != nil {
				t.Fatal(err)
			}
			r := rows[0]
			if version == "" || r.DiagnosticVersion != version || r.DiagnosticConflict != expectConflict || r.Diagnosis == nil || r.Diagnosis.CauseKnown == expectConflict ||
				r.FaultEvidence == nil || r.FaultEvidence.GovernanceEligible || mixed && (prior != version) != expectConflict {
				t.Fatal("reopened publication lost its verdict or version")
			}
			if expectConflict && r.Diagnosis.ResponsibilityCode != string(RespInsufficientEvidence) || !expectConflict && r.Diagnosis.ResponsibilityCode != string(RespUpstream) {
				t.Fatal("wrong reopened responsibility")
			}
			var record logChainDiagnosticPublication
			if err := reader.storeDB.Where("reference=?", r.DiagnosticRef).First(&record).Error; err != nil {
				t.Fatal(err)
			}
			var saved logChainSavedDiagnosis
			priority := slices.Clone(tc.want)
			if tc.padding == "repeat_provider" {
				priority = append(priority, peerA.EventRef)
			}
			if err := json.Unmarshal([]byte(record.Body), &saved); err != nil || len(saved.EvidenceRefs) > 32 || len(saved.EvidenceRefs) < len(priority) ||
				mixed && len(saved.EvidenceRefs) != len(tc.want) {
				t.Fatal("invalid evidence reference count", err)
			}
			for _, ref := range priority {
				if !slices.Contains(saved.EvidenceRefs[:len(priority)], ref) {
					t.Fatal("the actual provider witness lost its reserved reference")
				}
			}
			// A separately bound relay ID is a comparison for its own namespace.
			// Its event belongs after the direct provider-conflict witnesses.
			relayScope := reader.workerProviderScope(&r, "try-1", "upstream_relay")
			hasRelay := slices.ContainsFunc(tc.tail, func(e cloudWatchStructuredEvidence) bool { return e.EventRef == relay.EventRef })
			if (saved.restorableWorkerProviders()[relayScope].Ref == relay.EventRef) != hasRelay ||
				slices.Contains(saved.EvidenceRefs, relay.EventRef) != hasRelay {
				t.Fatal("wrong independently bound relay origin")
			}
			for _, other := range []cloudWatchStructuredEvidence{sibling, neutral} {
				if slices.Contains(saved.EvidenceRefs, other.EventRef) {
					t.Fatal("an unrelated trailing event displaced the provider evidence")
				}
			}
			if strings.Contains(record.Body, "fixture-original-provider") || strings.Contains(record.Body, "fixture-different-provider") {
				t.Fatal("raw provider persisted")
			}
		})
	}
}
