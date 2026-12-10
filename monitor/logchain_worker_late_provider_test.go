package monitor

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

func TestLogChainWorkerLateProviderPublication(t *testing.T) {
	const root = "202612060900101234567898268d9d6qStage"
	const attempt = "late-provider-attempt"
	const alpha, beta = "fixture-late-provider-alpha", "fixture-late-provider-beta"
	fixture := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	parser, err := fixture.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	source := newFakeProdDB(t)
	raw := `{"channel_id":7,"retry_attempt":1,"attempt_id":"` + attempt + `","stream_status":{"end_reason":"eof"}}`
	rawWithProvider := strings.TrimSuffix(raw, "}") + `,"provider_request_id":"` + alpha + `"}`
	if _, err := source.Exec("INSERT INTO logs(id,created_at,type,channel_id,request_id,is_stream,other) VALUES(1,100,2,7,?,1,?),(2,100,2,7,?,1,?)", root, raw, root, rawWithProvider); err != nil {
		t.Fatal(err)
	}
	event := func(ref, id, fields string) cloudWatchStructuredEvidence {
		t.Helper()
		msg := "[ERR] 2026/12/06 - 09:00:00 | " + root + ` | relay error {"channel_id":7,"attempt_id":"` + id + `",` + fields + "}"
		e, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: ref, TimestampMS: 110000, Message: msg})
		if err != nil || e.EventRef == "" || e.Diagnostic == nil {
			t.Fatal("invalid fixture event", err)
		}
		return e
	}
	const failure = `"error_source":"upstream","failure_stage":"await_response_headers","transport_error":"response_header_timeout"`
	timeout := event("timeout", attempt, failure)
	completeA := event("complete-alpha", attempt, `"provider_request_id":"`+alpha+`",`+failure)
	completeB := event("complete-beta", attempt, `"provider_request_id":"`+beta+`",`+failure)
	a := event("alpha", attempt, `"provider_request_id":"`+alpha+`"`)
	b := event("beta", attempt, `"provider_request_id":"`+beta+`"`)
	again := event("alpha-again", attempt, `"provider_request_id":"`+alpha+`"`)
	relay := event("relay-id", attempt, `"relay_request_id":"`+beta+`"`)
	sibling := event("sibling", "other-attempt", `"provider_request_id":"`+beta+`"`)
	partial := event("truncated", attempt, `"provider_request_id":"`+beta+`","error_truncated":true`)
	policyConflict := event("policy-conflict", attempt, `"retry_attempt":1,"provider_request_id":"`+alpha+
		`","admin_info":{"request_policy":[{"attempt":1,"attempt_id":"`+attempt+`","channel_id":7,"provider_request_id":"`+beta+`"}]}`)
	readID := func(t *testing.T, m *Monitor, id int64) LogChainRow {
		t.Helper()
		record := source.QueryRow("SELECT "+logChainSourceColumns("", false)+" FROM logs WHERE id=?", id)
		r, err := m.decodeLogChainSourceRow(record.Scan, false, false, 0)
		if err != nil || r.Diagnosis != nil || r.DiagnosticVersion != "" || r.diagnosticInputHash == "" {
			t.Fatal("fresh source row required", err)
		}
		rows := []LogChainRow{r}
		if err := m.attachSavedLogChainDiagnoses(t.Context(), rows); err != nil {
			t.Fatal(err)
		}
		return rows[0]
	}
	read := func(t *testing.T, m *Monitor) LogChainRow {
		t.Helper()
		return readID(t, m, 1)
	}
	head := func(t *testing.T, m *Monitor, row LogChainRow) (logChainDiagnosticPublication, logChainSavedDiagnosis) {
		t.Helper()
		var record logChainDiagnosticPublication
		if err := m.storeDB.Where("reference=?", m.logChainDiagnosticReference(row)).First(&record).Error; err != nil {
			t.Fatal(err)
		}
		var p logChainSavedDiagnosis
		if err := json.Unmarshal([]byte(record.Body), &p); err != nil {
			t.Fatal(err)
		}
		for _, private := range []string{root, attempt, alpha, beta} {
			if strings.Contains(record.Body, private) {
				t.Fatal("raw identity in SQLite")
			}
		}
		wire, err := json.Marshal(m.investigationResponse(logChainInvestigationResult{Requests: []LogChainRow{row}}))
		if err != nil {
			t.Fatal(err)
		}
		for scope, proof := range p.ProviderProofs {
			if !validSHA256Hex(scope) || !validSHA256Hex(proof.Digest) || !validSHA256Hex(proof.Ref) || !slices.Contains(p.EvidenceRefs, proof.Ref) ||
				strings.Contains(string(wire), scope) || strings.Contains(string(wire), proof.Digest) {
				t.Fatal("provider proof lost its redacted provenance or escaped its private scope")
			}
		}
		return record, p
	}
	check := func(t *testing.T, r LogChainRow, version string, conflict bool) {
		t.Helper()
		d := r.Diagnosis
		if version == "" || r.DiagnosticVersion != version || r.DiagnosticConflict != conflict || d == nil || d.Conflict != conflict ||
			d.CauseKnown == conflict || r.FaultEvidence == nil || r.FaultEvidence.GovernanceEligible {
			t.Fatal("wrong published version, cause or governance eligibility")
		}
		if conflict && (d.ResponsibilityCode != string(RespInsufficientEvidence) || d.Variant != "evidence_gap") ||
			!conflict && (d.ResponsibilityCode != string(RespUpstream) || d.Variant != "response_header_timeout") {
			t.Fatal("wrong published responsibility or variant")
		}
	}
	newStore := func(t *testing.T) func() (*Monitor, func()) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "publication.sqlite")
		return func() (*Monitor, func()) {
			t.Helper()
			db, err := gorm.Open(sqlite.Open(path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"), &gorm.Config{})
			if err != nil {
				t.Fatal(err)
			}
			pool, err := db.DB()
			if err != nil {
				t.Fatal(err)
			}
			closeDB := func() {
				if err := pool.Close(); err != nil {
					t.Error(err)
				}
			}
			t.Cleanup(closeDB)
			return &Monitor{cfg: fixture.cfg, storeDB: db}, closeDB
		}
	}
	t.Run("initial_overlap", func(t *testing.T) {
		for _, tc := range []struct {
			name, newerScopeColumn string
			first, second          cloudWatchStructuredEvidence
			rowID, evaluatedAt     int64
			conflict               bool
		}{
			{"complete", "", completeA, completeB, 1, 3, true},
			{"complete_reverse", "", completeB, completeA, 1, 3, true},
			{"provider_only", "", completeA, b, 1, 3, true},
			{"early_task_finishes_last", "", completeA, completeB, 1, 1, true},
			{"early_provider_only", "", completeA, b, 1, 1, true},
			{"early_envelope_and_selected_policy", "", timeout, policyConflict, 1, 1, true},
			{"early_source_and_worker", "", timeout, b, 2, 1, true},
			{"same_value", "", completeA, again, 1, 3, false},
			{"separate_namespace", "", completeA, relay, 1, 3, false},
			{"superseded_input", "input_hash", completeA, completeB, 1, 1, false},
			{"superseded_rule", "rule_hash", completeA, completeB, 1, 1, false},
			{"superseded_key", "key_id", completeA, completeB, 1, 1, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				open := newStore(t)
				firstStore, closeFirst := open()
				secondStore, closeSecond := open()
				if err := firstStore.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
					t.Fatal(err)
				}
				left, right := readID(t, firstStore, tc.rowID), readID(t, secondStore, tc.rowID)
				if left.DiagnosticVersion != "" || right.DiagnosticVersion != "" || left.diagnosticInputHash != right.diagnosticInputHash {
					t.Fatal("both tasks must begin on the same input without a saved head")
				}
				first := workerRootFixtureTask(firstStore, left, tc.first)
				second := workerRootFixtureTask(secondStore, right, tc.second)
				standaloneConflict := tc.first.EventRef == timeout.EventRef
				if standaloneConflict && (second.Requests[0].Diagnosis == nil || !second.Requests[0].Diagnosis.Conflict || second.Requests[0].Diagnosis.CauseKnown) {
					t.Fatal("the worker event must disprove a single provider without any saved proof")
				}
				if !first.Requests[0].diagnosticBoundRefs[tc.first.EventRef] || !second.Requests[0].diagnosticBoundRefs[tc.second.EventRef] {
					t.Fatal("both events must bind independently to the selected attempt")
				}
				if err := firstStore.saveLogChainDiagnoses(t.Context(), &first, 2); err != nil {
					t.Fatal(err)
				}
				record, initial := head(t, firstStore, first.Requests[0])
				check(t, first.Requests[0], initial.Version, false)
				proofCount := len(initial.restorableWorkerProviders())
				if standaloneConflict && proofCount != 0 || !standaloneConflict && proofCount != 1 || !slices.Contains(initial.EvidenceRefs, tc.first.EventRef) {
					t.Fatal("incorrect provider proof count or missing reference in the first publication")
				}
				// Model a newer input or deployment having replaced the head at
				// the same logical row reference while the older task was running.
				if tc.newerScopeColumn != "" {
					nextScope := map[string]string{
						"input_hash": firstStore.logChainDiagnosticInput(left, raw+" "),
						"rule_hash":  firstStore.investigationDigest("fixture-rule", "newer"),
						"key_id":     "fixture-v2",
					}
					if err := firstStore.storeDB.Model(&record).UpdateColumn(tc.newerScopeColumn, nextScope[tc.newerScopeColumn]).Error; err != nil {
						t.Fatal(err)
					}
					record, _ = head(t, firstStore, left)
				}
				closeFirst()
				if err := secondStore.saveLogChainDiagnoses(t.Context(), &second, tc.evaluatedAt); err != nil {
					t.Fatal(err)
				}
				closeSecond()
				reader, _ := open()
				final := readID(t, reader, tc.rowID)
				written, p := head(t, reader, final)
				if tc.newerScopeColumn != "" {
					if written != record || final.DiagnosticVersion != "" || second.Requests[0].DiagnosticVersion != "" {
						t.Fatal("an older task changed or adopted an incompatible newer head")
					}
					return
				}
				check(t, final, p.Version, tc.conflict)
				check(t, second.Requests[0], p.Version, tc.conflict)
				if written.EvaluatedAt < record.EvaluatedAt {
					t.Fatal("a delayed task moved the publication time fence backwards")
				}
				if tc.conflict && (p.Version == initial.Version || !slices.Contains(p.EvidenceRefs, tc.second.EventRef) || !standaloneConflict && !slices.Contains(p.EvidenceRefs, tc.first.EventRef)) {
					t.Fatal("the new conflict version must retain the bound provider witnesses")
				}
				if tc.second.EventRef == relay.EventRef && (len(p.restorableWorkerProviders()) != 2 || !slices.Contains(p.EvidenceRefs, relay.EventRef)) {
					t.Fatal("independent provider and relay identities should both survive reopening")
				}
			})
		}
	})
	for _, mode := range []string{"restart", "near_body_limit", "overlapping_readers", "expired", "expired_counterpart", "expired_complete_counterpart", "replaced_version", "obsolete_rule"} {
		t.Run(mode, func(t *testing.T) {
			open := newStore(t)
			m, closeDB := open()
			if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
				t.Fatal(err)
			}
			seedEvents := []cloudWatchStructuredEvidence{timeout}
			if mode == "near_body_limit" {
				for i := 1; i < 32; i++ {
					seedEvents = append(seedEvents, event("neutral-"+strconv.Itoa(i), attempt, `"request_method":"POST"`))
				}
			}
			seed := workerRootFixtureTask(m, read(t, m), seedEvents...)
			if err := m.saveLogChainDiagnoses(t.Context(), &seed, 1); err != nil {
				t.Fatal(err)
			}
			initial, old := head(t, m, seed.Requests[0])
			if !old.Diagnosis.CauseKnown || old.Version == "" || len(old.ProviderProofs) != 0 || !slices.Contains(old.EvidenceRefs, timeout.EventRef) {
				t.Fatal("expected a known cause without any provider proof")
			}
			// A head saved in the current second would hide an accidental TTL reset.
			old.SavedAt -= 3600
			old.ExpiresAt -= 3600
			initial.ExpiresAt = old.ExpiresAt
			aged, err := json.Marshal(old)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "near_body_limit" {
				if len(old.EvidenceRefs) != 32 {
					t.Fatal("expected timeout and 31 ordinary bound references")
				}
				if old.Diagnosis.Variables == nil {
					old.Diagnosis.Variables = make(map[string]string)
				}
				// Keep every display variable within the compact 160-character bound.
				for i := 0; len(aged) < 8100; i++ {
					key := "fixture_display_" + strconv.Itoa(i)
					old.Diagnosis.Variables[key] = ""
					aged, err = json.Marshal(old)
					if err != nil {
						t.Fatal(err)
					}
					old.Diagnosis.Variables[key] = strings.Repeat("x", max(0, min(160, 8100-len(aged))))
					aged, err = json.Marshal(old)
					if err != nil {
						t.Fatal(err)
					}
				}
				if len(aged) > 8192 {
					t.Fatal("oversized fixture publication")
				}
			}
			if err := m.storeDB.Model(&initial).Updates(map[string]any{"expires_at": old.ExpiresAt, "body": string(aged)}).Error; err != nil {
				t.Fatal(err)
			}
			closeDB()
			m, closeDB = open()
			pending := workerRootFixtureTask(m, read(t, m), a)
			if !pending.Requests[0].diagnosticBoundRefs[a.EventRef] || !pending.Requests[0].diagnosticRetainedHead || pending.Requests[0].FaultEvidence.GovernanceEligible {
				t.Fatal("provider-only observation must retain the existing cause")
			}
			if mode == "expired" || mode == "replaced_version" || mode == "obsolete_rule" {
				switch mode {
				case "expired":
					err = m.storeDB.Model(&initial).Update("expires_at", time.Now().Unix()-1).Error
				case "obsolete_rule":
					err = m.storeDB.Model(&initial).Update("rule_hash", "obsolete").Error
				case "replaced_version":
					old.Version += "-replaced"
					body, marshalErr := json.Marshal(old)
					if marshalErr != nil {
						t.Fatal(marshalErr)
					}
					err = m.storeDB.Model(&initial).Update("body", string(body)).Error
				}
				if err != nil {
					t.Fatal(err)
				}
				if err := m.saveLogChainDiagnoses(t.Context(), &pending, 2); err != nil {
					t.Fatal(err)
				}
				closeDB()
				m, _ = open()
				r := read(t, m)
				if mode == "replaced_version" {
					check(t, r, old.Version, false)
					_, p := head(t, m, r)
					if len(p.ProviderProofs) != 0 || slices.Contains(p.EvidenceRefs, a.EventRef) {
						t.Fatal("stale observation modified a different version")
					}
				} else if r.DiagnosticVersion != "" || len(r.diagnosticSavedProviders) != 0 {
					t.Fatal("stale observation revived an invalid or expired head")
				}
				return
			}
			if mode == "overlapping_readers" {
				other, closeOther := open()
				second := workerRootFixtureTask(other, read(t, other), b)
				if second.Requests[0].DiagnosticVersion != old.Version || len(second.Requests[0].diagnosticSavedProviders) != 0 {
					t.Fatal("both tasks must start from the same head without providers")
				}
				start, done := make(chan struct{}), make(chan error, 2)
				for _, write := range []struct {
					store *Monitor
					task  *logChainInvestigationResult
				}{{m, &pending}, {other, &second}} {
					go func() {
						<-start
						done <- write.store.saveLogChainDiagnoses(t.Context(), write.task, 2)
					}()
				}
				close(start)
				firstErr, secondErr := <-done, <-done
				if firstErr != nil || secondErr != nil {
					t.Fatalf("concurrent saves: %v, %v", firstErr, secondErr)
				}
				closeOther()
				if pending.Requests[0].DiagnosticConflict == second.Requests[0].DiagnosticConflict {
					t.Fatal("the second writer must discover the other provider inside its transaction")
				}
				if second.Requests[0].DiagnosticConflict {
					pending, second = second, pending
				}
				check(t, second.Requests[0], old.Version, false)
				check(t, pending.Requests[0], pending.Requests[0].DiagnosticVersion, true)
			} else {
				if err := m.saveLogChainDiagnoses(t.Context(), &pending, 2); err != nil {
					t.Fatal(err)
				}
				check(t, pending.Requests[0], old.Version, false)
				closeDB()
				m, closeDB = open()
				r := read(t, m)
				check(t, r, old.Version, false)
				record, p := head(t, m, r)
				scope, err := json.Marshal([4]string{r.diagnosticInputHash, root, attempt, "model_provider"})
				if err != nil {
					t.Fatal(err)
				}
				key := m.investigationDigest("logchain-worker-provider-scope-v1", string(scope))
				proof := r.diagnosticSavedProviders[key]
				if proof.Ref != a.EventRef || proof.Digest != m.investigationDigest("logchain-worker-provider-value-v1", key, alpha) {
					t.Fatal("A comparison must be keyed to its exact input, root, attempt and namespace")
				}
				if r.DiagnosticFacts.hasUpstreamIdentity() || r.ProtocolFacts == nil || r.ProtocolFacts.UpstreamRequestID != "" ||
					record.Strength != initial.Strength || record.ExpiresAt != initial.ExpiresAt || p.ExpiresAt != old.ExpiresAt || p.SavedAt != old.SavedAt ||
					len(r.diagnosticSavedProviders) != 1 || !slices.Contains(p.EvidenceRefs, a.EventRef) || !slices.Contains(p.EvidenceRefs, timeout.EventRef) {
					t.Fatal("late A did not persist solely as a comparison operand of the same head")
				}
				if mode == "near_body_limit" {
					if len(record.Body) > 8192 || len(p.EvidenceRefs) > 32 || p.Version != old.Version || p.Diagnosis.Reason != old.Diagnosis.Reason {
						t.Fatal("supplement exceeded the budget or changed the retained diagnosis")
					}
					t.Logf("old_bytes=%d supplemented_bytes=%d refs=%d retained_version=%s", len(aged), len(record.Body), len(p.EvidenceRefs), p.Version)
					return
				}
				if mode == "expired_counterpart" || mode == "expired_complete_counterpart" {
					incoming := b
					if mode == "expired_complete_counterpart" {
						incoming = completeB
					}
					task := workerRootFixtureTask(m, r, incoming)
					investigated := task.Requests[0]
					if !investigated.diagnosticProviderConflictRefs[a.EventRef] || !investigated.diagnosticProviderConflictRefs[incoming.EventRef] ||
						investigated.Diagnosis == nil || !investigated.Diagnosis.Conflict || investigated.Diagnosis.CauseKnown {
						t.Fatal("fixture did not establish the conflict before expiry")
					}
					p.ExpiresAt = time.Now().Unix() - 1
					expiredBody, err := json.Marshal(p)
					if err != nil {
						t.Fatal(err)
					}
					if err := m.storeDB.Model(&record).Updates(map[string]any{"expires_at": p.ExpiresAt, "body": string(expiredBody)}).Error; err != nil {
						t.Fatal(err)
					}
					if err := m.saveLogChainDiagnoses(t.Context(), &task, 3); err != nil {
						t.Fatal(err)
					}
					closeDB()
					m, _ = open()
					fresh := read(t, m)
					for _, current := range []LogChainRow{task.Requests[0], fresh} {
						if current.DiagnosticVersion == old.Version || current.DiagnosticConflict || current.diagnosticProviderConflictRefs[a.EventRef] {
							t.Fatal("expired conflict or version still present")
						}
						if mode == "expired_complete_counterpart" {
							check(t, current, fresh.DiagnosticVersion, false)
						} else if current.Diagnosis != nil && (current.Diagnosis.CauseKnown || current.Diagnosis.Conflict || IncidentResponsibility(current.Diagnosis.ResponsibilityCode).AssignsBlame()) ||
							current.FaultEvidence != nil && (current.FaultEvidence.Conflict || current.FaultEvidence.GovernanceEligible || current.FaultEvidence.Responsibility.AssignsBlame()) {
							t.Fatal("provider-only B cannot borrow a cause from expired A")
						}
						for _, restored := range current.diagnosticSavedProviders {
							if restored.Ref == a.EventRef {
								t.Fatal("the expired provider was restored as a comparison operand")
							}
						}
					}
					if task.Requests[0].DiagnosticVersion != fresh.DiagnosticVersion {
						t.Fatal("task version and reopened row disagree after expiry")
					}
					if fresh.DiagnosticVersion != "" {
						_, p := head(t, m, fresh)
						if mode == "expired_complete_counterpart" && (len(p.EvidenceRefs) != 1 || p.EvidenceRefs[0] != incoming.EventRef || len(p.restorableWorkerProviders()) != 1) {
							t.Fatal("complete B must publish with only its own reference and provider")
						}
						if slices.Contains(p.EvidenceRefs, a.EventRef) || slices.Contains(p.EvidenceRefs, timeout.EventRef) {
							t.Fatal("new publication reused an observation from the expired head")
						}
					}
					return
				}
				for _, e := range []cloudWatchStructuredEvidence{again, sibling, partial, relay} {
					task := workerRootFixtureTask(m, read(t, m), e)
					if err := m.saveLogChainDiagnoses(t.Context(), &task, 3); err != nil {
						t.Fatal(err)
					}
					check(t, task.Requests[0], old.Version, false)
				}
				r = read(t, m)
				_, p = head(t, m, r)
				if len(p.ProviderProofs) != 2 || !slices.Contains(p.EvidenceRefs, relay.EventRef) || !slices.Contains(p.EvidenceRefs, a.EventRef) ||
					slices.Contains(p.EvidenceRefs, sibling.EventRef) || slices.Contains(p.EvidenceRefs, partial.EventRef) {
					t.Fatal("only complete, exact observations in distinct namespaces may supplement the cause")
				}
				task := workerRootFixtureTask(m, r, b)
				if err := m.saveLogChainDiagnoses(t.Context(), &task, 4); err != nil {
					t.Fatal(err)
				}
				pending = task
			}
			closeDB()
			m, _ = open()
			final := read(t, m)
			if final.DiagnosticVersion == old.Version || final.DiagnosticVersion != pending.Requests[0].DiagnosticVersion {
				t.Fatal("counterevidence must publish a new consistent version")
			}
			check(t, final, final.DiagnosticVersion, true)
			_, p := head(t, m, final)
			if !slices.Contains(p.EvidenceRefs, a.EventRef) || !slices.Contains(p.EvidenceRefs, b.EventRef) {
				t.Fatal("missing the exact earlier and later provider references")
			}
		})
	}
}
