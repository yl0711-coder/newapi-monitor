package monitor

import (
	"database/sql"
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

type pendingProviderStore struct {
	t       *testing.T
	fixture *Monitor
	source  *sql.DB
	path    string
}

func (suite pendingProviderStore) open() (*Monitor, func()) {
	t := suite.t
	t.Helper()
	db, err := gorm.Open(sqlite.Open(suite.path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	return &Monitor{cfg: suite.fixture.cfg, storeDB: db}, func() {
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	}
}

func (suite pendingProviderStore) read(m *Monitor, id int) LogChainRow {
	t := suite.t
	t.Helper()
	record := suite.source.QueryRow("SELECT "+logChainSourceColumns("", false)+" FROM logs WHERE id=?", id)
	r, err := m.decodeLogChainSourceRow(record.Scan, false, false, 0)
	if err != nil || r.DiagnosticVersion != "" || r.Diagnosis != nil {
		t.Fatal("expected original SQL input", err)
	}
	rows := []LogChainRow{r}
	if err := m.attachSavedLogChainDiagnoses(t.Context(), rows); err != nil {
		t.Fatal(err)
	}
	return rows[0]
}

func (suite pendingProviderStore) head(m *Monitor, r LogChainRow) (logChainDiagnosticPublication, logChainSavedDiagnosis) {
	t := suite.t
	t.Helper()
	var record logChainDiagnosticPublication
	if err := m.storeDB.Where("reference=?", r.DiagnosticRef).First(&record).Error; err != nil {
		t.Fatal(err)
	}
	var p logChainSavedDiagnosis
	if err := json.Unmarshal([]byte(record.Body), &p); err != nil || p.Version == "" || p.Version != r.DiagnosticVersion ||
		len(record.Body) > 8192 || len(p.EvidenceRefs) > 32 || strings.Contains(record.Body, "pending-alpha") || strings.Contains(record.Body, "pending-beta") {
		t.Fatal("invalid compact provider publication", err)
	}
	return record, p
}

func (suite pendingProviderStore) save(m *Monitor, task *logChainInvestigationResult, at int64) {
	t := suite.t
	t.Helper()
	if err := m.saveLogChainDiagnoses(t.Context(), task, at); err != nil {
		t.Fatal(err)
	}
}

const pendingWorkerRoot = "202612060900101234567898268d9d6qStage"

func TestLogChainPendingProviderDisputedNamespaces(t *testing.T) {
	fixture := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	event := pendingWorkerEventParser(t, fixture)
	const alphaField = `,"provider_request_id":"pending-alpha"`
	const betaField = `,"provider_request_id":"pending-beta"`
	const relayField = `,"relay_request_id":"private-relay-first"`
	const policy = `,"admin_info":{"request_policy":[{"attempt":1,"attempt_id":"try-1","channel_id":7,"provider_request_id":"pending-beta"}]}`
	alpha := event("alpha", "try-1", alphaField)
	beta := event("beta", "try-1", betaField)
	relay := event("relay", "try-1", relayField)
	inside := event("one-worker", "try-1", alphaField+policy+relayField)
	repeat := event("later-alpha", "try-1", alphaField)
	counter := event("other-relay", "try-1", `,"relay_request_id":"private-relay-second"`)
	for _, mode := range []string{"peer", "peer_reversed", "direct_sql", "worker_policy", "late_relay"} {
		t.Run(mode, func(t *testing.T) {
			source := newFakeProdDB(t)
			suite := pendingProviderStore{t, fixture, source, filepath.Join(t.TempDir(), "namespaces.db")}
			sqlFields := ""
			batch := []cloudWatchStructuredEvidence{alpha, beta, relay}
			firstRefs := []string{alpha.EventRef, beta.EventRef}
			relayRef := relay.EventRef
			switch mode {
			case "peer_reversed":
				slices.Reverse(batch)
			case "direct_sql":
				sqlFields = alphaField
				batch, firstRefs = []cloudWatchStructuredEvidence{beta, relay}, []string{beta.EventRef}
			case "worker_policy":
				batch, firstRefs, relayRef = []cloudWatchStructuredEvidence{inside}, []string{inside.EventRef}, inside.EventRef
			case "late_relay":
				batch = []cloudWatchStructuredEvidence{alpha, beta}
			}
			raw := `{"channel_id":7,"retry_attempt":1,"attempt_id":"try-1","stream_status":{"end_reason":"eof"}` + sqlFields + "}"
			if _, err := source.Exec("INSERT INTO logs(id,created_at,type,channel_id,request_id,is_stream,other) VALUES(1,100,2,7,?,1,?)", pendingWorkerRoot, raw); err != nil {
				t.Fatal(err)
			}
			write := func(at int64, events ...cloudWatchStructuredEvidence) {
				t.Helper()
				m, closeDB := suite.open()
				defer closeDB()
				if at == 1 {
					if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
						t.Fatal(err)
					}
				}
				task := workerRootFixtureTask(m, suite.read(m, 1), events...)
				suite.save(m, &task, at)
			}
			check := func(wantRelay, relayDisputed bool) logChainDiagnosticPublication {
				t.Helper()
				m, closeDB := suite.open()
				defer closeDB()
				r := suite.read(m, 1)
				record, p := suite.head(m, r)
				if !r.DiagnosticConflict || r.Diagnosis.CauseKnown || r.Diagnosis.ResponsibilityCode != string(RespInsufficientEvidence) ||
					r.FaultEvidence == nil || r.FaultEvidence.GovernanceEligible || p.Protocol == nil || !p.Protocol.IdentityConflict {
					t.Fatal("expected an unassigned identity dispute after reopening")
				}
				modelKey := m.workerProviderScope(&r, "try-1", "model_provider")
				relayKey := m.workerProviderScope(&r, "try-1", "upstream_relay")
				if !p.validDisputedProviderScopes() || !slices.Contains(p.DisputedProviderScopes, modelKey) ||
					slices.Contains(p.DisputedProviderScopes, relayKey) != relayDisputed {
					t.Fatal("incorrect namespace was marked disputed")
				}
				if _, exists := r.diagnosticSavedProviders[modelKey]; exists {
					t.Fatal("the model-provider dispute was replaced by a single value")
				}
				proof, exists := r.diagnosticSavedProviders[relayKey]
				if exists != wantRelay || exists && (proof.Ref != relayRef || !slices.Contains(p.EvidenceRefs, relayRef)) ||
					len(r.diagnosticSavedProviders) != len(p.ProviderProofs) || len(p.ProviderProofs) > 1 {
					t.Fatal("independent relay comparison was lost or restored from a disputed value")
				}
				for _, ref := range firstRefs {
					if !slices.Contains(p.EvidenceRefs, ref) {
						t.Fatal("previous model-provider dispute lost its originating event")
					}
				}
				if relayDisputed && (!slices.Contains(p.EvidenceRefs, relayRef) || !slices.Contains(p.EvidenceRefs, counter.EventRef)) {
					t.Fatal("relay dispute lost one of its two witnesses")
				}
				public, err := json.Marshal(r)
				if err != nil || strings.Contains(string(public), modelKey) || strings.Contains(string(public), relayKey) ||
					exists && strings.Contains(string(public), proof.Digest) || strings.Contains(record.Body, "private-relay-") {
					t.Fatal("provider comparison crossed its publication boundary", err)
				}
				return record
			}
			write(1, batch...)
			first := check(mode != "late_relay", false)
			if mode == "late_relay" {
				write(2, relay)
				next := check(true, false)
				if next.EvaluatedAt != first.EvaluatedAt || next.ExpiresAt != first.ExpiresAt || next.Strength != first.Strength {
					t.Fatal("late relay metadata advanced the pending conflict head")
				}
			}
			write(3, repeat)
			before := check(true, false)
			write(4, counter)
			last := check(false, true)
			if last.EvaluatedAt <= before.EvaluatedAt {
				t.Fatal("new relay dispute did not publish")
			}
		})
	}
}

func pendingWorkerEventParser(t *testing.T, fixture *Monitor) func(string, string, string) cloudWatchStructuredEvidence {
	t.Helper()
	parser, err := fixture.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	return func(ref, attempt, payload string) cloudWatchStructuredEvidence {
		msg := "[ERR] 2026/12/06 - 09:00:00 | " + pendingWorkerRoot + ` | relay error {"channel_id":7,"retry_attempt":1,"attempt_id":"` + attempt + `"` + payload + "}"
		e, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: ref, TimestampMS: 110000, Message: msg})
		if err != nil || e.Diagnostic == nil || !validSHA256Hex(e.EventRef) {
			t.Fatal("invalid parsed Worker fixture", err)
		}
		return e
	}
}

func TestLogChainPendingWorkerProviderPublication(t *testing.T) {
	const raw = `{"channel_id":7,"retry_attempt":1,"attempt_id":"try-1","stream_status":{"end_reason":"eof"}}`
	const alpha = `,"provider_request_id":"pending-alpha"`
	const beta = `,"provider_request_id":"pending-beta"`
	const timer = `,"error_source":"upstream","transport_error":"response_header_timeout"`
	const pending = timer + `,"failure_stage":"redacted"`
	const known = timer + `,"failure_stage":"await_response_headers"`
	fixture := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	source := newFakeProdDB(t)
	for id := 1; id <= 2; id++ {
		if _, err := source.Exec("INSERT INTO logs(id,created_at,type,channel_id,request_id,is_stream,other) VALUES(?,100,2,7,?,1,?)", id, pendingWorkerRoot, raw); err != nil {
			t.Fatal(err)
		}
	}
	event := pendingWorkerEventParser(t, fixture)
	first := event("pending-alpha", "try-1", alpha+pending)
	second := event("better-measured", "try-1", alpha+pending+`,"connect_ms":7,"request_method":"POST"`)
	thirdA := event("confirmed-alpha", "try-1", alpha+known)
	thirdB := event("confirmed-beta", "try-1", beta+known)
	owner := event("incompatible-owner", "try-1", `,"error_source":"platform"`)
	terminal := event("incompatible-terminal", "try-1", `,"stream_status":{"response_status":"failed"},"stream_delivery":{"terminal_event_type":"response.completed"}`)
	withoutID := event("pending-no-provider", "try-1", pending)
	laterA := event("only-alpha", "try-1", alpha)
	for _, mode := range []string{"confirmed", "conflict", "overlap", "late_relay_scope", "weaker_refresh", "legacy_without_proof", "missing_origin", "other_row",
		"owner_with_alpha", "owner_after_alpha", "owner_then_late_alpha", "terminal_with_alpha"} {
		t.Run(mode, func(t *testing.T) {
			suite := pendingProviderStore{t, fixture, source, filepath.Join(t.TempDir(), "pending.db")}
			open, read, head, save := suite.open, suite.read, suite.head, suite.save
			var concurrent logChainInvestigationResult
			firstVersion := ""
			alphaRef := first.EventRef
			var otherConflictRef string
			func() {
				writer, closeDB := open()
				defer closeDB()
				if err := writer.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
					t.Fatal(err)
				}
				if mode == "overlap" {
					other, closeOther := open()
					defer closeOther()
					concurrent = workerRootFixtureTask(other, read(other, 1), thirdB)
				}
				events := []cloudWatchStructuredEvidence{first}
				if mode == "owner_then_late_alpha" {
					events = []cloudWatchStructuredEvidence{withoutID}
					alphaRef = laterA.EventRef
				}
				switch mode {
				case "owner_with_alpha", "owner_then_late_alpha":
					events = append(events, owner)
					otherConflictRef = owner.EventRef
				case "terminal_with_alpha":
					events = append(events, terminal)
					otherConflictRef = terminal.EventRef
				}
				task := workerRootFixtureTask(writer, read(writer, 1), events...)
				save(writer, &task, 1)
				r := task.Requests[0]
				record, p := head(writer, r)
				wantProofs := 1
				if mode == "owner_then_late_alpha" {
					wantProofs = 0
				}
				if r.Diagnosis == nil || r.Diagnosis.CauseKnown || r.DiagnosticConflict != (otherConflictRef != "") || !r.diagnosticBoundRefs[events[0].EventRef] ||
					len(p.restorableWorkerProviders()) != wantProofs || !slices.Contains(p.EvidenceRefs, events[0].EventRef) ||
					otherConflictRef != "" && !slices.Contains(p.EvidenceRefs, otherConflictRef) {
					t.Fatal("pending first cause lost the exact provider")
				}
				firstVersion = p.Version
				if mode == "legacy_without_proof" || mode == "missing_origin" {
					if mode == "legacy_without_proof" {
						p.ProviderProofs = nil
					} else {
						for k, proof := range p.ProviderProofs {
							proof.Ref = strings.Repeat("0", 64)
							p.ProviderProofs[k] = proof
						}
					}
					body, err := json.Marshal(p)
					if err != nil {
						t.Fatal(err)
					}
					if err := writer.storeDB.Model(&record).UpdateColumn("body", string(body)).Error; err != nil {
						t.Fatal(err)
					}
				}
			}()
			if mode == "confirmed" || mode == "conflict" || mode == "weaker_refresh" || mode == "late_relay_scope" || mode == "owner_after_alpha" || mode == "owner_then_late_alpha" {
				func() {
					m, closeDB := open()
					defer closeDB()
					r := read(m, 1)
					old, _ := head(m, r)
					if (len(r.diagnosticSavedProviders) == 1) != (mode != "owner_then_late_alpha") || r.ProtocolFacts.UpstreamRequestID != "" || r.DiagnosticFacts.hasUpstreamIdentity() {
						t.Fatal("a pending comparison must remain private and cannot supply an upstream identity")
					}
					events := []cloudWatchStructuredEvidence{second}
					switch mode {
					case "weaker_refresh":
						events = []cloudWatchStructuredEvidence{event("sibling", "try-2", beta), event("weak-beta", "try-1", beta+`,"error_truncated":true`)}
					case "late_relay_scope":
						events = []cloudWatchStructuredEvidence{event("relay-only", "try-1", `,"relay_request_id":"scoped-relay"`)}
					case "owner_after_alpha":
						events = []cloudWatchStructuredEvidence{owner}
						otherConflictRef = owner.EventRef
					case "owner_then_late_alpha":
						events = []cloudWatchStructuredEvidence{laterA}
					}
					task := workerRootFixtureTask(m, r, events...)
					save(m, &task, 2)
					r = read(m, 1)
					next, p := head(m, r)
					if r.Diagnosis.CauseKnown || r.DiagnosticConflict != (otherConflictRef != "") || !slices.Contains(p.EvidenceRefs, alphaRef) ||
						otherConflictRef != "" && !slices.Contains(p.EvidenceRefs, otherConflictRef) {
						t.Fatal("pending progress discarded the original comparison witness")
					}
					if mode == "confirmed" || mode == "conflict" {
						if p.Version == firstVersion {
							t.Fatal("a richer independent pending diagnosis must publish a new version")
						}
					}
					if mode == "late_relay_scope" && (len(r.diagnosticSavedProviders) != 2 || !slices.Contains(p.EvidenceRefs, events[0].EventRef) ||
						next.ExpiresAt != old.ExpiresAt || next.EvaluatedAt != old.EvaluatedAt || next.Strength != old.Strength || p.Version != firstVersion) {
						t.Fatal("adding the independent late namespace changed the pending verdict or lost an origin")
					}
				}()
			}
			finalEvent, id := thirdB, 1
			conflict := mode != "confirmed" && mode != "other_row" && mode != "legacy_without_proof" && mode != "missing_origin"
			if mode == "confirmed" {
				finalEvent = thirdA
			}
			if mode == "other_row" {
				id = 2
			}
			version := ""
			func() {
				m, closeDB := open()
				defer closeDB()
				task := concurrent
				if mode != "overlap" {
					input := read(m, id)
					if (mode == "legacy_without_proof" || mode == "missing_origin" || mode == "other_row") && len(input.diagnosticSavedProviders) != 0 {
						t.Fatal("unverified old or unrelated provider comparison restored")
					}
					task = workerRootFixtureTask(m, input, finalEvent)
				}
				save(m, &task, 3)
				version = task.Requests[0].DiagnosticVersion
			}()
			reader, closeDB := open()
			defer closeDB()
			r := read(reader, id)
			_, p := head(reader, r)
			if version == "" || version == firstVersion || r.DiagnosticVersion != version || r.Diagnosis.CauseKnown == conflict || r.DiagnosticConflict != conflict ||
				r.FaultEvidence == nil || conflict && (r.FaultEvidence.GovernanceEligible || r.Diagnosis.ResponsibilityCode != string(RespInsufficientEvidence)) ||
				!conflict && r.Diagnosis.ResponsibilityCode != string(RespUpstream) {
				t.Fatal("wrong reopened verdict, version or governance projection")
			}
			if !slices.Contains(p.EvidenceRefs, finalEvent.EventRef) || (conflict || mode == "confirmed") && !slices.Contains(p.EvidenceRefs, alphaRef) ||
				otherConflictRef != "" && !slices.Contains(p.EvidenceRefs, otherConflictRef) {
				t.Fatal("missing bound pending/final provider provenance")
			}
			if conflict {
				task := workerRootFixtureTask(reader, read(reader, id), laterA)
				save(reader, &task, 4)
				recheck := read(reader, id)
				_, last := head(reader, recheck)
				wantProofs := 0
				if mode == "late_relay_scope" {
					wantProofs = 1
				}
				if recheck.DiagnosticVersion != version || !recheck.DiagnosticConflict || len(last.restorableWorkerProviders()) != wantProofs ||
					!slices.Contains(last.EvidenceRefs, alphaRef) || !slices.Contains(last.EvidenceRefs, finalEvent.EventRef) {
					t.Fatal("a later single provider overwrote a previously proved identity conflict")
				}
			}
		})
	}
}
