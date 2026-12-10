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

func TestLogChainCompactOwnerUsesClosedEnum(t *testing.T) {
	const private = "fixture free-form source text"
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	for _, tc := range []struct{ raw, saved string }{{"NewAPI", "platform"}, {private, "unknown"}} {
		f := &LogChainDiagnosticFacts{}
		f.put("error_source", tc.raw, private, 100, "request")
		r := LogChainRow{RequestID: "fixture-root-owner", DiagnosticFacts: f, Diagnosis: &LogChainDiagnosis{
			ErrorSource: tc.raw, Variables: map[string]string{"error_source": tc.raw}}}
		p, err := m.compactLogChainDiagnosis(r, nil, 100)
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(p)
		if err != nil || strings.Contains(string(body), private) || p.Diagnosis.ErrorSource != tc.saved || p.Diagnosis.Variables["error_source"] != tc.saved {
			t.Fatal("publication must contain only the canonical source enum")
		}
		owner, stored := p.Fields["error_source"]
		if stored != (tc.saved != "unknown") || stored && owner.Value != tc.saved {
			t.Fatal("only a known owner may become a comparison operand")
		}
	}
}

func TestLogChainWorkerOwnerCounterevidenceAfterRestart(t *testing.T) {
	const root = "202612060900101234567898268d9d6qStage"
	const attempt = "fixture-attempt-owner"
	const raw = `{"attempt_id":"` + attempt + `","stream_status":{"end_reason":"eof"}}`
	const provider = "fixture-private-provider-id"
	const bodyMarker = "fixture-private-customer-body"
	writer := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	parser, err := writer.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	row := func(m *Monitor) LogChainRow {
		r := LogChainRow{ID: 11, RequestID: root, ChannelID: 7, Type: 2, CreatedAt: 100, UseTime: 20, UseTimeKnown: true,
			DiagnosticFacts: logChainParseDiagnosticAcquisitionFacts("", raw, "logs", 100)}
		r.diagnosticInputHash = m.logChainDiagnosticInput(r, raw)
		return r
	}
	event := func(ref, phase, id, fields string) cloudWatchStructuredEvidence {
		t.Helper()
		msg := "[INFO] 2026/12/06 - 09:00:00 | " + root + " | relay " + phase + ` {"attempt_id":"` + id + `",` + fields + "}"
		e, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: ref, TimestampMS: 110000, Message: msg})
		if err != nil || e.EventRef == "" || e.Diagnostic == nil {
			t.Fatalf("parse fixture event %s: %v", ref, err)
		}
		return e
	}
	otherAttempt := event("owner-other", "end", "fixture-other-attempt", `"error_source":"platform"`)
	weak := event("owner-unknown", "end", attempt, `"error_source":"`+bodyMarker+`"`)
	unknown := event("unknown", "end", attempt, `"error_source":"unknown"`)
	platform := event("owner-platform", "end", attempt, `"error_source":"newapi"`)
	broad := event("owner-broad", "end", attempt, `"error_source":"upstream"`)
	providerEvent := event("owner-provider", "end", attempt, `"error_source":"provider"`)
	relay := event("owner-relay", "end", attempt, `"error_source":"relay"`)
	const headerTimeout = `"failure_stage":"await_response_headers","received_response_headers":false,"transport_error":"response_header_timeout",`
	timeout := event("owner-upstream", "error", attempt, headerTimeout+`"error_source":"upstream","upstream_request_id":"`+provider+`","customer_body":"`+bodyMarker+`"`)
	providerTimeout := event("timeout-provider", "error", attempt, headerTimeout+`"error_source":"provider"`)
	timerOnly := event("timer-only", "error", attempt, `"failure_stage":"await_response_headers","received_response_headers":false,"transport_error":"response_header_timeout"`)
	unknownTimeout := event("timeout-unknown", "error", attempt, headerTimeout+`"error_source":"unknown"`)
	direct := workerRootFixtureTask(writer, row(writer), unknownTimeout).Requests[0]
	if direct.Diagnosis == nil || direct.Diagnosis.ResponsibilityCode != string(RespInsufficientEvidence) || direct.FaultEvidence.GovernanceEligible {
		t.Fatal("an unknown source and a known timer cannot assign upstream responsibility")
	}
	t.Run("overlapping_owner_tasks", func(t *testing.T) {
		var padded []cloudWatchStructuredEvidence
		for i := 0; i < 32; i++ {
			// Each disputes the retained timeout, but its broad owner is compatible.
			padded = append(padded, event("other-milestone-"+strconv.Itoa(i), "end", attempt, `"received_response_headers":true,"error_source":"upstream"`))
		}
		padded = append(padded, relay)
		partial := event("partial-owner", "end", attempt, `"error_source":"platform","error_truncated":true`)
		for _, tc := range []struct {
			name, want string
			start      int64
			initial    cloudWatchStructuredEvidence
			incoming   []cloudWatchStructuredEvidence
		}{
			{"later", "conflict", 3, timeout, []cloudWatchStructuredEvidence{platform}},
			{"earlier", "conflict", 1, timeout, []cloudWatchStructuredEvidence{platform}},
			{"sql_owner_confirmed_by_worker", "conflict", 1, timeout, []cloudWatchStructuredEvidence{platform}},
			{"sql_owner_worker_only_supplies_timer", "conflict", 1, timerOnly, []cloudWatchStructuredEvidence{platform}},
			{"later_at_limit", "conflict", 3, providerTimeout, padded},
			{"earlier_at_limit", "conflict", 1, providerTimeout, padded},
			{"compatible_broad", "retain", 1, providerTimeout, []cloudWatchStructuredEvidence{broad}},
			{"compatible_specific", "retain", 1, timeout, []cloudWatchStructuredEvidence{providerEvent}},
			{"unknown", "retain", 1, timeout, []cloudWatchStructuredEvidence{unknown}},
			{"incomplete", "retain", 1, timeout, []cloudWatchStructuredEvidence{partial}},
			{"other_attempt", "retain", 1, timeout, []cloudWatchStructuredEvidence{otherAttempt}},
			{"expired_before_save", "expire", 1, timeout, []cloudWatchStructuredEvidence{platform}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "owners.sqlite")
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
					closeDB := func() {
						if err := pool.Close(); err != nil {
							t.Error(err)
						}
					}
					t.Cleanup(closeDB)
					return &Monitor{cfg: writer.cfg, storeDB: db}, closeDB
				}
				read := func(m *Monitor) LogChainRow {
					t.Helper()
					r := row(m)
					if strings.HasPrefix(tc.name, "sql_owner_") {
						withOwner := `{"error_source":"upstream",` + raw[1:]
						r.DiagnosticFacts = logChainParseDiagnosticAcquisitionFacts("", withOwner, "logs", r.CreatedAt)
						r.diagnosticInputHash = m.logChainDiagnosticInput(r, withOwner)
					}
					rows := []LogChainRow{r}
					if err := m.attachSavedLogChainDiagnoses(t.Context(), rows); err != nil {
						t.Fatal(err)
					}
					return rows[0]
				}
				head := func(m *Monitor) (logChainDiagnosticPublication, logChainSavedDiagnosis) {
					t.Helper()
					var record logChainDiagnosticPublication
					if err := m.storeDB.Where("reference=?", m.logChainDiagnosticReference(row(m))).First(&record).Error; err != nil {
						t.Fatal(err)
					}
					var p logChainSavedDiagnosis
					if err := json.Unmarshal([]byte(record.Body), &p); err != nil {
						t.Fatal(err)
					}
					return record, p
				}
				left, closeLeft := open()
				right, closeRight := open()
				if err := left.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
					t.Fatal(err)
				}
				first := workerRootFixtureTask(left, read(left), tc.initial)
				source := read(right)
				if first.Requests[0].DiagnosticVersion != "" || source.DiagnosticVersion != "" {
					t.Fatal("both tasks must read empty heads")
				}
				second := workerRootFixtureTask(right, source, tc.incoming...)
				if err := left.saveLogChainDiagnoses(t.Context(), &first, 2); err != nil {
					t.Fatal(err)
				}
				record, initial := head(left)
				ownerRef := tc.initial.EventRef
				if tc.initial.EventRef == timerOnly.EventRef {
					ownerRef = "" // The first Worker confirms the timer. SQL supplies the owner.
				}
				if initial.Version == "" || initial.verifiedWorkerOperandRef("error_source") != ownerRef || record.EvaluatedAt != 2 {
					t.Fatal("the current verdict must carry the original bound owner")
				}
				if tc.want == "expire" {
					second = workerRootFixtureTask(right, read(right), tc.incoming...)
					if second.Requests[0].Diagnosis == nil || !second.Requests[0].Diagnosis.Conflict {
						t.Fatal("the old owner must still contradict the new event during lookup")
					}
					initial.ExpiresAt = time.Now().Unix() - 1
					body, err := json.Marshal(initial)
					if err != nil {
						t.Fatal(err)
					}
					if err := left.storeDB.Model(&record).Updates(map[string]any{"expires_at": initial.ExpiresAt, "body": string(body)}).Error; err != nil {
						t.Fatal(err)
					}
				}
				closeLeft()
				if err := right.saveLogChainDiagnoses(t.Context(), &second, tc.start); err != nil {
					t.Fatal(err)
				}
				closeRight()
				reader, _ := open()
				latest := read(reader)
				if tc.want == "expire" {
					for _, r := range []LogChainRow{second.Requests[0], latest} {
						if r.DiagnosticVersion == initial.Version || r.DiagnosticConflict || r.Diagnosis != nil && (r.Diagnosis.Conflict || r.Diagnosis.CauseKnown) {
							t.Fatal("expired owner revived its verdict or vetoed the incoming event")
						}
					}
					return
				}
				finalRecord, final := head(reader)
				if tc.want == "retain" {
					if finalRecord != record || latest.DiagnosticVersion != initial.Version || latest.DiagnosticConflict || latest.Diagnosis == nil || !latest.Diagnosis.CauseKnown {
						t.Fatal("an incomplete, compatible or unrelated observation changed the head")
					}
					return
				}
				for _, r := range []LogChainRow{second.Requests[0], latest} {
					if r.DiagnosticVersion != final.Version || final.Version == "" || final.Version == initial.Version || !r.DiagnosticConflict ||
						r.Diagnosis == nil || r.Diagnosis.CauseKnown || r.Diagnosis.ResponsibilityCode != string(RespInsufficientEvidence) || r.FaultEvidence == nil || r.FaultEvidence.GovernanceEligible {
						t.Fatal("the delayed owner must publish a new pending verdict and exclude governance")
					}
				}
				counter := tc.incoming[len(tc.incoming)-1].EventRef
				if finalRecord.EvaluatedAt != max(record.EvaluatedAt, tc.start) || len(final.EvidenceRefs) < 2 || len(final.EvidenceRefs) > 32 ||
					!slices.Contains(final.EvidenceRefs[:2], tc.initial.EventRef) || !slices.Contains(final.EvidenceRefs[:2], counter) {
					t.Fatal("the committed high-water mark and both bound owner references must survive reopening")
				}
			})
		}
	})
	for _, tc := range []struct {
		name, variant, initialOwner, latestOwner string
		first                                    cloudWatchStructuredEvidence
		counters                                 []cloudWatchStructuredEvidence
	}{
		{"platform", "response_header_timeout", "upstream", "platform", timeout, []cloudWatchStructuredEvidence{platform}},
		{"unknown_then_platform", "response_header_timeout", "upstream", "platform", timeout, []cloudWatchStructuredEvidence{unknown, platform}},
		{"platform_then_unknown", "response_header_timeout", "upstream", "platform", timeout, []cloudWatchStructuredEvidence{platform, unknown}},
		{"broad_unknown_relay", "response_header_timeout", "model_provider", "upstream_relay", providerTimeout, []cloudWatchStructuredEvidence{broad, unknown, relay}},
		{"relay_unknown_broad", "response_header_timeout", "model_provider", "upstream_relay", providerTimeout, []cloudWatchStructuredEvidence{relay, unknown, broad}},
		{"content_without_headers", "midstream_reset", "upstream", "",
			event("content-produced", "error", attempt, `"error_source":"upstream","transport_error":"upstream_reset","produced_content":true`),
			[]cloudWatchStructuredEvidence{event("no-headers", "end", attempt, `"received_response_headers":false`)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "owners.sqlite")
			open := func(m *Monitor) func() {
				t.Helper()
				store, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
				if err != nil {
					t.Fatal(err)
				}
				m.storeDB = store
				db, err := store.DB()
				if err != nil {
					t.Fatal(err)
				}
				return func() {
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}
				}
			}
			read := func(m *Monitor) LogChainRow {
				t.Helper()
				rows := []LogChainRow{row(m)}
				if err := m.attachSavedLogChainDiagnoses(t.Context(), rows); err != nil || rows[0].DiagnosticVersion == "" {
					t.Fatalf("read fresh row: %v", err)
				}
				return rows[0]
			}
			publication := func(m *Monitor, want string, refs ...string) {
				t.Helper()
				var record logChainDiagnosticPublication
				if err := m.storeDB.Where("reference=?", m.logChainDiagnosticReference(row(m))).First(&record).Error; err != nil {
					t.Fatal(err)
				}
				for _, private := range []string{root, attempt, provider, bodyMarker} {
					if strings.Contains(record.Body, private) {
						t.Fatal("publication contains private fixture data")
					}
				}
				var p logChainSavedDiagnosis
				if err := json.Unmarshal([]byte(record.Body), &p); err != nil {
					t.Fatal(err)
				}
				if p.Fields["error_source"].Value != want || len(p.EvidenceRefs) != len(refs) {
					t.Fatal("unexpected saved owner or reference count")
				}
				for _, ref := range refs {
					if !slices.Contains(p.EvidenceRefs, ref) {
						t.Fatal("missing bound redacted evidence reference")
					}
				}
			}
			checkConflict := func(r LogChainRow) {
				t.Helper()
				if r.Diagnosis == nil || r.Diagnosis.CauseKnown || !r.Diagnosis.Conflict || r.Diagnosis.Variant != "evidence_gap" ||
					r.Diagnosis.ResponsibilityCode != string(RespInsufficientEvidence) || r.FaultEvidence == nil || r.FaultEvidence.GovernanceEligible {
					t.Fatal("same-attempt counterevidence did not withdraw upstream responsibility")
				}
			}
			version := ""
			func() {
				closeWriter := open(writer)
				defer closeWriter()
				if err := writer.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
					t.Fatal(err)
				}
				initial := workerRootFixtureTask(writer, row(writer), tc.first)
				r := initial.Requests[0]
				if !r.diagnosticBoundRefs[tc.first.EventRef] || r.Diagnosis == nil || !r.Diagnosis.CauseKnown || r.Diagnosis.Variant != tc.variant ||
					r.FaultEvidence == nil || !r.FaultEvidence.GovernanceEligible {
					t.Fatal("first event did not establish upstream responsibility")
				}
				if err := writer.saveLogChainDiagnoses(t.Context(), &initial, 1); err != nil {
					t.Fatal(err)
				}
				version = initial.Requests[0].DiagnosticVersion
				publication(writer, tc.initialOwner, tc.first.EventRef)
			}()
			newVersion := ""
			func() {
				reader := &Monitor{cfg: writer.cfg}
				closeReader := open(reader)
				defer closeReader()
				loaded := read(reader)
				source := loaded.DiagnosticFacts.Fields["error_source"]
				if loaded.DiagnosticVersion != version || source.Value != tc.initialOwner || source.Scope != "saved_diagnosis" || loaded.DiagnosticFacts.value("error_source") != "" {
					t.Fatal("saved owner must only corroborate or contradict new evidence")
				}
				if tc.variant == "midstream_reset" {
					produced := loaded.DiagnosticFacts.Fields["produced_content"]
					if produced.Value != "true" || produced.Scope != "saved_diagnosis" || loaded.DiagnosticFacts.value("produced_content") != "" {
						t.Fatal("saved content observation must be comparison-only")
					}
				}
				for i, events := range [][]cloudWatchStructuredEvidence{nil, {otherAttempt}, {weak}, {unknown}, {unknown, providerEvent}, {providerEvent, unknown}, {broad}} {
					control := workerRootFixtureTask(reader, read(reader), events...)
					r := control.Requests[0]
					if r.diagnosticBoundRefs[otherAttempt.EventRef] || r.Diagnosis == nil || !r.Diagnosis.CauseKnown || r.Diagnosis.ResponsibilityCode != string(RespUpstream) || r.FaultEvidence.GovernanceEligible {
						t.Fatal("absent or unrelated owner displaced the existing verdict")
					}
					if len(events) == 1 && events[0].EventRef == unknown.EventRef {
						owner := r.DiagnosticFacts.Fields["error_source"]
						if owner.Value != tc.initialOwner || owner.Scope != "saved_diagnosis" || r.DiagnosticFacts.value("error_source") != "" {
							t.Fatal("unknown event removed or promoted the saved comparison operand")
						}
					}
					if r.diagnosticBoundRefs[providerEvent.EventRef] && logChainErrorOwner(r.DiagnosticFacts.value("error_source")) != "model_provider" {
						t.Fatal("unknown event hid the explicit provider observation")
					}
					if err := reader.saveLogChainDiagnoses(t.Context(), &control, int64(i+2)); err != nil {
						t.Fatal(err)
					}
					if got := read(reader); got.DiagnosticVersion != version || got.DiagnosticConflict {
						t.Fatal("control replaced the published version")
					}
				}
				wantRefs := []string{tc.first.EventRef}
				if tc.initialOwner == "model_provider" {
					current := workerRootFixtureTask(reader, read(reader), timeout)
					live := current.Requests[0]
					if live.DiagnosticFacts.value("error_source") != "upstream" || !live.FaultEvidence.GovernanceEligible {
						t.Fatal("only the live generic source and timer may support the new attribution")
					}
					if err := reader.saveLogChainDiagnoses(t.Context(), &current, 9); err != nil {
						t.Fatal(err)
					}
					if current.Requests[0].DiagnosticVersion == version {
						t.Fatal("live generic timeout did not publish")
					}
					version = current.Requests[0].DiagnosticVersion
					wantRefs = append(wantRefs, timeout.EventRef)
					publication(reader, tc.initialOwner, wantRefs...)
				}
				next := workerRootFixtureTask(reader, read(reader), tc.counters...)
				for _, e := range tc.counters {
					if !next.Requests[0].diagnosticBoundRefs[e.EventRef] {
						t.Fatal("same root and attempt did not bind")
					}
					wantRefs = append(wantRefs, e.EventRef)
				}
				checkConflict(next.Requests[0])
				if err := reader.saveLogChainDiagnoses(t.Context(), &next, 10); err != nil {
					t.Fatal(err)
				}
				newVersion = next.Requests[0].DiagnosticVersion
				if newVersion == version || !next.Requests[0].DiagnosticConflict {
					t.Fatal("new conflict version did not supersede the known cause")
				}
				publication(reader, tc.latestOwner, wantRefs...)
			}()
			finalReader := &Monitor{cfg: writer.cfg}
			closeReader := open(finalReader)
			defer closeReader()
			latest := read(finalReader)
			checkConflict(latest)
			if !latest.DiagnosticConflict || latest.DiagnosticVersion != newVersion {
				t.Fatal("another restart lost the conflict publication")
			}
		})
	}
}
