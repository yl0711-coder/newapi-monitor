package monitor

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

func TestLogChainWorkerPhaseObservations(t *testing.T) {
	writer := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	parser, err := writer.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	const root = "202612060900101234567898268d9d6qStage"
	const raw = `{"attempt_id":"try-1","stream_status":{"end_reason":"eof"}}`
	rawRow := func(m *Monitor, id int64) LogChainRow {
		r := LogChainRow{ID: id, RequestID: root, ChannelID: 7, Type: 2, CreatedAt: 100, UseTime: 20, UseTimeKnown: true,
			DiagnosticFacts: logChainParseDiagnosticAcquisitionFacts("", raw, "logs", 100)}
		r.diagnosticInputHash = m.logChainDiagnosticInput(r, raw)
		return r
	}
	event := func(caption, ref string, seconds int64, fields string) cloudWatchStructuredEvidence {
		t.Helper()
		msg := "[INFO] 2026/12/06 - 09:00:00 | " + root + " | " + caption + ` {"attempt_id":"try-1",` + fields + "}"
		e, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: ref, TimestampMS: seconds * 1000, Message: msg})
		if err != nil || e.Diagnostic == nil {
			t.Fatalf("parse %s: %v", ref, err)
		}
		e.EvidenceLevel = "exact"
		return e
	}
	start := event("relay start", "start", 100, `"received_response_headers":false,"received_first_event":false,"received_first_content":false`)
	response := event("", "response", 103, `"event_type":"relay.response","received_response_headers":true,"received_first_event":true,"received_first_content":false`)
	firstEvent := event("relay error", "first-event", 110, `"received_response_headers":true,"received_first_event":false,"failure_stage":"first_event","transport_error":"first_event_timeout","error_source":"upstream"`)
	midstream := event("relay error", "midstream", 110, `"received_first_content":true,"failure_stage":"stream_idle","transport_error":"stream_idle_timeout","error_source":"upstream"`)
	headerTimeout := event("relay error", "header-timeout", 110, `"received_response_headers":false,"failure_stage":"await_response_headers","transport_error":"response_header_timeout","error_source":"upstream"`)
	completed := event("relay end", "completed-event", 111, `"stream_delivery":{"terminal_event_type":"response.completed"}`)
	produced := event("relay response", "produced", 105, `"produced_content":true`)
	// Review fixtures with a known attempt identity and no source-side timeout or stage.
	type sample struct {
		name, variant string
		events        []cloudWatchStructuredEvidence
	}
	cases := []sample{
		{"start_to_first_event", "first_event_timeout", []cloudWatchStructuredEvidence{start, firstEvent}},
		{"start_response_to_content", "midstream_idle_timeout", []cloudWatchStructuredEvidence{start, response, midstream}},
		{"terminal_milestone_disagreement", "", []cloudWatchStructuredEvidence{firstEvent, event("relay end", "received", 111, `"received_first_event":true`)}},
		{"terminal_stage_disagreement", "", []cloudWatchStructuredEvidence{firstEvent, event("relay end", "other-stage", 111, `"failure_stage":"first_content"`)}},
		{"terminal_timeout_disagreement", "", []cloudWatchStructuredEvidence{firstEvent, event("relay end", "other-timeout", 111, `"transport_error":"first_content_timeout"`)}},
		{"dial_and_first_event_timeout", "", []cloudWatchStructuredEvidence{firstEvent, event("relay end", "dial-timeout", 111, `"transport_error":"dial_timeout"`)}},
		{"eof_before_conflicting_timers", "", []cloudWatchStructuredEvidence{
			event("relay end", "eof", 111, `"transport_error":"eof"`), event("relay error", "dial", 110, `"transport_error":"dial_timeout"`), firstEvent}},
		{"unknown_before_conflicting_cancellations", "", []cloudWatchStructuredEvidence{
			event("relay error", "unknown-cancel", 110, `"cancel_source":"unknown"`), event("relay error", "client-cancel", 110, `"cancel_source":"client"`), event("relay end", "server-cancel", 111, `"cancel_source":"platform"`)}},
		{"terminal_owner_disagreement", "", []cloudWatchStructuredEvidence{firstEvent, event("relay end", "platform-origin", 111, `"error_source":"platform"`)}},
		{"explicit_cancel_or_timeout", "", []cloudWatchStructuredEvidence{firstEvent, event("relay end", "cancel", 111, `"cancel_source":"client"`)}},
		{"headers_timeout_or_completed_event", "", []cloudWatchStructuredEvidence{headerTimeout, completed}},
		{"waiting_for_first_event_or_completed_event", "", []cloudWatchStructuredEvidence{firstEvent, completed}},
		{"headers_timeout_after_producing_content", "", []cloudWatchStructuredEvidence{produced, headerTimeout}},
		{"content_after_start", "midstream_idle_timeout", []cloudWatchStructuredEvidence{start, produced, midstream}},
		{"headers_timeout_or_completed_status", "", []cloudWatchStructuredEvidence{headerTimeout,
			event("relay end", "completed-status", 111, `"stream_status":{"response_status":"completed"}`)}},
		{"timeout_in_wrong_stage", "", []cloudWatchStructuredEvidence{start, event("relay error", "wrong-phase", 110, `"error_source":"upstream","failure_stage":"await_response_headers","received_response_headers":false,"transport_error":"first_content_timeout"`)}},
	}
	path := filepath.Join(t.TempDir(), "worker-phases.sqlite")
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
	check := func(r LogChainRow, name, variant string) {
		t.Helper()
		d := r.Diagnosis
		if d == nil || d.Version != logChainUnifiedRuleVersion {
			t.Fatalf("%s: missing current rule version", name)
		}
		if variant == "" {
			if !d.Conflict || d.CauseKnown || d.ResponsibilityCode != string(RespInsufficientEvidence) || r.FaultEvidence == nil || r.FaultEvidence.GovernanceEligible {
				t.Fatalf("%s: conflict did not exclude attribution: %+v", name, d)
			}
		} else if !d.CauseKnown || d.Variant != variant || d.Conflict || d.ResponsibilityCode != string(RespUpstream) {
			t.Fatalf("%s: wrong terminal cause: %+v", name, d)
		}
	}
	var versions []string
	read := func(m *Monitor, id int64, tc sample, version string) {
		t.Helper()
		rows := []LogChainRow{rawRow(m, id)}
		if err := m.attachSavedLogChainDiagnoses(t.Context(), rows); err != nil {
			t.Fatal(err)
		}
		if version == "" || rows[0].DiagnosticVersion != version || rows[0].DiagnosticConflict != (tc.variant == "") {
			t.Fatalf("%s: changed published version or conflict on read", tc.name)
		}
		check(rows[0], tc.name, tc.variant)
		t.Logf("%s row=%d version=%s known=%v conflict=%v", tc.name, id, version, rows[0].Diagnosis.CauseKnown, rows[0].DiagnosticConflict)
	}
	func() {
		closeWriter := open(writer)
		defer closeWriter()
		if err := writer.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
			t.Fatal(err)
		}
		for i, tc := range cases {
			for order := 0; order < 2; order++ {
				id := int64(i*2 + order + 1)
				events := slices.Clone(tc.events)
				if order == 1 {
					slices.Reverse(events)
				}
				task := logChainInvestigationResult{Requests: []LogChainRow{rawRow(writer, id)},
					Evidence:     []logChainCloudWatchEvidence{{Source: cwSourceWorkerNewAPI, Evidence: events}},
					SourceStatus: []logChainCloudWatchSourceStatus{{Source: cwSourceWorkerNewAPI, Status: "found", Events: len(events), Parsed: uint64(len(events))}}}
				writer.rediagnoseInvestigationRequests(&task)
				row := task.Requests[0]
				if len(row.diagnosticBoundRefs) != len(events) {
					t.Fatalf("%s order=%d: dropped an exact event", tc.name, order)
				}
				check(row, tc.name, tc.variant)
				if err := writer.saveLogChainDiagnoses(t.Context(), &task, 1); err != nil {
					t.Fatal(err)
				}
				version := task.Requests[0].DiagnosticVersion
				versions = append(versions, version)
				read(writer, id, tc, version)
			}
		}
	}()
	reader := &Monitor{cfg: writer.cfg}
	closeReader := open(reader)
	defer closeReader()
	for i, version := range versions {
		read(reader, int64(i+1), cases[i/2], version)
	}
}

func TestLogChainCompletedUpstreamAllowsDownstreamWriteFailure(t *testing.T) {
	const raw = `{"attempt_id":"try-1","failure_stage":"downstream_write","transport_error":"broken_pipe","stream_delivery":{"terminal_event_type":"response.completed"}}`
	f := logChainParseDiagnosticAcquisitionFacts("", raw, "logs", 100)
	if !logChainCompletedOutcome.matches(f) || f.value("failure_stage") != "downstream_write" || f.value("transport_error") != "broken_pipe" || logChainProtocolConflict(f) {
		t.Fatal("completed upstream and downstream write failure should coexist")
	}
}

func TestLogChainTerminalEventDoesNotRequireContent(t *testing.T) {
	const empty = `{"stream_delivery":{"terminal_event_type":"response.completed","received_first_content":false,"produced_content":false}}`
	const noEvent = `{"stream_status":{"response_status":"failed"},"received_first_event":false}`
	for _, raw := range []string{empty, noEvent} {
		f := logChainParseDiagnosticAcquisitionFacts("", raw, "logs", 100)
		if f.value("received_first_content") == "" && f.value("received_first_event") == "" {
			t.Fatal("missing explicit negative observation")
		}
		if logChainProtocolConflict(f) {
			t.Fatalf("compatible observations marked contradictory: %s", raw)
		}
	}
}
