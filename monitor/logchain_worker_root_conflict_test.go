package monitor

import (
	"context"
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

const (
	workerTestRootA    = "syntheticcustomerroot0001"
	workerTestRootB    = "othercustomerroot0002"
	workerTestProvider = "providerfixture00003"
)

func workerRootFixtureEvent(t *testing.T, m *Monitor, header, body, provider string) cloudWatchStructuredEvidence {
	t.Helper()
	record := map[string]any{
		"user_id": 7, "attempt_id": "1", "error_source": "upstream",
		"error": map[string]string{"code": "array_above_max_length", "message": "too many items"},
	}
	if body != "" {
		record["request_id"] = body
	}
	if provider != "" {
		record["provider_request_id"] = provider
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	message := string(raw)
	if header != "" {
		message = "[ERR] 2026/09/01 - 12:00:00 | " + header + " | user 7 | " + message
	}
	p, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	batch := p.parseFilterResult(cloudWatchFilterResult{Source: cwSourceWorkerNewAPI, Events: []cloudWatchRawEvent{
		{TimestampMS: 100000, EventID: "fixture-" + header + "-" + body, Message: message},
	}})
	if len(batch.Evidence) != 1 || batch.ParseFailed != 0 || batch.Evidence[0].Diagnostic == nil {
		t.Fatal("expected one structured Worker event, including when its roots disagree")
	}
	return batch.Evidence[0]
}

func workerRootFixtureRow(m *Monitor) LogChainRow {
	row := LogChainRow{ID: 11, CreatedAt: 100, Type: 5, UserID: 7, ChannelID: 42,
		RequestID: workerTestRootA, Content: "status_code=403, bad response status code 403", UpstreamStatusCode: 403}
	const other = `{"attempt_id":"1"}`
	row.DiagnosticFacts = logChainParseDiagnosticAcquisitionFacts(row.Content, other, "logs", row.CreatedAt)
	row.diagnosticInputHash = m.logChainDiagnosticInput(row, other)
	logChainApplyFault(&row, logChainAttributeFaultWithEvidence(row, nil))
	return row
}

func workerRootFixtureTask(m *Monitor, row LogChainRow, events ...cloudWatchStructuredEvidence) logChainInvestigationResult {
	result := logChainInvestigationResult{Requests: []LogChainRow{row}, CandidatesComplete: true,
		Evidence:     []logChainCloudWatchEvidence{{Source: cwSourceWorkerNewAPI, Evidence: events}},
		SourceStatus: []logChainCloudWatchSourceStatus{{Source: cwSourceWorkerNewAPI, Status: "found"}}}
	in := logChainInvestigationInput{NewAPIRequestID: row.RequestID, UserID: row.UserID}
	m.associateInvestigationEvidence(&result, in)
	m.rediagnoseInvestigationRequests(&result)
	result.Summary = summarizeInvestigation(result.Requests, flattenInvestigationEvidence(result.Evidence), in)
	return result
}

func TestLogChainWorkerAttemptCandidatesIgnoreArrivalOrder(t *testing.T) {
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
	row := func(id int64, attempt, ordinal, provider string) LogChainRow {
		providerField := ""
		if provider != "" {
			providerField = `"provider_request_id":"` + provider + `",`
		}
		raw := `{"attempt_id":"` + attempt + `","retry_attempt":` + ordinal + `,` + providerField + `"stream_status":{"end_reason":"eof"}}`
		r := LogChainRow{ID: id, RequestID: root, ChannelID: 7, Type: 2, CreatedAt: 100, UseTime: 20, UseTimeKnown: true}
		r.DiagnosticFacts = logChainParseDiagnosticAcquisitionFacts("", raw, "logs", 100)
		r.diagnosticInputHash = m.logChainDiagnosticInput(r, raw)
		return r
	}
	event := func(id, attempt, ordinal, caption, fields string) cloudWatchStructuredEvidence {
		t.Helper()
		message := "[ERR] 2026/12/06 - 09:00:00 | " + root + " | relay " + caption +
			` {"channel_id":7,"retry_attempt":` + ordinal + `,"attempt_id":"` + attempt + `",` + fields + "}"
		e, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: id, TimestampMS: 110000, Message: message})
		if err != nil || e.Diagnostic == nil || e.EventRef == "" {
			t.Fatal("invalid fixture event", id, err)
		}
		return e
	}
	const upstream = `"provider_request_id":"provider-alpha","error_source":"upstream","failure_stage":"await_response_headers","transport_error":"response_header_timeout"`
	const cancelled = `"provider_request_id":"provider-beta","cancel_source":"client"`
	a := event("peer-a", "try-1", "1", "error", upstream)
	b := event("peer-b", "try-1", "1", "error", cancelled)
	genericA := event("generic-a", "try-1", "1", "error", strings.Replace(upstream, "provider_request_id", "upstream_request_id", 1))
	genericB := event("generic-b", "try-1", "1", "end", strings.Replace(cancelled, "provider_request_id", "upstream_request_id", 1))
	for i, tc := range []struct {
		name, provider string
		first, second  cloudWatchStructuredEvidence
	}{
		{"no source provider forward", "", a, b}, {"no source provider reversed", "", b, a},
		{"source provider forward", "provider-alpha", a, b}, {"source provider reversed", "provider-alpha", b, a},
		{"generic upstream forward", "", genericA, genericB}, {"generic upstream reversed", "", genericB, genericA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := row(int64(i+1), "try-1", "1", tc.provider)
			confirmed := tc.first
			if confirmed.Diagnostic.value("cancel_source") != "" {
				confirmed = tc.second
			}
			prefix := workerRootFixtureTask(m, source, confirmed)
			if prefix.Requests[0].Diagnosis == nil || !prefix.Requests[0].Diagnosis.CauseKnown {
				t.Fatal("single-event control did not identify a cause")
			}
			if err := m.saveLogChainDiagnoses(context.Background(), &prefix, 1); err != nil {
				t.Fatal(err)
			}
			version := prefix.Requests[0].DiagnosticVersion
			replay := cloneLogChainInvestigationResult(prefix)
			task := workerRootFixtureTask(m, replay.Requests[0], tc.first, tc.second)
			r := task.Requests[0]
			if len(r.diagnosticBoundRefs) != 2 || !r.diagnosticBoundRefs[tc.first.EventRef] || !r.diagnosticBoundRefs[tc.second.EventRef] ||
				r.Diagnosis == nil || r.Diagnosis.CauseKnown || r.Diagnosis.ResponsibilityCode != string(RespInsufficientEvidence) ||
				r.FaultEvidence == nil || !r.FaultEvidence.Conflict || r.FaultEvidence.GovernanceEligible ||
				r.ProtocolFacts == nil || !r.ProtocolFacts.IdentityConflict || r.ProtocolFacts.UpstreamRequestID != "" ||
				task.Summary.Diagnosis == nil || task.Summary.Diagnosis.CauseKnown || task.Summary.EvidenceLevel != "unavailable" {
				t.Fatalf("same-attempt disagreement: bound=%d diagnosis=%+v", len(r.diagnosticBoundRefs), r.Diagnosis)
			}
			if err := m.saveLogChainDiagnoses(context.Background(), &task, 2); err != nil {
				t.Fatal(err)
			}
			page := []LogChainRow{source}
			if err := m.attachSavedLogChainDiagnoses(context.Background(), page); err != nil {
				t.Fatal(err)
			}
			read := page[0]
			if read.Diagnosis == nil || read.Diagnosis.CauseKnown || !read.DiagnosticConflict || version == "" ||
				read.DiagnosticVersion == version || read.DiagnosticVersion != task.Requests[0].DiagnosticVersion {
				t.Fatal("refresh did not replace the first event's conclusion with the bound conflict")
			}
			var publication logChainDiagnosticPublication
			if err := m.storeDB.Where("reference=?", m.logChainDiagnosticReference(source)).First(&publication).Error; err != nil {
				t.Fatal(err)
			}
			var saved logChainSavedDiagnosis
			if err := json.Unmarshal([]byte(publication.Body), &saved); err != nil {
				t.Fatal(err)
			}
			if len(saved.EvidenceRefs) != 2 || !slices.Contains(saved.EvidenceRefs, tc.first.EventRef) || !slices.Contains(saved.EvidenceRefs, tc.second.EventRef) ||
				strings.Contains(publication.Body, "provider-alpha") || strings.Contains(publication.Body, "provider-beta") {
				t.Fatal("the contradictory provider evidence was not retained as two redacted references")
			}
		})
	}
	t.Run("same ordinal different attempt", func(t *testing.T) {
		sibling := event("wrong-attempt", "other", "1", "error", cancelled)
		task := workerRootFixtureTask(m, row(7, "try-1", "1", "provider-alpha"), sibling, a)
		r := task.Requests[0]
		if !r.diagnosticBoundRefs[a.EventRef] || len(r.diagnosticBoundRefs) != 1 || r.Diagnosis == nil || !r.Diagnosis.CauseKnown ||
			r.Diagnosis.ResponsibilityCode != string(RespUpstream) {
			t.Fatal("a different attempt at the same ordinal changed the selected provider's conclusion")
		}
	})
	t.Run("separate attempts", func(t *testing.T) {
		retry := event("peer-retry", "try-2", "2", "end", cancelled)
		task := logChainInvestigationResult{Requests: []LogChainRow{row(5, "try-1", "1", "provider-alpha"), row(6, "try-2", "2", "provider-beta")}, CandidatesComplete: true,
			Evidence: []logChainCloudWatchEvidence{{Source: cwSourceWorkerNewAPI, Evidence: []cloudWatchStructuredEvidence{retry, a}}}}
		m.associateInvestigationEvidence(&task, logChainInvestigationInput{NewAPIRequestID: root})
		m.rediagnoseInvestigationRequests(&task)
		for i, want := range []struct {
			event   cloudWatchStructuredEvidence
			variant string
			party   IncidentResponsibility
		}{{a, "response_header_timeout", RespUpstream}, {retry, "client_cancel", RespClient}} {
			r := task.Requests[i]
			if r.Diagnosis == nil || !r.Diagnosis.CauseKnown || r.Diagnosis.Variant != want.variant ||
				r.Diagnosis.ResponsibilityCode != string(want.party) || len(r.diagnosticBoundRefs) != 1 || !r.diagnosticBoundRefs[want.event.EventRef] {
				t.Fatalf("retry %d: bound=%d diagnosis=%+v", i, len(r.diagnosticBoundRefs), r.Diagnosis)
			}
		}
	})
}

func TestLogChainWorkerRootAgreement(t *testing.T) {
	for _, tc := range []struct {
		name, header, body, provider string
		conflict                     bool
	}{
		{"same root", workerTestRootA, workerTestRootA, "", false},
		{"different roots", workerTestRootB, workerTestRootA, "", true},
		{"only header", workerTestRootA, "", "", false},
		{"only structured field", "", workerTestRootA, "", false},
		{"independent provider ID", workerTestRootA, workerTestRootA, workerTestProvider, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
			row := workerRootFixtureRow(m)
			task := workerRootFixtureTask(m, row, workerRootFixtureEvent(t, m, tc.header, tc.body, tc.provider))
			e := task.Evidence[0].Evidence[0]
			bound := task.Requests[0].diagnosticBoundRefs[e.EventRef]
			if (e.EvidenceLevel == "exact") == tc.conflict || bound == tc.conflict ||
				task.Requests[0].Diagnosis == nil || task.Requests[0].Diagnosis.CauseKnown == tc.conflict ||
				task.Summary.Diagnosis == nil || task.Summary.Diagnosis.CauseKnown == tc.conflict {
				t.Fatalf("level=%s bound=%v row=%+v summary=%+v", e.EvidenceLevel, bound, task.Requests[0].Diagnosis, task.Summary)
			}
			if tc.provider != "" && e.Diagnostic.value("model_provider_request_id") != tc.provider {
				t.Fatal("lost provider-owned identity")
			}
			if tc.conflict {
				assertWorkerRootConflictSources(t, e)
				if task.Requests[0].ProtocolFacts == nil || !task.Requests[0].ProtocolFacts.IdentityConflict || task.Summary.EvidenceLevel == "exact" {
					t.Fatal("missing conflict on the affected row or summary")
				}
				noRow := summarizeInvestigation(nil, []cloudWatchStructuredEvidence{e}, logChainInvestigationInput{NewAPIRequestID: row.RequestID})
				if noRow.EvidenceLevel == "exact" || noRow.Diagnosis != nil && noRow.Diagnosis.CauseKnown || !strings.Contains(noRow.Conclusion, "冲突") {
					t.Fatal("event-only summary did not report the unresolved identity conflict")
				}
			}
		})
	}
}

func assertWorkerRootConflictSources(t *testing.T, e cloudWatchStructuredEvidence) {
	t.Helper()
	var headerSource, fieldSource string
	for _, id := range e.Diagnostic.RequestIDs {
		if id.Owner != "platform" {
			continue
		}
		switch id.Value {
		case workerTestRootB:
			headerSource = id.Source
		case workerTestRootA:
			fieldSource = id.Source
		}
	}
	if headerSource == "" || fieldSource == "" || headerSource == fieldSource {
		t.Fatal("conflicting platform roots need both original values with distinct sources")
	}
}

func TestLogChainWorkerRootSources(t *testing.T) {
	for _, tc := range []struct {
		name, header, field, detail string
		conflict                    bool
	}{
		{"Insights field conflicts with header", workerTestRootB, workerTestRootA, "too many items", true},
		{"quoted provider ID in error text", workerTestRootA, "", "too many items (provider request id: " + workerTestProvider + ")", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
			p, err := m.customerDiagnosticEvidenceParser(false)
			if err != nil {
				t.Fatal(err)
			}
			message := "[ERR] 2026/09/01 - 12:00:00 | " + tc.header + " | user 7 | " +
				`{"user_id":7,"attempt_id":"1","error_source":"upstream","error":{"code":"array_above_max_length","message":"` + tc.detail + `"}}`
			fields := map[string]string{"@message": message, "@timestamp": "2026-09-01 12:00:00.000", "@ptr": "opaque-pointer"}
			if tc.field != "" {
				fields["request_id"] = tc.field
			}
			batch := p.parseInsightsResult(cloudWatchInsightsResult{Source: cwSourceWorkerNewAPI, Rows: []map[string]string{fields}})
			if len(batch.Evidence) != 1 || batch.ParseFailed != 0 || batch.Evidence[0].Diagnostic == nil {
				t.Fatal("expected one parsed Worker Insights event")
			}
			task := workerRootFixtureTask(m, workerRootFixtureRow(m), batch.Evidence[0])
			e := task.Evidence[0].Evidence[0]
			if (e.EvidenceLevel == "exact") == tc.conflict || task.Requests[0].diagnosticBoundRefs[e.EventRef] == tc.conflict ||
				task.Summary.Diagnosis == nil || task.Summary.Diagnosis.CauseKnown == tc.conflict {
				t.Fatal("unexpected binding or conclusion for Insights event")
			}
			if tc.conflict {
				assertWorkerRootConflictSources(t, e)
			} else if e.OneAPIRequestID != tc.header || e.Diagnostic.value("model_provider_request_id") != workerTestProvider {
				t.Fatal("quoted provider identity must remain separate from the Worker header root")
			}
		})
	}
}

func TestLogChainWorkerRootConflictPublication(t *testing.T) {
	for _, scenario := range []string{"conflict alone", "reliable event first", "reliable event last", "previous reliable publication"} {
		t.Run(scenario, func(t *testing.T) {
			m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
			path := filepath.Join(t.TempDir(), "diagnoses.db")
			open := func() {
				db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
				if err != nil {
					t.Fatal(err)
				}
				m.storeDB = db
			}
			closeDB := func() {
				db, err := m.storeDB.DB()
				if err != nil || db.Close() != nil {
					t.Fatal("closing fixture database", err)
				}
			}
			open()
			defer closeDB()
			if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
				t.Fatal(err)
			}
			row := workerRootFixtureRow(m)
			bad := workerRootFixtureEvent(t, m, workerTestRootB, workerTestRootA, "")
			good := workerRootFixtureEvent(t, m, workerTestRootA, workerTestRootA, workerTestProvider)
			events := []cloudWatchStructuredEvidence{bad}
			switch scenario {
			case "reliable event first":
				events = []cloudWatchStructuredEvidence{good, bad}
			case "reliable event last":
				events = append(events, good)
			case "previous reliable publication":
				previous := workerRootFixtureTask(m, row, good)
				if previous.Requests[0].Diagnosis == nil || !previous.Requests[0].Diagnosis.CauseKnown {
					t.Fatal("missing independent cause in fixture")
				}
				if err := m.saveLogChainDiagnoses(context.Background(), &previous, 1); err != nil {
					t.Fatal(err)
				}
				page := []LogChainRow{workerRootFixtureRow(m)}
				if err := m.attachSavedLogChainDiagnoses(context.Background(), page); err != nil {
					t.Fatal(err)
				}
				row = page[0]
			}
			task := workerRootFixtureTask(m, row, events...)
			known := scenario != "conflict alone"
			if task.Requests[0].diagnosticBoundRefs[bad.EventRef] || task.Summary.Diagnosis == nil || task.Summary.Diagnosis.CauseKnown != known {
				t.Fatalf("bad event bound or independent cause lost: summary=%+v", task.Summary)
			}
			if err := m.saveLogChainDiagnoses(context.Background(), &task, 2); err != nil {
				t.Fatal(err)
			}
			var pub logChainDiagnosticPublication
			if err := m.storeDB.First(&pub).Error; err != nil {
				t.Fatal(err)
			}
			var saved logChainSavedDiagnosis
			if err := json.Unmarshal([]byte(pub.Body), &saved); err != nil {
				t.Fatal(err)
			}
			if saved.Diagnosis == nil || saved.Diagnosis.CauseKnown != known || slices.Contains(saved.EvidenceRefs, bad.EventRef) ||
				slices.Contains(saved.EvidenceRefs, good.EventRef) != known {
				t.Fatalf("invalid saved conclusion or supporting references: known=%v refs=%d", known, len(saved.EvidenceRefs))
			}
			for _, raw := range []string{workerTestRootA, workerTestRootB, workerTestProvider} {
				if strings.Contains(pub.Body, raw) {
					t.Fatal("persisted raw request identity")
				}
			}
			closeDB()
			open()
			page := []LogChainRow{workerRootFixtureRow(m)}
			if err := m.attachSavedLogChainDiagnoses(context.Background(), page); err != nil {
				t.Fatal(err)
			}
			got := page[0]
			if got.DiagnosticSavedAt == 0 || got.Diagnosis == nil || got.Diagnosis.CauseKnown != known ||
				!known && (got.ProtocolFacts == nil || !got.ProtocolFacts.IdentityConflict) {
				t.Fatal("reopened page lost retained cause or identity conflict")
			}
		})
	}
}
