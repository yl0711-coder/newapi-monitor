package monitor

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	cwlogtypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
	"github.com/glebarez/sqlite"
	"github.com/yl0711-coder/newapi-monitor/internal/observability"
	"gorm.io/gorm"
)

func TestLogChainSavedProtocolIdentityBoundaries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "protocol.db")
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	reopen := func() {
		db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
		if err != nil {
			t.Fatal(err)
		}
		m.storeDB = db
	}
	closeStore := func() {
		db, err := m.storeDB.DB()
		if err != nil || db.Close() != nil {
			t.Fatal("closing fixture store", err)
		}
	}
	reopen()
	defer closeStore()
	if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
		t.Fatal(err)
	}
	const root, vendor = "root-synthetic-407", "provider-synthetic-581"
	for i, id := range []string{"a", "try-long-205", "platform", "step:4", "failed"} {
		raw := `{"attempt_id":"` + id + `","stream_status":{"response_status":"failed"},"failure_stage":"await_response_headers","received_response_headers":false,"transport_error":"deadline_exceeded","cancel_source":"platform","upstream_request_id":"` + vendor + `"}`
		row := protocolRow(t, raw)
		row.RequestID, row.ID, row.ChannelID, row.CreatedAt, row.UserID = root, int64(i+1), 7, 120, 7
		row.DiagnosticFacts = logChainParseDiagnosticAcquisitionFacts("", raw, "logs", row.CreatedAt)
		row.ProtocolFacts = logChainProtocolFactsFromDiagnostic(row.DiagnosticFacts)
		row.diagnosticInputHash = m.logChainDiagnosticInput(row, raw)
		logChainApplyFault(&row, logChainAttributeFaultWithEvidence(row, nil))
		row.Diagnosis.Action = "attempt=(" + id + "), provider=" + vendor + "; root=" + root + "."
		task := logChainInvestigationResult{SchemaVersion: observability.SchemaVersion, Requests: []LogChainRow{row}}
		if err := m.saveLogChainDiagnoses(context.Background(), &task, 1); err != nil {
			t.Fatal(err)
		}
		var pub logChainDiagnosticPublication
		if err := m.storeDB.Where("reference=?", m.logChainDiagnosticReference(row)).First(&pub).Error; err != nil {
			t.Fatal(err)
		}
		var saved logChainSavedDiagnosis
		if err := json.Unmarshal([]byte(pub.Body), &saved); err != nil {
			t.Fatal(err)
		}
		closeStore()
		reopen()
		page := []LogChainRow{row}
		if err := m.attachSavedLogChainDiagnoses(context.Background(), page); err != nil {
			t.Fatal(err)
		}
		view := m.investigationResponse(task)
		if len(view.RequestDiagnoses) != 1 {
			t.Fatal("missing versioned row")
		}
		out := view.RequestDiagnoses[0]
		for name, p := range map[string]*LogChainProtocolFacts{
			"task": task.Requests[0].ProtocolFacts, "sqlite": saved.Protocol, "reopened": page[0].ProtocolFacts, "versioned": out.ProtocolFacts,
		} {
			if p == nil || p.ResponseStatus != "failed" || p.CancelSource != "platform" || p.FailureStage != "await_response_headers" || p.TransportError != "deadline_exceeded" {
				t.Fatalf("id=%q %s: %+v", id, name, p)
			}
		}
		wire, err := json.Marshal(view)
		if err != nil {
			t.Fatal(err)
		}
		for _, body := range []string{pub.Body, string(wire)} {
			if strings.Contains(body, root) || strings.Contains(body, vendor) || strings.Contains(body, "("+id+")") || strings.Contains(body, `"attempt_id":"`+id+`"`) {
				t.Fatalf("id=%q exposed by compact projection", id)
			}
		}
		if saved.Diagnosis.Action != "attempt=(<identity-ref>), provider=<identity-ref>; root=<identity-ref>." || out.DiagnosticFacts.value("cancel_source") != "platform" {
			t.Fatalf("id=%q enum or text boundary lost: %s", id, saved.Diagnosis.Action)
		}
	}
}

func TestCustomerDiagnosticPublicationRestartAndVersionIsolation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "diagnoses.db")
	open := func() *gorm.DB {
		db, e := gorm.Open(sqlite.Open(path), &gorm.Config{})
		if e != nil {
			t.Fatal(e)
		}
		return db
	}
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	m.cfg.ProdDSN = "source-a"
	m.storeDB = open()
	if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
		t.Fatal(err)
	}
	base := LogChainRow{ID: 31, CreatedAt: 100, Type: 5, RequestID: "private-platform-request", Content: "request failed"}
	base.diagnosticInputHash = m.logChainDiagnosticInput(base, "")
	known := base
	known.DiagnosticFacts = logChainParseDiagnosticFacts(`{"error_source":"upstream","error":{"code":"array_above_max_length","message":"too many items"},"upstream_request_id":"private-provider-id","attempt_id":"private-attempt"}`, "", "logs.content", 101)
	logChainApplyFault(&known, logChainAttributeFaultWithEvidence(known, nil))
	if known.Diagnosis == nil || !known.Diagnosis.CauseKnown {
		t.Fatal("fixture is not specific", known.Diagnosis)
	}
	result := logChainInvestigationResult{Requests: []LogChainRow{known}}
	if err := m.saveLogChainDiagnoses(context.Background(), &result, 200); err != nil {
		t.Fatal(err)
	}
	var stored logChainDiagnosticPublication
	if err := m.storeDB.First(&stored).Error; err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{base.RequestID, "private-provider-id", "private-attempt", "source-a"} {
		if strings.Contains(stored.Body, secret) {
			t.Fatal("raw identity persisted")
		}
	}
	pool, _ := m.storeDB.DB()
	_ = pool.Close()
	m.storeDB = open()
	pool, _ = m.storeDB.DB()
	defer pool.Close()
	page := []LogChainRow{base}
	if err := m.attachSavedLogChainDiagnoses(context.Background(), page); err != nil {
		t.Fatal(err)
	}
	if page[0].Diagnosis == nil || page[0].FaultReason != known.FaultReason || page[0].Fault != faultDownstream || page[0].DiagnosticSavedAt == 0 {
		t.Fatal("restart lost exact conclusion", page[0].Diagnosis)
	}
	// A later weak result and an older strong result cannot replace this head.
	weak := base
	logChainApplyFault(&weak, logChainAttributeFaultWithEvidence(weak, nil))
	for _, version := range []int64{100, 300} {
		if err := m.saveLogChainDiagnoses(context.Background(), &logChainInvestigationResult{Requests: []LogChainRow{weak}}, version); err != nil {
			t.Fatal(err)
		}
	}
	page = []LogChainRow{base}
	_ = m.attachSavedLogChainDiagnoses(context.Background(), page)
	if page[0].FaultReason != known.FaultReason {
		t.Fatal("weak result replaced known cause")
	}
	// The same log id from another source, changed input, key or rule is stale.
	for _, kind := range []string{"input", "source", "key", "rules", "expiry"} {
		r := base
		previous := m.cfg
		switch kind {
		case "input":
			r.diagnosticInputHash = "changed"
		case "source":
			m.cfg.ProdDSN = "source-b"
		case "key":
			m.cfg.CloudWatchEvidenceHMACKeyID = "rotated"
		case "rules":
			m.storeDB.Model(&stored).Update("rule_hash", "old")
		case "expiry":
			m.storeDB.Model(&stored).Updates(map[string]any{"rule_hash": logChainDiagnosticRuleHash(), "expires_at": time.Now().Unix() - 1})
		}
		page = []LogChainRow{r}
		if err := m.attachSavedLogChainDiagnoses(context.Background(), page); err != nil {
			t.Fatal(err)
		}
		if page[0].DiagnosticSavedAt != 0 {
			t.Fatal("stale publication applied", kind)
		}
		m.cfg = previous
	}
}

func TestCustomerDiagnosticRelayAdapterRetryReplayAndSQLiteRestart(t *testing.T) {
	const singleRoot = "202612050900001234567898268d9d6qSingle"
	const retryRoot = "202612050900101234567898268d9d6qRetry"
	at := time.Date(2026, 12, 5, 1, 0, 0, 0, time.UTC)
	ctx := context.Background()
	type attempt struct {
		id                                    int64
		root, attemptID, eventFields, variant string
		responsibility                        IncidentResponsibility
	}
	const timeoutFields = `"error_source":"upstream","failure_stage":"await_response_headers","transport_error":"upstream_timeout"`
	attempts := []attempt{
		{1, singleRoot, "attempt-single-20261205", timeoutFields, "response_header_timeout", RespUpstream},
		{2, retryRoot, "attempt-a-20261205", timeoutFields, "response_header_timeout", RespUpstream},
		{3, retryRoot, "attempt-b-20261205", `"cancel_source":"client"`, "client_cancel", RespClient},
	}
	source := newFakeProdDB(t)
	events := make(map[string][]cwlogtypes.FilteredLogEvent)
	for _, a := range attempts {
		// Only the attempt identity is available from the source row. The reason
		// and responsibility must come from the matching fake Worker event.
		raw := `{"attempt_id":"` + a.attemptID + `","stream_status":{"end_reason":"eof"}}`
		if _, err := source.Exec("INSERT INTO logs (id,created_at,type,channel_id,request_id,is_stream,other) VALUES (?,?,2,7,?,1,?)", a.id, at.Unix(), a.root, raw); err != nil {
			t.Fatal(err)
		}
		message := `[ERR] 2026/12/05 - 09:00:00 | ` + a.root + ` | {"attempt_id":"` + a.attemptID +
			`","upstream_request_id":"provider-` + a.attemptID + `",` + a.eventFields + `}`
		events[a.root] = append(events[a.root], cwlogtypes.FilteredLogEvent{EventId: aws.String("event-" + a.attemptID),
			LogStreamName: aws.String("new-api/relay"), Timestamp: aws.Int64(at.UnixMilli()), Message: aws.String(message)})
	}
	client := &fakeCloudWatchLogsClient{filterFn: func(_ context.Context, in *cloudwatchlogs.FilterLogEventsInput) (*cloudwatchlogs.FilterLogEventsOutput, error) {
		if aws.ToString(in.LogStreamNamePrefix) == "new-api/" {
			for root, list := range events {
				if strings.Contains(aws.ToString(in.FilterPattern), root) {
					return &cloudwatchlogs.FilterLogEventsOutput{Events: list}, nil
				}
			}
		}
		return &cloudwatchlogs.FilterLogEventsOutput{}, nil
	}}
	readRaw := func(m *Monitor, a attempt) LogChainRow {
		t.Helper()
		raw := source.QueryRow("SELECT "+logChainSourceColumns("", false)+" FROM logs WHERE id=?", a.id)
		row, err := m.decodeLogChainSourceRow(raw.Scan, false, false, 0)
		if err != nil {
			t.Fatal(err)
		}
		if row.Diagnosis != nil || row.DiagnosticSavedAt != 0 || row.DiagnosticVersion != "" || row.diagnosticInputHash == "" {
			t.Fatalf("row %d not fresh from source", a.id)
		}
		return row
	}
	path := filepath.Join(t.TempDir(), "relay-replay.db")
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
	writer := newLogChainCloudWatchTestMonitor(t, client)
	versions := make(map[int64]string)
	eventRefs := make(map[string]string)
	save := func() {
		closeWriter := open(writer)
		defer closeWriter()
		if err := writer.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
			t.Fatal(err)
		}
		for _, group := range [][]attempt{attempts[:1], attempts[1:]} {
			result := writer.lookupLogChainCloudWatchEvidence(ctx, group[0].root, at, false, false)
			if len(result.Evidence) != 1 || result.Evidence[0].Source != cwSourceWorkerNewAPI || len(result.Evidence[0].Evidence) != len(group) {
				t.Fatal("unexpected fake Worker evidence count")
			}
			for _, e := range result.Evidence[0].Evidence {
				if e.Diagnostic == nil || e.EventRef == "" {
					t.Fatal("missing fake Worker event identity")
				}
				eventRefs[e.Diagnostic.value("attempt_id")] = e.EventRef
			}
			task := logChainInvestigationResult{Evidence: result.Evidence, SourceStatus: result.Sources}
			for _, a := range group {
				task.Requests = append(task.Requests, readRaw(writer, a))
			}
			writer.associateInvestigationEvidence(&task, logChainInvestigationInput{NewAPIRequestID: group[0].root})
			writer.rediagnoseInvestigationRequests(&task)
			for i, a := range group {
				row := task.Requests[i]
				d := row.Diagnosis
				if d == nil || !d.CauseKnown || d.AttemptID != a.attemptID || d.Variant != a.variant || d.ResponsibilityCode != string(a.responsibility) ||
					len(row.diagnosticBoundRefs) != 1 || !row.diagnosticBoundRefs[eventRefs[a.attemptID]] {
					t.Fatalf("row %d failed fake Worker attribution: %+v", a.id, d)
				}
			}
			if err := writer.saveLogChainDiagnoses(ctx, &task, 1); err != nil {
				t.Fatal(err)
			}
			for _, row := range task.Requests {
				if row.DiagnosticVersion == "" {
					t.Fatalf("no publication version for row %d", row.ID)
				}
				versions[row.ID] = row.DiagnosticVersion
			}
		}
	}
	save()
	reader := &Monitor{cfg: writer.cfg}
	closeReader := open(reader)
	defer closeReader()
	readPage := func() []LogChainRow {
		t.Helper()
		var rows []LogChainRow
		for _, a := range attempts {
			rows = append(rows, readRaw(reader, a))
		}
		if err := reader.attachSavedLogChainDiagnoses(ctx, rows); err != nil {
			t.Fatal(err)
		}
		return rows
	}
	var refs []string
	for i, row := range readPage() {
		a := attempts[i]
		refs = append(refs, row.DiagnosticRef)
		d := row.Diagnosis
		if row.DiagnosticVersion != versions[a.id] || row.DiagnosticSavedAt == 0 || d == nil || !d.CauseKnown || d.Version == "" || d.Variant != a.variant || d.ResponsibilityCode != string(a.responsibility) {
			t.Fatalf("row %d lost its published version or attribution: version=%q diagnosis=%+v", a.id, row.DiagnosticVersion, d)
		}
		if d.AttemptID != "" || d.RequestID != "" || d.RetryAttempt != "" || row.ProtocolFacts == nil || row.ProtocolFacts.UpstreamRequestID != "" {
			t.Fatalf("row %d restored an unredacted identity", a.id)
		}
		var record logChainDiagnosticPublication
		if err := reader.storeDB.Where("reference=?", row.DiagnosticRef).First(&record).Error; err != nil {
			t.Fatal(err)
		}
		var saved logChainSavedDiagnosis
		if err := json.Unmarshal([]byte(record.Body), &saved); err != nil {
			t.Fatal(err)
		}
		if len(saved.EvidenceRefs) != 1 || saved.EvidenceRefs[0] != eventRefs[a.attemptID] {
			t.Fatalf("row %d did not retain its own Worker reference", a.id)
		}
		for _, identity := range attempts {
			if strings.Contains(record.Body, identity.root) || strings.Contains(record.Body, identity.attemptID) {
				t.Fatalf("row %d persisted raw identity", a.id)
			}
		}
		t.Logf("restored fixture row %d: matching publication version, variant=%s, responsibility=%s, one redacted event reference", a.id, d.Variant, d.ResponsibilityCode)
	}
	deleted := reader.storeDB.Where("reference IN ?", refs).Delete(&logChainDiagnosticPublication{})
	if deleted.Error != nil || deleted.RowsAffected != int64(len(refs)) {
		t.Fatalf("control delete: rows=%d err=%v", deleted.RowsAffected, deleted.Error)
	}
	for _, row := range readPage() {
		if row.Diagnosis != nil || row.DiagnosticSavedAt != 0 || row.DiagnosticVersion != "" {
			t.Fatalf("row %d retained a deleted diagnosis", row.ID)
		}
	}
	t.Logf("deleted %d publications; all three raw rows reloaded without diagnoses", deleted.RowsAffected)
}

func TestCustomerDiagnosticPublicationProvenConflictSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "conflict.db")
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	reopen := func() {
		db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
		if err != nil {
			t.Fatal(err)
		}
		m.storeDB = db
	}
	closeDB := func() {
		pool, err := m.storeDB.DB()
		if err != nil {
			t.Fatal(err)
		}
		if err = pool.Close(); err != nil {
			t.Fatal(err)
		}
	}
	reopen()
	if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
		t.Fatal(err)
	}
	base := LogChainRow{ID: 51, CreatedAt: 120, Type: 5, ChannelID: 7, RequestID: "fixture-root", Content: "status_code=503, service unavailable", UpstreamStatusCode: 503}
	base.diagnosticInputHash = m.logChainDiagnosticInput(base, "")
	diagnose := func(other string) LogChainRow {
		r := base
		r.DiagnosticFacts = logChainParseDiagnosticFacts("", other, "logs", r.CreatedAt)
		logChainApplyFault(&r, logChainAttributeFaultWithEvidence(r, nil))
		if r.Diagnosis == nil {
			t.Fatal("fixture has no diagnosis")
		}
		return r
	}
	known := diagnose(`{"attempt_id":"a","error_source":"upstream"}`)
	if !known.Diagnosis.CauseKnown {
		t.Fatal("missing known cause")
	}
	save := func(row LogChainRow, at int64) LogChainRow {
		task := logChainInvestigationResult{Requests: []LogChainRow{row}}
		if err := m.saveLogChainDiagnoses(context.Background(), &task, at); err != nil {
			t.Fatal(err)
		}
		return task.Requests[0]
	}
	save(known, 100)
	for i, f := range []string{"parse", "truncated"} {
		row := known
		row.DiagnosticFacts = logChainCloneDiagnosticFacts(known.DiagnosticFacts)
		if f == "parse" {
			row.DiagnosticFacts.ParseFailed = true
		} else {
			row.DiagnosticFacts.Truncated = true
		}
		logChainApplyFault(&row, logChainAttributeFaultWithEvidence(row, nil))
		if row.Diagnosis == nil || row.Diagnosis.CauseKnown {
			t.Fatal("invalid weak fixture", f)
		}
		if v := save(row, 101+int64(i)); !v.Diagnosis.CauseKnown || v.DiagnosticConflict {
			t.Fatal("weak evidence displaced the established cause", f)
		}
	}
	conflict := diagnose(`{"attempt_id":"a","error_source":"upstream","stream_status":{"response_status":"failed"},"stream_delivery":{"terminal_event_type":"response.completed"}}`)
	if v := save(conflict, 110); v.Diagnosis.CauseKnown || !v.DiagnosticConflict {
		t.Fatal("same-attempt contradiction was discarded")
	}
	closeDB()
	reopen()
	defer closeDB()
	page := []LogChainRow{known}
	if err := m.attachSavedLogChainDiagnoses(context.Background(), page); err != nil {
		t.Fatal(err)
	}
	if page[0].Diagnosis.CauseKnown || !page[0].DiagnosticConflict {
		t.Fatal("refresh after reopen lost the contradiction")
	}
	if v := save(known, 90); v.Diagnosis.CauseKnown || !v.DiagnosticConflict {
		t.Fatal("late task erased the contradiction")
	}
	updated := known
	updated.diagnosticInputHash = m.logChainDiagnosticInput(updated, "corrected input")
	if v := save(updated, 120); !v.Diagnosis.CauseKnown || v.DiagnosticConflict {
		t.Fatal("new input could not publish its resolved cause")
	}
}

func TestCustomerDiagnosticEvidencePrefixPublishesWhileRunning(t *testing.T) {
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	enableInvestigationAudit(t, m)
	if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
		t.Fatal(err)
	}
	row := LogChainRow{ID: 41, CreatedAt: time.Now().Unix(), Type: 5, RequestID: "prefix-request", ChannelID: 7, Content: "request failed"}
	row.diagnosticInputHash = m.logChainDiagnosticInput(row, "")
	row.DiagnosticFacts = logChainParseDiagnosticFacts(`{"error_source":"upstream","error":{"code":"array_above_max_length","message":"too many items"},"attempt_id":"one","upstream_request_id":"provider-one"}`, "", "logs.content", row.CreatedAt)
	logChainApplyFault(&row, logChainAttributeFaultWithEvidence(row, nil))
	task := &logChainInvestigationTask{ID: "prefix-task", Status: "running", CreatedAt: time.Now()}
	m.investigationTasks = map[string]*logChainInvestigationTask{task.ID: task}
	runner := &logChainInvestigationRunner{m: m, statuses: map[cloudWatchLogSourceID]logChainCloudWatchSourceStatus{}, evidence: map[cloudWatchLogSourceID][]cloudWatchStructuredEvidence{}}
	m.publishInvestigationEvidencePrefix(context.Background(), task.ID, logChainInvestigationInput{}, logChainInvestigationResult{Requests: []LogChainRow{row}}, runner)
	if task.Result == nil || task.Result.Status != "running" || len(task.Result.Requests) != 1 || !task.Result.Requests[0].Diagnosis.CauseKnown || task.Result.Requests[0].DiagnosticSavedAt == 0 {
		t.Fatal("reliable application evidence waited for optional sources", task.Result)
	}
	page := []LogChainRow{{ID: row.ID, CreatedAt: row.CreatedAt, RequestID: row.RequestID, diagnosticInputHash: row.diagnosticInputHash}}
	if err := m.attachSavedLogChainDiagnoses(context.Background(), page); err != nil || page[0].Diagnosis == nil || !page[0].Diagnosis.CauseKnown {
		t.Fatal("running prefix was not visible to a refreshed list", err)
	}
	before := task.Result
	task.Status = "cancelled"
	m.publishInvestigationEvidencePrefix(context.Background(), task.ID, logChainInvestigationInput{}, logChainInvestigationResult{Requests: []LogChainRow{row}}, runner)
	if task.Result != before || task.Status != "cancelled" {
		t.Fatal("a late evidence prefix overwrote cancellation")
	}
}
