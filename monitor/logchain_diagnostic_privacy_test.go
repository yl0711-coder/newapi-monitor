package monitor

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/yl0711-coder/newapi-monitor/internal/observability"
	"gorm.io/gorm"
)

func TestLogChainWorkerCustomerBindingSummaryListAndRestart(t *testing.T) {
	for _, tc := range []struct {
		name  string
		user  *int64
		bound bool
	}{{"same", cwInt64Pointer(7), true}, {"different", cwInt64Pointer(9), false}, {"absent", nil, true}} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "customer.db")
			m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
			open := func() {
				var err error
				m.storeDB, err = gorm.Open(sqlite.Open(path), &gorm.Config{})
				if err != nil {
					t.Fatal(err)
				}
			}
			closeDB := func() {
				p, err := m.storeDB.DB()
				if err != nil {
					t.Fatal(err)
				}
				if err = p.Close(); err != nil {
					t.Fatal(err)
				}
			}
			open()
			if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
				t.Fatal(err)
			}
			const root, attempt = "synthetic-customer-root", "synthetic-attempt"
			row := LogChainRow{ID: 11, CreatedAt: 100, Type: 5, UserID: 7, ChannelID: 42, RequestID: root, Content: "status_code=403, bad response status code 403", UpstreamStatusCode: 403}
			row.DiagnosticFacts = logChainParseDiagnosticAcquisitionFacts(row.Content, `{"attempt_id":"synthetic-attempt"}`, "logs", 100)
			row.diagnosticInputHash = m.logChainDiagnosticInput(row, "")
			logChainApplyFault(&row, logChainAttributeFaultWithEvidence(row, nil))
			f := logChainParseDiagnosticAcquisitionFacts("bad response status code 403, body: <html><title>Access denied | upstream.test used Cloudflare to restrict access</title></html>", "", "cloudwatch:newapi", 100)
			f.put("attempt_id", attempt, "worker", 100, "request")
			event := cloudWatchStructuredEvidence{Source: cwSourceWorkerNewAPI, Kind: cwEvidenceNewAPIError, HMACKeyID: m.cfg.CloudWatchEvidenceHMACKeyID, EventRef: "worker-ref", UserID: tc.user, Diagnostic: f, OneAPIIDHMAC: m.investigationDigest("oneapi-request-id", root), EvidenceLevel: "exact"}
			if bound := logChainDiagnosticEvidenceBound(row, row.DiagnosticFacts, event, []cloudWatchStructuredEvidence{event}, event.OneAPIIDHMAC, event.HMACKeyID, 1, true); bound != tc.bound {
				t.Fatal("binding", bound)
			}
			task := logChainInvestigationResult{Requests: []LogChainRow{row}, Evidence: []logChainCloudWatchEvidence{{Source: cwSourceWorkerNewAPI, Evidence: []cloudWatchStructuredEvidence{event}}}}
			m.rediagnoseInvestigationRequests(&task)
			projected := task.Requests[0]
			if projected.Diagnosis == nil || projected.Diagnosis.CauseKnown != tc.bound || projected.diagnosticBoundRefs[event.EventRef] != tc.bound {
				t.Fatal("incorrect task row", projected.Diagnosis)
			}
			summary, ok := logChainDiagnosticInvestigationSummary(task.Requests, nil, logChainInvestigationInput{NewAPIRequestID: root})
			if !ok || summary.Diagnosis == nil || summary.Diagnosis.CauseKnown != tc.bound || !tc.bound && (summary.EvidenceLevel != "unavailable" || !strings.Contains(summary.Conclusion, "不同客户")) {
				t.Fatal("incorrect summary", summary)
			}
			if err := m.saveLogChainDiagnoses(context.Background(), &task, 1); err != nil {
				t.Fatal(err)
			}
			var stored logChainDiagnosticPublication
			if err := m.storeDB.First(&stored).Error; err != nil {
				t.Fatal(err)
			}
			if strings.Contains(stored.Body, event.EventRef) != tc.bound || strings.Contains(stored.Body, "upstream.test") != tc.bound {
				t.Fatal("unbound worker data retained or bound data missing")
			}
			for i := range 2 {
				if i == 1 {
					closeDB()
					open()
				}
				page := []LogChainRow{row}
				if err := m.attachSavedLogChainDiagnoses(context.Background(), page); err != nil {
					t.Fatal(err)
				}
				r := page[0]
				if r.Diagnosis == nil || r.Diagnosis.CauseKnown != tc.bound || r.DiagnosticConflict == tc.bound || !tc.bound && (r.ProtocolFacts == nil || !r.ProtocolFacts.IdentityConflict || r.FaultEvidence.GovernanceEligible) {
					t.Fatal("incorrect refreshed or reopened row", i, r.Diagnosis, r.ProtocolFacts)
				}
			}
			closeDB()
		})
	}
}

func TestLogChainVersionedResponseHidesThreeIndependentIdentities(t *testing.T) {
	const root, attempt, provider = "root-SENTINEL-731", "attempt-SENTINEL-852", "provider-SENTINEL-963"
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	row := LogChainRow{ID: 19, CreatedAt: 121, Type: 5, RequestID: root, ChannelID: 17, Content: "request failed"}
	row.DiagnosticFacts = logChainParseDiagnosticAcquisitionFacts("", `{"attempt_id":"`+attempt+`","upstream_request_id":"`+provider+`","error_source":"upstream","error":{"code":"array_above_max_length","message":"too many items"}}`, "logs", 121)
	logChainApplyFault(&row, logChainAttributeFaultWithEvidence(row, nil))
	all := strings.Join([]string{root, attempt, provider}, " ")
	row.DiagnosticFacts.Attempts = append(row.DiagnosticFacts.Attempts, LogChainDiagnosticAttempt{ID: attempt, ChannelID: 17, Source: "worker", Facts: logChainCloneDiagnosticFacts(row.DiagnosticFacts)})
	d := row.Diagnosis
	d.Action, d.ConflictReason = all, all
	d.Missing = append(d.Missing, LogChainDiagnosticMissing{Field: "failure_stage", Reason: all, AvailableFrom: all})
	d.Variables = map[string]string{"attempt_id": attempt, "upstream_request_id": provider, "message": all}
	task := logChainInvestigationResult{SchemaVersion: observability.SchemaVersion, Requests: []LogChainRow{row}, Summary: logChainInvestigationSummary{Classification: "request_diagnosis", Diagnosis: d, Conclusion: all}, Timeline: []logChainInvestigationTimelineEvent{{Fact: all}}, BlindSpots: []string{all}}
	marshal := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	original := marshal(task)
	view := m.investigationResponse(task)
	wire := marshal(view)
	for _, id := range []string{root, attempt, provider} {
		if strings.Contains(wire, id) || !strings.Contains(original, id) {
			t.Fatal("versioned response identity boundary", id)
		}
	}
	if view.Observability.Summary.Diagnosis == nil || !view.RequestDiagnoses[0].Diagnosis.CauseKnown || marshal(task) != original {
		t.Fatal("redaction lost diagnosis or changed authorized raw rows")
	}
	task.SchemaVersion = ""
	legacy := m.investigationResponse(task)
	if legacy.Requests[0].RequestID != root || legacy.Requests[0].Diagnosis.AttemptID != attempt || legacy.Requests[0].ProtocolFacts.UpstreamRequestID != provider {
		t.Fatal("ordinary details lost authorized identities")
	}
}

func TestLogChainWorkerCustomerFieldScope(t *testing.T) {
	for _, tc := range []struct {
		message  string
		conflict bool
	}{
		{`{"request_id":"synthetic-worker-root","attempt_id":"one","user_id":9}`, true},
		{`{"request_id":"synthetic-worker-root","attempt_id":"one","error":{"user_id":9}}`, false},
		{`bad response status code 403, body: {"user_id":9,"error":{"code":"forbidden"}}`, false},
		{`{"request_id":"synthetic-worker-root","attempt_id":"one","user_id":0}`, false},
	} {
		f := logChainParseDiagnosticAcquisitionFacts(tc.message, "", "cloudwatch:newapi", 123)
		if got := logChainWorkerCustomerMismatch(7, cloudWatchStructuredEvidence{}, f); got != tc.conflict {
			t.Fatal("unexpected customer mismatch", tc.message, got)
		}
	}
}

func TestWorkerCustomerBindingFromRawFilterEvent(t *testing.T) {
	const root = "syntheticcustomerroot0001"
	const attempt = "verified-worker-attempt"
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	parser, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	row := LogChainRow{ID: 11, CreatedAt: 100, Type: 5, UserID: 7, ChannelID: 42, RequestID: root, Content: "status_code=403, bad response status code 403", UpstreamStatusCode: 403}
	row.DiagnosticFacts = logChainParseDiagnosticAcquisitionFacts(row.Content, `{"attempt_id":"`+attempt+`"}`, "logs", 100)
	row.diagnosticInputHash = m.logChainDiagnosticInput(row, "")
	logChainApplyFault(&row, logChainAttributeFaultWithEvidence(row, nil))
	header := "[ERR] 2026/09/01 - 12:00:00 | " + root + " | "
	for _, tc := range []struct {
		name, prefix, customer, body string
		want                         int64
	}{
		{"structured ignores free text", "", `"user_id":7,`, "quota reached for user 9 today", 7},
		{"structured differs", "", `"user_id":9,`, "quota reached for user 7 today", 9},
		{"absent despite free text", "", "", "quota reached for user 9 today", 0},
		{"recognized header", header + "user 7 | ", "", "quota reached for user 9 today", 7},
		{"another recognized header", header + "user_id=9 | ", "", "quota reached for user 7 today", 9},
		{"pipe inside body", header, "", "quota | user 9 | reached", 0},
		{"nested copied log", "", "", "record error log: userId=9, channelId=42, modelName=m, tokenName=test, content=quota reached", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			message := tc.prefix + `{"request_id":"` + root + `","attempt_id":"` + attempt + `",` + tc.customer + `"error":{"message":"` + tc.body + `"}}`
			batch := parser.parseFilterResult(cloudWatchFilterResult{Source: cwSourceWorkerNewAPI, Events: []cloudWatchRawEvent{{TimestampMS: 100000, Message: message}}})
			if len(batch.Evidence) != 1 {
				t.Fatal("worker event was dropped")
			}
			task := logChainInvestigationResult{Requests: []LogChainRow{row}, CandidatesComplete: true, Evidence: []logChainCloudWatchEvidence{{Source: cwSourceWorkerNewAPI, Evidence: batch.Evidence}}}
			m.associateInvestigationEvidence(&task, logChainInvestigationInput{NewAPIRequestID: root, UserID: 7})
			e := task.Evidence[0].Evidence[0]
			var user int64
			if e.UserID != nil {
				user = *e.UserID
			}
			if user != tc.want {
				t.Fatalf("worker customer=%d want=%d", user, tc.want)
			}
			conflict := user != 0 && user != row.UserID
			bound, mismatch := logChainDiagnosticBinding(row, row.DiagnosticFacts, e, []cloudWatchStructuredEvidence{e}, m.investigationDigest("oneapi-request-id", root), m.cfg.CloudWatchEvidenceHMACKeyID, 1, true)
			if mismatch != conflict || bound == conflict {
				t.Fatalf("binding=%t mismatch=%t", bound, mismatch)
			}
			m.rediagnoseInvestigationRequests(&task)
			projected, err := m.compactLogChainDiagnosis(task.Requests[0], []cloudWatchStructuredEvidence{e}, 100)
			if err != nil || projected.Conflict != conflict {
				t.Fatalf("published conflict=%t error=%v", projected.Conflict, err)
			}
		})
	}
}
