package monitor

import (
	"testing"
	"time"
)

func TestInvestigationTargetBindsCurrentLogAndKeepsRetryContext(t *testing.T) {
	m := newLogChainCloudWatchTestMonitor(t, &fakeCloudWatchLogsClient{})
	at := time.Now().Add(-time.Minute).Unix()
	failed := LogChainRow{ID: 10961657, RequestID: "root-request", CreatedAt: at, ChannelID: 97, UserID: 7, Type: 5}
	success := LogChainRow{ID: 10961658, RequestID: failed.RequestID, CreatedAt: at + 1, ChannelID: 195, Type: 2}
	in, err := parseLogChainInvestigationInput(logChainInvestigationCreateRequest{NewAPIRequestID: failed.RequestID, SourceLogID: failed.ID, DiagnosticRef: m.logChainDiagnosticReference(failed), ChannelID: 97, UserID: 7, AtUnix: at}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	rows := []LogChainRow{failed, success}
	if err := m.validateInvestigationTarget(in, rows, true); err != nil || len(rows) != 2 {
		t.Fatal("retry context dropped", err)
	}
	for _, scenario := range []string{"channel", "source", "reference", "incomplete", "attempt", "customer"} {
		t.Run(scenario, func(t *testing.T) {
			next := in
			complete := true
			switch scenario {
			case "customer":
				next.UserID = 9
			case "channel":
				next.ChannelID = 195
			case "source":
				next.SourceLogID++
			case "reference":
				next.DiagnosticRef = "forged"
			case "incomplete":
				complete = false
			case "attempt":
				next.AttemptID = "not-recorded"
			}
			if err := m.validateInvestigationTarget(next, rows, complete); err == nil {
				t.Fatal("unverified row accepted")
			}
		})
	}
	failed.Diagnosis = &LogChainDiagnosis{CauseKnown: true, Reason: "failed attempt", Responsibility: "待查"}
	success.Diagnosis = &LogChainDiagnosis{Reason: "successful retry", Responsibility: "待查"}
	summary, ok := logChainDiagnosticInvestigationSummary([]LogChainRow{failed, success}, nil, in)
	if !ok || summary.Diagnosis == nil || summary.Diagnosis.Reason != "failed attempt" {
		t.Fatal("task summary lost selected row", summary)
	}
}
