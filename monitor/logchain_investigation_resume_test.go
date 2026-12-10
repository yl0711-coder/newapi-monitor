package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	cwlogtypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
	"github.com/aws/smithy-go"
	"strings"
	"testing"
	"time"
)

func TestCustomerDiagnosticExpiredCursorRestartsOnceWithoutLosingCause(t *testing.T) {
	at := time.Now().Add(-time.Minute)
	calls := 0
	client := &fakeCloudWatchLogsClient{filterFn: func(_ context.Context, input *cloudwatchlogs.FilterLogEventsInput) (*cloudwatchlogs.FilterLogEventsOutput, error) {
		calls++
		if calls == 1 {
			return &cloudwatchlogs.FilterLogEventsOutput{Events: []cwlogtypes.FilteredLogEvent{{EventId: aws.String("first"), Timestamp: aws.Int64(at.UnixMilli()), Message: aws.String(`{"request_id":"cursor-request","error":{"message":"request failed"}}`)}}, NextToken: aws.String("expired-page")}, nil
		}
		if calls == 2 {
			return nil, errors.New("transient failure")
		}
		if calls == 3 {
			if aws.ToString(input.NextToken) != "expired-page" {
				t.Fatal("lost committed cursor")
			}
			return nil, &smithy.GenericAPIError{Code: "InvalidParameterException", Message: "The nextToken is invalid or expired"}
		}
		if calls != 4 || input.NextToken != nil {
			t.Fatal("cursor did not restart on the next explicit retry", calls)
		}
		return &cloudwatchlogs.FilterLogEventsOutput{Events: []cwlogtypes.FilteredLogEvent{
			{EventId: aws.String("second"), Timestamp: aws.Int64(at.UnixMilli()), Message: aws.String(`{"request_id":"cursor-request","error":{"code":"array_above_max_length","message":"request failed"}}`)},
		}}, nil
	}}
	m := newLogChainCloudWatchTestMonitor(t, client)
	parser, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	seed := logChainInvestigationResult{}
	for turn := 0; turn < 3; turn++ {
		r := &logChainInvestigationRunner{m: m, parser: parser, statuses: map[cloudWatchLogSourceID]logChainCloudWatchSourceStatus{}, evidence: map[cloudWatchLogSourceID][]cloudWatchStructuredEvidence{}}
		r.seedCompletedSources(seed)
		r.filter(context.Background(), cwSourceWorkerNewAPI, cwFilterWorkerNewAPIID, "cursor-request", at.Add(-time.Minute), at.Add(time.Minute), "exact", "", nil)
		seed = cloneLogChainInvestigationResult(logChainInvestigationResult{SourceStatus: r.orderedStatuses(), Evidence: r.groupedEvidence(), filterProgress: r.filterProgress})
		if turn == 1 && (calls != 3 || logChainCompletedSource(r.statuses[cwSourceWorkerNewAPI]) || len(r.evidence[cwSourceWorkerNewAPI]) != 1) {
			t.Fatal("reset erased the committed evidence or ran an immediate extra query")
		}
	}
	var workerStatus logChainCloudWatchSourceStatus
	for _, status := range seed.SourceStatus {
		if status.Source == cwSourceWorkerNewAPI {
			workerStatus = status
		}
	}
	if calls != 4 || len(seed.Evidence) != 1 || len(seed.Evidence[0].Evidence) != 2 || !logChainCompletedSource(workerStatus) {
		t.Fatal("bounded cursor restart failed", calls, seed.SourceStatus)
	}
}

func TestCustomerDiagnosticContinuationReusesOnlyCompletedSources(t *testing.T) {
	r := &logChainInvestigationRunner{statuses: map[cloudWatchLogSourceID]logChainCloudWatchSourceStatus{}, evidence: map[cloudWatchLogSourceID][]cloudWatchStructuredEvidence{}}
	seed := logChainInvestigationResult{SourceStatus: []logChainCloudWatchSourceStatus{{Source: cwSourceWorkerNginx, Status: "found", Parsed: 1}, {Source: cwSourceWorkerNewAPI, Status: "timeout"}}, Evidence: []logChainCloudWatchEvidence{{Source: cwSourceWorkerNginx, Evidence: []cloudWatchStructuredEvidence{{EventRef: "exact-entry"}}}}}
	r.seedCompletedSources(seed)
	if !r.reused[cwSourceWorkerNginx] || r.reused[cwSourceWorkerNewAPI] || !logChainInvestigationRetryable(seed) {
		t.Fatal("wrong source continuation", r.reused)
	}
	// No runtime client is installed: a successful source must perform no I/O.
	r.filter(context.Background(), cwSourceWorkerNginx, cwFilterWorkerNginxID, "id", time.Unix(1, 0), time.Unix(2, 0), "exact", "", nil)
	r.skip(cwSourceWorkerNginx, "skipped", "")
	if r.queries != 0 || r.statuses[cwSourceWorkerNginx].Parsed != 1 || len(r.evidence[cwSourceWorkerNginx]) != 1 {
		t.Fatal("completed source rescanned or cleared")
	}
	seed.SourceStatus[0].Partial = true
	r.seedCompletedSources(seed)
	if r.reused[cwSourceWorkerNginx] {
		t.Fatal("partial source treated as complete")
	}
}

func TestCustomerDiagnosticFilterContinuesExactCommittedPage(t *testing.T) {
	at := time.Now().Add(-time.Minute)
	calls := 0
	client := &fakeCloudWatchLogsClient{filterFn: func(_ context.Context, input *cloudwatchlogs.FilterLogEventsInput) (*cloudwatchlogs.FilterLogEventsOutput, error) {
		calls++
		switch calls {
		case 1:
			if input.NextToken != nil {
				t.Fatal("first page received a cursor")
			}
			return &cloudwatchlogs.FilterLogEventsOutput{Events: []cwlogtypes.FilteredLogEvent{{EventId: aws.String("start"), Timestamp: aws.Int64(at.UnixMilli()), Message: aws.String(`[SYS] 2026/11/12 - 10:00:00 | req-continue | relay | request failed`)}}, NextToken: aws.String("page-two")}, nil
		case 2:
			if aws.ToString(input.NextToken) != "page-two" {
				t.Fatal("committed cursor lost")
			}
			return nil, errors.New("transient source failure")
		case 3:
			if aws.ToString(input.NextToken) != "page-two" {
				t.Fatal("retry rescanned first page")
			}
			return &cloudwatchlogs.FilterLogEventsOutput{Events: []cwlogtypes.FilteredLogEvent{{EventId: aws.String("error"), Timestamp: aws.Int64(at.UnixMilli()), Message: aws.String(`{"request_id":"req-continue","error":{"code":"array_above_max_length","message":"request failed"}}`)}}}, nil
		}
		t.Fatal("unexpected extra source read")
		return nil, nil
	}}
	m := newLogChainCloudWatchTestMonitor(t, client)
	parser, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	r := &logChainInvestigationRunner{m: m, parser: parser, statuses: map[cloudWatchLogSourceID]logChainCloudWatchSourceStatus{}, evidence: map[cloudWatchLogSourceID][]cloudWatchStructuredEvidence{}}
	r.filter(context.Background(), cwSourceWorkerNewAPI, cwFilterWorkerNewAPIID, "req-continue", at.Add(-time.Minute), at.Add(time.Minute), "exact", "", nil)
	if calls != 2 || r.statuses[cwSourceWorkerNewAPI].Status == "empty" || len(r.filterProgress) != 1 {
		t.Fatal("partial page disappeared", calls, r.statuses)
	}
	seed := logChainInvestigationResult{SourceStatus: r.orderedStatuses(), Evidence: r.groupedEvidence(), filterProgress: r.filterProgress}
	copy := cloneLogChainInvestigationResult(seed)
	encoded, _ := json.Marshal(copy)
	if strings.Contains(string(encoded), "page-two") {
		t.Fatal("AWS cursor exposed in public result")
	}
	next := &logChainInvestigationRunner{m: m, parser: parser, statuses: map[cloudWatchLogSourceID]logChainCloudWatchSourceStatus{}, evidence: map[cloudWatchLogSourceID][]cloudWatchStructuredEvidence{}}
	next.seedCompletedSources(copy)
	next.filter(context.Background(), cwSourceWorkerNewAPI, cwFilterWorkerNewAPIID, "req-continue", at.Add(-time.Minute), at.Add(time.Minute), "exact", "", nil)
	s := next.statuses[cwSourceWorkerNewAPI]
	if calls != 3 || !logChainCompletedSource(s) || s.Events != 2 || len(next.evidence[cwSourceWorkerNewAPI]) != 2 {
		t.Fatal("continued source did not complete", calls, s, len(next.evidence[cwSourceWorkerNewAPI]))
	}
}

func TestCustomerDiagnosticInsightsPagesStayWithinOneQuery(t *testing.T) {
	from, to := cloudWatchTestRange()
	for _, tt := range []struct {
		name          string
		secondToken   string
		matched       float64
		readError     bool
		wantRows      int
		wantTruncated bool
		wantError     bool
	}{
		{"remaining-page", "", 2, false, 2, false, false},
		{"matched-exceeds-returned", "", 5, false, 2, true, false},
		{"failed-page-preserves-prefix", "", 2, true, 1, true, true},
		{"repeated-token-preserves-prefix", "opaque-page", 2, false, 1, true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := &fakeCloudWatchLogsClient{}
			client.getFn = func(_ context.Context, input *cloudwatchlogs.GetQueryResultsInput) (*cloudwatchlogs.GetQueryResultsOutput, error) {
				if aws.ToString(input.QueryId) != "q" {
					t.Fatal("query identity changed")
				}
				step := len(client.getInputs)
				var token string
				switch step {
				case 1:
					if input.NextToken != nil || aws.ToInt32(input.MaxItems) != logChainCloudWatchLimit {
						t.Fatal("incorrect first-page budget")
					}
					token = "opaque-page"
				case 2:
					if aws.ToString(input.NextToken) != "opaque-page" || aws.ToInt32(input.MaxItems) != logChainCloudWatchLimit-1 {
						t.Fatal("incorrect continuation or remaining budget")
					}
					if tt.readError {
						return nil, context.DeadlineExceeded
					}
					token = tt.secondToken
				default:
					t.Fatal("repeated source read")
				}
				return &cloudwatchlogs.GetQueryResultsOutput{
					Status: cwlogtypes.QueryStatusComplete, NextToken: aws.String(token),
					Statistics: &cwlogtypes.QueryStatistics{BytesScanned: 1801, RecordsMatched: tt.matched},
					Results: [][]cwlogtypes.ResultField{{
						{Field: aws.String("@timestamp"), Value: aws.String("2026-09-14 00:01:00.000")},
						{Field: aws.String("x-edge-request-id"), Value: aws.String([]string{"", "edge-one", "edge-two"}[step])},
						{Field: aws.String("cs-method"), Value: aws.String("POST")},
						{Field: aws.String("cs-uri-stem"), Value: aws.String("/v1/responses")},
						{Field: aws.String("sc-status"), Value: aws.String("200")},
					}},
				}, nil
			}
			m := newLogChainCloudWatchTestMonitor(t, client)
			parser, err := m.customerDiagnosticEvidenceParser(false)
			if err != nil {
				t.Fatal(err)
			}
			r := &logChainInvestigationRunner{m: m, parser: parser, statuses: map[cloudWatchLogSourceID]logChainCloudWatchSourceStatus{}, evidence: map[cloudWatchLogSourceID][]cloudWatchStructuredEvidence{}}
			rows := r.insights(context.Background(), cwSourceCloudFrontAccess, cwQueryCloudFrontPath, "/v1/responses", from, to, "ambiguous", "", nil)
			status := r.statuses[cwSourceCloudFrontAccess]
			if len(client.startInputs) != 1 || len(client.stopInputs) != 0 || r.queries != 1 || r.bytes != 1801 ||
				len(rows) != tt.wantRows || len(r.evidence[cwSourceCloudFrontAccess]) != tt.wantRows ||
				status.Truncated != tt.wantTruncated || status.Partial != tt.wantTruncated || (status.Status != "found") != tt.wantError {
				t.Fatalf("rows=%d evidence=%d queries=%d bytes=%d status=%+v", len(rows), len(r.evidence[cwSourceCloudFrontAccess]), r.queries, r.bytes, status)
			}
		})
	}
}

func TestCustomerDiagnosticFullInsightsPageStopsAtExistingBudget(t *testing.T) {
	from, to := cloudWatchTestRange()
	client := &fakeCloudWatchLogsClient{getFn: func(_ context.Context, _ *cloudwatchlogs.GetQueryResultsInput) (*cloudwatchlogs.GetQueryResultsOutput, error) {
		return &cloudwatchlogs.GetQueryResultsOutput{Status: cwlogtypes.QueryStatusComplete, Results: make([][]cwlogtypes.ResultField, 2), NextToken: aws.String("unread")}, nil
	}}
	rt := newCloudWatchLogsRuntime(true, func(context.Context, string) (cloudWatchLogsAPI, error) { return client, nil })
	result, err := rt.insights(context.Background(), cloudWatchInsightsRequest{Kind: cwQueryCloudFrontPath, From: from, To: to, Value: "/v1/responses", Limit: 2, ReadRemainingPages: true})
	if err != nil || !result.Truncated || !result.PageLimitHit || len(result.Rows) != 2 || len(client.getInputs) != 1 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

func TestCustomerDiagnosticParseGapFollowsEventOnReread(t *testing.T) {
	previous := logChainFilterProgress{Status: logChainCloudWatchSourceStatus{ParseFailed: 2, ParseFailures: []cloudWatchEvidenceParseFailure{{EventRef: "resolved"}, {EventRef: "still-missing"}}}}
	batch := cloudWatchEvidenceBatch{Evidence: []cloudWatchStructuredEvidence{{EventRef: "resolved"}}, Failures: []cloudWatchEvidenceParseFailure{{EventRef: "new"}}}
	got, count := logChainFilterParseFailures(previous, batch)
	if count != 2 || len(got) != 2 || got[0].EventRef != "still-missing" || got[1].EventRef != "new" {
		t.Fatal("a reread lost an unresolved parse gap or counted a resolved event", got, count)
	}
	previous.Status.ParseFailed = 3 // one older reference was not retained
	_, count = logChainFilterParseFailures(previous, batch)
	if count != 2 {
		t.Fatal("same-scope reread added untracked failures twice", count)
	}
	previous.Token = "next"
	_, count = logChainFilterParseFailures(previous, batch)
	if count != 3 {
		t.Fatal("continuation erased an earlier failure", count)
	}
}

func TestCustomerDiagnosticNextWorkerPageRefinesOnlyItsBoundAttempt(t *testing.T) {
	at := time.Now().Add(-time.Minute)
	client := &fakeCloudWatchLogsClient{}
	client.filterFn = func(_ context.Context, in *cloudwatchlogs.FilterLogEventsInput) (*cloudwatchlogs.FilterLogEventsOutput, error) {
		var record string
		var next *string
		switch len(client.filterInputs) {
		case 1:
			record = "[INFO] 2026/11/29 - 17:48:00 | " + workerTestRootA + " | Pre-consumed quota matches the actual quota, no adjustment (request billing)"
			next = aws.String("next-worker-page")
		case 2:
			return nil, context.DeadlineExceeded
		case 3:
			if aws.ToString(in.NextToken) != "next-worker-page" {
				t.Fatal("manual continuation restarted the filter")
			}
			record = `{"request_id":"` + workerTestRootA + `","user_id":7,"attempt_id":"1","error_source":"upstream","error":{"code":"array_above_max_length","message":"too many items"}}`
		default:
			t.Fatal("unexpected source query")
		}
		event := cwlogtypes.FilteredLogEvent{EventId: aws.String([]string{"", "billing", "", "error"}[len(client.filterInputs)]), Timestamp: aws.Int64(at.UnixMilli()), Message: aws.String(record)}
		return &cloudwatchlogs.FilterLogEventsOutput{Events: []cwlogtypes.FilteredLogEvent{event}, NextToken: next}, nil
	}
	m := newLogChainCloudWatchTestMonitor(t, client)
	p, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	row := workerRootFixtureRow(m)
	seed := logChainInvestigationResult{}
	for _, known := range []bool{false, true} {
		r := &logChainInvestigationRunner{m: m, parser: p, statuses: map[cloudWatchLogSourceID]logChainCloudWatchSourceStatus{}, evidence: map[cloudWatchLogSourceID][]cloudWatchStructuredEvidence{}}
		r.seedCompletedSources(seed)
		r.filter(context.Background(), cwSourceWorkerNewAPI, cwFilterWorkerNewAPIID, row.RequestID, at.Add(-time.Minute), at.Add(time.Minute), "exact", "", nil)
		seed = logChainInvestigationResult{Requests: []LogChainRow{row}, CandidatesComplete: true, SourceStatus: r.orderedStatuses(), Evidence: r.groupedEvidence(), filterProgress: r.filterProgress}
		scope := logChainInvestigationInput{NewAPIRequestID: row.RequestID, UserID: row.UserID, SourceLogID: row.ID}
		m.associateInvestigationEvidence(&seed, scope)
		m.rediagnoseInvestigationRequests(&seed)
		summary := summarizeInvestigation(seed.Requests, flattenInvestigationEvidence(seed.Evidence), scope)
		output := seed.Requests[0]
		view := m.logChainRequestDiagnoses(seed.Requests, logChainInvestigationRedactor(seed))
		if output.Diagnosis == nil || output.Diagnosis.CauseKnown != known || summary.Diagnosis == nil ||
			summary.Diagnosis.Reason != output.Diagnosis.Reason || len(view) != 1 || view[0].Diagnosis.CauseKnown != known ||
			view[0].Diagnosis.ResponsibilityCode != output.Diagnosis.ResponsibilityCode {
			t.Fatalf("expected known=%t in both row and summary; diagnosis=%+v summary=%+v", known, output.Diagnosis, summary)
		}
		if known && (len(output.diagnosticBoundRefs) != 1 || !strings.Contains(output.Diagnosis.Reason, "数组") || output.Diagnosis.Responsibility == "") {
			t.Fatalf("exact response did not identify the specific cause and owner: %+v", output.Diagnosis)
		}
	}
}
