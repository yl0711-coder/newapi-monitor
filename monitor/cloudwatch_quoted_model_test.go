package monitor

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	cwlogtypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
)

func TestCloudWatchNewAPIQuotedModelContext(t *testing.T) {
	parser := newCloudWatchParserForTest(t, false)
	for _, tc := range []struct {
		message, model, category string
	}{
		{"Model not found: 'gpt-example'", "gpt-example", "model_not_found"},
		{`Model not found: "gpt-example"`, "gpt-example", "model_not_found"},
		{"Model 'gpt-example' does not exist", "gpt-example", "model_not_found"},
		{"模型 'gpt-example' 不存在", "gpt-example", "model_not_found"},
		{"Token model forbidden: 'gpt-example'", "gpt-example", "model_forbidden"},
		{"No available channel for model 'gpt-example' under group paid", "gpt-example", "route_no_channel"},
		{"Model not found: gpt-example", "gpt-example", "model_not_found"},
	} {
		t.Run(tc.message, func(t *testing.T) {
			in := cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, TimestampMS: 1790596745805,
				Message: "[ERR] 2026/09/28 - 11:59:05 | ABCDEF1234567890 | user 7 | " + tc.message}
			evidence, err := parser.parse(in)
			if err != nil || evidence.Model != tc.model || evidence.Category != tc.category {
				t.Fatalf("quoted context: model=%q category=%q err=%v", evidence.Model, evidence.Category, err)
			}
		})
	}
}

func TestCloudWatchQuotedModelWindowRecoveryAndReplay(t *testing.T) {
	m := newTestMonitor(t)
	defer m.Close()
	from := time.Date(2026, 9, 28, 11, 59, 0, 0, time.UTC).Unix()
	results := [][]cwlogtypes.ResultField{{
		{Field: aws.String("@timestamp"), Value: aws.String("2026-09-28 11:59:05.805")},
		{Field: aws.String("@ptr"), Value: aws.String("quoted-event")},
		{Field: aws.String("@message"), Value: aws.String("Model not found: 'gpt-example'")},
	}}
	client := &fakeCloudWatchLogsClient{getFn: func(context.Context, *cloudwatchlogs.GetQueryResultsInput) (*cloudwatchlogs.GetQueryResultsOutput, error) {
		return &cloudwatchlogs.GetQueryResultsOutput{Status: cwlogtypes.QueryStatusComplete, Results: results}, nil
	}}
	m.cloudWatchLogs = newCloudWatchLogsRuntime(true, func(context.Context, string) (cloudWatchLogsAPI, error) { return client, nil })
	m.cloudWatchLogs.poll = func(context.Context) error { return nil }
	m.cfg.CloudWatchEvidenceHMACKey = strings.Repeat("k", 32)
	m.cfg.CloudWatchEvidenceHMACKeyID = "fixture-v1"
	state := CloudWatchPreRouteCursor{ID: cloudWatchPreRouteCursorID, CoverageFromTs: from, NextTs: from, ThroughTs: from,
		SemanticsVersion: cloudWatchPreRouteVersion, Status: "degraded", LastError: "parse_failed"}
	if err := m.storeDB.Create(&state).Error; err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := m.runCloudWatchPreRouteWindow(context.Background(), &state, from, from+60, from+60); err != nil {
			t.Fatal(err)
		}
	}
	var rows []RejectionSample
	if err := m.storeDB.Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Count != 1 || rows[0].Model != "gpt-example" || rows[0].Reason != "model_not_found" || state.ThroughTs != from+60 || state.LastError != "" {
		t.Fatal("quoted rejection did not recover idempotently")
	}
	// An unsafe model label is counted with an unknown model: the window is
	// published, coverage advances, and the label itself is never stored.
	results = append(results, []cwlogtypes.ResultField{
		{Field: aws.String("@timestamp"), Value: aws.String("2026-09-28 12:00:05.805")},
		{Field: aws.String("@ptr"), Value: aws.String("unknown-model-event")},
		{Field: aws.String("@message"), Value: aws.String("Model not found: 'sk-sensitive'")},
		{Field: aws.String("group"), Value: aws.String("paid")},
		{Field: aws.String("user_id"), Value: aws.String("7")},
	})
	for range 2 {
		if _, err := m.runCloudWatchPreRouteWindow(context.Background(), &state, from, from+120, from+120); err != nil {
			t.Fatalf("unsafe label stalled the window: %v", err)
		}
	}
	var persisted CloudWatchPreRouteCursor
	if err := m.storeDB.First(&persisted, "id = ?", state.ID).Error; err != nil {
		t.Fatal(err)
	}
	if persisted.ThroughTs != from+120 || persisted.NextTs != from+120 || persisted.Status != "caught_up" || persisted.LastError != "" {
		t.Fatal("unsafe label did not advance coverage")
	}
	if err := m.storeDB.Order("bucket_ts").Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Model != "gpt-example" || rows[0].Count != 1 {
		t.Fatalf("expected one known and one unknown rejection after replay: %+v", rows)
	}
	unknown := rows[1]
	if unknown.Model != "" || unknown.Reason != "model_not_found" || unknown.Count != 1 || unknown.Grp != "paid" || unknown.UserID != 7 {
		t.Fatalf("wrong unknown-model rejection after replay: %+v", unknown)
	}
}

func TestCloudWatchQuotedModelRecordsUnsafeContentAsUnknown(t *testing.T) {
	parser := newCloudWatchParserForTest(t, false)
	for _, model := range []string{"'gpt-example", "gpt-example'", "'gpt'example'", "'sk-private-value'", "'api_key=value'", "'<script>'", "'" + strings.Repeat("x", 129) + "'"} {
		evidence, err := parser.parse(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, TimestampMS: 1790596745805,
			Message: "Model not found: " + model})
		if err != nil || evidence.Model != "" {
			t.Fatalf("unsafe or unbalanced quoted model must be recorded as unknown: model=%q err=%v", evidence.Model, err)
		}
	}
	evidence, err := parser.parse(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, TimestampMS: 1790596745805,
		Fields: map[string]string{"@message": "invalid token", "model": "'gpt-example'"}})
	if err != nil || evidence.Model != "" {
		t.Fatalf("unsafe structured model must be recorded as unknown: model=%q err=%v", evidence.Model, err)
	}
}
