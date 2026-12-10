package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestLogChainProtocolPackedProjectionAndRawInput(t *testing.T) {
	root := packedLogFixtureRow(1, 101, nil)
	// The mock supplies the compact value actually selected by the source.
	// Keep the raw JSON different to catch any later Go reparse overriding it.
	raw := `{"stream_status":{"response_status":"completed","response_status":"failed"}}`
	root[15] = raw
	root = append(root, `["completed","","","","",""]`)
	payload, err := json.Marshal([][]any{root})
	if err != nil {
		t.Fatal(err)
	}
	source := &logchainMySQLPackedSource{payload: payload}
	db := sql.OpenDB(source)
	defer db.Close()
	m := &Monitor{prodDB: db}
	rows, more, err := m.queryLogChain(context.Background(), logChainScope{FromTs: 100, ToTs: 103, Limit: 2}, nil)
	if err != nil || more || len(rows) != 1 || source.queries != 1 {
		t.Fatalf("count=%d more=%v queries=%d err=%v", len(rows), more, source.queries, err)
	}
	r := rows[0]
	if r.ProtocolFacts == nil || r.ProtocolFacts.ResponseStatus != "completed" || slices.Contains(r.AnomalyTags, anomalyResponseFailed) {
		t.Fatal("raw other overrode the source-projected protocol")
	}
	if r.diagnosticInputHash != m.logChainDiagnosticInput(r, raw+"\x00") {
		t.Fatal("page projection changed original source fingerprint")
	}
}

func TestLogChainProtocolFixedPathFilterAndLabel(t *testing.T) {
	raw, err := os.ReadFile("testdata/logchain_failed_error_budget.json")
	if err != nil || len(raw) != 588 {
		t.Fatalf("588-byte review fixture: length=%d err=%v", len(raw), err)
	}
	cases := []struct {
		name, other string
		failed      bool
	}{
		{"budget", string(raw), true},
		{"embedded quote", `{"stream_status":{"response_status":"fa\"iled","end_reason":"eof"}}`, false},
		{"tab", `{"stream_status":{"response_status":"\tfailed\t","end_reason":"eof"}}`, true},
		{"whitespace and case", `{"stream_delivery":{"terminal_event_type":"\r\n ReSPonSe.FaIlEd\u000b\f"}}`, true},
		{"escaped letters", `{"stream_status":{"response_status":"fa\u0069led"}}`, true},
		{"internal whitespace", `{"stream_status":{"response_status":"fa\tiled"}}`, false},
		{"wrong key case", `{"stream_status":{"RESPONSE_STATUS":"failed"}}`, false},
		{"stringified object", `{"stream_status":"{\"response_status\":\"failed\"}"}`, false},
		{"array", `{"stream_status":{"response_status":["failed"]}}`, false},
		{"duplicate status first failed", `{"stream_status":{"response_status":"failed","response_status":"completed"}}`, true},
		{"duplicate status last failed", `{"stream_status":{"response_status":"completed","response_status":"failed"}}`, false},
		{"duplicate parent first failed", `{"stream_status":{"response_status":"failed"},"stream_status":{"response_status":"completed"}}`, true},
		{"duplicate parent last failed", `{"stream_status":{"response_status":"completed"},"stream_status":{"response_status":"failed"}}`, false},
		{"large unrelated fields", `{"ignored":"` + strings.Repeat("x", 1<<20) + `","stream_status":{"response_status":"failed"}}`, true},
		{"long unknown value", `{"stream_status":{"response_status":"failed` + strings.Repeat(" ", 256) + `tail"}}`, false},
	}
	seed := make([]logChainSeedRow, len(cases))
	for i, tc := range cases {
		seed[i] = logChainSeedRow{ID: int64(i + 1), CreatedAt: int64(100 + i*10), Type: 2, IsStream: 1, RequestID: "fixture-root", UserID: 7, CompletionTokens: 10, Quota: 50, Other: tc.other}
	}
	m := newLogChainExecMonitor(t, seed)
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			at := seed[i].CreatedAt
			for _, kind := range []string{anomalyErrAnom, anomalyResponseFailed, ""} {
				s := logChainScope{FromTs: at - 1, ToTs: at + 1, Limit: 3, Anomaly: kind}
				if kind == "" {
					s.RequestID = "fixture-root"
				}
				rows, more, err := m.queryLogChain(context.Background(), s, nil)
				if err != nil || more || (len(rows) == 1) != (tc.failed || kind == "") {
					t.Fatalf("filter=%q rows=%d more=%v err=%v", kind, len(rows), more, err)
				}
				for _, r := range rows {
					if slices.Contains(r.AnomalyTags, anomalyResponseFailed) != tc.failed {
						t.Fatalf("filter=%q tags=%v", kind, r.AnomalyTags)
					}
					if tc.name != "budget" {
						continue
					}
					if r.ProtocolFacts == nil || r.ProtocolFacts.ResponseStatus != "failed" || !r.ProtocolFacts.Truncated || r.EndReason != "eof" || r.StreamErrorCount != 0 || r.CostUSD <= 0 || r.CompletionTokens != 10 || r.FaultEvidence == nil || r.FaultEvidence.GovernanceEligible || r.Diagnosis == nil || r.Diagnosis.CauseKnown {
						t.Fatalf("filter=%q tags=%v protocol=%+v evidence=%+v", kind, r.AnomalyTags, r.ProtocolFacts, r.FaultEvidence)
					}
					// Optional local browser fixture generated only from this synthetic row.
					if path := os.Getenv("LOGCHAIN_PROTOCOL_REPLAY_ROW_FILE"); kind == "" && path != "" {
						data, err := json.Marshal(r)
						if err != nil {
							t.Fatal(err)
						}
						if err := os.WriteFile(path, data, 0600); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
		})
	}
}

func TestLogChainProtocolQueryPagingAndPlan(t *testing.T) {
	values := []string{
		`{"stream_status":{"response_status":"completed","end_reason":"eof"}}`,
		`{"stream_delivery":{"terminal_event_type":"response.failed"},"stream_status":{"end_reason":"eof","error_count":0}}`,
		`{"stream_status":{"status":"ok","response_status":"incomplete","end_reason":"eof"}}`,
		`{"admin_info":{"reject_reason":"claude_stop_reason=refusal"}}`,
		`{"stream_delivery":{"terminal_event_type":"response.incomplete","incomplete_reason":"max_output_tokens"}}`,
		`{"stream_status":{"end_reason":"eof"}}`,
		`{"route_snapshot":{"status":503,"response_status":"failed"}}`,
		`{`,
		`{"stream_delivery":{"terminal_event_type":"response.failed"},"admin_info":{"reject_reason":"claude_stop_reason=refusal"}}`,
		`{"ignored":"` + strings.Repeat("x", logChainDiagnosticMaxText) + `","stream_delivery":{"terminal_event_type":"response.failed"}}`,
		`{"admin_info":{"reject_reason":"refusal"},"stream_status":{"end_reason":"eof"}}`,
		`{"claude_stop_reason":"refusal","stream_status":{"end_reason":"eof"}}`,
	}
	var seed []logChainSeedRow
	for i, raw := range values {
		seed = append(seed, logChainSeedRow{ID: int64(i + 1), CreatedAt: int64(i + 100), Type: 2, IsStream: 1, RequestID: "same-root", CompletionTokens: 10, Quota: 50, Other: raw})
	}
	m := newLogChainExecMonitor(t, seed)
	if _, err := m.prodDB.Exec("CREATE INDEX protocol_fixture_created_at ON logs(created_at,type)"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		scope string
		ids   []int64
	}{
		{anomalyErrAnom, []int64{10, 9, 4, 3, 2}}, {anomalyResponseFailed, []int64{10, 9, 2}},
		{anomalyResponseIncomplete, []int64{5, 3}}, {anomalyRefusal, []int64{9, 4}},
	} {
		t.Run(tc.scope, func(t *testing.T) {
			scope := logChainScope{FromTs: 100, ToTs: 112, Limit: 1, Anomaly: tc.scope}
			query, args := m.logChainPageQuery(scope, nil)
			plan, err := m.prodDB.Query("EXPLAIN QUERY PLAN "+query, args...)
			if err != nil {
				t.Fatal(err)
			}
			var details []string
			for plan.Next() {
				var id, parent, unused int
				var detail string
				if err := plan.Scan(&id, &parent, &unused, &detail); err != nil {
					t.Fatal(err)
				}
				details = append(details, detail)
			}
			if err := plan.Err(); err != nil {
				t.Fatal(err)
			}
			plan.Close()
			if !strings.Contains(strings.Join(details, " "), "SEARCH logs USING INDEX protocol_fixture_created_at (created_at>? AND created_at<?)") {
				t.Fatal(details)
			}
			for i, id := range tc.ids {
				rows, more, err := m.queryLogChain(context.Background(), scope, nil)
				if err != nil || len(rows) != 1 || rows[0].ID != id || more != (i+1 < len(tc.ids)) {
					t.Fatalf("page %d expected id %d: count=%d more=%v err=%v", i, id, len(rows), more, err)
				}
				row := rows[0]
				if id == 10 && (!row.DiagnosticFacts.Truncated || row.Diagnosis != nil && row.Diagnosis.CauseKnown) {
					t.Fatal("oversized metadata upgraded attribution")
				}
				tag := tc.scope
				if tag == anomalyResponseIncomplete && id == 5 {
					tag = "incomplete_output_limit"
				}
				if len(row.AnomalyTags) == 0 || tag != anomalyErrAnom && !slices.Contains(row.AnomalyTags, tag) {
					t.Fatalf("id %d tags %v do not match %s", id, row.AnomalyTags, tc.scope)
				}
				scope.BeforeTs, scope.BeforeID = row.CreatedAt, row.ID
			}
		})
	}
}

func TestLogChainDefaultProtocolCompetingTerminals(t *testing.T) {
	// Both producers can report a terminal event. A known output limit may
	// suppress an incomplete result only when there is no failure, refusal,
	// or non-limit reason from the other path.
	cases := []struct {
		raw     string
		visible bool
	}{
		{`{"stream_status":{"response_status":"incomplete","incomplete_reason":"max_tokens"},"stream_delivery":{"terminal_event_type":"response.failed"}}`, true},
		{`{"stream_status":{"response_status":"failed"},"stream_delivery":{"terminal_event_type":"response.incomplete","incomplete_reason":"max_tokens"}}`, true},
		{`{"stream_status":{"response_status":"incomplete","incomplete_reason":"length"},"stream_delivery":{"incomplete_reason":"service_error"}}`, true},
		{`{"stream_status":{"response_status":"incomplete","incomplete_reason":"length"},"admin_info":{"reject_reason":"claude_stop_reason=refusal"}}`, true},
		{`{"stream_status":{"response_status":"completed"},"stream_delivery":{"terminal_event_type":"response.incomplete"}}`, true},
		{`{"stream_status":{"response_status":"completed"},"stream_delivery":{"terminal_event_type":"response.incomplete","incomplete_reason":"length"}}`, false},
		{`{"stream_status":{"response_status":"incomplete","incomplete_reason":"max_tokens"},"stream_delivery":{"incomplete_reason":"length"}}`, false},
		{`{"stream_status":{`, false},
	}
	seed := make([]logChainSeedRow, len(cases))
	var expected []int64
	for i, tc := range cases {
		id := int64(i + 1)
		seed[i] = logChainSeedRow{ID: id, CreatedAt: 101, Type: 2, Quota: 10, CompletionTokens: 1, Other: tc.raw}
		if tc.visible {
			expected = append(expected, id)
		}
	}
	m := newLogChainExecMonitor(t, seed)
	scope := logChainScope{FromTs: 100, ToTs: 102, Limit: 10, Anomaly: anomalyErrAnom, Asc: true}
	rows, more, err := m.queryLogChain(context.Background(), scope, nil)
	var ids []int64
	for _, row := range rows {
		ids = append(ids, row.ID)
		if len(row.AnomalyTags) == 0 {
			t.Fatalf("id=%d lost its protocol label", row.ID)
		}
	}
	if err != nil || more || !slices.Equal(ids, expected) {
		t.Fatalf("competing terminals: ids=%v want=%v more=%v err=%v", ids, expected, more, err)
	}
}

func TestLogChainRegistrationRequiresExactGroupAtOccurrence(t *testing.T) {
	m := newTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 7, Name: "registered"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&ChannelFinanceChannelCost{ChannelID: 7, Grp: "site", UpstreamGroupName: "display-only", EffectiveAt: 100, UpdatedAt: 105}).Error; err != nil {
		t.Fatal(err)
	}
	rows := []LogChainRow{{ChannelID: 7, Group: "site", CreatedAt: 106}, {ChannelID: 7, Group: "other", CreatedAt: 106}, {ChannelID: 7, Group: "site", CreatedAt: 99}}
	if err := m.attachChannelSnaps(context.Background(), rows); err != nil {
		t.Fatal(err)
	}
	if rows[0].RegisteredUpstreamGroup != "display-only" || rows[1].RegisteredUpstreamGroup != "" || rows[2].RegisteredUpstreamGroup != "" {
		t.Fatal("registration crossed group or time boundary")
	}
}
