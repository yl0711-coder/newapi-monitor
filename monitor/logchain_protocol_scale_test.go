package monitor

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// Match the historical 139,439-row day documented by logChainSourceClause.
// The distribution is synthetic; this measures SQLite, not the MySQL replica.
func TestLogChainProtocolIndexedDayScale(t *testing.T) {
	if testing.Short() {
		t.Skip("indexed full-day source fixture")
	}
	const start int64 = 86400
	const count int64 = 139439
	const day int64 = 86400
	m := newLogChainExecMonitor(t, nil)
	db := m.prodDB
	for _, statement := range []string{
		`CREATE INDEX idx_created_at_type ON logs(created_at,type)`,
		`CREATE INDEX idx_logs_request_id ON logs(request_id)`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	_, err := db.Exec(`WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<?)
		INSERT INTO logs(id,created_at,type,user_id,channel_id,model_name,is_stream,completion_tokens,quota,other,request_id)
		SELECT n,?+((n-1)*86400)/?,2,7,13,'test-model',1,12,50,
		CASE
		WHEN n%64=0 THEN '{"stream_status":{"response_status":"failed","end_reason":"eof","error_count":0},"admin_info":{"reject_reason":"claude_stop_reason=refusal"}}'
		WHEN n%64=1 THEN '{"stream_delivery":{"terminal_event_type":"response.failed"},"stream_status":{"end_reason":"eof"}}'
		WHEN n%16384=2 THEN '{"stream_status":{"response_status":"incomplete","end_reason":"eof"}}'
		WHEN n%16384=3 THEN '{"stream_delivery":{"terminal_event_type":"response.incomplete","incomplete_reason":"max_output_tokens"}}'
		WHEN n%64=4 THEN '{"admin_info":{"reject_reason":"claude_stop_reason=refusal"},"stream_status":{"end_reason":"eof"}}'
		ELSE '{"stream_status":{"response_status":"completed","end_reason":"eof","error_count":0}}' END,
		'seed-' || n FROM seq`, count, start, count)
	if err != nil {
		t.Fatal(err)
	}
	// Keep comparable traffic outside the day. A database containing only the
	// selected day legitimately makes a table scan competitive in SQLite.
	for i, shift := range []int64{-day, day} {
		_, err := db.Exec(`INSERT INTO logs(id,created_at,type,user_id,channel_id,model_name,is_stream,completion_tokens,quota,other,request_id)
			SELECT id+?,created_at+?,type,user_id,channel_id,model_name,is_stream,completion_tokens,quota,other,
			'neighbor-' || ? || '-' || id FROM logs WHERE id BETWEEN 1 AND ?`, count*int64(i+1), shift, i, count)
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, at := range []int64{start - 1, start + day} {
		if _, err := db.Exec(`INSERT INTO logs(created_at,type,other,request_id) VALUES(?,5,'{}','seed-64')`, at); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec("ANALYZE"); err != nil {
		t.Fatal(err)
	}
	for _, window := range []struct {
		name    string
		seconds int64
	}{{"day", day}, {"15min", 900}} {
		for _, kind := range []string{anomalyErrAnom, anomalyResponseFailed, anomalyResponseIncomplete, anomalyRefusal} {
			t.Run(window.name+"/"+kind, func(t *testing.T) {
				scope := logChainScope{FromTs: start + day - window.seconds, ToTs: start + day, Anomaly: kind, Limit: logChainDefaultLimit}
				var expected []int64
				var denominator int64
				for id := count; id > 0; id-- {
					if start+(id-1)*day/count < scope.FromTs {
						break
					}
					denominator++
					r := id % 64
					incomplete := id%16384 == 2
					normalLimit := id%16384 == 3
					var match bool
					switch kind {
					case anomalyErrAnom:
						match = r == 0 || r == 1 || incomplete || r == 4
					case anomalyResponseFailed:
						match = r == 0 || r == 1
					case anomalyResponseIncomplete:
						match = incomplete || normalLimit
					case anomalyRefusal:
						match = r == 0 || r == 4
					}
					if match {
						expected = append(expected, id)
					}
				}
				for page := 0; page < 2; page++ {
					offset := page * scope.Limit
					end := min(offset+scope.Limit, len(expected))
					assertLogChainScalePlan(t, m, scope, "idx_created_at_type")
					started := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), logChainQueryTimeoutMS*time.Millisecond)
					rows, more, err := m.queryLogChain(ctx, scope, nil)
					cancel()
					elapsed := time.Since(started)
					var ids []int64
					for _, row := range rows {
						ids = append(ids, row.ID)
					}
					if err != nil || !slices.Equal(ids, expected[offset:end]) || more != (end < len(expected)) {
						t.Fatalf("page=%d rows=%d more=%v err=%v", page+1, len(rows), more, err)
					}
					t.Logf("denominator=%d independently_matched=%d page=%d returned=%d more=%v elapsed=%s", denominator, len(expected), page+1, len(rows), more, elapsed.Round(time.Millisecond))
					if !more {
						break
					}
					last := rows[len(rows)-1]
					scope.BeforeTs, scope.BeforeID = last.CreatedAt, last.ID
				}
			})
		}
	}
	t.Run("exact-request", func(t *testing.T) {
		scope := logChainScope{FromTs: start, ToTs: start + day, RequestID: "seed-64", Limit: logChainDefaultLimit}
		assertLogChainScalePlan(t, m, scope, "idx_logs_request_id")
		started := time.Now()
		rows, more, err := m.queryLogChain(context.Background(), scope, nil)
		if err != nil || more || len(rows) != 1 || rows[0].ID != 64 {
			t.Fatalf("exact rows=%d more=%v err=%v", len(rows), more, err)
		}
		t.Logf("day_rows=%d same_id_including_outside_window=3 returned=1 elapsed=%s", count, time.Since(started).Round(time.Millisecond))
	})
}

func assertLogChainScalePlan(t *testing.T, m *Monitor, s logChainScope, index string) {
	t.Helper()
	q, args := m.logChainPageQuery(s, nil)
	plan, err := m.prodDB.Query("EXPLAIN QUERY PLAN "+q, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer plan.Close()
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
	text := strings.Join(details, "; ")
	operand := "(created_at>? AND created_at<?)"
	if s.RequestID != "" {
		operand = "(request_id=?)"
	}
	if !strings.Contains(text, fmt.Sprintf("SEARCH logs USING INDEX %s %s", index, operand)) || strings.Contains(text, "SCAN logs") {
		t.Fatal("unbounded access", text)
	}
	t.Log("plan", text)
}
