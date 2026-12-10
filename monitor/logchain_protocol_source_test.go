package monitor

import (
	"bufio"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// Explicit live acceptance. Limit the field inventory before JSON extraction.
// EXPLAIN the actual application page before reading only its bounded row count.
func TestLogChainProtocolReadOnlySource(t *testing.T) {
	dsn := os.Getenv("MONITOR_PROTOCOL_AUDIT_DSN")
	input := bufio.NewReaderSize(os.Stdin, 4096)
	if dsn == "" && os.Getenv("MONITOR_PROTOCOL_AUDIT_STDIN") == "1" {
		// Avoid storing a credential in Docker Config.Env or command arguments.
		line, _ := input.ReadString('\n')
		dsn = strings.TrimSpace(line)
	}
	if dsn == "" {
		t.Skip("explicit read-only replica audit not configured")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName != "nexusapi" || cfg.User != "nexus_ro" || cfg.Net != "tcp" || cfg.Addr != "127.0.0.1:13306" && cfg.Addr != "127.0.0.1:13376" && cfg.Addr != "host.docker.internal:13306" {
		t.Fatal("audit requires the configured loopback read-only replica")
	}
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 4*time.Second, 9*time.Second, 4*time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal("cannot open audit driver")
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var user, schema string
	var readOnly bool
	if err := db.QueryRowContext(ctx, "SELECT SUBSTRING_INDEX(CURRENT_USER(),'@',1),DATABASE(),@@global.read_only").Scan(&user, &schema, &readOnly); err != nil || schema != cfg.DBName || user != cfg.User || !readOnly {
		t.Fatal("replica connection, database, account or read-only identity not verified")
	}
	m := &Monitor{prodDB: db, cfg: Settings{LogChainOnlySource: true}}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal("capability probe connection unavailable")
	}
	m.probeOptionalLogColumns(ctx, conn)
	conn.Close()
	_, idColumn := m.logUpstreamIDColumn()
	t.Log("source_identity=verified_readonly upstream_id_column=" + idColumn)
	if os.Getenv("MONITOR_PROTOCOL_AUDIT_EDGE") == "1" {
		for _, key := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"} {
			line, _ := input.ReadString('\n')
			t.Setenv(key, strings.TrimSpace(line))
		}
		auditProtocolIngress(ctx, t, db)
		return
	}
	fields := []string{"stream_status.response_status", "stream_delivery.terminal_event_type", "stream_delivery.incomplete_reason", "stream_status.incomplete_reason", "admin_info.reject_reason", "claude_stop_reason", "attempt_id", "stream_status.end_reason", "layer_statuses", "upstream_request_id", "frt"}
	for _, key := range []string{"failure_stage", "transport_error", "cancel_source", "stream_end_reason", "edge_http_status", "newapi_http_status", "upstream_http_status", "first_byte_ms", "first_event_ms", "first_content_ms", "last_content_ms"} {
		fields = append(fields, key, "stream_status."+key, "stream_delivery."+key)
	}
	projections := []string{"COUNT(*)"}
	for _, f := range fields {
		v := "JSON_EXTRACT(j,'$." + f + "')"
		projections = append(projections, "COALESCE(SUM("+v+" IS NOT NULL AND JSON_TYPE("+v+") <> 'NULL' AND JSON_UNQUOTE("+v+")<>''),0)")
	}
	markers := []struct{ name, expr string }{
		{"failed", "JSON_UNQUOTE(JSON_EXTRACT(j,'$.stream_status.response_status'))='failed' OR JSON_UNQUOTE(JSON_EXTRACT(j,'$.stream_delivery.terminal_event_type'))='response.failed'"},
		{"incomplete", "JSON_UNQUOTE(JSON_EXTRACT(j,'$.stream_status.response_status'))='incomplete' OR JSON_UNQUOTE(JSON_EXTRACT(j,'$.stream_delivery.terminal_event_type'))='response.incomplete'"},
		{"refusal", "LOWER(TRIM(JSON_UNQUOTE(JSON_EXTRACT(j,'$.admin_info.reject_reason'))))='" + logChainClaudeRefusalReason + "'"},
	}
	for _, marker := range markers {
		projections = append(projections, "COALESCE(SUM("+marker.expr+"),0)")
	}
	if idColumn == "available" {
		projections = append(projections, "COALESCE(SUM(has_id),0)")
	}
	idExpr := "0"
	if idColumn == "available" {
		idExpr = "COALESCE(upstream_request_id,'')<>''"
	}
	inventory := "SELECT /*+ MAX_EXECUTION_TIME(3000) */ " + strings.Join(projections, ",") + " FROM (SELECT IF(JSON_VALID(other),other,'{}') j, (" + idExpr + ") has_id FROM logs FORCE INDEX (idx_created_at_type) WHERE created_at>=? AND created_at<? AND type IN (2,5) ORDER BY created_at DESC,id DESC LIMIT 100) sample"
	now := time.Now().In(cstLocation).Truncate(time.Minute)
	starts := []time.Time{time.Date(2026, 11, 27, 10, 42, 0, 0, cstLocation), time.Date(2026, 11, 27, 12, 40, 0, 0, cstLocation), now.Add(-3 * time.Minute)}
	for _, start := range starts {
		from, to := start.Unix(), start.Add(2*time.Minute).Unix()
		values := make([]int64, len(projections))
		dest := make([]any, len(values))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := db.QueryRowContext(ctx, inventory, from, to).Scan(dest...); err != nil {
			t.Fatal("bounded field inventory failed", auditSQLError(err))
		}
		result := map[string]int64{"rows": values[0]}
		for i, f := range fields {
			result[f] = values[i+1]
		}
		for i, marker := range markers {
			result[marker.name] = values[1+len(fields)+i]
		}
		if idColumn == "available" {
			result["column.upstream_request_id"] = values[len(values)-1]
		}
		output, _ := json.Marshal(result)
		t.Logf("field_window=%s minutes=2 fields=%s", start.Format(time.RFC3339), output)
	}
	for i, kind := range []string{anomalyErrAnom, anomalyResponseFailed, anomalyResponseIncomplete, anomalyRefusal} {
		start := starts[0]
		if i == 1 {
			start = starts[1]
		}
		scope := logChainScope{FromTs: start.Unix(), ToTs: start.Add(2 * time.Minute).Unix(), Limit: 10, Anomaly: kind}
		q, args := m.logChainPageQuery(scope, nil)
		plan, err := db.QueryContext(ctx, "EXPLAIN "+q, args...)
		if err != nil {
			t.Fatal("EXPLAIN failed", auditSQLError(err))
		}
		cols, _ := plan.Columns()
		var accesses []string
		bounded := true
		for plan.Next() {
			vals := make([]sql.NullString, len(cols))
			ptr := make([]any, len(cols))
			for i := range vals {
				ptr[i] = &vals[i]
			}
			if err := plan.Scan(ptr...); err != nil {
				plan.Close()
				t.Fatal("plan decode failed")
			}
			rec := map[string]string{}
			for i, k := range cols {
				rec[k] = vals[i].String
			}
			if rec["table"] == "logs" {
				accesses = append(accesses, fmt.Sprintf("%s/%s/%s", rec["type"], rec["key"], rec["rows"]))
				bounded = bounded && rec["key"] != "" && (rec["type"] == "range" || rec["type"] == "ref" || rec["type"] == "eq_ref" || rec["type"] == "const")
			}
		}
		if err := plan.Err(); err != nil {
			plan.Close()
			t.Fatal("incomplete EXPLAIN")
		}
		plan.Close()
		t.Logf("page=%s explain=%v", kind, accesses)
		if !bounded || len(accesses) == 0 {
			t.Fatal("refusing unbounded page read")
		}
		begin := time.Now()
		// Query the candidate's packed page normally, keeping all raw identifiers
		// and bodies on the database side. Only the page length crosses the wire.
		var n sql.NullInt64
		if err := db.QueryRowContext(ctx, "SELECT /*+ MAX_EXECUTION_TIME(3000) */ JSON_LENGTH(("+q+"))", args...).Scan(&n); err != nil {
			t.Fatal("page count unavailable", auditSQLError(err))
		}
		t.Logf("page=%s page_plus_sentinel=%d elapsed_ms=%d", kind, n.Int64, time.Since(begin).Milliseconds())
		if n.Int64 > int64(scope.Limit+1) {
			t.Fatal("source returned more than a page")
		}
	}
}

func auditSQLError(err error) string {
	if e := (*mysql.MySQLError)(nil); errors.As(err, &e) {
		return fmt.Sprintf("mysql-%d", e.Number)
	}
	return fmt.Sprintf("%T", err)
}

// Only join a single exact root. Keep request-level HTTP facts separate from
// the application attempt; no raw identifiers are emitted by this probe.
func auditProtocolIngress(ctx context.Context, t *testing.T, db *sql.DB) {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal("cannot initialize ephemeral evidence key")
	}
	parser, err := newCloudWatchEvidenceParser(fmt.Sprintf("%x", key), "audit", false)
	if err != nil {
		t.Fatal("audit parser unavailable")
	}
	runtime := newCloudWatchLogsRuntime(true, nil)
	for _, tc := range []struct {
		name, predicate string
		start           time.Time
		minutes         int
	}{
		{"failed", logChainProtocolFailedSQL() + " AND completion_tokens>0 AND quota>0 AND " + anomalyEndReasonSQL + "='eof' AND " + anomalyErrCountSQL + "=0", time.Date(2026, 11, 27, 12, 29, 0, 0, cstLocation), 5},
		{"refusal", logChainProtocolRefusalSQL(), time.Date(2026, 11, 27, 10, 42, 0, 0, cstLocation), 2},
	} {
		if only := os.Getenv("MONITOR_PROTOCOL_PAIR"); only != "" && only != tc.name {
			continue
		}
		start := tc.start
		scoped := "SELECT /*+ MAX_EXECUTION_TIME(2500) */ created_at, request_id,(completion_tokens>0),(quota>0),COALESCE(JSON_UNQUOTE(JSON_EXTRACT(IF(JSON_VALID(other),other,'{}'),'$.stream_status.error_count')),'') FROM logs FORCE INDEX (idx_created_at_type) WHERE created_at>=? AND created_at<? AND request_id<>'' AND " + tc.predicate + " AND NOT (" + channelTestLogPredicateSQL() + ") ORDER BY created_at DESC,id DESC LIMIT 1"
		var at int64
		var id, errCount string
		var output, billed bool
		err := db.QueryRowContext(ctx, scoped, start.Unix(), start.Add(time.Duration(tc.minutes)*time.Minute).Unix()).Scan(&at, &id, &output, &billed, &errCount)
		if errors.Is(err, sql.ErrNoRows) {
			t.Logf("pair=%s eligible_rows=0", tc.name)
			continue
		}
		if err != nil {
			t.Fatal("source sample unavailable", auditSQLError(err))
		}
		if _, err := validateCloudWatchFilterToken(id); err != nil {
			t.Fatal("sample identity invalid")
		}
		limitCtx, cancel := context.WithTimeout(ctx, cloudWatchLogsTotalTimeout)
		result, err := runtime.filter(limitCtx, cloudWatchFilterRequest{Kind: cwFilterWorkerNginxID, From: time.Unix(at-90, 0), To: time.Unix(at+90, 0), Value: id, Limit: 8})
		cancel()
		if err != nil {
			t.Logf("pair=%s gateway_probe=%s", tc.name, cloudWatchLogsErrorKindOf(err))
			continue
		}
		batch := parser.parseFilterResult(result)
		var same []cloudWatchStructuredEvidence
		for _, e := range batch.Evidence {
			if e.OneAPIRequestID == id {
				same = append(same, e)
			}
		}
		t.Logf("pair=%s exact_root_events=%d partial=%t parse_errors=%d output=%t billed=%t explicit_zero_error_count=%t", tc.name, len(same), result.Truncated || result.ContinuationToken != "", batch.ParseFailed, output, billed, errCount == "0")
		if len(same) == 1 && !result.Truncated && result.ContinuationToken == "" && batch.ParseFailed == 0 && same[0].Status != nil {
			t.Logf("pair=%s request_level_edge_http=%d nginx_to_newapi_http=%v", tc.name, *same[0].Status, same[0].UpstreamStatuses)
		}
	}
}
