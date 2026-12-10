package monitor

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The source deliberately returns one driver row at a time. This catches any
// accidental reintroduction of a single JSON page value and lets the tests
// account for every result-set close.
type logchainMySQLPackedSource struct {
	rows       [][]any
	payload    []byte // legacy fixture seam retained for protocol projection tests
	tailErr    error
	afterRow   func(int)
	beforeNext func()
	query      string
	queries    int
	rowCloses  int
}

func (s *logchainMySQLPackedSource) Driver() driver.Driver { return s }
func (s *logchainMySQLPackedSource) Open(string) (driver.Conn, error) {
	return s.Connect(context.Background())
}
func (s *logchainMySQLPackedSource) Connect(context.Context) (driver.Conn, error) {
	return &logchainPackedConn{source: s}, nil
}

type logchainPackedConn struct {
	logchainFailureConn
	source *logchainMySQLPackedSource
}

func (c *logchainPackedConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if len(c.source.rows) == 0 && len(c.source.payload) > 0 {
		var raw [][]json.RawMessage
		if err := json.Unmarshal(c.source.payload, &raw); err != nil {
			return nil, err
		}
		for _, cells := range raw {
			row := make([]any, len(cells))
			for i, cell := range cells {
				var value any
				decoder := json.NewDecoder(strings.NewReader(string(cell)))
				decoder.UseNumber()
				if err := decoder.Decode(&value); err != nil {
					return nil, err
				}
				switch number := value.(type) {
				case json.Number:
					parsed, err := number.Int64()
					if err != nil {
						return nil, err
					}
					value = parsed
				}
				row[i] = value
			}
			c.source.rows = append(c.source.rows, row)
		}
	}
	for i, row := range c.source.rows {
		if len(row) == 17 {
			c.source.rows[i] = append(row, `["failed","","","","",""]`)
		}
	}
	c.source.queries++
	c.source.query = query
	return &logchainPackedResult{source: c.source}, nil
}

type logchainPackedResult struct {
	source       *logchainMySQLPackedSource
	index        int
	tailReturned bool
}

func (r *logchainPackedResult) Columns() []string {
	count := 18
	if len(r.source.rows) > 0 {
		count = len(r.source.rows[0])
	}
	columns := make([]string, count)
	for i := range columns {
		columns[i] = "c" + string(rune('a'+i))
	}
	if count >= 1 {
		columns[0] = "id"
	}
	if count >= 2 {
		columns[1] = "created_at"
	}
	if count >= 18 {
		columns[count-1] = "c_protocol"
	}
	return columns
}

func (r *logchainPackedResult) Close() error {
	r.source.rowCloses++
	return nil
}

func (r *logchainPackedResult) Next(dest []driver.Value) error {
	if r.source.beforeNext != nil {
		r.source.beforeNext()
	}
	if r.index < len(r.source.rows) {
		row := r.source.rows[r.index]
		r.index++
		for i, value := range row {
			dest[i] = driver.Value(value)
		}
		if r.source.afterRow != nil {
			r.source.afterRow(r.index)
		}
		return nil
	}
	if !r.tailReturned && r.source.tailErr != nil {
		r.tailReturned = true
		return r.source.tailErr
	}
	return io.EOF
}

func packedLogFixtureRow(id, at int64, useTime any) []any {
	return packedLogFixtureRowWithQuota(id, at, useTime, int64(150))
}

func packedLogFixtureRowWithQuota(id, at int64, useTime any, quota any) []any {
	return []any{id, at, 2, 17, "客户'\\名称", "fixture", "令牌名", 3, "fixture-model",
		int64(9007199254740993), int64(20), useTime, int64(1), quota,
		"渠道完整错误\n引号\"反斜杠\\", `{"request_path":"/v1/messages","stream_status":{"response_status":"failed","end_reason":"eof"},"cache_tokens":11}`, "request-真实"}
}

func TestLogChainQuotaPreservesSQLNullAndKnownZero(t *testing.T) {
	source := &logchainMySQLPackedSource{rows: [][]any{
		packedLogFixtureRowWithQuota(3, 101, nil, nil),
		packedLogFixtureRowWithQuota(2, 101, nil, int64(0)),
		packedLogFixtureRowWithQuota(1, 101, nil, int64(651021)),
	}}
	db := sql.OpenDB(source)
	defer db.Close()
	m := &Monitor{prodDB: db}
	rows, more, err := m.queryLogChain(context.Background(), logChainScope{FromTs: 100, ToTs: 102, Limit: 3}, nil)
	if err != nil || more || len(rows) != 3 {
		t.Fatalf("quota rows=%v more=%v err=%v", rows, more, err)
	}
	byID := make(map[int64]LogChainRow, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	if byID[3].QuotaPresent || byID[3].Quota != nil {
		t.Fatalf("SQL NULL quota became present: %+v", byID[3])
	}
	if !byID[2].QuotaPresent || byID[2].Quota == nil || *byID[2].Quota != 0 {
		t.Fatalf("known zero quota was lost: %+v", byID[2])
	}
	if !byID[1].QuotaPresent || byID[1].Quota == nil || *byID[1].Quota != 651021 {
		t.Fatalf("nonzero quota was lost: %+v", byID[1])
	}
	encoded, err := json.Marshal(byID[1])
	if err != nil || !strings.Contains(string(encoded), `"quota":"651021"`) {
		t.Fatalf("quota must cross the JSON boundary as an exact decimal string: %s err=%v", encoded, err)
	}
	if source.rowCloses != 1 || db.Stats().InUse != 0 {
		t.Fatalf("result resources were not released closes=%d in_use=%d", source.rowCloses, db.Stats().InUse)
	}
}

func TestLogChainExactPagesUseOnlyTheBoundedPageQuery(t *testing.T) {
	for _, mode := range []struct {
		name     string
		onDemand bool
	}{{"ordinary_logchain", false}, {"on_demand", true}} {
		t.Run(mode.name, func(t *testing.T) {
			first, second := packedLogFixtureRow(2, 101, nil), packedLogFixtureRow(1, 101, nil)
			source := &logchainMySQLPackedSource{rows: [][]any{first, second}}
			db := sql.OpenDB(source)
			defer db.Close()
			m := &Monitor{prodDB: db, cfg: Settings{LogChainOnlySource: true, LogChainOnDemandOnly: mode.onDemand}}
			scope := logChainScope{FromTs: 100, ToTs: 120, Limit: 1, RequestID: "request-真实"}
			rows, more, err := m.queryLogChain(context.Background(), scope, nil)
			if err != nil || !more || len(rows) != 1 || rows[0].ID != 2 {
				t.Fatalf("first exact page rows=%v more=%v err=%v", rows, more, err)
			}
			scope.BeforeTs, scope.BeforeID = rows[0].CreatedAt, rows[0].ID
			source.rows = [][]any{second}
			rows, more, err = m.queryLogChain(context.Background(), scope, nil)
			if err != nil || more || len(rows) != 1 || rows[0].ID != 1 || rows[0].RequestID != scope.RequestID || source.queries != 2 {
				t.Fatalf("second exact page rows=%v more=%v queries=%d err=%v", rows, more, source.queries, err)
			}
			if !strings.Contains(source.query, "MAX_EXECUTION_TIME(8000)") || !strings.Contains(source.query, "request_id = ?") || strings.Contains(source.query, "JSON_ARRAYAGG") {
				t.Fatalf("bounded streaming query lost its contract: %s", source.query)
			}
			if source.rowCloses != 2 || db.Stats().InUse != 0 {
				t.Fatalf("page resources were not released closes=%d in_use=%d", source.rowCloses, db.Stats().InUse)
			}
		})
	}
}

func TestLogChainStreamingPagePreservesRowsOrderingLabelsAndCursor(t *testing.T) {
	for _, tc := range []struct {
		name string
		asc  bool
		rows [][]any
		want []int64
	}{
		{name: "descending", rows: [][]any{packedLogFixtureRow(9007199254740994, 101, nil), packedLogFixtureRow(9007199254740993, 101, nil), packedLogFixtureRow(8, 100, 0)}, want: []int64{9007199254740994, 9007199254740993}},
		{name: "ascending", asc: true, rows: [][]any{packedLogFixtureRow(8, 100, 0), packedLogFixtureRow(9007199254740993, 101, nil), packedLogFixtureRow(9007199254740994, 101, 4)}, want: []int64{8, 9007199254740993}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &logchainMySQLPackedSource{rows: tc.rows}
			db := sql.OpenDB(source)
			defer db.Close()
			m := &Monitor{prodDB: db}
			rows, more, err := m.queryLogChain(context.Background(), logChainScope{FromTs: 100, ToTs: 102, Limit: 2, Asc: tc.asc}, nil)
			if err != nil || len(rows) != 2 || !more {
				t.Fatalf("rows=%v more=%v err=%v", rows, more, err)
			}
			got := []int64{rows[0].ID, rows[1].ID}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("stream order leaked into page cursor got=%v want=%v", got, tc.want)
			}
			for _, row := range rows {
				if row.PromptTokens != 9007199254740993 || row.Member != "客户'\\名称" || row.Content != "渠道完整错误\n引号\"反斜杠\\" || row.RequestID != "request-真实" || row.RequestPath != "/v1/messages" || row.CacheReadTokens != 11 {
					t.Fatalf("stream source changed a field: %+v", row)
				}
				if len(row.AnomalyTags) == 0 || !containsLogChainString(row.AnomalyTags, anomalyResponseFailed) {
					t.Fatalf("protocol label was lost: %+v", row.AnomalyTags)
				}
			}
			if rows[0].ID == 9007199254740993 && rows[0].UseTimeKnown {
				t.Fatal("missing source duration became a known zero")
			}
			if rows[0].ID == 8 && (!rows[0].UseTimeKnown || rows[0].UseTime != 0) {
				t.Fatal("known zero source duration became missing")
			}
			if !strings.Contains(source.query, "LIMIT 3") || !strings.Contains(source.query, logChainOrderBySQL(tc.asc)) || strings.Contains(source.query, "JSON_ARRAYAGG") {
				t.Fatalf("query lost bounded ordering or still aggregates: %s", source.query)
			}
			if source.rowCloses != 1 || db.Stats().InUse != 0 {
				t.Fatalf("stream resources were not released closes=%d in_use=%d", source.rowCloses, db.Stats().InUse)
			}
		})
	}
}

func TestLogChainStreamingPageEmptyAndFailuresNeverPublishPartial(t *testing.T) {
	valid := packedLogFixtureRow(1, 101, nil)
	overflow := packedLogFixtureRow(1, 101, nil)
	overflow[0] = "9223372036854775808"
	for _, tc := range []struct {
		name    string
		rows    [][]any
		tailErr error
		ok      bool
	}{
		{name: "empty result", ok: true},
		{name: "wrong columns", rows: [][]any{{1, 101}}, ok: false},
		{name: "error after row", rows: [][]any{valid}, tailErr: context.DeadlineExceeded, ok: false},
		{name: "integer overflow", rows: [][]any{overflow}, ok: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &logchainMySQLPackedSource{rows: tc.rows, tailErr: tc.tailErr}
			db := sql.OpenDB(source)
			defer db.Close()
			m := &Monitor{prodDB: db}
			rows, more, err := m.queryLogChain(context.Background(), logChainScope{FromTs: 100, ToTs: 200, Limit: 1}, nil)
			if (err == nil) != tc.ok || len(rows) != 0 || more {
				t.Fatalf("invalid stream exposed success or partial data rows=%v more=%v err=%v", rows, more, err)
			}
			if tc.tailErr != nil && !errors.Is(err, tc.tailErr) {
				t.Fatalf("lost source receive failure: %v", err)
			}
			if source.rowCloses != 1 || m.usageSourceStats().InUse != 0 || db.Stats().InUse != 0 {
				t.Fatalf("stream source retained resources closes=%d budget=%+v in_use=%d", source.rowCloses, m.usageSourceStats(), db.Stats().InUse)
			}
		})
	}
}

func TestLogChainStreamingPageCancellationAfterRowReleasesResources(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	source := &logchainMySQLPackedSource{rows: [][]any{
		packedLogFixtureRow(2, 101, nil),
		packedLogFixtureRow(1, 100, nil),
	}, afterRow: func(index int) {
		if index == 1 {
			cancel()
		}
	}}
	db := sql.OpenDB(source)
	defer db.Close()
	m := &Monitor{prodDB: db}
	rows, more, err := m.queryLogChain(ctx, logChainScope{FromTs: 100, ToTs: 102, Limit: 2}, nil)
	if !errors.Is(err, context.Canceled) || len(rows) != 0 || more {
		t.Fatalf("cancellation after a streamed row exposed partial data rows=%v more=%v err=%v", rows, more, err)
	}
	if source.rowCloses != 1 || db.Stats().InUse != 0 || m.usageSourceStats().InUse != 0 {
		t.Fatalf("cancellation leaked resources closes=%d db_in_use=%d budget=%d", source.rowCloses, db.Stats().InUse, m.usageSourceStats().InUse)
	}
}

func TestLogChainReceiveTimingIncludesLastNext(t *testing.T) {
	readError := errors.New("source read failed")
	for _, tc := range []struct {
		name string
		tail error
	}{{"EOF", nil}, {"read error", readError}} {
		t.Run(tc.name, func(t *testing.T) {
			// A blocked Next belongs to receive on every iteration, including
			// the terminal one. Measure the injected waits inside the driver.
			var blocked time.Duration
			var calls int
			source := &logchainMySQLPackedSource{
				rows:    [][]any{packedLogFixtureRow(1, 101, nil)},
				tailErr: tc.tail,
				beforeNext: func() {
					start := time.Now()
					time.Sleep(3 * time.Millisecond)
					blocked += time.Since(start)
					calls++
				},
			}
			db := sql.OpenDB(source)
			defer db.Close()
			m := &Monitor{prodDB: db}
			timing := new(logChainListTiming)
			ctx := context.WithValue(context.Background(), logChainListTimingKey{}, timing)
			_, _, err := m.queryLogChain(ctx, logChainScope{FromTs: 100, ToTs: 200, Limit: 2}, nil)
			if !errors.Is(err, tc.tail) || calls != 2 || timing.receive < blocked {
				t.Fatalf("Next calls=%d driver wait=%s receive=%s err=%v", calls, blocked, timing.receive, err)
			}
		})
	}
}

func containsLogChainString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
