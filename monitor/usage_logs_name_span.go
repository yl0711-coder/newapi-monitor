package monitor

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// An exact username COUNT/SUM over a bounded window used the native plan:
// either the time index (every user's rows in the window, one row lookup
// each) or idx_logs_username (the user's whole history). Heavy users hit the
// 18s limit, so the page showed no total and no amount.
//
// idx_logs_username(username) is (username, id) in InnoDB. The window's
// MIN/MAX(id) bound every row inside it whatever the id/time order, so
// "username = ? AND id BETWEEN low AND high" plus the unchanged predicates
// selects exactly the native rows while reading only that name's entries in
// the span. The bounds come from the same SELECT (one snapshot); an empty
// window yields NULL bounds and therefore 0. The match stays on the raw
// historical username; no user_id is inferred.
func usageLogsUseNameSpan(f usageLogFilter) bool {
	return usageLogsBoundedSpanWindow(f) && f.Username != "" && !strings.Contains(f.Username, "%") &&
		f.RequestID == "" && f.UpstreamRequestID == ""
}

func usageLogsNameSpanSQL(f usageLogFilter, where *usageLogWhere, expression string) (string, []any) {
	query := usageLogsSelect + `(SELECT ` + expression + ` FROM logs FORCE INDEX (idx_logs_username)` + where.sql() + `
 AND id BETWEEN bounds.low_id AND bounds.high_id) AS value
 FROM (SELECT MIN(id) AS low_id, MAX(id) AS high_id FROM logs FORCE INDEX (idx_created_at_type)
       WHERE created_at>=? AND created_at<=?) AS bounds`
	args := append([]any{}, where.args...)
	return query, append(args, f.Start, f.End)
}

// queryUsageLogsNameSpan returns handled=false when the plan does not apply
// or the replica lacks the index, so the caller runs its unchanged query.
func (m *Monitor) queryUsageLogsNameSpan(ctx context.Context, db usageLogsQuerier, f usageLogFilter, where *usageLogWhere, expression string) (int64, bool, error) {
	if !m.usageLogsMySQL() || !usageLogsUseNameSpan(f) {
		return 0, false, nil
	}
	query, args := usageLogsNameSpanSQL(f, where, expression)
	var value sql.NullInt64
	err := db.QueryRowContext(ctx, query, args...).Scan(&value)
	var server *mysql.MySQLError
	if errors.As(err, &server) && server.Number == 1176 { // ER_KEY_DOES_NOT_EXITS
		return 0, false, nil
	}
	if err != nil {
		return 0, true, err
	}
	return value.Int64, true, nil
}

// The list page had no such plan: an exact name without a user_id walked the
// window newest-first across every user's rows until it found a page, so a
// light user took ~10 s on the replica (a heavy one finds its page at once).
// A covering count over (username, id) inside the window's id span costs at
// most usageLogsNameSpanPageMaxRows index entries; only a name with no more
// rows than that switches to the name index, where sorting its few rows by
// (created_at, id) is cheap. Heavier names keep the native page plan.
const usageLogsNameSpanPageMaxRows = 10000

const (
	usageLogsNameSpanBoundsSQL = "SELECT /*+ MAX_EXECUTION_TIME(5000) */ MIN(id), MAX(id) FROM logs FORCE INDEX (idx_created_at_type) WHERE created_at>=? AND created_at<=?"
	usageLogsNameSpanProbeSQL  = "SELECT /*+ MAX_EXECUTION_TIME(5000) */ COUNT(*) FROM (SELECT 1 FROM logs FORCE INDEX (idx_logs_username) WHERE username = ? AND id BETWEEN ? AND ? LIMIT ?) AS bounded"
)

// usageLogsNameSpanPageWhere narrows the page to the window's id span. The
// predicates are a superset-equivalent: every row in the window lies inside
// the span, and all original predicates still apply.
func usageLogsNameSpanPageWhere(where *usageLogWhere, low, high int64) *usageLogWhere {
	w := &usageLogWhere{clauses: append([]string{}, where.clauses...), args: append([]any{}, where.args...)}
	w.add("id BETWEEN ? AND ?", low, high)
	return w
}

// usageLogsPageQuery picks the page source. Any probe failure, an empty
// window or a heavy name falls back to the unchanged native page query.
func (m *Monitor) usageLogsPageQuery(ctx context.Context, db usageLogsQuerier, f usageLogFilter, where *usageLogWhere,
	page, size int, cursor *usageLogCursor, deferTotal bool) (string, []any) {
	if m.usageLogsMySQL() && usageLogsUseNameSpan(f) {
		started := time.Now()
		low, high, ok := usageLogsNameSpanPageBounds(ctx, db, f)
		usageLogsObserve("list_plan", started, f)
		if ok {
			return usageLogsPageSQL(usageLogsNameSpanPageWhere(where, low, high), "logs FORCE INDEX (idx_logs_username)", page, size, cursor, deferTotal)
		}
	}
	return usageLogsPageSQL(where, m.usageLogsPageSource(f), page, size, cursor, deferTotal)
}

func usageLogsNameSpanPageBounds(ctx context.Context, db usageLogsQuerier, f usageLogFilter) (int64, int64, bool) {
	var low, high sql.NullInt64
	if err := db.QueryRowContext(ctx, usageLogsNameSpanBoundsSQL, f.Start, f.End).Scan(&low, &high); err != nil || !low.Valid || !high.Valid {
		return 0, 0, false
	}
	var rows int64
	if err := db.QueryRowContext(ctx, usageLogsNameSpanProbeSQL, f.Username, low.Int64, high.Int64, usageLogsNameSpanPageMaxRows+1).Scan(&rows); err != nil {
		return 0, 0, false
	}
	return low.Int64, high.Int64, rows <= usageLogsNameSpanPageMaxRows
}
