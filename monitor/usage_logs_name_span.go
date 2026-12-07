package monitor

import (
	"context"
	"database/sql"
	"errors"
	"strings"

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
