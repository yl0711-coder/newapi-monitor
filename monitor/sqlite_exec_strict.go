package monitor

import (
	"context"
	"database/sql"
)

type sqliteExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

// sqliteExecStrict runs a statement whose effect the caller relies on (a lock,
// a transaction start). glebarez/go-sqlite skips the statement when the
// context ends after database/sql's own check but before the driver starts,
// and still reports success; the caller would then act on a lock it never
// took. A context that has ended by the time Exec returns is reported as the
// cancellation instead. If the statement did run, the caller's error path
// closes the connection, which releases it.
func sqliteExecStrict(ctx context.Context, conn sqliteExecer, query string) error {
	if _, err := conn.ExecContext(ctx, query); err != nil {
		return err
	}
	return ctx.Err()
}
