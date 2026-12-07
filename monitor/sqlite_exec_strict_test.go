package monitor

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

// skippingExecer reproduces the driver race: the context ends just before the
// statement would start, so nothing runs and success is reported.
type skippingExecer struct {
	cancel context.CancelFunc
}

func (e *skippingExecer) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	e.cancel()
	return nil, nil
}

type runningExecer struct{ ran bool }

func (e *runningExecer) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	e.ran = true
	return nil, nil
}

func TestSQLiteExecStrictReportsCancellationInsteadOfSkippedSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sqliteExecStrict(ctx, &skippingExecer{cancel: cancel}, "BEGIN IMMEDIATE"); !errors.Is(err, context.Canceled) {
		t.Fatalf("a statement skipped by cancellation must not look like a taken lock: %v", err)
	}
	ran := &runningExecer{}
	if err := sqliteExecStrict(context.Background(), ran, "BEGIN IMMEDIATE"); err != nil || !ran.ran {
		t.Fatalf("a normal statement must succeed: %v", err)
	}
}
