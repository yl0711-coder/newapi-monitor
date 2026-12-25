package source

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

var primaryDriverID atomic.Int64

type primaryDriver struct {
	readOnly, autocommit int64
	queries              *atomic.Int64
}
type primaryConn struct{ driver primaryDriver }
type primaryRows struct {
	done                 bool
	readOnly, autocommit int64
}
type primaryTx struct{}

func (d primaryDriver) Open(string) (driver.Conn, error) { return primaryConn{d}, nil }
func (primaryConn) Prepare(string) (driver.Stmt, error)  { return nil, errors.New("unsupported") }
func (primaryConn) Close() error                         { return nil }
func (primaryConn) Begin() (driver.Tx, error)            { return nil, errors.New("unsupported") }
func (primaryConn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if !opts.ReadOnly || opts.Isolation != driver.IsolationLevel(sql.LevelReadCommitted) {
		return nil, errors.New("wrong qualification isolation")
	}
	return primaryTx{}, nil
}
func (primaryTx) Commit() error   { return nil }
func (primaryTx) Rollback() error { return nil }
func (c primaryConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if !strings.Contains(query, "@@read_only,@@autocommit") || len(args) != 1 || args[0].Value != int64(101) {
		return nil, errors.New("unexpected source query")
	}
	c.driver.queries.Add(1)
	return &primaryRows{readOnly: c.driver.readOnly, autocommit: c.driver.autocommit}, nil
}
func (*primaryRows) Columns() []string {
	return []string{"id", "role", "status", "auth_version", "read_only", "autocommit"}
}
func (*primaryRows) Close() error { return nil }
func (r *primaryRows) Next(values []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(values, []driver.Value{int64(101), int64(100), int64(1), int64(7), r.readOnly, r.autocommit})
	return nil
}

func TestAuthorityProductionQueryRejectsReplicaFlag(t *testing.T) {
	for _, kind := range []string{"primary", "replica", "non-autocommit"} {
		t.Run(kind, func(t *testing.T) {
			name := fmt.Sprintf("referral-primary-fixture-%d", primaryDriverID.Add(1))
			var queries atomic.Int64
			d := primaryDriver{autocommit: 1, queries: &queries}
			if kind == "replica" {
				d.readOnly = 1
			}
			if kind == "non-autocommit" {
				d.autocommit = 0
			}
			sql.Register(name, d)
			db, e := sql.Open(name, "")
			if e != nil {
				t.Fatal(e)
			}
			defer db.Close()
			a := AuthoritySQL{DB: db, Site: "main", Epoch: "e1", Proof: "approved-source", Synthetic: false}
			_, e = a.Qualify(t.Context(), ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 101})
			if queries.Load() != 1 {
				t.Fatal("source flags were not actually queried")
			}
			if kind == "primary" && e != nil {
				t.Fatal(e)
			}
			if kind != "primary" && !errors.Is(e, ident.ErrAuthorityUnavailable) {
				t.Fatal("stale source admitted as current authority", e)
			}
		})
	}
}
