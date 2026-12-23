//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
)

// Fault injection discards only the COMMIT acknowledgement AFTER PostgreSQL
// successfully commits. It is not a mock of whether the mutation persisted.
type lostAckConnector struct {
	base driver.Connector
	lose *atomic.Bool
}

func (c lostAckConnector) Driver() driver.Driver { return c.base.Driver() }
func (c lostAckConnector) Connect(ctx context.Context) (driver.Conn, error) {
	db, e := c.base.Connect(ctx)
	if e != nil {
		return nil, e
	}
	return lostAckConnection{Conn: db, lose: c.lose}, nil
}

type lostAckConnection struct {
	driver.Conn
	lose *atomic.Bool
}

// Preserve the real driver's execution path, including its multi-statement
// transaction SET commands. Only COMMIT acknowledgement is fault-injected.
func (c lostAckConnection) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, q, args)
}
func (c lostAckConnection) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
}

// Preserve pgx's array-parameter support too; database/sql's default scalar
// converter otherwise rejects []int64 before the injected COMMIT is reached.
func (c lostAckConnection) CheckNamedValue(v *driver.NamedValue) error {
	if checker, ok := c.Conn.(driver.NamedValueChecker); ok {
		return checker.CheckNamedValue(v)
	}
	return driver.ErrSkip
}

func (c lostAckConnection) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	tx, e := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, o)
	if e != nil {
		return nil, e
	}
	return lostAckTx{Tx: tx, lose: c.lose}, nil
}

type lostAckTx struct {
	driver.Tx
	lose *atomic.Bool
}

func (t lostAckTx) Commit() error {
	if e := t.Tx.Commit(); e != nil {
		return e
	}
	if t.lose.Swap(false) {
		return errors.New("synthetic discarded commit acknowledgement")
	}
	return nil
}
func TestPGAuthJournalReconcilesLostCommitAcknowledgement(t *testing.T) {
	f, b, m, s := authRolesFixture(t)
	reviewOK(t, f.client(t, s.Admin).Close())
	u, e := url.Parse(os.Getenv("SITE_USAGE_TEST_DSN"))
	reviewOK(t, e)
	u.User = url.UserPassword(s.Admin+"_login", "p02-local-service")
	config, e := pgx.ParseConfig(u.String())
	reviewOK(t, e)
	connector := stdlib.GetConnector(*config)
	var lose atomic.Bool
	lose.Store(true)
	db := sql.OpenDB(lostAckConnector{connector, &lose})
	db.SetMaxOpenConns(1)
	defer db.Close()
	a := AuthMaintenance{db, m}
	ctx := context.Background()
	command := AuthMutation{ID: "lost_commit_ack", Subject: b.Subject, ApprovalRef: "approved", Principal: &PrincipalMutation{Expected: 1, Active: false}}
	r, e := a.ExecuteAuth(ctx, command)
	if !errors.Is(e, ErrAuthCommitUnknown) || r.ID != "" {
		t.Fatal(r, e)
	}
	var active bool
	var version int
	reviewOK(t, f.db.QueryRow("SELECT active,revision FROM site_usage.auth_principals").Scan(&active, &version))
	if active || version != 2 {
		t.Fatal("not a real committed fault", active, version)
	}
	// Fresh connection, same actual DB actor, no local state or original Tx.
	fresh := sql.OpenDB(connector)
	fresh.SetMaxOpenConns(1)
	defer fresh.Close()
	recovered, e := (AuthMaintenance{fresh, nil}).ReconcileAuth(ctx, command)
	reviewOK(t, e)
	if recovered.ID != command.ID || recovered.Revision != 2 || recovered.Replay {
		t.Fatal(recovered)
	}
	replay, e := a.ExecuteAuth(ctx, command)
	reviewOK(t, e)
	if !replay.Replay || replay.Revision != 2 {
		t.Fatal(replay)
	}
	reviewOK(t, f.db.QueryRow("SELECT revision FROM site_usage.auth_principals").Scan(&version))
	if version != 2 {
		t.Fatal("applied twice", version)
	}
}
