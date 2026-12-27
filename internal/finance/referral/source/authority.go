// Package source contains explicit read-only adapters, not collectors or
// automatic fallbacks to the Monitor replica or sample data.
package source

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

// AuthoritySQL reads staff qualification uncached from an approved source.
// A read replica is accepted, so a role change or suspension takes effect once
// it has replicated. SQLite is limited to synthetic fixtures.
type AuthoritySQL struct {
	DB                 *sql.DB
	Site, Epoch, Proof string
	Synthetic          bool
}

func validProof(s string) bool {
	return len(s) > 0 && len(s) <= 160 && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n")
}

func (a AuthoritySQL) Qualify(ctx context.Context, subject ident.Subject) (ident.Qualification, error) {
	var q ident.Qualification
	if a.DB == nil || !validProof(a.Proof) || !subject.Valid() || subject.SiteID != a.Site || subject.SourceEpoch != a.Epoch {
		return q, ident.ErrAuthorityUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	query := "SELECT id,role,status,auth_version,@@autocommit FROM users WHERE id=? AND deleted_at IS NULL"
	var reader interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	} = a.DB
	var tx *sql.Tx
	if a.Synthetic {
		query = "SELECT id,role,status,auth_version,1 FROM users WHERE id=? AND deleted_at IS NULL"
	} else {
		var e error
		tx, e = a.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelReadCommitted})
		if e != nil {
			return q, ident.ErrAuthorityUnavailable
		}
		defer func() { _ = tx.Rollback() }()
		reader = tx
	}
	var id, revision int64
	var status, autocommit int
	e := reader.QueryRowContext(ctx, query, subject.UserID).Scan(&id, &q.Role, &status, &revision, &autocommit)
	if errors.Is(e, sql.ErrNoRows) {
		return q, ident.ErrUnauthenticated
	}
	if e != nil || ctx.Err() != nil || id != subject.UserID || revision < 1 || autocommit != 1 {
		return ident.Qualification{}, ident.ErrAuthorityUnavailable
	}
	if tx != nil {
		if e = tx.Commit(); e != nil {
			return ident.Qualification{}, ident.ErrAuthorityUnavailable
		}
	}
	q.Subject, q.AuthVersion, q.Enabled = subject, revision, status == 1
	return q, nil
}

// OpenAuthority opens a bounded pool lazily; it does not probe a server during
// normal Monitor startup. Proof names separately approved source/write-path
// evidence, not a username inferred from the legacy session.
func OpenAuthority(dsn, site, epoch, proof string) (*AuthoritySQL, error) {
	if !(ident.Subject{SiteID: site, SourceEpoch: epoch, UserID: 1}).Valid() || !validProof(proof) {
		return nil, ident.ErrInvalid
	}
	config, e := mysql.ParseDSN(dsn)
	if e != nil || config.Net != "tcp" || config.DBName == "" || config.User == "" || config.TLSConfig != "true" || config.MultiStatements || len(config.Params) != 0 {
		return nil, ident.ErrInvalid
	}
	config.Timeout, config.ReadTimeout, config.WriteTimeout = time.Second, time.Second, time.Second
	db, e := sql.Open("mysql", config.FormatDSN())
	if e != nil {
		return nil, ident.ErrAuthorityUnavailable
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(time.Minute)
	return &AuthoritySQL{DB: db, Site: site, Epoch: epoch, Proof: proof}, nil
}
