package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

var (
	ErrAuthConflict      = errors.New("authorization command version conflict")
	ErrAuthCommand       = errors.New("invalid authorization maintenance command")
	ErrAuthCommitUnknown = errors.New("authorization commit uncertain; reconcile before retry")
)
var authReference = regexp.MustCompile("^[A-Za-z0-9_-]{1,128}$")

// AuthMaintenance is an explicit, trusted operator/login-service primitive.
// It is not an HTTP handler and must never accept client-asserted identities.
// DB must use the registered session/grant capability (owner only for explicit
// maintenance). Never give its credentials to report workers. New command flows
// use ExecuteAuth with an ID; legacy primitives below retain CAS and audit.
type AuthMaintenance struct {
	DB   *sql.DB
	Main LiveMainIdentity
}

func mainSubject(w siteusage.AccountRef) bool {
	return w.RequireKnown() == nil && w.SiteID == siteusage.MainSite
}
func approval(s string) bool {
	if strings.TrimSpace(s) == "" || len(s) > 256 || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}
func (a AuthMaintenance) requireMain(ctx context.Context, w siteusage.AccountRef) error {
	if a.Main == nil {
		return siteusage.ErrAuthorityUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	ok, e := a.Main.IsMainAdministrator(ctx, w)
	if e != nil || ctx.Err() != nil {
		return siteusage.ErrAuthorityUnavailable
	}
	if !ok {
		return siteusage.ErrForbidden
	}
	return nil
}
func authCommand(ctx context.Context, db *sql.DB, fn func(context.Context, *sql.Tx) error) error {
	if db == nil {
		return ErrAuthCommand
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	// Revocation must see sessions committed while it waited for the principal
	// lock. A connection's repeatable-read default would retain an older snapshot.
	tx, e := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	if e = prepareAuthCommand(ctx, tx); e != nil {
		return e
	}
	if e = fn(ctx, tx); e != nil {
		return e
	}
	if e = ctx.Err(); e != nil {
		return e
	}
	if e = tx.Commit(); e != nil {
		return ErrAuthCommitUnknown
	}
	return nil
}

// SetPrincipal is controlled admission/revocation, not an observation cache of
// primary role/status. Revocation also invalidates every session atomically;
// re-admission never reactivates old sessions.
func (a AuthMaintenance) SetPrincipal(ctx context.Context, w siteusage.AccountRef, expected int64, active bool, ref string) error {
	if !mainSubject(w) || expected < 0 || !approval(ref) {
		return ErrAuthCommand
	}
	if active {
		if e := a.requireMain(ctx, w); e != nil {
			return e
		}
	}
	return authCommand(ctx, a.DB, func(ctx context.Context, tx *sql.Tx) error {
		return setPrincipalTx(ctx, tx, w, expected, active, ref)
	})
}
func lockAuthPrincipal(ctx context.Context, tx *sql.Tx, w siteusage.AccountRef, expected int64, requireActive bool) error {
	var version int64
	var active bool
	e := tx.QueryRowContext(ctx, `SELECT revision,active FROM site_usage.auth_principals
 WHERE main_epoch=$1 AND user_id=$2 FOR UPDATE`, w.SourceEpoch, w.UserID).Scan(&version, &active)
	if errors.Is(e, sql.ErrNoRows) {
		return ErrAuthConflict
	}
	if e != nil {
		return e
	}
	if version != expected {
		return ErrAuthConflict
	}
	if requireActive && !active {
		return siteusage.ErrForbidden
	}
	return nil
}

// CreateSession writes only after trusted login has yielded the stable subject.
// sessionID must be generated server-side. Its permanent row is also the
// reconciliation key when commit acknowledgement is lost; never reuse the ID.
func (a AuthMaintenance) CreateSession(ctx context.Context, w siteusage.AccountRef, principalRevision int64, sessionID string, ttl time.Duration) (siteusage.SessionBinding, error) {
	return a.createSession(ctx, w, principalRevision, sessionID, ttl, nil)
}
func (a AuthMaintenance) createSession(ctx context.Context, w siteusage.AccountRef, principalRevision int64, sessionID string, ttl time.Duration, credential *siteusage.MainCredential) (siteusage.SessionBinding, error) {
	var zero siteusage.SessionBinding
	if !mainSubject(w) || principalRevision <= 0 || !authReference.MatchString(sessionID) || ttl < time.Second || ttl > 12*time.Hour || ttl%time.Second != 0 {
		return zero, ErrAuthCommand
	}
	if e := a.requireMain(ctx, w); e != nil {
		return zero, e
	}
	e := authCommand(ctx, a.DB, func(ctx context.Context, tx *sql.Tx) error {
		return createSessionTx(ctx, tx, w, principalRevision, sessionID, ttl, credential)
	})
	if e != nil {
		return zero, e
	}
	return siteusage.SessionBinding{Subject: w, SessionID: sessionID, SessionVersion: 1}, nil
}
func (a AuthMaintenance) RevokeSession(ctx context.Context, b siteusage.SessionBinding) error {
	if !mainSubject(b.Subject) || !authReference.MatchString(b.SessionID) || b.SessionVersion <= 0 {
		return ErrAuthCommand
	}
	return authCommand(ctx, a.DB, func(ctx context.Context, tx *sql.Tx) error {
		return revokeSessionTx(ctx, tx, b)
	})
}

func setPrincipalTx(ctx context.Context, tx *sql.Tx, w siteusage.AccountRef, expected int64, active bool, ref string) error {
	var result sql.Result
	var e error
	if expected == 0 {
		result, e = tx.ExecContext(ctx, `INSERT INTO site_usage.auth_principals(main_epoch,user_id,revision,active,approval_ref)
 VALUES($1,$2,1,$3,$4) ON CONFLICT DO NOTHING`, w.SourceEpoch, w.UserID, active, ref)
	} else {
		result, e = tx.ExecContext(ctx, `UPDATE site_usage.auth_principals SET revision=revision+1,active=$4,approval_ref=$5
 WHERE main_epoch=$1 AND user_id=$2 AND revision=$3`, w.SourceEpoch, w.UserID, expected, active, ref)
	}
	if e != nil {
		return e
	}
	n, e := result.RowsAffected()
	if e != nil {
		return e
	}
	if n != 1 {
		return ErrAuthConflict
	}
	if !active {
		_, e = tx.ExecContext(ctx, `UPDATE site_usage.auth_sessions SET active=false,revision=revision+1
 WHERE main_epoch=$1 AND user_id=$2 AND active`, w.SourceEpoch, w.UserID)
	}
	return e
}

func createSessionTx(ctx context.Context, tx *sql.Tx, w siteusage.AccountRef, principalRevision int64, sessionID string, ttl time.Duration, credential *siteusage.MainCredential) error {
	if e := lockAuthPrincipal(ctx, tx, w, principalRevision, true); e != nil {
		return e
	}
	r, e := tx.ExecContext(ctx, `INSERT INTO site_usage.auth_sessions VALUES($1,$2,$3,1,true,clock_timestamp()+$4*interval '1 second') ON CONFLICT DO NOTHING`, sessionID, w.SourceEpoch, w.UserID, int64(ttl/time.Second))
	if e != nil {
		return e
	}
	n, e := r.RowsAffected()
	if e != nil {
		return e
	}
	if n != 1 {
		return ErrAuthConflict
	}
	if credential != nil {
		if _, e = tx.ExecContext(ctx, "INSERT INTO site_usage.auth_session_sources VALUES($1,$2)", sessionID, credential.SourceRevision); e != nil {
			return e
		}
	}
	return nil
}

func revokeSessionTx(ctx context.Context, tx *sql.Tx, b siteusage.SessionBinding) error {
	// Match the principal -> session lock order used by creation/revocation.
	var id int64
	if e := tx.QueryRowContext(ctx, `SELECT user_id FROM site_usage.auth_principals WHERE main_epoch=$1 AND user_id=$2 FOR UPDATE`, b.Subject.SourceEpoch, b.Subject.UserID).Scan(&id); e != nil {
		if errors.Is(e, sql.ErrNoRows) {
			return ErrAuthConflict
		}
		return e
	}
	r, e := tx.ExecContext(ctx, `UPDATE site_usage.auth_sessions SET active=false,revision=revision+1
 WHERE session_id=$1 AND main_epoch=$2 AND user_id=$3 AND revision=$4`, b.SessionID, b.Subject.SourceEpoch, b.Subject.UserID, b.SessionVersion)
	if e != nil {
		return e
	}
	n, e := r.RowsAffected()
	if e != nil {
		return e
	}
	if n != 1 {
		return ErrAuthConflict
	}
	return nil
}
