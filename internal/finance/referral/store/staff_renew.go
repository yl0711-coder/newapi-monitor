package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

// staffRenewBefore replaces a session shortly before it ends, so a form opened
// near the end can still be saved.
const staffRenewBefore = 10 * time.Minute

// StaffRenewal identifies the Monitor login that the caller has just verified.
type StaffRenewal struct {
	MonitorToken     string
	MonitorExpiresAt time.Time
	Role             int
	Token            string // agency cookie of the same request, may be empty
}

// boundStaff finds the latest session issued to one Monitor login. Its row is
// the evidence that the credential check of that login admitted this person;
// logout and a confirmed source change remove the row and end renewal.
func boundStaff(ctx context.Context, q queryer, monitorToken string) (staffState, int64, error) {
	var id string
	var grant, credential, version int64
	var recovery string
	e := q.QueryRowContext(ctx, `SELECT staff_id,issued_grant_revision,issued_credential_revision,issued_authority_version,recovery_id
 FROM ref_session WHERE realm='staff' AND bound_monitor_digest=? ORDER BY issued_at DESC,rowid DESC LIMIT 1`, ident.Digest(monitorToken)).Scan(&id, &grant, &credential, &version, &recovery)
	if errors.Is(e, sql.ErrNoRows) {
		return staffState{}, 0, ident.ErrForbidden
	}
	if e != nil {
		return staffState{}, 0, e
	}
	p, e := readStaff(ctx, q, id)
	if e != nil {
		return p, 0, e
	}
	r, e := activeRecovery(ctx, q)
	if e != nil {
		return p, 0, e
	}
	// A changed grant or a recovered database still requires a new login.
	if p.Grant != grant || p.Credential != credential || r.Incarnation != recovery {
		return p, 0, ident.ErrForbidden
	}
	return p, version, nil
}

// staffRenewalDue is false while the current session is good for a while, and
// for a token that belongs to a different Monitor login.
func staffRenewalDue(ctx context.Context, q queryer, in StaffRenewal, now time.Time) (bool, error) {
	if !validDigest(in.Token) {
		return true, nil
	}
	var bound string
	var expires int64
	e := q.QueryRowContext(ctx, "SELECT bound_monitor_digest,expires_at FROM ref_session WHERE token_digest=?", ident.Digest(in.Token)).Scan(&bound, &expires)
	if errors.Is(e, sql.ErrNoRows) {
		return true, nil
	}
	if e != nil {
		return false, e
	}
	// A session that already lasts as long as the Monitor login cannot be extended.
	return bound == ident.Digest(in.MonitorToken) && expires < in.MonitorExpiresAt.Unix() && expires <= now.Add(staffRenewBefore).Unix(), nil
}

// Renew keeps agency management available for as long as the Monitor login that
// opened it. It never admits a login that was refused or has been signed out.
// An empty delivery means that the current session stays in use.
func (a *StaffSessions) Renew(ctx context.Context, in StaffRenewal) (SessionDelivery, error) {
	if !validText(in.MonitorToken, 4096) || !in.MonitorExpiresAt.After(a.now()) {
		return SessionDelivery{}, ident.ErrUnauthenticated
	}
	var due bool
	var p staffState
	var version int64
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		var e error
		if due, e = staffRenewalDue(ctx, tx, in, a.now()); e != nil || !due {
			return e
		}
		p, version, e = boundStaff(ctx, tx, in.MonitorToken)
		return e
	})
	if e != nil || !due {
		return SessionDelivery{}, e
	}
	out, e := a.Issue(ctx, StaffLogin{Subject: p.Subject, SourceVersion: version, Role: in.Role, MonitorToken: in.MonitorToken, MonitorExpiresAt: in.MonitorExpiresAt, renew: true})
	if errors.Is(e, ident.ErrCredentialRevoked) {
		if x := a.s.revokeStaffLogin(ctx, in.MonitorToken, "staff.source.invalidated"); x != nil {
			return SessionDelivery{}, ident.ErrBackendUnavailable
		}
	}
	return out, e
}

// replaceExpiredStaff repeats the evidence check inside the write, because a
// logout may have finished meanwhile, then drops sessions that already ended.
// A session that is still running may belong to a parallel request.
func replaceExpiredStaff(ctx context.Context, c *sql.Conn, in StaffLogin, p staffState, now int64) error {
	current, version, e := boundStaff(ctx, c, in.MonitorToken)
	if e != nil {
		return e
	}
	if current != p || version != in.SourceVersion {
		return ident.ErrForbidden
	}
	_, e = c.ExecContext(ctx, "DELETE FROM ref_session WHERE realm='staff' AND bound_monitor_digest=? AND expires_at<=?", ident.Digest(in.MonitorToken), now)
	return e
}

// RevokeStaffLogin ends every agency session of one Monitor login. HTTP must
// have accepted the sign-out before calling it.
func (s *Store) RevokeStaffLogin(ctx context.Context, monitorToken string) error {
	return s.revokeStaffLogin(ctx, monitorToken, "staff.logout")
}

func (s *Store) revokeStaffLogin(ctx context.Context, monitorToken, action string) error {
	if !validText(monitorToken, 4096) {
		return nil
	}
	digest := ident.Digest(monitorToken)
	return s.write(ctx, func(c *sql.Conn) error {
		result, e := c.ExecContext(ctx, "DELETE FROM ref_session WHERE realm='staff' AND bound_monitor_digest=?", digest)
		if e != nil {
			return e
		}
		if n, e := result.RowsAffected(); e != nil || n == 0 {
			return e
		}
		return auditIdentity(ctx, c, "staff-session", action, digest, time.Now().Unix())
	})
}
