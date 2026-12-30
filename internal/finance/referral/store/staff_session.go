package store

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

// StaffLogin is internal input from the successful credential check, NEVER
// client-submitted identity fields or a reverse lookup by display name.
type StaffLogin struct {
	Subject                        ident.Subject
	SourceVersion                  int64
	Role                           int
	MonitorToken                   string
	MonitorExpiresAt               time.Time
	PreviousMonitor, PreviousToken string
	// renew continues the access of the same Monitor login; only Renew sets it.
	renew bool
}

// StaffSessions binds independent sessions to one unique Monitor login.
type StaffSessions struct {
	s         *Store
	authority ident.Authority
	now       func() time.Time
}

func NewStaffSessions(s *Store, a ident.Authority) (*StaffSessions, error) {
	service, e := ident.New(s, a)
	if e != nil || !service.HasAuthority() {
		return nil, ErrInvalid
	}
	return &StaffSessions{s, a, time.Now}, nil
}

func staffBySubject(ctx context.Context, q queryer, subject ident.Subject) (staffState, error) {
	var id string
	e := q.QueryRowContext(ctx, "SELECT id FROM ref_staff WHERE site_id=? AND source_epoch=? AND user_id=?", subject.SiteID, subject.SourceEpoch, subject.UserID).Scan(&id)
	if errors.Is(e, sql.ErrNoRows) {
		return staffState{}, ident.ErrForbidden
	}
	if e != nil {
		return staffState{}, e
	}
	return readStaff(ctx, q, id)
}

func (p staffState) activeAt(now int64) bool {
	return p.Enabled && p.Grant > 0 && p.Credential > 0 && validStaffGrant(p.Caps, p.ValidFrom, p.ValidUntil) && now >= p.ValidFrom && now < p.ValidUntil
}

func revokeStaffPair(ctx context.Context, c *sql.Conn, monitorToken, financeToken string, now int64) error {
	return revokeStaffPairAction(ctx, c, monitorToken, financeToken, now, "staff.logout")
}

func revokeStaffPairAction(ctx context.Context, c *sql.Conn, monitorToken, financeToken string, now int64, action string) error {
	if monitorToken == "" && financeToken == "" {
		return nil
	}
	if !validText(monitorToken, 4096) || !validDigest(financeToken) {
		return ident.ErrUnauthenticated
	}
	result, e := c.ExecContext(ctx, "DELETE FROM ref_session WHERE realm='staff' AND bound_monitor_digest=? AND token_digest=?", ident.Digest(monitorToken), ident.Digest(financeToken))
	if e != nil {
		return e
	}
	n, e := result.RowsAffected()
	if e != nil || n == 0 {
		return e
	}
	return auditIdentity(ctx, c, "staff-session", action, ident.Digest(financeToken), now)
}

// RevokeBound is an internal logout port. HTTP must first validate origin and
// CSRF. The staff realm and BOTH cookie digests must match before deletion.
func (a *StaffSessions) RevokeBound(ctx context.Context, monitorToken, token string) error {
	return a.s.RevokeStaffBound(ctx, monitorToken, token)
}

// RevokeStaffBound remains available when the external authority is down or
// unconfigured. Revocation requires no new source qualification.
func (s *Store) RevokeStaffBound(ctx context.Context, monitorToken, token string) error {
	return s.write(ctx, func(c *sql.Conn) error { return revokeStaffPair(ctx, c, monitorToken, token, time.Now().Unix()) })
}

// InvalidateStaffBound records a confirmed source invalidation separately from
// user logout. Only the trusted runtime calls it after source qualification.
// It ends all sessions of that Monitor login, otherwise a second one could be
// used to renew access from before the change.
func (s *Store) InvalidateStaffBound(ctx context.Context, monitorToken, token string) error {
	if !validDigest(token) {
		return ident.ErrUnauthenticated
	}
	return s.revokeStaffLogin(ctx, monitorToken, "staff.source.invalidated")
}

// Issue validates the credential-check version against the current source. A
// version missing from login is NOT filled from a later source read.
func (a *StaffSessions) Issue(ctx context.Context, in StaffLogin) (SessionDelivery, error) {
	if !in.Subject.Valid() || in.SourceVersion < 1 || in.Role < 10 || !validText(in.MonitorToken, 4096) || !in.MonitorExpiresAt.After(a.now()) ||
		(in.PreviousMonitor == "") != (in.PreviousToken == "") {
		return SessionDelivery{}, ident.ErrUnauthenticated
	}
	var before staffState
	var recovery Recovery
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		var e error
		before, e = staffBySubject(ctx, tx, in.Subject)
		if e != nil {
			return e
		}
		recovery, e = activeRecovery(ctx, tx)
		return e
	})
	if e != nil {
		return SessionDelivery{}, e
	}
	if !before.activeAt(a.now().Unix()) {
		return SessionDelivery{}, ident.ErrForbidden
	}
	deadline, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	q, e := a.authority.Qualify(deadline, in.Subject)
	if in.renew && (errors.Is(e, ident.ErrUnauthenticated) || errors.Is(e, ident.ErrForbidden)) {
		return SessionDelivery{}, errors.Join(ident.ErrForbidden, ident.ErrCredentialRevoked)
	}
	if e != nil || deadline.Err() != nil {
		return SessionDelivery{}, ident.ErrAuthorityUnavailable
	}
	checked := a.now()
	if in.renew && (!q.Enabled || q.AuthVersion != in.SourceVersion) {
		return SessionDelivery{}, errors.Join(ident.ErrForbidden, ident.ErrCredentialRevoked)
	}
	if q.Subject != in.Subject || !q.Enabled || q.Role != in.Role || q.AuthVersion != in.SourceVersion {
		return SessionDelivery{}, ident.ErrForbidden
	}
	token, e := ident.NewToken()
	if e != nil {
		return SessionDelivery{}, e
	}
	csrf, e := ident.NewToken()
	if e != nil {
		return SessionDelivery{}, e
	}
	id, e := newID()
	if e != nil {
		return SessionDelivery{}, e
	}
	var expires time.Time
	e = a.s.write(ctx, func(c *sql.Conn) error {
		p, e := staffBySubject(ctx, c, in.Subject)
		if e != nil {
			return e
		}
		r, e := activeRecovery(ctx, c)
		if e != nil {
			return e
		}
		now := a.now()
		if now.Before(checked) || now.Sub(checked) >= time.Second || p != before || r != recovery || !p.activeAt(now.Unix()) {
			return ident.ErrForbidden
		}
		expires = time.Unix(now.Unix()+28800, 0)
		if in.MonitorExpiresAt.Before(expires) {
			expires = in.MonitorExpiresAt
		}
		if p.ValidUntil < expires.Unix() {
			expires = time.Unix(p.ValidUntil, 0)
		}
		if e = revokeStaffPair(ctx, c, in.PreviousMonitor, in.PreviousToken, now.Unix()); e != nil {
			return e
		}
		action := "staff.login"
		if in.renew {
			action = "staff.renew"
			if e = replaceExpiredStaff(ctx, c, in, p, now.Unix()); e != nil {
				return e
			}
		}
		// Keep at most eight sessions. A ninth sign-in ends the oldest one: closed
		// browsers never log out, so refusing here would lock the manager out.
		if _, e = c.ExecContext(ctx, `DELETE FROM ref_session WHERE token_digest IN (SELECT token_digest FROM ref_session
 WHERE staff_id=? AND realm='staff' ORDER BY issued_at DESC,rowid DESC LIMIT -1 OFFSET 7)`, p.ID); e != nil {
			return e
		}
		_, e = c.ExecContext(ctx, `INSERT INTO ref_session
 (issued_agency_revision,token_digest,id,realm,staff_id,principal_id,issued_grant_revision,issued_credential_revision,issued_authority_version,bound_monitor_digest,recovery_id,csrf_digest,issued_at,expires_at)
 VALUES(0,?,?,'staff',?,NULL,?,?,?,?,?,?,?,?)`, ident.Digest(token), id, p.ID, p.Grant, p.Credential, q.AuthVersion,
			ident.Digest(in.MonitorToken), r.Incarnation, ident.Digest(csrf), now.Unix(), expires.Unix())
		if e != nil {
			return e
		}
		return auditIdentity(ctx, c, p.ID, action, id, now.Unix())
	})
	if e != nil {
		return SessionDelivery{}, e
	}
	return SessionDelivery{token, csrf, expires}, nil
}

// CheckCSRF checks staff session binding without authorizing any business read.
// Expired/revoked staff sessions may still be safely removed by their holder.
func (a *StaffSessions) CheckCSRF(ctx context.Context, monitorToken, token, csrf string) error {
	return a.s.CheckStaffCSRF(ctx, monitorToken, token, csrf)
}

// CheckStaffCSRF is independent of source availability and grants no business access.
func (s *Store) CheckStaffCSRF(ctx context.Context, monitorToken, token, csrf string) error {
	if !validText(monitorToken, 4096) || !validDigest(token) || !validDigest(csrf) {
		return ident.ErrUnauthenticated
	}
	return s.Read(ctx, func(tx *sql.Tx) error {
		var realm, monitor, expected string
		e := tx.QueryRowContext(ctx, "SELECT realm,bound_monitor_digest,csrf_digest FROM ref_session WHERE token_digest=?", ident.Digest(token)).Scan(&realm, &monitor, &expected)
		if errors.Is(e, sql.ErrNoRows) {
			return ident.ErrUnauthenticated
		}
		if e != nil {
			return e
		}
		if realm != "staff" || monitor != ident.Digest(monitorToken) || subtle.ConstantTimeCompare([]byte(expected), []byte(ident.Digest(csrf))) != 1 {
			return ident.ErrForbidden
		}
		return nil
	})
}
