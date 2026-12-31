package store

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"math"
	"time"
)

func (p principalState) active() bool {
	return p.Enabled && p.AgencyEnabled && p.Credential > 0 && p.Grant > 0 && p.AgencyRevision > 0 && p.Recovery.State == "active"
}

type activationState struct {
	RecipientProof, Issuer                          string
	Principal                                       principalState
	Credential, AgencyRevision, IssuedAt, ExpiresAt int64
	RecoveryID                                      string
	Consumed                                        bool
}

func activation(ctx context.Context, q queryer, token string) (activationState, error) {
	var row activationState
	if !validDigest(token) {
		return row, ident.ErrUnauthenticated
	}
	var id string
	e := q.QueryRowContext(ctx, `SELECT principal_id,credential_revision,issued_agency_revision,recovery_id,issued_at,expires_at,consumed,recipient_proof,issuer_ref
   FROM ref_activation WHERE token_digest=?`, ident.Digest(token)).Scan(&id, &row.Credential, &row.AgencyRevision, &row.RecoveryID, &row.IssuedAt, &row.ExpiresAt, &row.Consumed, &row.RecipientProof, &row.Issuer)
	if errors.Is(e, sql.ErrNoRows) {
		return row, ident.ErrUnauthenticated
	}
	if e != nil {
		return row, e
	}
	row.Principal, e = principal(ctx, q, id)
	return row, e
}
func (r activationState) valid(now int64) bool {
	return r.Principal.active() && !r.Consumed && validText(r.RecipientProof, 160) && validID(r.Issuer) && r.Credential == r.Principal.Credential && r.AgencyRevision == r.Principal.AgencyRevision &&
		r.RecoveryID == r.Principal.Recovery.Incarnation && now >= r.IssuedAt && now < r.ExpiresAt
}
func auditIdentity(ctx context.Context, c *sql.Conn, actor, action, resource string, now int64) error {
	_, e := c.ExecContext(ctx, "INSERT INTO ref_audit(actor,action,resource,reason,occurred_at) VALUES(?,?,?,'identity lifecycle',?)", actor, action, resource, now)
	return e
}

// Activate never signs a session. Lost activation responses can be resolved by
// signing in with the chosen password, not by replaying a consumed secret.
func (a *AgentAccounts) Activate(ctx context.Context, token, password string) error {
	var before activationState
	e := a.store.Read(ctx, func(tx *sql.Tx) error { var e error; before, e = activation(ctx, tx, token); return e })
	if e != nil {
		return e
	}
	if !before.valid(a.now().Unix()) {
		return ident.ErrUnauthenticated
	}
	record, e := a.hash(ctx, password)
	if e != nil {
		return e
	}
	return a.store.write(ctx, func(c *sql.Conn) error {
		current, e := activation(ctx, c, token)
		if e != nil {
			return e
		}
		if !current.valid(a.now().Unix()) || current != before || current.Credential == math.MaxInt64 {
			return ident.ErrUnauthenticated
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_principal SET password_record=?,credential_revision=credential_revision+1 WHERE id=?", record, current.Principal.ID); e != nil {
			return e
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_activation SET consumed=1 WHERE principal_id=?", current.Principal.ID); e != nil {
			return e
		}
		return auditIdentity(ctx, c, current.Principal.ID, "agent.activate", current.Principal.ID, a.now().Unix())
	})
}

type SessionDelivery struct {
	Token, CSRF string
	ExpiresAt   time.Time
}

func (a *AgentAccounts) loginCandidate(ctx context.Context, login string) (principalState, error) {
	var row principalState
	e := a.store.Read(ctx, func(tx *sql.Tx) error {
		var id string
		e := tx.QueryRowContext(ctx, "SELECT id FROM ref_principal WHERE login_norm=?", login).Scan(&id)
		if errors.Is(e, sql.ErrNoRows) {
			return ident.ErrUnauthenticated
		}
		if e != nil {
			return e
		}
		row, e = principal(ctx, tx, id)
		return e
	})
	return row, e
}

// Sign-ins record which password was used. Before a partner chooses their own,
// both sides use the original one and cannot be told apart.
const loginOwn, loginOriginal = "agent.login", "agent.login.original"

// matchPassword always checks two records, so the response time does not show
// which passwords an account has.
func (a *AgentAccounts) matchPassword(ctx context.Context, p principalState, password string) (original bool, err error) {
	matched := [2]bool{}
	for i, record := range []string{p.Password, p.Original} {
		usable := record != ""
		if !usable {
			record = a.dummy
		}
		e := a.verify(ctx, record, password)
		if e != nil && !errors.Is(e, ident.ErrUnauthenticated) {
			return false, e
		}
		matched[i] = usable && e == nil
	}
	if !matched[0] && !matched[1] {
		return false, ident.ErrUnauthenticated
	}
	return !matched[0], nil
}
func (a *AgentAccounts) Login(ctx context.Context, login, password string) (SessionDelivery, error) {
	normalized, e := normalizeLogin(login)
	if e != nil {
		normalized = ""
	}
	before, lookupError := a.loginCandidate(ctx, normalized)
	if lookupError != nil && !errors.Is(lookupError, ident.ErrUnauthenticated) {
		return SessionDelivery{}, ident.ErrBackendUnavailable
	}
	if lookupError != nil || !before.active() {
		before = principalState{}
	}
	original, e := a.matchPassword(ctx, before, password)
	if e != nil {
		return SessionDelivery{}, e
	}
	action := loginOwn
	if original {
		action = loginOriginal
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
	e = a.store.write(ctx, func(c *sql.Conn) error {
		current, e := principal(ctx, c, before.ID)
		if e != nil {
			return e
		}
		if !current.active() || current != before {
			return ident.ErrUnauthenticated
		}
		now := a.now().Unix()
		// Keep at most eight live sessions. A ninth sign-in ends the oldest one
		// instead of locking the partner out until an old browser expires.
		if _, e = c.ExecContext(ctx, `DELETE FROM ref_session WHERE token_digest IN (SELECT token_digest FROM ref_session
    WHERE principal_id=? AND realm='agent' ORDER BY issued_at DESC,rowid DESC LIMIT -1 OFFSET 7)`, current.ID); e != nil {
			return e
		}
		expires = time.Unix(now+28800, 0)
		_, e = c.ExecContext(ctx, `INSERT INTO ref_session
    (issued_agency_revision,token_digest,id,realm,staff_id,principal_id,issued_grant_revision,issued_credential_revision,
     issued_authority_version,bound_monitor_digest,recovery_id,csrf_digest,issued_at,expires_at)
     VALUES(?,?,?,'agent',NULL,?,?,?,0,'',?,?,?,?)`,
			current.AgencyRevision, ident.Digest(token), id, current.ID, current.Grant, current.Credential, current.Recovery.Incarnation, ident.Digest(csrf), now, expires.Unix())
		if e != nil {
			return e
		}
		return auditIdentity(ctx, c, current.ID, action, id, now)
	})
	if e != nil {
		return SessionDelivery{}, e
	}
	return SessionDelivery{token, csrf, expires}, nil
}

// sessionCredential checks the agent realm AND the CSRF proof. The caller
// must additionally validate live authorization via a transaction-local proof.
func sessionCredential(ctx context.Context, q queryer, token, csrf string) (ident.Session, error) {
	if !validDigest(token) || !validDigest(csrf) {
		return ident.Session{}, ident.ErrUnauthenticated
	}
	row, e := ReadIdentitySession(ctx, q, ident.Digest(token))
	if e != nil {
		return row, e
	}
	if row.Realm != ident.Agent {
		return ident.Session{}, ident.ErrForbidden
	}
	var expected string
	if e = q.QueryRowContext(ctx, "SELECT csrf_digest FROM ref_session WHERE token_digest=?", ident.Digest(token)).Scan(&expected); e != nil {
		return ident.Session{}, e
	}
	if subtle.ConstantTimeCompare([]byte(expected), []byte(ident.Digest(csrf))) != 1 {
		return ident.Session{}, ident.ErrForbidden
	}
	return row, nil
}

// ErrWrongPassword means that only the typed current password was wrong. The
// session stays valid, unlike other unauthenticated results.
var ErrWrongPassword = fmt.Errorf("%w: current password", ident.ErrUnauthenticated)

// ChangePassword sets the partner's own password. The original one set in
// Monitor is not touched and keeps working.
func (a *AgentAccounts) ChangePassword(ctx context.Context, token, csrf, oldPassword, newPassword string) error {
	authorization, e := ident.New(a.store, nil)
	if e != nil {
		return e
	}
	proof, e := authorization.AuthorizeAgent(ctx, token)
	if e != nil {
		return e
	}
	var before principalState
	e = a.store.Read(ctx, func(tx *sql.Tx) error {
		if _, e := sessionCredential(ctx, tx, token, csrf); e != nil {
			return e
		}
		var e error
		before, e = principal(ctx, tx, proof.Principal())
		return e
	})
	if e != nil {
		return e
	}
	if _, e = a.matchPassword(ctx, before, oldPassword); errors.Is(e, ident.ErrUnauthenticated) {
		return ErrWrongPassword
	} else if e != nil {
		return e
	}
	record, e := a.hash(ctx, newPassword)
	if e != nil {
		return e
	}
	// Password work may outlive a 1s proof. Reauthorize after hashing; do not
	// extend the old proof or hold a database writer during Argon2.
	proof, e = authorization.AuthorizeAgent(ctx, token)
	if e != nil {
		return e
	}
	return a.store.write(ctx, func(c *sql.Conn) error {
		row, e := sessionCredential(ctx, c, token, csrf)
		if e != nil {
			return e
		}
		if e = proof.Check(row, ident.PortalRead, a.now()); e != nil {
			return e
		}
		current, e := principal(ctx, c, proof.Principal())
		if e != nil {
			return e
		}
		if current != before || current.Credential == math.MaxInt64 {
			return ident.ErrForbidden
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_principal SET password_record=?,credential_revision=credential_revision+1 WHERE id=?", record, current.ID); e != nil {
			return e
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_activation SET consumed=1 WHERE principal_id=?", current.ID); e != nil {
			return e
		}
		return auditIdentity(ctx, c, current.ID, "agent.password", current.ID, a.now().Unix())
	})
}
func (a *AgentAccounts) Logout(ctx context.Context, token, csrf string) error {
	if !validDigest(token) || !validDigest(csrf) {
		return ident.ErrUnauthenticated
	}
	return a.store.write(ctx, func(c *sql.Conn) error {
		row, e := sessionCredential(ctx, c, token, csrf)
		if errors.Is(e, ident.ErrUnauthenticated) {
			return nil
		}
		if e != nil {
			return e
		}
		if _, e = c.ExecContext(ctx, "DELETE FROM ref_session WHERE token_digest=? AND realm='agent'", ident.Digest(token)); e != nil {
			return e
		}
		return auditIdentity(ctx, c, row.PrincipalID, "agent.logout", row.ID, a.now().Unix())
	})
}
