package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"math"
	"strings"
	"time"
)

// AgentAccounts is constructed once by the composition root. Password work is
// outside write transactions; current state is checked again before commit.
type AgentAccounts struct {
	store  *Store
	hash   func(context.Context, string) (string, error)
	verify func(context.Context, string, string) error
	dummy  string
	now    func() time.Time
}

func NewAgentAccounts(ctx context.Context, s *Store, passwords *ident.Passwords) (*AgentAccounts, error) {
	if s == nil || passwords == nil {
		return nil, ErrInvalid
	}
	secret, e := ident.NewToken()
	if e != nil {
		return nil, e
	}
	dummy, e := passwords.Hash(ctx, secret)
	if e != nil {
		return nil, e
	}
	return &AgentAccounts{s, passwords.Hash, passwords.Verify, dummy, time.Now}, nil
}

// HashPassword runs outside any write transaction.
func (a *AgentAccounts) HashPassword(ctx context.Context, password string) (string, error) {
	return a.hash(ctx, password)
}
func normalizeLogin(v string) (string, error) {
	v = strings.ToLower(strings.TrimSpace(v))
	if len(v) < 3 || len(v) > 64 {
		return "", ErrInvalid
	}
	for i, r := range v {
		allowed := r >= 'a' && r <= 'z' || r >= '0' && r <= '9'
		if !allowed && (i == 0 || r != '.' && r != '_' && r != '-') {
			return "", ErrInvalid
		}
	}
	return v, nil
}

type AccountCreate struct {
	Key, Reason, AgencyID, Login, RecipientProof string
	ExpectedAgencyRevision                       int64
	// OriginalRecord is the hashed password chosen by the manager. It replaces
	// the activation code and never enters the stored request fingerprint.
	OriginalRecord string `json:"-"`
}

// AccountPassword changes what the manager controls: the original password
// (OriginalRecord) and, with ClearOwn, the one the partner chose.
type AccountPassword struct {
	Key, Reason, PrincipalID   string
	ExpectedCredentialRevision int64
	ClearOwn                   bool
	OriginalRecord             string `json:"-"`
}
type AccountReset struct {
	Key, Reason, PrincipalID, RecipientProof           string
	ExpectedCredentialRevision, ExpectedAgencyRevision int64
}
type AccountEnable struct {
	Key, Reason, PrincipalID   string
	ExpectedCredentialRevision int64
	Enabled                    bool
}

// Only ActivationToken is secret. It is returned once after confirmed commit;
// replay returns the resource/status only. Lost delivery requires a reset.
type AccountDelivery struct {
	PrincipalID     string
	ActivationToken string
	ExpiresAt       time.Time
	Replayed        bool
}

func adminCommand(proof ident.Proof, action, key, reason string, in any) Command {
	b, _ := json.Marshal(in)
	return Command{proof.Principal(), action, key, digest(string(b)), reason}
}
func checkStaffScope(ctx context.Context, c *sql.Conn, token string, proof ident.Proof, agency string, now time.Time) error {
	if proof.Realm() != ident.Staff || !validID(agency) {
		return ident.ErrForbidden
	}
	current, e := ReadIdentitySession(ctx, c, ident.Digest(token))
	if e != nil {
		return e
	}
	if e = proof.Check(current, ident.Grant, now); e != nil {
		return e
	}
	return accountAgencyAccess(ctx, c, current, agency)
}

// accountAgencyAccess covers the finance scope and the agencies this same
// person created in Monitor's management page. The caller has already checked
// the Grant capability; this gives no contract, import or publication right.
func accountAgencyAccess(ctx context.Context, q queryer, row ident.Session, agency string) error {
	var n int
	if e := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM ref_scope s JOIN ref_scope_agency a ON a.scope_ref=s.id
    WHERE s.id=? AND s.sealed=1 AND a.agency_id=?) OR
    EXISTS(SELECT 1 FROM ref_management_agency m WHERE m.agency_id=? AND m.site_id=? AND m.source_epoch=? AND m.owner_staff_id=?)`,
		row.ScopeRef, agency, agency, row.Subject.SiteID, row.Subject.SourceEpoch, row.PrincipalID).Scan(&n); e != nil {
		return e
	}
	if n != 1 {
		return ident.ErrForbidden
	}
	return nil
}
func agencyState(ctx context.Context, q queryer, id string) (bool, int64, error) {
	var enabled bool
	var rev int64
	e := q.QueryRowContext(ctx, "SELECT enabled,revision FROM ref_agency WHERE id=?", id).Scan(&enabled, &rev)
	if errors.Is(e, sql.ErrNoRows) {
		return false, 0, ErrNotFound
	}
	return enabled, rev, e
}
func (a *AgentAccounts) Create(ctx context.Context, staffToken string, proof ident.Proof, in AccountCreate) (AccountDelivery, error) {
	login, e := normalizeLogin(in.Login)
	if e != nil {
		return AccountDelivery{}, e
	}
	in.Login = login
	if !validID(in.AgencyID) || in.ExpectedAgencyRevision < 1 || in.OriginalRecord == "" && !validText(in.RecipientProof, 160) {
		return AccountDelivery{}, ErrInvalid
	}
	token, e := ident.NewToken()
	if e != nil {
		return AccountDelivery{}, e
	}
	var expires time.Time
	check := func(c *sql.Conn) error {
		if e := checkStaffScope(ctx, c, staffToken, proof, in.AgencyID, a.now()); e != nil {
			return e
		}
		enabled, _, e := agencyState(ctx, c, in.AgencyID)
		if e != nil {
			return e
		}
		if !enabled {
			return ident.ErrForbidden
		}
		return nil
	}
	out, e := a.store.executeChecked(ctx, adminCommand(proof, "account.create", in.Key, in.Reason, in), false, check, func(c *sql.Conn) (string, error) {
		_, rev, e := agencyState(ctx, c, in.AgencyID)
		if e != nil {
			return "", e
		}
		if rev != in.ExpectedAgencyRevision {
			return "", ErrConflict
		}
		if in.OriginalRecord != "" { // The page offers this only for an agency's first login.
			var n int
			if e = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_principal WHERE agency_id=?", in.AgencyID).Scan(&n); e != nil {
				return "", e
			}
			if n != 0 {
				return "", ErrConflict
			}
		}
		id, e := insertPrincipal(ctx, c, in.AgencyID, login, in.OriginalRecord)
		if e != nil || in.OriginalRecord != "" {
			return id, e
		}
		expires, e = a.activation(ctx, c, id, token, 1, rev, in.RecipientProof, proof.Principal())
		return id, e
	})
	if e != nil {
		return AccountDelivery{}, e
	}
	result := AccountDelivery{PrincipalID: out.Resource, Replayed: out.Replayed}
	if !out.Replayed && in.OriginalRecord == "" {
		result.ActivationToken = token
		result.ExpiresAt = expires
	}
	return result, nil
}

// loginFree refuses a login that any other account uses, stopped ones included.
func loginFree(ctx context.Context, q queryer, login, self string) error {
	var n int
	if e := q.QueryRowContext(ctx, "SELECT count(*) FROM ref_principal WHERE login_norm=? AND id<>?", login, self).Scan(&n); e != nil {
		return e
	}
	if n != 0 {
		return ErrLoginTaken
	}
	return nil
}

// insertPrincipal opens one login. An empty original record leaves the account
// without any password until it is activated.
func insertPrincipal(ctx context.Context, c *sql.Conn, agency, login, original string) (string, error) {
	if e := loginFree(ctx, c, login, ""); e != nil {
		return "", e
	}
	id, e := newID()
	if e != nil {
		return "", e
	}
	if _, e = c.ExecContext(ctx, "INSERT INTO ref_principal VALUES(?,?,?,'',1,1,1)", id, agency, login); e != nil {
		return "", e
	}
	if original != "" {
		_, e = c.ExecContext(ctx, "INSERT INTO ref_principal_original VALUES(?,?)", id, original)
	}
	return id, e
}

// SetPassword replaces the original password and/or removes the partner's own
// one. At least one password always remains, and every open session ends.
func (a *AgentAccounts) SetPassword(ctx context.Context, staffToken string, proof ident.Proof, in AccountPassword) (Outcome, error) {
	if !validID(in.PrincipalID) || in.ExpectedCredentialRevision < 1 || in.ExpectedCredentialRevision == math.MaxInt64 || in.OriginalRecord == "" && !in.ClearOwn {
		return Outcome{}, ErrInvalid
	}
	check := func(c *sql.Conn) error {
		p, e := principal(ctx, c, in.PrincipalID)
		if e != nil {
			return e
		}
		return checkStaffScope(ctx, c, staffToken, proof, p.AgencyID, a.now())
	}
	return a.store.executeChecked(ctx, adminCommand(proof, "account.password", in.Key, in.Reason, in), false, check, func(c *sql.Conn) (string, error) {
		p, e := principal(ctx, c, in.PrincipalID)
		if e != nil {
			return "", e
		}
		if p.Credential != in.ExpectedCredentialRevision {
			return "", ErrConflict
		}
		own, original := p.Password, p.Original
		if in.OriginalRecord != "" {
			original = in.OriginalRecord
		}
		if in.ClearOwn {
			own = ""
		}
		if original == "" {
			return "", ErrInvalid
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_principal_original VALUES(?,?) ON CONFLICT(principal_id) DO UPDATE SET password_record=excluded.password_record", p.ID, original); e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_principal SET password_record=?,credential_revision=credential_revision+1 WHERE id=?", own, p.ID); e != nil {
			return "", e
		}
		_, e = c.ExecContext(ctx, "UPDATE ref_activation SET consumed=1 WHERE principal_id=?", p.ID)
		return p.ID, e
	})
}
func (a *AgentAccounts) activation(ctx context.Context, c *sql.Conn, id, token string, cred, agencyRev int64, recipientProof, issuer string) (time.Time, error) {
	recovery, e := activeRecovery(ctx, c)
	if e != nil {
		return time.Time{}, e
	}
	now := a.now().Unix()
	expires := time.Unix(now+900, 0)
	_, e = c.ExecContext(ctx, `INSERT INTO ref_activation
  (token_digest,principal_id,credential_revision,recovery_id,issued_at,expires_at,consumed,issued_agency_revision,recipient_proof,issuer_ref)
  VALUES(?,?,?,?,?,?,0,?,?,?)`, ident.Digest(token), id, cred, recovery.Incarnation, now, expires.Unix(), agencyRev, recipientProof, issuer)
	return expires, e
}

type principalState struct {
	ID, AgencyID                      string
	Password, Original                string // Chosen by the partner; set in Monitor.
	Enabled, AgencyEnabled            bool
	Credential, Grant, AgencyRevision int64
	Recovery                          Recovery
}

func principal(ctx context.Context, q queryer, id string) (principalState, error) {
	var p principalState
	e := q.QueryRowContext(ctx, `SELECT p.id,p.agency_id,p.password_record,COALESCE(o.password_record,''),p.enabled,p.credential_revision,p.grant_revision,a.enabled,a.revision
  FROM ref_principal p JOIN ref_agency a ON a.id=p.agency_id LEFT JOIN ref_principal_original o ON o.principal_id=p.id WHERE p.id=?`, id).Scan(&p.ID, &p.AgencyID, &p.Password, &p.Original, &p.Enabled, &p.Credential, &p.Grant, &p.AgencyEnabled, &p.AgencyRevision)
	if errors.Is(e, sql.ErrNoRows) {
		return p, ident.ErrUnauthenticated
	}
	if e != nil {
		return p, e
	}
	p.Recovery, e = ReadRecovery(ctx, q)
	return p, e
}
func (a *AgentAccounts) Reset(ctx context.Context, staffToken string, proof ident.Proof, in AccountReset) (AccountDelivery, error) {
	if !validID(in.PrincipalID) || in.ExpectedCredentialRevision < 1 || in.ExpectedCredentialRevision == math.MaxInt64 || in.ExpectedAgencyRevision < 1 || !validText(in.RecipientProof, 160) {
		return AccountDelivery{}, ErrInvalid
	}
	token, e := ident.NewToken()
	if e != nil {
		return AccountDelivery{}, e
	}
	var expires time.Time
	check := func(c *sql.Conn) error {
		p, e := principal(ctx, c, in.PrincipalID)
		if e != nil {
			return e
		}
		if e = checkStaffScope(ctx, c, staffToken, proof, p.AgencyID, a.now()); e != nil {
			return e
		}
		if !p.Enabled || !p.AgencyEnabled {
			return ident.ErrForbidden
		}
		return nil
	}
	out, e := a.store.executeChecked(ctx, adminCommand(proof, "account.reset", in.Key, in.Reason, in), false, check, func(c *sql.Conn) (string, error) {
		p, e := principal(ctx, c, in.PrincipalID)
		if e != nil {
			return "", e
		}
		if p.Credential != in.ExpectedCredentialRevision || p.AgencyRevision != in.ExpectedAgencyRevision {
			return "", ErrConflict
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_principal SET password_record='',credential_revision=credential_revision+1 WHERE id=?", p.ID); e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "DELETE FROM ref_principal_original WHERE principal_id=?", p.ID); e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_activation SET consumed=1 WHERE principal_id=?", p.ID); e != nil {
			return "", e
		}
		expires, e = a.activation(ctx, c, p.ID, token, p.Credential+1, p.AgencyRevision, in.RecipientProof, proof.Principal())
		return p.ID, e
	})
	if e != nil {
		return AccountDelivery{}, e
	}
	result := AccountDelivery{PrincipalID: out.Resource, Replayed: out.Replayed}
	if !out.Replayed {
		result.ActivationToken = token
		result.ExpiresAt = expires
	}
	return result, nil
}
func (a *AgentAccounts) SetEnabled(ctx context.Context, staffToken string, proof ident.Proof, in AccountEnable) (Outcome, error) {
	if !validID(in.PrincipalID) || in.ExpectedCredentialRevision < 1 {
		return Outcome{}, ErrInvalid
	}
	check := func(c *sql.Conn) error {
		p, e := principal(ctx, c, in.PrincipalID)
		if e != nil {
			return e
		}
		if in.Enabled && !p.AgencyEnabled {
			return ident.ErrForbidden
		}
		return checkStaffScope(ctx, c, staffToken, proof, p.AgencyID, a.now())
	}
	return a.store.executeChecked(ctx, adminCommand(proof, "account.enabled", in.Key, in.Reason, in), false, check, func(c *sql.Conn) (string, error) {
		p, e := principal(ctx, c, in.PrincipalID)
		if e != nil {
			return "", e
		}
		if p.Credential != in.ExpectedCredentialRevision {
			return "", ErrConflict
		}
		if p.Enabled == in.Enabled {
			return p.ID, nil
		}
		if p.Credential == math.MaxInt64 {
			return "", ErrConflict
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_principal SET enabled=?,credential_revision=credential_revision+1 WHERE id=?", in.Enabled, p.ID); e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_activation SET consumed=1 WHERE principal_id=?", p.ID); e != nil {
			return "", e
		}
		return p.ID, nil
	})
}
