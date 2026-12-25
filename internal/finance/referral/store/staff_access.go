package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

// StaffBootstrapEntry binds an approved natural person to a stable source ID.
// No permission or scope is inferred from a name, role, or empty list.
type StaffBootstrapEntry struct {
	Subject               ident.Subject
	PersonID              string
	Capabilities          ident.Capability
	Agencies              []string
	ValidFrom, ValidUntil int64
}

// StaffBootstrap is an offline, operator-approved first roster, not an HTTP API.
type StaffBootstrap struct {
	ApprovalRef, ApprovedBy string
	Entries                 []StaffBootstrapEntry
}

func validStaffGrant(caps ident.Capability, from, until int64) bool {
	return caps&ident.Read != 0 && caps&^ident.StaffAll == 0 && from > 0 && until > from
}

func normalizeAgencies(in []string) ([]string, error) {
	if len(in) > 256 {
		return nil, ErrInvalid
	}
	out := slices.Clone(in)
	if len(out) == 0 {
		out = []string{}
	}
	slices.Sort(out)
	for i, id := range out {
		if !validID(id) || i > 0 && id == out[i-1] {
			return nil, ErrInvalid
		}
	}
	return out, nil
}

func newStaffScope(ctx context.Context, c *sql.Conn, agencies []string) (string, error) {
	id, e := newID()
	if e != nil {
		return "", e
	}
	if _, e = c.ExecContext(ctx, "INSERT INTO ref_scope VALUES(?,0)", id); e != nil {
		return "", e
	}
	for _, agency := range agencies {
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_scope_agency VALUES(?,?)", id, agency); e != nil {
			return "", e
		}
	}
	_, e = c.ExecContext(ctx, "UPDATE ref_scope SET sealed=1 WHERE id=?", id)
	return id, e
}

// BootstrapStaff is used only by the offline operator command while the runtime
// is stopped. It seals once, creates no sessions and never updates old staff.
func (s *Store) BootstrapStaff(ctx context.Context, actor, key, reason string, in StaffBootstrap) (Outcome, error) {
	if !validText(in.ApprovalRef, 160) || !validText(in.ApprovedBy, 160) || len(in.Entries) < 1 || len(in.Entries) > 32 {
		return Outcome{}, ErrInvalid
	}
	in.Entries = slices.Clone(in.Entries)
	seen := make(map[ident.Subject]bool)
	for i := range in.Entries {
		p := &in.Entries[i]
		if !p.Subject.Valid() || !validText(p.PersonID, 160) || p.PersonID == in.ApprovedBy || seen[p.Subject] || !validStaffGrant(p.Capabilities, p.ValidFrom, p.ValidUntil) {
			return Outcome{}, ErrInvalid
		}
		seen[p.Subject] = true
		var e error
		if p.Agencies, e = normalizeAgencies(p.Agencies); e != nil {
			return Outcome{}, e
		}
	}
	b, e := json.Marshal(in)
	if e != nil {
		return Outcome{}, ErrInvalid
	}
	return s.Execute(ctx, Command{actor, "staff.bootstrap", key, digest(string(b)), reason}, func(c *sql.Conn) (string, error) {
		var n int
		if e := c.QueryRowContext(ctx, "SELECT (SELECT count(*) FROM ref_staff)+(SELECT count(*) FROM ref_staff_bootstrap)").Scan(&n); e != nil {
			return "", e
		}
		if n != 0 {
			return "", ErrConflict
		}
		for _, p := range in.Entries {
			id, e := newID()
			if e != nil {
				return "", e
			}
			scope, e := newStaffScope(ctx, c, p.Agencies)
			if e != nil {
				return "", e
			}
			if _, e = c.ExecContext(ctx, "INSERT INTO ref_staff VALUES(?,?,?,?,?,1,1,1)", id, p.Subject.SiteID, p.Subject.SourceEpoch, p.Subject.UserID, p.PersonID); e != nil {
				return "", e
			}
			if _, e = c.ExecContext(ctx, "INSERT INTO ref_grant_rev VALUES(?,1,?,?,?,?)", id, int64(p.Capabilities), scope, actor, reason); e != nil {
				return "", e
			}
			if _, e = c.ExecContext(ctx, "INSERT INTO ref_grant_validity VALUES(?,1,?,?,?,?,?)", id, scope, p.ValidFrom, p.ValidUntil, in.ApprovalRef, in.ApprovedBy); e != nil {
				return "", e
			}
		}
		_, e := c.ExecContext(ctx, "INSERT INTO ref_staff_bootstrap VALUES(1,?,?,?)", digest(string(b)), in.ApprovalRef, in.ApprovedBy)
		return "bootstrap:" + digest(string(b)), e
	})
}

// StaffAccess applies permission changes only against an immutable approval.
// authority is the same current, approved source used for staff requests.
type StaffAccess struct {
	s         *Store
	authority ident.Authority
	now       func() time.Time
}

func NewStaffAccess(s *Store, authority ident.Authority) (*StaffAccess, error) {
	if s == nil || authority == nil {
		return nil, ErrInvalid
	}
	service, e := ident.New(s, authority)
	if e != nil || !service.HasAuthority() {
		return nil, ErrInvalid
	}
	return &StaffAccess{s, authority, time.Now}, nil
}

type StaffGrantRequest struct {
	Key, Reason, StaffID, EvidenceRef string
	ExpectedGrant, ExpectedCredential int64
	Enabled                           bool
	Capabilities                      ident.Capability
	Agencies                          []string
	ValidFrom, ValidUntil             int64
}

type staffState struct {
	ID, PersonID, Scope                      string
	Subject                                  ident.Subject
	Enabled                                  bool
	Grant, Credential, ValidFrom, ValidUntil int64
	Caps                                     ident.Capability
}

func readStaff(ctx context.Context, q queryer, id string) (staffState, error) {
	var p staffState
	e := q.QueryRowContext(ctx, `SELECT st.id,st.person_id,st.site_id,st.source_epoch,st.user_id,st.enabled,st.grant_revision,st.credential_revision,
 g.capabilities,g.scope_ref,v.valid_from,v.valid_until FROM ref_staff st
 JOIN ref_grant_rev g ON g.staff_id=st.id AND g.revision=st.grant_revision
 JOIN ref_grant_validity v ON v.staff_id=g.staff_id AND v.revision=g.revision AND v.scope_ref=g.scope_ref
 JOIN ref_scope sc ON sc.id=g.scope_ref AND sc.sealed=1 WHERE st.id=?`, id).Scan(
		&p.ID, &p.PersonID, &p.Subject.SiteID, &p.Subject.SourceEpoch, &p.Subject.UserID, &p.Enabled, &p.Grant, &p.Credential, &p.Caps, &p.Scope, &p.ValidFrom, &p.ValidUntil)
	if errors.Is(e, sql.ErrNoRows) {
		return p, ErrNotFound
	}
	return p, e
}

func checkStaffProof(ctx context.Context, c *sql.Conn, token string, proof ident.Proof, need ident.Capability, now time.Time) (ident.Session, error) {
	if proof.Realm() != ident.Staff {
		return ident.Session{}, ident.ErrForbidden
	}
	current, e := ReadIdentitySession(ctx, c, ident.Digest(token))
	if e != nil {
		return current, e
	}
	return current, proof.Check(current, need, now)
}

func containsAgencies(ctx context.Context, q queryer, scope string, agencies []string) error {
	var sealed bool
	if e := q.QueryRowContext(ctx, "SELECT sealed FROM ref_scope WHERE id=?", scope).Scan(&sealed); e != nil || !sealed {
		return ident.ErrForbidden
	}
	for _, agency := range agencies {
		var n int
		if e := q.QueryRowContext(ctx, "SELECT count(*) FROM ref_scope_agency WHERE scope_ref=? AND agency_id=?", scope, agency).Scan(&n); e != nil {
			return e
		}
		if n != 1 {
			return ident.ErrForbidden
		}
	}
	return nil
}

func containsScope(ctx context.Context, q queryer, outer, inner string) error {
	if e := containsAgencies(ctx, q, outer, nil); e != nil {
		return e
	}
	if e := containsAgencies(ctx, q, inner, nil); e != nil {
		return e
	}
	var missing int
	e := q.QueryRowContext(ctx, `SELECT count(*) FROM ref_scope_agency i WHERE i.scope_ref=?
 AND NOT EXISTS(SELECT 1 FROM ref_scope_agency o WHERE o.scope_ref=? AND o.agency_id=i.agency_id)`, inner, outer).Scan(&missing)
	if e != nil {
		return e
	}
	if missing != 0 {
		return ident.ErrForbidden
	}
	return nil
}

// ApproveGrant records a distinct approver's exact request, never applies it.
func (a *StaffAccess) ApproveGrant(ctx context.Context, token string, proof ident.Proof, in StaffGrantRequest) (Outcome, error) {
	if !validID(in.StaffID) || !validText(in.EvidenceRef, 160) || in.ExpectedGrant < 1 || in.ExpectedGrant == math.MaxInt64 || in.ExpectedCredential < 1 || in.ExpectedCredential == math.MaxInt64 || !validStaffGrant(in.Capabilities, in.ValidFrom, in.ValidUntil) {
		return Outcome{}, ErrInvalid
	}
	var e error
	if in.Agencies, e = normalizeAgencies(in.Agencies); e != nil {
		return Outcome{}, e
	}
	check := func(c *sql.Conn) error {
		row, e := checkStaffProof(ctx, c, token, proof, ident.Approve, a.now())
		if e != nil {
			return e
		}
		p, e := readStaff(ctx, c, in.StaffID)
		if e != nil {
			return e
		}
		if p.PersonID == row.PersonID {
			return ident.ErrForbidden
		}
		if in.ValidUntil <= a.now().Unix() {
			return ident.ErrForbidden
		}
		if e = containsScope(ctx, c, row.ScopeRef, p.Scope); e != nil {
			return e
		}
		return containsAgencies(ctx, c, row.ScopeRef, in.Agencies)
	}
	return a.s.executeChecked(ctx, adminCommand(proof, "staff.grant.approve", in.Key, in.Reason, in), false, check, func(c *sql.Conn) (string, error) {
		p, e := readStaff(ctx, c, in.StaffID)
		if e != nil {
			return "", e
		}
		if p.Grant != in.ExpectedGrant || p.Credential != in.ExpectedCredential {
			return "", ErrConflict
		}
		scope, e := newStaffScope(ctx, c, in.Agencies)
		if e != nil {
			return "", e
		}
		id, e := newID()
		if e != nil {
			return "", e
		}
		row, e := ReadIdentitySession(ctx, c, ident.Digest(token))
		if e != nil {
			return "", e
		}
		_, e = c.ExecContext(ctx, `INSERT INTO ref_grant_approval VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'approved')`,
			id, p.ID, p.Grant, p.Credential, in.Enabled, int64(in.Capabilities), scope, in.ValidFrom, in.ValidUntil,
			row.PrincipalID, row.PersonID, row.GrantRevision, row.CredentialRevision, row.IssuedAuthorityVersion, row.RecoveryID, in.EvidenceRef)
		return id, e
	})
}

type grantApproval struct {
	ID, TargetID, Scope, ApproverID, ApproverPerson, RecoveryID, Evidence, State string
	ExpectedGrant, ExpectedCredential, From, Until                               int64
	ApproverGrant, ApproverCredential, AuthorityVersion                          int64
	Enabled                                                                      bool
	Caps                                                                         ident.Capability
}

func readGrantApproval(ctx context.Context, q queryer, id string) (grantApproval, error) {
	var r grantApproval
	e := q.QueryRowContext(ctx, `SELECT id,target_id,expected_grant,expected_credential,enabled,capabilities,scope_ref,valid_from,valid_until,
 approver_id,approver_person,approver_grant,approver_credential,approver_authority,recovery_id,evidence_ref,state
 FROM ref_grant_approval WHERE id=?`, id).Scan(&r.ID, &r.TargetID, &r.ExpectedGrant, &r.ExpectedCredential, &r.Enabled, &r.Caps, &r.Scope,
		&r.From, &r.Until, &r.ApproverID, &r.ApproverPerson, &r.ApproverGrant, &r.ApproverCredential, &r.AuthorityVersion, &r.RecoveryID, &r.Evidence, &r.State)
	if errors.Is(e, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, e
}

// ApplyGrant rechecks the approver's current source qualification BEFORE the
// short write, then rechecks local versions and executor permissions inside it.
func (a *StaffAccess) ApplyGrant(ctx context.Context, token string, proof ident.Proof, key, reason, approvalID string) (Outcome, error) {
	if !validID(approvalID) || proof.Realm() != ident.Staff {
		return Outcome{}, ErrInvalid
	}
	command := adminCommand(proof, "staff.grant.apply", key, reason, approvalID)
	if !command.valid() {
		return Outcome{}, ErrInvalid
	}
	before, approver, agencies, replay, e := a.readGrantExecution(ctx, token, proof, command, approvalID)
	if e != nil {
		return Outcome{}, e
	}
	if replay != nil {
		return *replay, nil
	}
	deadline, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	qualified, e := a.authority.Qualify(deadline, approver.Subject)
	if errors.Is(e, ident.ErrForbidden) || errors.Is(e, ident.ErrUnauthenticated) {
		return Outcome{}, ident.ErrForbidden
	}
	if e != nil || deadline.Err() != nil {
		return Outcome{}, ident.ErrAuthorityUnavailable
	}
	checked := a.now()
	if qualified.Subject != approver.Subject || !qualified.Enabled || qualified.Role < 100 || qualified.AuthVersion != before.AuthorityVersion {
		return Outcome{}, ident.ErrForbidden
	}
	check := func(c *sql.Conn) error {
		row, e := checkStaffProof(ctx, c, token, proof, ident.Grant, a.now())
		if e != nil {
			return e
		}
		target, e := readStaff(ctx, c, before.TargetID)
		if e != nil {
			return e
		}
		current, e := readStaff(ctx, c, before.ApproverID)
		if e != nil {
			return e
		}
		r, e := ReadRecovery(ctx, c)
		if e != nil {
			return e
		}
		now := a.now()
		if now.Before(checked) || now.Sub(checked) >= time.Second || current != approver || !current.Enabled || current.Caps&ident.Approve == 0 ||
			current.Grant != before.ApproverGrant || current.Credential != before.ApproverCredential || current.PersonID != before.ApproverPerson ||
			now.Unix() < current.ValidFrom || now.Unix() >= current.ValidUntil || now.Unix() >= before.Until || r.Incarnation != before.RecoveryID ||
			row.PersonID == current.PersonID || row.PersonID == target.PersonID {
			return ident.ErrForbidden
		}
		if e = containsAgencies(ctx, c, current.Scope, agencies); e != nil {
			return e
		}
		if e = containsScope(ctx, c, row.ScopeRef, target.Scope); e != nil {
			return e
		}
		return containsAgencies(ctx, c, row.ScopeRef, agencies)
	}
	return a.s.executeChecked(ctx, command, false, check, func(c *sql.Conn) (string, error) {
		approval, e := readGrantApproval(ctx, c, approvalID)
		if e != nil {
			return "", e
		}
		if approval != before || approval.State != "approved" {
			return "", ErrConflict
		}
		p, e := readStaff(ctx, c, approval.TargetID)
		if e != nil {
			return "", e
		}
		if p.Grant != approval.ExpectedGrant || p.Credential != approval.ExpectedCredential || p.Grant == math.MaxInt64 || p.Credential == math.MaxInt64 {
			return "", ErrConflict
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_grant_rev VALUES(?,?,?,?,?,?)", p.ID, p.Grant+1, int64(approval.Caps), approval.Scope, proof.Principal(), reason); e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_grant_validity VALUES(?,?,?,?,?,?,?)", p.ID, p.Grant+1, approval.Scope, approval.From, approval.Until, approval.ID, approval.ApproverPerson); e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_staff SET enabled=?,grant_revision=grant_revision+1,credential_revision=credential_revision+1 WHERE id=?", approval.Enabled, p.ID); e != nil {
			return "", e
		}
		_, e = c.ExecContext(ctx, "UPDATE ref_grant_approval SET state='used' WHERE id=?", approval.ID)
		return p.ID, e
	})
}

// readGrantExecution authorizes the caller, then finds the approval, its
// approver and agencies, or a replay.
func (a *StaffAccess) readGrantExecution(ctx context.Context, token string, proof ident.Proof, command Command, approvalID string) (grantApproval, staffState, []string, *Outcome, error) {
	var before grantApproval
	var approver staffState
	var agencies []string
	var replay *Outcome
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		var e error
		current, e := ReadIdentitySession(ctx, tx, ident.Digest(token))
		if e != nil {
			return e
		}
		if e = proof.Check(current, ident.Grant, a.now()); e != nil {
			return e
		}
		before, e = readGrantApproval(ctx, tx, approvalID)
		if e != nil {
			return e
		}
		target, e := readStaff(ctx, tx, before.TargetID)
		if e != nil {
			return e
		}
		if current.PersonID == target.PersonID || current.PersonID == before.ApproverPerson {
			return ident.ErrForbidden
		}
		if e = containsScope(ctx, tx, current.ScopeRef, target.Scope); e != nil {
			return e
		}
		if e = containsScope(ctx, tx, current.ScopeRef, before.Scope); e != nil {
			return e
		}
		var previousDigest, resource string
		e = tx.QueryRowContext(ctx, "SELECT request_digest,result_ref FROM ref_dedup WHERE actor=? AND action=? AND key=?", command.Actor, command.Action, command.Key).Scan(&previousDigest, &resource)
		if e == nil {
			if previousDigest != command.fingerprint() {
				return ErrConflict
			}
			replay = &Outcome{Resource: resource, Replayed: true}
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		approver, e = readStaff(ctx, tx, before.ApproverID)
		if e != nil {
			return e
		}
		rows, e := tx.QueryContext(ctx, "SELECT agency_id FROM ref_scope_agency WHERE scope_ref=? ORDER BY agency_id", before.Scope)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if e = rows.Scan(&id); e != nil {
				return e
			}
			agencies = append(agencies, id)
		}
		return rows.Err()
	})
	return before, approver, agencies, replay, e
}

// RevokeApproval cannot alter an already used approval or resurrect a revocation.
func (a *StaffAccess) RevokeApproval(ctx context.Context, token string, proof ident.Proof, key, reason, id string) (Outcome, error) {
	if !validID(id) {
		return Outcome{}, ErrInvalid
	}
	check := func(c *sql.Conn) error {
		row, e := checkStaffProof(ctx, c, token, proof, ident.Approve, a.now())
		if e != nil {
			return e
		}
		approval, e := readGrantApproval(ctx, c, id)
		if e != nil {
			return e
		}
		if row.PersonID != approval.ApproverPerson {
			return ident.ErrForbidden
		}
		return nil
	}
	return a.s.executeChecked(ctx, adminCommand(proof, "staff.grant.revoke", key, reason, id), false, check, func(c *sql.Conn) (string, error) {
		result, e := c.ExecContext(ctx, "UPDATE ref_grant_approval SET state='revoked' WHERE id=? AND state='approved'", id)
		if e != nil {
			return "", e
		}
		n, e := result.RowsAffected()
		if e == nil && n != 1 {
			e = ErrConflict
		}
		return id, e
	})
}
