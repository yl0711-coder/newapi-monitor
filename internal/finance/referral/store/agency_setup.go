package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

// SetupCase is an immutable proposal with monotonic workflow state.
type SetupCase struct {
	ID, MandateID, BusinessRef, Name, EvidenceRef, CreatorID, CreatorPerson, State, AgencyID string
	Revision                                                                                 int64
}

func readSetupCase(ctx context.Context, q queryer, id string) (SetupCase, error) {
	var c SetupCase
	e := q.QueryRowContext(ctx, "SELECT id,mandate_id,business_ref,name,evidence_ref,creator_id,creator_person,revision,state,COALESCE(agency_id,'') FROM ref_setup_case WHERE id=?", id).Scan(&c.ID, &c.MandateID, &c.BusinessRef, &c.Name, &c.EvidenceRef, &c.CreatorID, &c.CreatorPerson, &c.Revision, &c.State, &c.AgencyID)
	if errors.Is(e, sql.ErrNoRows) {
		e = ErrNotFound
	}
	return c, e
}

type SetupProposal struct{ Key, Reason, MandateID, BusinessRef, Name, EvidenceRef string }

func (a *AgencySetup) Propose(ctx context.Context, token string, p ident.Proof, in SetupProposal) (Outcome, error) {
	if !validID(in.MandateID) || !validText(in.BusinessRef, 128) || !validText(in.Name, 128) || !validText(in.EvidenceRef, 160) {
		return Outcome{}, ErrInvalid
	}
	return a.s.executeChecked(ctx, adminCommand(p, "setup.propose", in.Key, in.Reason, in), false, func(c *sql.Conn) error {
		_, _, e := a.check(ctx, c, token, p, ident.Manage, in.MandateID)
		return e
	}, func(c *sql.Conn) (string, error) {
		m, e := readSetupMandate(ctx, c, in.MandateID)
		if e != nil {
			return "", e
		}
		var n int
		if e = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_setup_case WHERE mandate_id=?", in.MandateID).Scan(&n); e != nil {
			return "", e
		}
		if n >= m.Max {
			return "", ErrConflict
		}
		row, e := ReadIdentitySession(ctx, c, ident.Digest(token))
		if e != nil {
			return "", e
		}
		id, e := newID()
		if e != nil {
			return "", e
		}
		_, e = c.ExecContext(ctx, `INSERT INTO ref_setup_case VALUES(?,?,?,?,?,?,?,1,'proposed',NULL)`, id, in.MandateID, in.BusinessRef, in.Name, in.EvidenceRef, row.PrincipalID, row.PersonID)
		return id, e
	})
}

// SetupApproval records either the exact agency proposal or one additive
// first scope. It cannot change the beneficiary's capabilities or term.
type SetupApproval struct {
	ID, CaseID, Kind, TargetID, ApproverID, ApproverPerson, RecoveryID, EvidenceRef, State            string
	TargetGrant, TargetCredential, CaseRevision, ApproverGrant, ApproverCredential, ApproverAuthority int64
}

func readSetupApproval(ctx context.Context, q queryer, id string) (SetupApproval, error) {
	return scanSetupApproval(q.QueryRowContext(ctx, `SELECT id,case_id,kind,COALESCE(target_id,''),target_grant,target_credential,case_revision,approver_id,approver_person,approver_grant,approver_credential,approver_authority,recovery_id,evidence_ref,state FROM ref_setup_approval WHERE id=?`, id))
}
func scanSetupApproval(row interface{ Scan(...any) error }) (SetupApproval, error) {
	var a SetupApproval
	e := row.Scan(&a.ID, &a.CaseID, &a.Kind, &a.TargetID, &a.TargetGrant, &a.TargetCredential, &a.CaseRevision, &a.ApproverID, &a.ApproverPerson, &a.ApproverGrant, &a.ApproverCredential, &a.ApproverAuthority, &a.RecoveryID, &a.EvidenceRef, &a.State)
	if errors.Is(e, sql.ErrNoRows) {
		e = ErrNotFound
	}
	return a, e
}

type SetupApprovalRequest struct {
	Key, Reason, CaseID, TargetID, EvidenceRef      string
	ExpectedCase, ExpectedGrant, ExpectedCredential int64
}

func (a *AgencySetup) Approve(ctx context.Context, token string, p ident.Proof, in SetupApprovalRequest) (Outcome, error) {
	if !validID(in.CaseID) || !validText(in.EvidenceRef, 160) || in.ExpectedCase < 1 || in.ExpectedCase == math.MaxInt64 {
		return Outcome{}, ErrInvalid
	}
	kind := "agency"
	if in.TargetID != "" {
		kind = "scope"
		if !validID(in.TargetID) || in.ExpectedGrant < 1 || in.ExpectedCredential < 1 || in.ExpectedGrant == math.MaxInt64 || in.ExpectedCredential == math.MaxInt64 {
			return Outcome{}, ErrInvalid
		}
	} else if in.ExpectedGrant != 0 || in.ExpectedCredential != 0 {
		return Outcome{}, ErrInvalid
	}
	check := func(c *sql.Conn) error {
		item, e := readSetupCase(ctx, c, in.CaseID)
		if e != nil {
			return e
		}
		row, m, e := a.check(ctx, c, token, p, ident.Approve, item.MandateID)
		if e != nil {
			return e
		}
		if kind == "agency" {
			if item.CreatorPerson == row.PersonID {
				return ident.ErrForbidden
			}
		} else {
			target, e := a.scopeTarget(ctx, c, m, item, in.TargetID)
			if e != nil {
				return e
			}
			if target.PersonID == row.PersonID {
				return ident.ErrForbidden
			}
		}
		return nil
	}
	return a.s.executeChecked(ctx, adminCommand(p, "setup.approve", in.Key, in.Reason, in), false, check, func(c *sql.Conn) (string, error) {
		item, e := readSetupCase(ctx, c, in.CaseID)
		if e != nil {
			return "", e
		}
		if item.Revision != in.ExpectedCase {
			return "", ErrConflict
		}
		if kind == "agency" && item.State != "proposed" || kind == "scope" && item.State != "created" {
			return "", ErrConflict
		}
		var target any
		if kind == "scope" {
			st, e := readStaff(ctx, c, in.TargetID)
			if e != nil {
				return "", e
			}
			if st.Grant != in.ExpectedGrant || st.Credential != in.ExpectedCredential {
				return "", ErrConflict
			}
			target = in.TargetID
		}
		var n int
		if e = c.QueryRowContext(ctx, `SELECT count(*) FROM ref_setup_approval WHERE case_id=? AND kind=? AND COALESCE(target_id,'')=? AND state IN ('approved','used')`, in.CaseID, kind, in.TargetID).Scan(&n); e != nil {
			return "", e
		}
		if n != 0 {
			return "", ErrConflict
		}
		row, e := ReadIdentitySession(ctx, c, ident.Digest(token))
		if e != nil {
			return "", e
		}
		r, e := activeRecovery(ctx, c)
		if e != nil {
			return "", e
		}
		rev := item.Revision
		if kind == "agency" {
			rev++
			if _, e = c.ExecContext(ctx, "UPDATE ref_setup_case SET state='approved',revision=? WHERE id=?", rev, item.ID); e != nil {
				return "", e
			}
		}
		id, e := newID()
		if e != nil {
			return "", e
		}
		_, e = c.ExecContext(ctx, `INSERT INTO ref_setup_approval VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,'approved')`, id, item.ID, kind, target, in.ExpectedGrant, in.ExpectedCredential, rev, row.PrincipalID, row.PersonID, row.GrantRevision, row.CredentialRevision, row.IssuedAuthorityVersion, r.Incarnation, in.EvidenceRef)
		return id, e
	})
}

func (a *AgencySetup) scopeTarget(ctx context.Context, q queryer, m setupMandate, c SetupCase, id string) (staffState, error) {
	st, e := readStaff(ctx, q, id)
	if e != nil {
		return st, e
	}
	if c.State != "created" || c.AgencyID == "" || !st.Enabled || st.Subject.SiteID != m.Site || st.Subject.SourceEpoch != m.Epoch || a.now().Unix() < st.ValidFrom || a.now().Unix() >= st.ValidUntil || st.Grant == math.MaxInt64 || st.Credential == math.MaxInt64 {
		return st, ident.ErrForbidden
	}
	var enabled bool
	if e = q.QueryRowContext(ctx, "SELECT enabled FROM ref_agency WHERE id=?", c.AgencyID).Scan(&enabled); e != nil {
		return st, e
	}
	if !enabled {
		return st, ident.ErrForbidden
	}
	var person string
	e = q.QueryRowContext(ctx, "SELECT person_id FROM ref_setup_member WHERE mandate_id=? AND staff_id=?", m.ID, id).Scan(&person)
	if errors.Is(e, sql.ErrNoRows) {
		return st, ident.ErrForbidden
	}
	if e != nil {
		return st, e
	}
	if person != st.PersonID {
		return st, ident.ErrForbidden
	}
	var n int
	if e = q.QueryRowContext(ctx, "SELECT count(*) FROM ref_scope_agency WHERE scope_ref=? AND agency_id=?", st.Scope, c.AgencyID).Scan(&n); e != nil {
		return st, e
	}
	if n != 0 {
		return st, ErrConflict
	}
	return st, nil
}

// currentApprover checks the external authority outside the SQLite writer.
func (a *AgencySetup) currentApprover(ctx context.Context, in SetupApproval) (staffState, time.Time, error) {
	var st staffState
	e := a.s.Read(ctx, func(tx *sql.Tx) error { var e error; st, e = readStaff(ctx, tx, in.ApproverID); return e })
	if e != nil {
		return st, time.Time{}, e
	}
	deadline, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	q, e := a.authority.Qualify(deadline, st.Subject)
	if errors.Is(e, ident.ErrForbidden) || errors.Is(e, ident.ErrUnauthenticated) {
		return st, time.Time{}, ident.ErrForbidden
	}
	if e != nil || deadline.Err() != nil {
		return st, time.Time{}, ident.ErrAuthorityUnavailable
	}
	checked := a.now()
	if q.Subject != st.Subject || !q.Enabled || q.Role < 100 || q.AuthVersion != in.ApproverAuthority {
		return st, time.Time{}, ident.ErrForbidden
	}
	return st, checked, nil
}

// Execute is separate from approval; same natural people never count twice.
func (a *AgencySetup) Execute(ctx context.Context, token string, p ident.Proof, key, reason, id string) (Outcome, error) {
	if !validID(id) {
		return Outcome{}, ErrInvalid
	}
	command := adminCommand(p, "setup.execute", key, reason, id)
	if !command.valid() {
		return Outcome{}, ErrInvalid
	}
	// An authorized same-command replay does not depend on an approver who has
	// since left. It still revalidates the caller and live commissioning grant.
	before, item, replay, e := a.readExecution(ctx, token, p, command, id)
	if e != nil {
		return Outcome{}, e
	}
	if replay != nil {
		return *replay, nil
	}
	if before.State != "approved" {
		return Outcome{}, ErrConflict
	}
	approver, checked, e := a.currentApprover(ctx, before)
	if e != nil {
		return Outcome{}, e
	}
	check := func(c *sql.Conn) error {
		return a.checkExecution(ctx, c, token, p, id, before, item, approver, checked)
	}
	return a.s.executeChecked(ctx, command, false, check, func(c *sql.Conn) (string, error) {
		app, e := readSetupApproval(ctx, c, id)
		if e != nil {
			return "", e
		}
		cur, e := readSetupCase(ctx, c, app.CaseID)
		if e != nil {
			return "", e
		}
		if app.State != "approved" || cur.Revision != app.CaseRevision {
			return "", ErrConflict
		}
		var ref string
		if app.Kind == "agency" {
			ref, e = createSetupAgency(ctx, c, cur)
		} else {
			ref, e = a.grantSetupScope(ctx, c, p, reason, app, cur)
		}
		if e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_setup_approval SET state='used' WHERE id=?", app.ID); e != nil {
			return "", e
		}
		return ref, nil
	})
}

// readExecution authorizes the caller, then finds the approval or a replay.
func (a *AgencySetup) readExecution(ctx context.Context, token string, p ident.Proof, command Command, id string) (SetupApproval, SetupCase, *Outcome, error) {
	var before SetupApproval
	var item SetupCase
	var replay *Outcome
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		var e error
		before, e = readSetupApproval(ctx, tx, id)
		if e != nil {
			return e
		}
		item, e = readSetupCase(ctx, tx, before.CaseID)
		if e != nil {
			return e
		}
		row, e := directorySession(ctx, tx, token, p, ident.Grant)
		if e != nil {
			return e
		}
		if _, e = checkSetupMember(ctx, tx, row, ident.Grant, item.MandateID, a.now()); e != nil {
			return e
		}
		if row.PersonID == before.ApproverPerson {
			return ident.ErrForbidden
		}
		if before.Kind == "agency" && row.PersonID == item.CreatorPerson {
			return ident.ErrForbidden
		}
		if before.Kind == "scope" {
			st, e := readStaff(ctx, tx, before.TargetID)
			if e != nil {
				return e
			}
			if st.PersonID == row.PersonID {
				return ident.ErrForbidden
			}
		}
		var d, ref string
		e = tx.QueryRowContext(ctx, "SELECT request_digest,result_ref FROM ref_dedup WHERE actor=? AND action=? AND key=?", command.Actor, command.Action, command.Key).Scan(&d, &ref)
		if e == nil {
			if d != command.fingerprint() {
				return ErrConflict
			}
			out := Outcome{ref, true}
			replay = &out
			return nil
		}
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		return e
	})
	return before, item, replay, e
}

// checkExecution revalidates executor, approver and target inside the write.
func (a *AgencySetup) checkExecution(ctx context.Context, c *sql.Conn, token string, p ident.Proof, id string, before SetupApproval, item SetupCase, approver staffState, checked time.Time) error {
	row, m, e := a.check(ctx, c, token, p, ident.Grant, item.MandateID)
	if e != nil {
		return e
	}
	curr, e := readSetupApproval(ctx, c, id)
	if e != nil {
		return e
	}
	curr.State = before.State
	if curr != before {
		return ErrConflict
	}
	st, e := readStaff(ctx, c, before.ApproverID)
	if e != nil {
		return e
	}
	now := a.now()
	if now.Before(checked) || now.Sub(checked) >= time.Second || st != approver || !st.Enabled || st.PersonID != before.ApproverPerson || st.Grant != before.ApproverGrant || st.Credential != before.ApproverCredential || st.Caps&ident.Approve == 0 || now.Unix() < st.ValidFrom || now.Unix() >= st.ValidUntil || before.RecoveryID != m.Recovery || row.PersonID == st.PersonID {
		return ident.ErrForbidden
	}
	var person string
	var actions ident.Capability
	e = c.QueryRowContext(ctx, "SELECT person_id,actions FROM ref_setup_member WHERE mandate_id=? AND staff_id=?", m.ID, st.ID).Scan(&person, &actions)
	if errors.Is(e, sql.ErrNoRows) {
		return ident.ErrForbidden
	}
	if e != nil {
		return e
	}
	if person != st.PersonID || actions&ident.Approve == 0 {
		return ident.ErrForbidden
	}
	currentCase, e := readSetupCase(ctx, c, before.CaseID)
	if e != nil {
		return e
	}
	if before.Kind == "agency" && row.PersonID == currentCase.CreatorPerson {
		return ident.ErrForbidden
	}
	if before.Kind == "scope" {
		target, e := readStaff(ctx, c, before.TargetID)
		if e != nil {
			return e
		}
		if row.PersonID == target.PersonID || st.PersonID == target.PersonID {
			return ident.ErrForbidden
		}
	}
	return nil
}

// createSetupAgency creates one agency for an approved, unused business ref.
func createSetupAgency(ctx context.Context, c *sql.Conn, cur SetupCase) (string, error) {
	if cur.State != "approved" {
		return "", ErrConflict
	}
	m, e := readSetupMandate(ctx, c, cur.MandateID)
	if e != nil {
		return "", e
	}
	var n int
	if e = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_setup_agency WHERE site_id=? AND source_epoch=? AND business_ref=?", m.Site, m.Epoch, cur.BusinessRef).Scan(&n); e != nil {
		return "", e
	}
	if n != 0 {
		return "", ErrConflict
	}
	ref, e := newID()
	if e != nil {
		return "", e
	}
	if _, e = c.ExecContext(ctx, "INSERT INTO ref_agency VALUES(?,?,1,1)", ref, cur.Name); e != nil {
		return "", e
	}
	if _, e = c.ExecContext(ctx, "INSERT INTO ref_setup_agency VALUES(?,?,?,?,?)", ref, cur.ID, m.Site, m.Epoch, cur.BusinessRef); e != nil {
		return "", e
	}
	if _, e = c.ExecContext(ctx, "UPDATE ref_setup_case SET revision=revision+1,state='created',agency_id=? WHERE id=?", ref, cur.ID); e != nil {
		return "", e
	}
	return ref, nil
}

// grantSetupScope adds the new agency to the approved target's exact scope.
func (a *AgencySetup) grantSetupScope(ctx context.Context, c *sql.Conn, p ident.Proof, reason string, app SetupApproval, cur SetupCase) (string, error) {
	if cur.State != "created" {
		return "", ErrConflict
	}
	m, e := readSetupMandate(ctx, c, cur.MandateID)
	if e != nil {
		return "", e
	}
	st, e := a.scopeTarget(ctx, c, m, cur, app.TargetID)
	if e != nil {
		return "", e
	}
	if st.Grant != app.TargetGrant || st.Credential != app.TargetCredential {
		return "", ErrConflict
	}
	ranges, e := c.QueryContext(ctx, "SELECT agency_id FROM ref_scope_agency WHERE scope_ref=? ORDER BY agency_id", st.Scope)
	if e != nil {
		return "", e
	}
	agencies := []string{}
	for ranges.Next() {
		var agency string
		if e = ranges.Scan(&agency); e != nil {
			_ = ranges.Close()
			return "", e
		}
		agencies = append(agencies, agency)
	}
	if e = ranges.Err(); e != nil {
		_ = ranges.Close()
		return "", e
	}
	if e = ranges.Close(); e != nil {
		return "", e
	}
	agencies = append(agencies, cur.AgencyID)
	slices.Sort(agencies)
	if _, e = normalizeAgencies(agencies); e != nil {
		return "", e
	}
	scope, e := newStaffScope(ctx, c, agencies)
	if e != nil {
		return "", e
	}
	if _, e = c.ExecContext(ctx, "INSERT INTO ref_grant_rev VALUES(?,?,?,?,?,?)", st.ID, st.Grant+1, int64(st.Caps), scope, p.Principal(), reason); e != nil {
		return "", e
	}
	if _, e = c.ExecContext(ctx, "INSERT INTO ref_grant_validity VALUES(?,?,?,?,?,?,?)", st.ID, st.Grant+1, scope, st.ValidFrom, st.ValidUntil, app.ID, app.ApproverPerson); e != nil {
		return "", e
	}
	if _, e = c.ExecContext(ctx, "UPDATE ref_staff SET grant_revision=grant_revision+1,credential_revision=credential_revision+1 WHERE id=?", st.ID); e != nil {
		return "", e
	}
	return st.ID, nil
}

func (a *AgencySetup) RevokeApproval(ctx context.Context, token string, p ident.Proof, key, reason, id string) (Outcome, error) {
	if !validID(id) {
		return Outcome{}, ErrInvalid
	}
	return a.s.executeChecked(ctx, adminCommand(p, "setup.approval.revoke", key, reason, id), false, func(c *sql.Conn) error {
		ap, e := readSetupApproval(ctx, c, id)
		if e != nil {
			return e
		}
		item, e := readSetupCase(ctx, c, ap.CaseID)
		if e != nil {
			return e
		}
		row, _, e := a.check(ctx, c, token, p, ident.Approve, item.MandateID)
		if e != nil {
			return e
		}
		if row.PersonID != ap.ApproverPerson {
			return ident.ErrForbidden
		}
		return nil
	}, func(c *sql.Conn) (string, error) {
		ap, e := readSetupApproval(ctx, c, id)
		if e != nil {
			return "", e
		}
		if ap.State != "approved" {
			return "", ErrConflict
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_setup_approval SET state='revoked' WHERE id=?", id); e != nil {
			return "", e
		}
		if ap.Kind == "agency" {
			if _, e = c.ExecContext(ctx, "UPDATE ref_setup_case SET revision=revision+1,state='withdrawn' WHERE id=?", ap.CaseID); e != nil {
				return "", e
			}
		}
		return id, nil
	})
}
