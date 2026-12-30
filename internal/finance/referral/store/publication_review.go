//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

// PublicationReview is internal review metadata; Plan never goes to the portal.
type PublicationReview struct {
	ID, AgencyID, OrganizationID, PrincipalID, Month, Purpose, Actor, PersonID, Digest, EvidenceRef string
	BaseRevision                                                                                    int64
	Plan                                                                                            publicationPlan
	Actions                                                                                         ident.Capability
	ViewerPerson                                                                                    string
	CurrentRevision                                                                                 int64
	// Display context is read after authorization, never added to the frozen
	// plan/hash or sent to the partner portal.
	AgencyName, RecipientLogin string
	ContextValid               bool
}

func (a *ContractTerms) publicationReview(ctx context.Context, q queryer, id string) (PublicationReview, error) {
	var r PublicationReview
	var raw string
	e := q.QueryRowContext(ctx, "SELECT id,agency_id,org_id,principal_id,month,purpose,actor,person_id,base_revision,payload,digest,evidence_ref FROM ref_publication_review WHERE id=?", id).Scan(&r.ID, &r.AgencyID, &r.OrganizationID, &r.PrincipalID, &r.Month, &r.Purpose, &r.Actor, &r.PersonID, &r.BaseRevision, &raw, &r.Digest, &r.EvidenceRef)
	if errors.Is(e, sql.ErrNoRows) {
		e = ErrNotFound
	}
	if e != nil {
		return r, e
	}
	if json.Unmarshal([]byte(raw), &r.Plan) != nil || r.Plan.hash() != r.Digest || r.Plan.Agency != r.AgencyID || r.Plan.Org != r.OrganizationID || r.Plan.Principal.ID != r.PrincipalID || r.Plan.Public.Month != r.Month || r.Plan.Purpose != r.Purpose {
		return r, ErrSchema
	}
	if r.Purpose == "daily" {
		var snapshot string
		if r.Plan.Daily == nil {
			return r, ErrSchema
		}
		if e = q.QueryRowContext(ctx, "SELECT snapshot_id FROM ref_publication_daily WHERE review_id=?", id).Scan(&snapshot); e != nil {
			return r, e
		}
		if snapshot != r.Plan.Daily.SnapshotID {
			return r, ErrSchema
		}
	} else if r.Plan.Daily != nil {
		return r, ErrSchema
	}
	return r, nil
}
func (a *ContractTerms) publicationStaff(ctx context.Context, q queryer, token string, p ident.Proof, need ident.Capability, r PublicationReview) (ident.Session, error) {
	row, e := a.check(ctx, q, token, p, need, r.AgencyID, true)
	if e != nil {
		return row, e
	}
	e = a.organizationContext(ctx, q, row, r.OrganizationID, r.AgencyID)
	return row, e
}
func publicationHead(ctx context.Context, q queryer, agency, month, purpose string) (string, int64, error) {
	var id string
	var revision int64
	e := q.QueryRowContext(ctx, "SELECT edition_id,revision FROM ref_edition_live WHERE agency_id=? AND month=? AND purpose=?", agency, month, purpose).Scan(&id, &revision)
	if errors.Is(e, sql.ErrNoRows) {
		e = nil
	}
	return id, revision, e
}

// CreatePublicationReview freezes the exact preview and explicit consent claim
// for independent verification. A source reference is supplied by composition.
func (a *ContractTerms) CreatePublicationReview(ctx context.Context, token string, p ident.Proof, in PublicationRequest, batch string, sourceUntil int64, preview string) (Outcome, error) {
	plan, e := a.publicationPlan(ctx, token, p, in, batch, sourceUntil)
	if e != nil {
		return Outcome{}, e
	}
	if !validDigest(preview) || preview != plan.hash() {
		return Outcome{}, ErrConflict
	}
	raw, _ := json.Marshal(plan)
	r := PublicationReview{AgencyID: in.AgencyID, OrganizationID: in.OrganizationID}
	return a.s.executeChecked(ctx, adminCommand(p, "publication.review", in.Key, in.Reason, struct {
		Input   PublicationRequest
		Preview string
	}{in, preview}), false, func(c *sql.Conn) error { _, e := a.publicationStaff(ctx, c, token, p, ident.Prepare, r); return e }, func(c *sql.Conn) (string, error) {
		if e := a.checkPublication(ctx, c, plan); e != nil {
			return "", e
		}
		_, base, e := publicationHead(ctx, c, in.AgencyID, plan.Public.Month, in.Purpose)
		if e != nil {
			return "", e
		}
		if base != in.ExpectedRevision {
			return "", ErrConflict
		}
		id, e := newID()
		if e != nil {
			return "", e
		}
		var monthlyBatch any = batch
		if plan.Daily != nil {
			monthlyBatch = nil
		}
		_, e = c.ExecContext(ctx, "INSERT INTO ref_publication_review VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", id, in.AgencyID, in.OrganizationID, in.PrincipalID, monthlyBatch, plan.Public.Month, in.Purpose, p.Principal(), p.Person(), in.ExpectedRevision, string(raw), preview, in.ConsentRef, a.s.now().Unix())
		if e == nil && plan.Estimate != nil {
			_, e = c.ExecContext(ctx, "INSERT INTO ref_publication_estimate VALUES(?,?)", id, plan.Estimate.TrialID)
		}
		if e == nil && plan.Daily != nil {
			_, e = c.ExecContext(ctx, "INSERT INTO ref_publication_daily VALUES(?,?)", id, plan.Daily.SnapshotID)
		}
		return id, e
	})
}

// ReadPublicationReview returns a scoped external preview plus internal status.
func (a *ContractTerms) ReadPublicationReview(ctx context.Context, token string, p ident.Proof, id string) (PublicationReview, []string, error) {
	var r PublicationReview
	states := []string{}
	if !validID(id) {
		return r, nil, ErrInvalid
	}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		var e error
		r, e = a.publicationReview(ctx, tx, id)
		if e != nil {
			return e
		}
		current, err := a.publicationStaff(ctx, tx, token, p, ident.Read, r)
		if err != nil {
			return err
		}
		r.ViewerPerson = current.PersonID
		r.Actions = current.Capabilities & (ident.Prepare | ident.Review | ident.Approve | ident.Publish)
		e = tx.QueryRowContext(ctx, "SELECT a.name,p.login_norm FROM ref_agency a JOIN ref_principal p ON p.agency_id=a.id WHERE a.id=? AND p.id=?", r.AgencyID, r.PrincipalID).Scan(&r.AgencyName, &r.RecipientLogin)
		if e != nil {
			return e
		}
		e = a.checkPublication(ctx, tx, r.Plan)
		r.ContextValid = e == nil
		if e != nil && !errors.Is(e, ErrConflict) && !errors.Is(e, ErrNotFound) {
			return e
		}
		_, r.CurrentRevision, e = publicationHead(ctx, tx, r.AgencyID, r.Month, r.Purpose)
		if e != nil {
			return e
		}
		rows, e := tx.QueryContext(ctx, "SELECT kind FROM ref_publication_decision WHERE review_id=? ORDER BY kind", id)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var state string
			if e = rows.Scan(&state); e != nil {
				return e
			}
			states = append(states, state)
		}
		return rows.Err()
	})
	return r, states, e
}

// DecidePublication separates author, verification and approval. Evidence is an
// explicit synthetic claim, never an automatic assertion about a real customer.
func (a *ContractTerms) DecidePublication(ctx context.Context, token string, p ident.Proof, key, reason, id, kind, evidence string) (Outcome, error) {
	need := ident.Approve
	if kind == "verify" {
		need = ident.Review
	}
	if !validID(id) || !validText(evidence, 160) || (kind != "verify" && kind != "approve" && kind != "reject") {
		return Outcome{}, ErrInvalid
	}
	in := struct{ ID, Kind, Evidence string }{id, kind, evidence}
	return a.s.executeChecked(ctx, adminCommand(p, "publication."+kind, key, reason, in), false, func(c *sql.Conn) error {
		r, e := a.publicationReview(ctx, c, id)
		if e != nil {
			return e
		}
		if _, e = a.publicationStaff(ctx, c, token, p, need, r); e != nil {
			return e
		}
		if p.Person() == r.PersonID {
			return ident.ErrForbidden
		}
		return nil
	}, func(c *sql.Conn) (string, error) {
		r, e := a.publicationReview(ctx, c, id)
		if e != nil {
			return "", e
		}
		var n int
		if e = c.QueryRowContext(ctx, "SELECT (SELECT count(*) FROM ref_publication_decision WHERE review_id=? AND kind IN ('reject',?))+(SELECT count(*) FROM ref_publication_adoption WHERE review_id=?)", id, kind, id).Scan(&n); e != nil {
			return "", e
		}
		if n != 0 {
			return "", ErrConflict
		}
		if kind != "reject" {
			if e = a.checkPublication(ctx, c, r.Plan); e != nil {
				return "", e
			}
			_, rev, e := publicationHead(ctx, c, r.AgencyID, r.Month, r.Purpose)
			if e != nil {
				return "", e
			}
			if rev != r.BaseRevision {
				return "", ErrConflict
			}
		}
		if kind == "approve" {
			if e = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_publication_decision WHERE review_id=? AND kind='verify'", id).Scan(&n); e != nil {
				return "", e
			}
			if n != 1 {
				return "", ErrConflict
			}
		}
		current, e := ReadIdentitySession(ctx, c, ident.Digest(token))
		if e != nil {
			return "", e
		}
		recovery, e := activeRecovery(ctx, c)
		if e != nil {
			return "", e
		}
		_, e = c.ExecContext(ctx, "INSERT INTO ref_publication_decision VALUES(?,?,?,?,?,?,?,?,?)", id, kind, current.PrincipalID, current.PersonID, current.GrantRevision, current.CredentialRevision, current.IssuedAuthorityVersion, recovery.Incarnation, evidence)
		return id, e
	})
}

type publicationApproval struct {
	TermApproval
	Kind  string
	Staff staffState
}

func (a *ContractTerms) qualifyPublication(ctx context.Context, r PublicationReview) ([]publicationApproval, time.Time, error) {
	approvals := []publicationApproval{}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		for _, kind := range []string{"verify", "approve"} {
			app := publicationApproval{Kind: kind}
			e := tx.QueryRowContext(ctx, "SELECT staff_id,person_id,grant_revision,credential_revision,authority_version,recovery_id,evidence_ref FROM ref_publication_decision WHERE review_id=? AND kind=?", r.ID, kind).Scan(&app.ApproverID, &app.PersonID, &app.Grant, &app.Credential, &app.AuthorityVersion, &app.RecoveryID, &app.EvidenceRef)
			if errors.Is(e, sql.ErrNoRows) {
				return ErrConflict
			}
			if e != nil {
				return e
			}
			app.Staff, e = readStaff(ctx, tx, app.ApproverID)
			if e != nil {
				return e
			}
			approvals = append(approvals, app)
		}
		return nil
	})
	if e != nil {
		return nil, time.Time{}, e
	}
	checked := a.now()
	deadline, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	for _, app := range approvals {
		q, e := a.authority.Qualify(deadline, app.Staff.Subject)
		if errors.Is(e, ident.ErrForbidden) || errors.Is(e, ident.ErrUnauthenticated) {
			return nil, checked, ident.ErrForbidden
		}
		if e != nil || deadline.Err() != nil {
			return nil, checked, ident.ErrAuthorityUnavailable
		}
		if q.Subject != app.Staff.Subject || !q.Enabled || q.Role < 100 || q.AuthVersion != app.AuthorityVersion {
			return nil, checked, ident.ErrForbidden
		}
	}
	return approvals, checked, nil
}
func (a *ContractTerms) checkPublicationApprovals(ctx context.Context, q queryer, r PublicationReview, apps []publicationApproval, checked time.Time) error {
	now := a.now()
	if now.Before(checked) || now.Sub(checked) >= time.Second {
		return ident.ErrForbidden
	}
	recovery, e := activeRecovery(ctx, q)
	if e != nil {
		return e
	}
	var n int
	if e = q.QueryRowContext(ctx, "SELECT count(*) FROM ref_publication_decision WHERE review_id=? AND kind='reject'", r.ID).Scan(&n); e != nil {
		return e
	}
	if n != 0 {
		return ErrConflict
	}
	for _, app := range apps {
		st, e := readStaff(ctx, q, app.ApproverID)
		if e != nil {
			return e
		}
		need := ident.Approve
		if app.Kind == "verify" {
			need = ident.Review
		}
		if st != app.Staff || !st.Enabled || st.PersonID != app.PersonID || st.PersonID == r.PersonID || st.Grant != app.Grant || st.Credential != app.Credential || st.Caps&need == 0 || now.Unix() < st.ValidFrom || now.Unix() >= st.ValidUntil || app.RecoveryID != recovery.Incarnation {
			return ident.ErrForbidden
		}
		if e = containsAgencies(ctx, q, st.Scope, []string{r.AgencyID}); e != nil {
			return e
		}
	}
	return nil
}
