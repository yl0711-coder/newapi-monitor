package store

import (
	"context"
	"database/sql"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

// SetupMandateSummary exposes only the caller's valid commissioning grants.
type SetupMandateSummary struct {
	ID, SiteID, SourceEpoch string
	ValidFrom, ValidUntil   int64
	MaxCases                int
	Actions                 ident.Capability
}

func (s *Store) SetupMandates(ctx context.Context, token string, p ident.Proof, after string, limit int) (DirectoryPage[SetupMandateSummary], error) {
	out := DirectoryPage[SetupMandateSummary]{Items: []SetupMandateSummary{}}
	if !directoryLimit(after, limit) {
		return out, ErrInvalid
	}
	e := s.Read(ctx, func(tx *sql.Tx) error {
		row, e := directorySession(ctx, tx, token, p, ident.Read)
		if e != nil {
			return e
		}
		r, e := activeRecovery(ctx, tx)
		if e != nil {
			return e
		}
		now := time.Now().Unix()
		rows, e := tx.QueryContext(ctx, `SELECT m.id,m.site_id,m.source_epoch,m.valid_from,m.valid_until,m.max_cases,u.actions
 FROM ref_setup_mandate m JOIN ref_setup_member u ON u.mandate_id=m.id JOIN ref_setup_seal seal ON seal.mandate_id=m.id
 WHERE m.id>? AND u.staff_id=? AND u.person_id=? AND m.site_id=? AND m.source_epoch=? AND m.recovery_id=? AND m.state='active' AND m.valid_from<=? AND m.valid_until>?
 ORDER BY m.id LIMIT ?`, after, row.PrincipalID, row.PersonID, row.Subject.SiteID, row.Subject.SourceEpoch, r.Incarnation, now, now, limit+1)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var m SetupMandateSummary
			if e = rows.Scan(&m.ID, &m.SiteID, &m.SourceEpoch, &m.ValidFrom, &m.ValidUntil, &m.MaxCases, &m.Actions); e != nil {
				return e
			}
			m.Actions &= row.Capabilities
			out.Items = append(out.Items, m)
		}
		if e = rows.Err(); e != nil {
			return e
		}
		if len(out.Items) > limit {
			out.Items = out.Items[:limit]
			out.Next = out.Items[limit-1].ID
		}
		return nil
	})
	if e != nil {
		return DirectoryPage[SetupMandateSummary]{}, e
	}
	return out, nil
}
func setupRead(ctx context.Context, tx *sql.Tx, token string, p ident.Proof, mandate string) (ident.Session, ident.Capability, error) {
	row, e := directorySession(ctx, tx, token, p, ident.Read)
	if e != nil {
		return row, 0, e
	}
	if _, e = checkSetupMember(ctx, tx, row, ident.Read, mandate, time.Now()); e != nil {
		return row, 0, e
	}
	var actions ident.Capability
	e = tx.QueryRowContext(ctx, "SELECT actions FROM ref_setup_member WHERE mandate_id=? AND staff_id=?", mandate, row.PrincipalID).Scan(&actions)
	return row, actions & row.Capabilities, e
}
func (s *Store) SetupCases(ctx context.Context, token string, p ident.Proof, mandate string) ([]SetupCase, error) {
	out := []SetupCase{}
	if !validID(mandate) {
		return nil, ErrInvalid
	}
	e := s.Read(ctx, func(tx *sql.Tx) error {
		row, actions, e := setupRead(ctx, tx, token, p, mandate)
		if e != nil {
			return e
		}
		rows, e := tx.QueryContext(ctx, `SELECT id,mandate_id,business_ref,name,evidence_ref,creator_id,creator_person,revision,state,COALESCE(agency_id,'') FROM ref_setup_case
 WHERE mandate_id=? AND (?<>0 OR creator_id=?) ORDER BY id LIMIT 33`, mandate, int64(actions&(ident.Approve|ident.Grant)), row.PrincipalID)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var c SetupCase
			if e = rows.Scan(&c.ID, &c.MandateID, &c.BusinessRef, &c.Name, &c.EvidenceRef, &c.CreatorID, &c.CreatorPerson, &c.Revision, &c.State, &c.AgencyID); e != nil {
				return e
			}
			out = append(out, c)
		}
		if len(out) > 32 {
			return ErrSchema
		}
		return rows.Err()
	})
	if e != nil {
		return nil, e
	}
	return out, nil
}

// SetupCaseView is bounded to one case, its approvals and named beneficiaries.
type SetupCaseView struct {
	Case      SetupCase
	Approvals []SetupApproval
	Members   []StaffSummary
	Actions   ident.Capability
}

func (s *Store) SetupCaseView(ctx context.Context, token string, p ident.Proof, id string) (SetupCaseView, error) {
	out := SetupCaseView{Approvals: []SetupApproval{}, Members: []StaffSummary{}}
	if !validID(id) {
		return out, ErrInvalid
	}
	e := s.Read(ctx, func(tx *sql.Tx) error {
		item, e := readSetupCase(ctx, tx, id)
		if e != nil {
			return e
		}
		row, actions, e := setupRead(ctx, tx, token, p, item.MandateID)
		if e != nil {
			return e
		}
		if actions&(ident.Approve|ident.Grant) == 0 && item.CreatorID != row.PrincipalID {
			return ident.ErrForbidden
		}
		out.Case = item
		out.Actions = actions
		rows, e := tx.QueryContext(ctx, `SELECT id,case_id,kind,COALESCE(target_id,''),target_grant,target_credential,case_revision,approver_id,approver_person,approver_grant,approver_credential,approver_authority,recovery_id,evidence_ref,state
 FROM ref_setup_approval WHERE case_id=? AND state IN ('approved','used') ORDER BY id LIMIT 34`, item.ID)
		if e != nil {
			return e
		}
		for rows.Next() {
			app, e := scanSetupApproval(rows)
			if e != nil {
				_ = rows.Close()
				return e
			}
			out.Approvals = append(out.Approvals, app)
		}
		if e = rows.Err(); e != nil {
			_ = rows.Close()
			return e
		}
		if e = rows.Close(); e != nil {
			return e
		}
		if len(out.Approvals) > 33 {
			return ErrSchema
		}
		if actions&ident.Approve == 0 {
			return nil
		}
		members, e := tx.QueryContext(ctx, `SELECT st.id,st.person_id,st.site_id,st.source_epoch,st.user_id,st.enabled,st.grant_revision,st.credential_revision,g.capabilities,v.valid_from,v.valid_until
 FROM ref_setup_member m JOIN ref_staff st ON st.id=m.staff_id AND st.person_id=m.person_id
 JOIN ref_grant_rev g ON g.staff_id=st.id AND g.revision=st.grant_revision JOIN ref_grant_validity v ON v.staff_id=g.staff_id AND v.revision=g.revision
 WHERE m.mandate_id=? ORDER BY st.id LIMIT 33`, item.MandateID)
		if e != nil {
			return e
		}
		defer members.Close()
		for members.Next() {
			var m StaffSummary
			if e = members.Scan(&m.ID, &m.PersonID, &m.SiteID, &m.SourceEpoch, &m.UserID, &m.Enabled, &m.GrantRevision, &m.CredentialRevision, &m.Capabilities, &m.ValidFrom, &m.ValidUntil); e != nil {
				return e
			}
			m.Agencies = []string{}
			out.Members = append(out.Members, m)
		}
		if len(out.Members) > 32 {
			return ErrSchema
		}
		return members.Err()
	})
	if e != nil {
		return SetupCaseView{}, e
	}
	return out, nil
}
