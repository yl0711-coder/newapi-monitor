package store

import (
	"context"
	"database/sql"
	"errors"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

// StaffSummary is internal authorization metadata, never a portal projection.
// The source identity is immutable; display names are not authorization keys.
type StaffSummary struct {
	ID, PersonID, SiteID, SourceEpoch         string
	UserID, GrantRevision, CredentialRevision int64
	Enabled                                   bool
	Capabilities                              ident.Capability
	ValidFrom, ValidUntil                     int64
	Agencies                                  []string
}

func staffAdminNeed(need ident.Capability) bool { return need == ident.Approve || need == ident.Grant }

// StaffDirectory exposes only same-source, nonempty scopes fully contained by
// the caller's scope. Empty scopes do not turn into a global staff directory.
// Enrolling new/legacy unapproved staff is a separate, explicit workflow.
func (s *Store) StaffDirectory(ctx context.Context, token string, proof ident.Proof, need ident.Capability, after string, limit int) (DirectoryPage[StaffSummary], error) {
	out := DirectoryPage[StaffSummary]{Items: []StaffSummary{}}
	if !staffAdminNeed(need) || !directoryLimit(after, limit) {
		return out, ErrInvalid
	}
	e := s.Read(ctx, func(tx *sql.Tx) error {
		current, e := directorySession(ctx, tx, token, proof, need)
		if e != nil {
			return e
		}
		rows, e := tx.QueryContext(ctx, `SELECT st.id,st.person_id,st.site_id,st.source_epoch,st.user_id,st.enabled,st.grant_revision,st.credential_revision,g.capabilities,v.valid_from,v.valid_until
 FROM ref_staff st JOIN ref_grant_rev g ON g.staff_id=st.id AND g.revision=st.grant_revision
 JOIN ref_grant_validity v ON v.staff_id=g.staff_id AND v.revision=g.revision AND v.scope_ref=g.scope_ref
 JOIN ref_scope sc ON sc.id=g.scope_ref AND sc.sealed=1
 WHERE st.id>? AND st.site_id=? AND st.source_epoch=?
 AND EXISTS(SELECT 1 FROM ref_scope_agency a WHERE a.scope_ref=g.scope_ref)
 AND NOT EXISTS(SELECT 1 FROM ref_scope_agency a WHERE a.scope_ref=g.scope_ref
 AND NOT EXISTS(SELECT 1 FROM ref_scope_agency mine WHERE mine.scope_ref=? AND mine.agency_id=a.agency_id))
 ORDER BY st.id LIMIT ?`, after, current.Subject.SiteID, current.Subject.SourceEpoch, current.ScopeRef, limit+1)
		if e != nil {
			return e
		}
		for rows.Next() {
			var p StaffSummary
			if e = rows.Scan(&p.ID, &p.PersonID, &p.SiteID, &p.SourceEpoch, &p.UserID, &p.Enabled, &p.GrantRevision, &p.CredentialRevision, &p.Capabilities, &p.ValidFrom, &p.ValidUntil); e != nil {
				_ = rows.Close()
				return e
			}
			p.Agencies = []string{}
			out.Items = append(out.Items, p)
		}
		if e = rows.Err(); e != nil {
			_ = rows.Close()
			return e
		}
		if e = rows.Close(); e != nil {
			return e
		}
		if len(out.Items) > limit {
			out.Items = out.Items[:limit]
			out.Next = out.Items[limit-1].ID
		}
		if len(out.Items) == 0 {
			return nil
		}
		// One bounded page join instead of a query for each employee.
		args := make([]any, 0, len(out.Items))
		marks := ""
		positions := map[string]int{}
		for i, p := range out.Items {
			if i > 0 {
				marks += ","
			}
			marks += "?"
			args = append(args, p.ID)
			positions[p.ID] = i
		}
		ranges, e := tx.QueryContext(ctx, `SELECT st.id,a.agency_id FROM ref_staff st
 JOIN ref_grant_rev g ON g.staff_id=st.id AND g.revision=st.grant_revision
 JOIN ref_scope_agency a ON a.scope_ref=g.scope_ref WHERE st.id IN (`+marks+`) ORDER BY st.id,a.agency_id`, args...)
		if e != nil {
			return e
		}
		defer ranges.Close()
		for ranges.Next() {
			var id, agency string
			if e = ranges.Scan(&id, &agency); e != nil {
				return e
			}
			i, ok := positions[id]
			if !ok || len(out.Items[i].Agencies) >= 256 {
				return ErrInvalid
			}
			out.Items[i].Agencies = append(out.Items[i].Agencies, agency)
		}
		return ranges.Err()
	})
	if e != nil {
		return DirectoryPage[StaffSummary]{}, e
	}
	return out, nil
}

// GrantDetails is the exact immutable approval, not a request to apply it.
type GrantDetails struct {
	ID, TargetID, ApproverID, ApproverPerson, State, Evidence string
	ExpectedGrant, ExpectedCredential, From, Until            int64
	Enabled                                                   bool
	Capabilities                                              ident.Capability
	Agencies                                                  []string
}

func (s *Store) GrantDetails(ctx context.Context, token string, proof ident.Proof, need ident.Capability, id string) (GrantDetails, error) {
	var out GrantDetails
	if !staffAdminNeed(need) || !validID(id) {
		return out, ErrInvalid
	}
	e := s.Read(ctx, func(tx *sql.Tx) error {
		row, e := directorySession(ctx, tx, token, proof, need)
		if e != nil {
			return e
		}
		a, e := readGrantApproval(ctx, tx, id)
		if e != nil {
			return e
		}
		p, e := readStaff(ctx, tx, a.TargetID)
		if e != nil {
			return e
		}
		if row.Subject.SiteID != p.Subject.SiteID || row.Subject.SourceEpoch != p.Subject.SourceEpoch {
			return ErrNotFound
		}
		if e = containsScope(ctx, tx, row.ScopeRef, p.Scope); e != nil {
			if errors.Is(e, ident.ErrForbidden) {
				return ErrNotFound
			}
			return e
		}
		if e = containsScope(ctx, tx, row.ScopeRef, a.Scope); e != nil {
			if errors.Is(e, ident.ErrForbidden) {
				return ErrNotFound
			}
			return e
		}
		// Approvers may read only their own approvals. Executors still need the
		// full old/new scopes; the write independently rechecks all permissions.
		if need == ident.Approve && a.ApproverPerson != row.PersonID {
			return ErrNotFound
		}
		out = GrantDetails{ID: a.ID, TargetID: a.TargetID, ApproverID: a.ApproverID, ApproverPerson: a.ApproverPerson, State: a.State, Evidence: a.Evidence,
			ExpectedGrant: a.ExpectedGrant, ExpectedCredential: a.ExpectedCredential, From: a.From, Until: a.Until, Enabled: a.Enabled, Capabilities: a.Caps, Agencies: []string{}}
		ranges, e := tx.QueryContext(ctx, "SELECT agency_id FROM ref_scope_agency WHERE scope_ref=? ORDER BY agency_id", a.Scope)
		if e != nil {
			return e
		}
		defer ranges.Close()
		for ranges.Next() {
			var agency string
			if e = ranges.Scan(&agency); e != nil {
				return e
			}
			if len(out.Agencies) >= 256 {
				return ErrInvalid
			}
			out.Agencies = append(out.Agencies, agency)
		}
		return ranges.Err()
	})
	if e != nil {
		return GrantDetails{}, e
	}
	return out, nil
}

// CheckStaffTarget is also used before constructing a command; the target's
// source identity and natural person cannot change under a directory read.
func (s *Store) CheckStaffTarget(ctx context.Context, token string, proof ident.Proof, need ident.Capability, id string) error {
	if !staffAdminNeed(need) || !validID(id) {
		return ErrInvalid
	}
	return s.Read(ctx, func(tx *sql.Tx) error {
		row, e := directorySession(ctx, tx, token, proof, need)
		if e != nil {
			return e
		}
		p, e := readStaff(ctx, tx, id)
		if e != nil {
			return e
		}
		if p.Subject.SiteID != row.Subject.SiteID || p.Subject.SourceEpoch != row.Subject.SourceEpoch {
			return ErrNotFound
		}
		e = containsScope(ctx, tx, row.ScopeRef, p.Scope)
		if errors.Is(e, ident.ErrForbidden) {
			return ErrNotFound
		}
		return e
	})
}
