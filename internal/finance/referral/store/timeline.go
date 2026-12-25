package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
	"maps"
	"math"
	"slices"
	"strings"
)

type TimelineTarget struct {
	Kind                     terms.Kind
	OrganizationID, AgencyID string
	UserID                   int64
}

func (t TimelineTarget) valid() bool {
	switch t.Kind {
	case terms.Default:
		return validID(t.AgencyID) && t.OrganizationID == "" && t.UserID == 0
	case terms.Override:
		return validID(t.AgencyID) && validID(t.OrganizationID) && t.UserID == 0
	case terms.Assignment:
		return t.AgencyID == "" && validID(t.OrganizationID) && t.UserID == 0
	case terms.Membership:
		return t.AgencyID == "" && t.OrganizationID == "" && t.UserID > 0
	}
	return false
}

type TimelineProposal struct {
	Key, Reason, EvidenceRef string
	Target                   TimelineTarget
	ExpectedRevision         int64
	DirectoryVersions        map[string]string
	Intervals                []terms.Interval
}

func (a *ContractTerms) scopeID(ctx context.Context, q queryer, t TimelineTarget) (string, error) {
	query := "SELECT id FROM ref_timeline_key WHERE kind=? AND site_id=? AND source_epoch=?"
	args := []any{string(t.Kind), a.site, a.epoch}
	switch t.Kind {
	case terms.Default:
		query += " AND agency_id=?"
		args = append(args, t.AgencyID)
	case terms.Override:
		query += " AND agency_id=? AND org_id=?"
		args = append(args, t.AgencyID, t.OrganizationID)
	case terms.Assignment:
		query += " AND org_id=?"
		args = append(args, t.OrganizationID)
	case terms.Membership:
		query += " AND user_id=?"
		args = append(args, t.UserID)
	default:
		return "", ErrInvalid
	}
	var id string
	e := q.QueryRowContext(ctx, query, args...).Scan(&id)
	if errors.Is(e, sql.ErrNoRows) {
		e = ErrNotFound
	}
	return id, e
}
func containsAgencySet(ctx context.Context, q queryer, scope string, agencies []string) error {
	if len(agencies) == 0 {
		return ident.ErrForbidden
	}
	agencies = slices.Clone(agencies)
	slices.Sort(agencies)
	agencies = slices.Compact(agencies)
	args := []any{scope}
	for _, id := range agencies {
		if !validID(id) {
			return ErrInvalid
		}
		args = append(args, id)
	}
	var n int
	e := q.QueryRowContext(ctx, `SELECT COUNT(*) FROM ref_scope_agency a JOIN ref_scope s ON s.id=a.scope_ref AND s.sealed=1 WHERE a.scope_ref=? AND a.agency_id IN (`+strings.TrimSuffix(strings.Repeat("?,", len(agencies)), ",")+")", args...).Scan(&n)
	if e != nil {
		return e
	}
	if n != len(agencies) {
		return ident.ErrForbidden
	}
	return nil
}
func (a *ContractTerms) organizationContext(ctx context.Context, q queryer, row ident.Session, org, agency string) error {
	if agency == "" {
		return a.orgAccess(ctx, q, row.ScopeRef, org)
	}
	var n int
	e := q.QueryRowContext(ctx, `SELECT COUNT(*) FROM ref_org_context c JOIN ref_scope_agency g ON g.agency_id=c.agency_id AND g.scope_ref=? WHERE c.org_id=? AND c.site_id=? AND c.source_epoch=? AND c.agency_id=?`, row.ScopeRef, org, a.site, a.epoch, agency).Scan(&n)
	if e != nil {
		return e
	}
	if n != 1 {
		return ident.ErrForbidden
	}
	return nil
}

// Scope checks include every agency in a complete responsibility revision and
// every old/new organization of a membership change. No empty-set wildcard.
func (a *ContractTerms) checkTimeline(ctx context.Context, q queryer, token string, p ident.Proof, need ident.Capability, t TimelineTarget, intervals []terms.Interval, write bool) (ident.Session, error) {
	if t.Kind == terms.Default {
		return a.check(ctx, q, token, p, need, t.AgencyID, write)
	}
	if t.Kind == terms.Override {
		row, e := a.check(ctx, q, token, p, need, t.AgencyID, write)
		if e != nil {
			return row, e
		}
		e = a.organizationContext(ctx, q, row, t.OrganizationID, t.AgencyID)
		return row, e
	}
	row, e := directorySession(ctx, q, token, p, need)
	if e != nil {
		return row, e
	}
	if row.Subject.SiteID != a.site || row.Subject.SourceEpoch != a.epoch {
		return row, ident.ErrForbidden
	}
	if write {
		if _, err := a.businessSource(ctx, q); err != nil {
			return row, err
		}
	}
	if t.Kind == terms.Assignment {
		if e = a.organizationContext(ctx, q, row, t.OrganizationID, ""); e != nil {
			return row, e
		}
		ids := []string{}
		for _, i := range intervals {
			if i.AgencyID != "" {
				ids = append(ids, i.AgencyID)
			}
		}
		if len(ids) > 0 {
			e = containsAgencySet(ctx, q, row.ScopeRef, ids)
		}
		return row, e
	}
	if t.Kind != terms.Membership {
		return row, ErrInvalid
	}
	orgs := []string{}
	for _, i := range intervals {
		orgs = append(orgs, i.OrganizationID)
	}
	e = a.orgSetAccess(ctx, q, row.ScopeRef, orgs)
	return row, e
}
func (a *ContractTerms) checkRevision(ctx context.Context, q queryer, token string, p ident.Proof, need ident.Capability, r TermRevision, write bool) (ident.Session, error) {
	if r.Kind == terms.Default {
		return a.check(ctx, q, token, p, need, r.AgencyID, write)
	}
	intervals, e := loadIntervals(ctx, q, r.ID)
	if e != nil {
		return ident.Session{}, e
	}
	if r.Kind == terms.Membership && len(intervals) == 0 {
		row, e := directorySession(ctx, q, token, p, need)
		if e != nil {
			return row, e
		}
		if row.Subject.SiteID != a.site || row.Subject.SourceEpoch != a.epoch {
			return row, ident.ErrForbidden
		}
		if write {
			if _, err := a.businessSource(ctx, q); err != nil {
				return row, err
			}
		}
		orgs := []string{}
		for org := range r.DirectoryVersions {
			orgs = append(orgs, org)
		}
		e = a.orgSetAccess(ctx, q, row.ScopeRef, orgs)
		return row, e
	}
	return a.checkTimeline(ctx, q, token, p, need, r.Target(), intervals, write)
}
func (r TermRevision) Target() TimelineTarget {
	return TimelineTarget{r.Kind, r.OrganizationID, r.AgencyID, r.UserID}
}
func (a *ContractTerms) checkOrgRefs(ctx context.Context, q queryer, refs map[string]string) error {
	if len(refs) == 0 {
		return nil
	}
	clauses := []string{}
	args := []any{a.site, a.epoch}
	for org, id := range refs {
		clauses = append(clauses, "(org_id=? AND version_id=?)")
		args = append(args, org, id)
	}
	var n int
	e := q.QueryRowContext(ctx, "SELECT COUNT(*) FROM ref_org_head WHERE site_id=? AND source_epoch=? AND ("+strings.Join(clauses, " OR ")+")", args...).Scan(&n)
	if e != nil {
		return e
	}
	if n != len(refs) {
		return ErrConflict
	}
	return nil
}
func (a *ContractTerms) ProposeTimeline(ctx context.Context, token string, p ident.Proof, in TimelineProposal) (Outcome, error) {
	if !in.Target.valid() || in.Target.Kind == terms.Default || !validText(in.EvidenceRef, 160) || in.ExpectedRevision < 0 || in.ExpectedRevision == math.MaxInt64 {
		return Outcome{}, ErrInvalid
	}
	normalized, e := terms.Normalize(in.Target.Kind, in.Intervals)
	if e != nil {
		return Outcome{}, ErrInvalid
	}
	in.Intervals = normalized
	in.DirectoryVersions = maps.Clone(in.DirectoryVersions)
	required, clearing, e := timelineOrgs(in)
	if e != nil {
		return Outcome{}, e
	}
	return a.s.executeChecked(ctx, adminCommand(p, "timeline.propose", in.Key, in.Reason, in), false, func(c *sql.Conn) error {
		if clearing {
			row, e := directorySession(ctx, c, token, p, ident.Manage)
			if e != nil {
				return e
			}
			if row.Subject.SiteID != a.site || row.Subject.SourceEpoch != a.epoch {
				return ident.ErrForbidden
			}
			if _, err := a.businessSource(ctx, c); err != nil {
				return err
			}
			orgs := []string{}
			for org := range required {
				orgs = append(orgs, org)
			}
			return a.orgSetAccess(ctx, c, row.ScopeRef, orgs)
		}
		_, e := a.checkTimeline(ctx, c, token, p, ident.Manage, in.Target, normalized, true)
		return e
	}, func(c *sql.Conn) (string, error) {
		if e := a.checkOrgRefs(ctx, c, in.DirectoryVersions); e != nil {
			return "", e
		}
		scope, e := a.scopeID(ctx, c, in.Target)
		if errors.Is(e, ErrNotFound) {
			scope, e = newID()
			if e != nil {
				return "", e
			}
			var org, agency any
			if in.Target.OrganizationID != "" {
				org = in.Target.OrganizationID
			}
			if in.Target.AgencyID != "" {
				agency = in.Target.AgencyID
			}
			_, e = c.ExecContext(ctx, "INSERT INTO ref_timeline_key VALUES(?,?,?,?,?,?,?)", scope, string(in.Target.Kind), a.site, a.epoch, in.Target.UserID, org, agency)
		}
		if e != nil {
			return "", e
		}
		previous, head, e := termHead(ctx, c, scope)
		if e != nil {
			return "", e
		}
		if head != in.ExpectedRevision {
			return "", ErrConflict
		}
		if head > 0 {
			old, e := a.readRevision(ctx, c, previous)
			if e != nil {
				return "", e
			}
			if _, e = a.checkRevision(ctx, c, token, p, ident.Manage, old, true); e != nil {
				return "", e
			}
			if clearing {
				oldIntervals, e := loadIntervals(ctx, c, old.ID)
				if e != nil {
					return "", e
				}
				for _, i := range oldIntervals {
					if !required[i.OrganizationID] {
						return "", ErrInvalid
					}
				}
			}
		}
		if clearing && head == 0 {
			return "", ErrConflict
		}
		if in.Target.Kind == terms.Membership && !clearing {
			for org := range required {
				var n int
				e = c.QueryRowContext(ctx, `SELECT COUNT(*) FROM ref_org_member m JOIN ref_org_version v ON v.id=m.version_id AND v.sealed=1 WHERE v.org_id=? AND v.site_id=? AND v.source_epoch=? AND m.user_id=?`, org, a.site, a.epoch, in.Target.UserID).Scan(&n)
				if e != nil {
					return "", e
				}
				if n == 0 {
					return "", ErrNotFound
				}
			}
		}
		return a.insertTimelineRevision(ctx, c, p, in, scope, previous, head)
	})
}

// timelineOrgs returns the organizations whose directory versions the already
// normalized proposal must pin, and whether it clears a membership.
func timelineOrgs(in TimelineProposal) (map[string]bool, bool, error) {
	required := map[string]bool{}
	if in.Target.OrganizationID != "" {
		required[in.Target.OrganizationID] = true
	}
	for _, i := range in.Intervals {
		if i.OrganizationID != "" {
			required[i.OrganizationID] = true
		}
		if in.Target.Kind == terms.Assignment && (!validText(i.RenumberRef, 160) || !validText(i.RenewalRef, 160)) {
			return nil, false, ErrInvalid
		}
	}
	clearing := in.Target.Kind == terms.Membership && len(in.Intervals) == 0
	if clearing {
		for org := range in.DirectoryVersions {
			required[org] = true
		}
		if len(required) == 0 || len(required) > 100 {
			return nil, false, ErrInvalid
		}
	}
	if len(required) != len(in.DirectoryVersions) {
		return nil, false, ErrInvalid
	}
	for org, id := range in.DirectoryVersions {
		if !required[org] || !validID(id) {
			return nil, false, ErrInvalid
		}
	}
	return required, clearing, nil
}

// insertTimelineRevision writes and seals the next immutable revision.
func (a *ContractTerms) insertTimelineRevision(ctx context.Context, c *sql.Conn, p ident.Proof, in TimelineProposal, scope, previous string, head int64) (string, error) {
	var latest int64
	if e := c.QueryRowContext(ctx, "SELECT COALESCE(MAX(revision),0) FROM ref_timeline_rev WHERE scope_id=?", scope).Scan(&latest); e != nil {
		return "", e
	}
	if latest == math.MaxInt64 {
		return "", ErrConflict
	}
	id, e := newID()
	if e != nil {
		return "", e
	}
	b, e := json.Marshal(in.Intervals)
	if e != nil {
		return "", e
	}
	var prev any
	if previous != "" {
		prev = previous
	}
	if _, e = c.ExecContext(ctx, `INSERT INTO ref_timeline_rev VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,0)`, id, scope, string(in.Target.Kind), a.site, a.epoch, latest+1, head, prev, p.Principal(), p.Person(), in.EvidenceRef, in.Reason, a.now().Unix(), digest(string(b))); e != nil {
		return "", e
	}
	for _, i := range in.Intervals {
		var org, agency, method, rate, policy, agreement any
		if i.OrganizationID != "" {
			org = i.OrganizationID
		}
		if i.AgencyID != "" {
			agency = i.AgencyID
		}
		if i.Method != "" {
			method = string(i.Method)
			rate = i.RateBPS
			policy = i.PolicyRef
		}
		if i.AgreementRef != "" {
			agreement = i.AgreementRef
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_timeline_interval VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", id, string(in.Target.Kind), a.site, a.epoch, i.From, i.Until, org, agency, method, rate, policy, agreement); e != nil {
			return "", e
		}
		if in.Target.Kind == terms.Assignment {
			if _, e = c.ExecContext(ctx, "INSERT INTO ref_assignment_condition VALUES(?,?,?,?)", id, i.From, i.RenumberRef, i.RenewalRef); e != nil {
				return "", e
			}
		}
	}
	for org, version := range in.DirectoryVersions {
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_timeline_org_ref VALUES(?,?,?,?,?)", id, org, a.site, a.epoch, version); e != nil {
			return "", e
		}
	}
	if _, e = c.ExecContext(ctx, "UPDATE ref_timeline_rev SET sealed=1 WHERE id=?", id); e != nil {
		return "", e
	}
	return id, nil
}
func loadIntervals(ctx context.Context, q queryer, id string) ([]terms.Interval, error) {
	// queryer deliberately only exposes QueryRow. A bounded ordered JSON read is
	// not used; callers provide the existing transaction's QueryContext instead.
	reader, ok := q.(interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	})
	if !ok {
		return nil, ErrInvalid
	}
	rows, e := reader.QueryContext(ctx, `SELECT i.from_at,i.until_at,COALESCE(i.org_id,''),COALESCE(i.agency_id,''),COALESCE(i.method,''),COALESCE(i.rate_bps,0),COALESCE(i.policy_ref,''),COALESCE(i.agreement_ref,''),COALESCE(c.renumber_ref,''),COALESCE(c.renewal_ref,'') FROM ref_timeline_interval i LEFT JOIN ref_assignment_condition c ON c.revision_id=i.revision_id AND c.from_at=i.from_at WHERE i.revision_id=? ORDER BY i.from_at LIMIT 101`, id)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []terms.Interval{}
	for rows.Next() {
		var i terms.Interval
		if e = rows.Scan(&i.From, &i.Until, &i.OrganizationID, &i.AgencyID, &i.Method, &i.RateBPS, &i.PolicyRef, &i.AgreementRef, &i.RenumberRef, &i.RenewalRef); e != nil {
			return nil, e
		}
		out = append(out, i)
	}
	if len(out) > terms.MaxIntervals {
		return nil, ErrSchema
	}
	return out, rows.Err()
}

func (a *ContractTerms) orgSetAccess(ctx context.Context, q queryer, scope string, orgs []string) error {
	orgs = slices.Clone(orgs)
	slices.Sort(orgs)
	orgs = slices.Compact(orgs)
	if len(orgs) == 0 {
		return ident.ErrForbidden
	}
	args := []any{scope, a.site, a.epoch}
	for _, id := range orgs {
		if !validID(id) {
			return ErrInvalid
		}
		args = append(args, id)
	}
	var n int
	e := q.QueryRowContext(ctx, `SELECT COUNT(DISTINCT c.org_id) FROM ref_org_context c JOIN ref_scope_agency g ON g.agency_id=c.agency_id AND g.scope_ref=? WHERE c.site_id=? AND c.source_epoch=? AND c.org_id IN (`+strings.TrimSuffix(strings.Repeat("?,", len(orgs)), ",")+")", args...).Scan(&n)
	if e != nil {
		return e
	}
	if n != len(orgs) {
		return ident.ErrForbidden
	}
	return nil
}
func loadDirectoryRefs(ctx context.Context, q queryer, id string) (map[string]string, error) {
	reader, ok := q.(interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	})
	if !ok {
		return nil, ErrInvalid
	}
	rows, e := reader.QueryContext(ctx, "SELECT org_id,version_id FROM ref_timeline_org_ref WHERE revision_id=? ORDER BY org_id LIMIT 101", id)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var org, version string
		if e = rows.Scan(&org, &version); e != nil {
			return nil, e
		}
		out[org] = version
	}
	if len(out) > 100 {
		return nil, ErrSchema
	}
	return out, rows.Err()
}
func (a *ContractTerms) revisionScope(ctx context.Context, q queryer, scope string, r TermRevision) error {
	intervals, e := loadIntervals(ctx, q, r.ID)
	if e != nil {
		return e
	}
	if r.Kind == terms.Default || r.Kind == terms.Override {
		if e = containsAgencySet(ctx, q, scope, []string{r.AgencyID}); e != nil {
			return e
		}
		if r.Kind == terms.Override {
			return a.organizationContext(ctx, q, ident.Session{ScopeRef: scope}, r.OrganizationID, r.AgencyID)
		}
		return nil
	}
	if r.Kind == terms.Assignment {
		if e = a.orgAccess(ctx, q, scope, r.OrganizationID); e != nil {
			return e
		}
		ids := []string{}
		for _, i := range intervals {
			if i.AgencyID != "" {
				ids = append(ids, i.AgencyID)
			}
		}
		if len(ids) > 0 {
			return containsAgencySet(ctx, q, scope, ids)
		}
		return nil
	}
	orgs := []string{}
	for _, i := range intervals {
		orgs = append(orgs, i.OrganizationID)
	}
	if len(orgs) == 0 {
		for org := range r.DirectoryVersions {
			orgs = append(orgs, org)
		}
	}
	return a.orgSetAccess(ctx, q, scope, orgs)
}
func (a *ContractTerms) Timelines(ctx context.Context, token string, p ident.Proof, target TimelineTarget, before int64, limit int) (DefaultTermsView, error) {
	out := DefaultTermsView{AgencyID: target.AgencyID, Items: []TermRevision{}, Synthetic: a.s.id.Environment == "synthetic"}
	if !target.valid() || before < 0 || limit < 1 || limit > 100 {
		return out, ErrInvalid
	}
	if target.Kind == terms.Default {
		return a.Defaults(ctx, token, p, target.AgencyID, before, limit)
	}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := directorySession(ctx, tx, token, p, ident.Read)
		if e != nil {
			return e
		}
		if row.Subject.SiteID != a.site || row.Subject.SourceEpoch != a.epoch {
			return ident.ErrForbidden
		}
		out.BusinessEnabled, e = a.businessEnabled(ctx, tx)
		if e != nil {
			return e
		}
		scope, e := a.scopeID(ctx, tx, target)
		if errors.Is(e, ErrNotFound) {
			if target.Kind == terms.Membership {
				var n int
				e = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM ref_org_member m JOIN ref_org_version v ON v.id=m.version_id JOIN ref_org_context c ON c.org_id=v.org_id AND c.site_id=v.site_id AND c.source_epoch=v.source_epoch JOIN ref_scope_agency g ON g.agency_id=c.agency_id AND g.scope_ref=? WHERE v.site_id=? AND v.source_epoch=? AND m.user_id=?`, row.ScopeRef, a.site, a.epoch, target.UserID).Scan(&n)
				if e != nil {
					return e
				}
				if n == 0 {
					return ident.ErrForbidden
				}
			} else {
				if _, e = a.checkTimeline(ctx, tx, token, p, ident.Read, target, nil, false); e != nil {
					return e
				}
			}
			out.PersonID = row.PersonID
			if out.BusinessEnabled {
				out.Actions = row.Capabilities & (ident.Manage | ident.Approve)
			}
			return nil
		}
		if e != nil {
			return e
		}
		out.HeadID, out.HeadRevision, e = termHead(ctx, tx, scope)
		if e != nil {
			return e
		}
		// A caller must cover the complete active timeline before enumerating its
		// drafts, including both owners of a mid-month transfer.
		if out.HeadID != "" {
			r, e := a.readRevision(ctx, tx, out.HeadID)
			if e != nil {
				return e
			}
			if _, e = a.checkRevision(ctx, tx, token, p, ident.Read, r, false); e != nil {
				return e
			}
		} else {
			r, e := scanTermRevision(tx.QueryRowContext(ctx, termSelect+" AND r.scope_id=? ORDER BY r.revision DESC LIMIT 1", a.site, a.epoch, scope))
			if e != nil {
				return e
			}
			if _, e = a.checkRevision(ctx, tx, token, p, ident.Read, r, false); e != nil {
				return e
			}
		}
		out.PersonID = row.PersonID
		if out.BusinessEnabled {
			out.Actions = row.Capabilities & (ident.Manage | ident.Approve)
		}
		query := termSelect + " AND r.scope_id=?"
		args := []any{a.site, a.epoch, scope}
		if before > 0 {
			query += " AND r.revision<?"
			args = append(args, before)
		}
		query += ` AND NOT EXISTS(SELECT 1 FROM ref_timeline_interval i WHERE i.revision_id=r.id AND i.agency_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ref_scope_agency g WHERE g.scope_ref=? AND g.agency_id=i.agency_id)) AND NOT EXISTS(SELECT 1 FROM ref_timeline_org_ref d WHERE d.revision_id=r.id AND NOT EXISTS(SELECT 1 FROM ref_org_context c JOIN ref_scope_agency g ON g.agency_id=c.agency_id AND g.scope_ref=? WHERE c.org_id=d.org_id AND c.site_id=k.site_id AND c.source_epoch=k.source_epoch))`
		args = append(args, row.ScopeRef, row.ScopeRef)
		args = append(args, limit+1)
		rows, e := tx.QueryContext(ctx, query+" ORDER BY r.revision DESC LIMIT ?", args...)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			r, e := scanTermRevision(rows)
			if e != nil {
				return e
			}
			out.Items = append(out.Items, r)
		}
		return rows.Err()
	})
	if e != nil {
		return DefaultTermsView{}, e
	}
	if len(out.Items) > limit {
		out.Items = out.Items[:limit]
		out.Next = out.Items[limit-1].Revision
	}
	return out, nil
}
