package store

import (
	"context"
	"database/sql"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"math"
)

type OrganizationObservation struct {
	Key, Reason, AgencyID, EvidenceRef, ExpectedDigest string
	ExpectedRevision                                   int64
	Snapshot                                           source.DirectorySnapshot
}

// RequireAgency is an application composition check, not a scope grant.
func (a *ContractTerms) RequireAgency(ctx context.Context, q queryer, token string, p ident.Proof, need ident.Capability, agency string, write bool) error {
	if !validID(agency) {
		return ErrInvalid
	}
	_, e := a.check(ctx, q, token, p, need, agency, write)
	return e
}

type OrganizationVersion struct {
	ID, OrganizationID, DirectoryEpoch, Name, Digest, PreviousID, EvidenceRef string
	SourceGroupID, Revision, ObservedAt, RecordedAt                           int64
	Deleted                                                                   bool
	Members                                                                   []int64
}

func (a *ContractTerms) orgAccess(ctx context.Context, q queryer, scope, org string) error {
	var n int
	e := q.QueryRowContext(ctx, `SELECT COUNT(*) FROM ref_org_context c JOIN ref_scope_agency g ON g.agency_id=c.agency_id AND g.scope_ref=? WHERE c.org_id=? AND c.site_id=? AND c.source_epoch=?`, scope, org, a.site, a.epoch).Scan(&n)
	if e != nil {
		return e
	}
	if n == 0 {
		return ident.ErrForbidden
	}
	return nil
}
func (a *ContractTerms) ObserveOrganization(ctx context.Context, token string, p ident.Proof, in OrganizationObservation) (Outcome, error) {
	snap, d, e := in.Snapshot.Canonical()
	if e != nil || snap.SiteID != a.site || snap.SourceEpoch != a.epoch || !validID(in.AgencyID) || !validText(in.EvidenceRef, 160) || in.ExpectedDigest != d || in.ExpectedRevision < 0 || in.ExpectedRevision == math.MaxInt64 {
		return Outcome{}, ErrInvalid
	}
	in.Snapshot = snap
	// Observation timestamps are not part of content/idempotency identity.
	stable := in
	stable.Snapshot.ObservedAt = 0
	return a.s.executeChecked(ctx, adminCommand(p, "organization.observe", in.Key, in.Reason, stable), false, func(c *sql.Conn) error { _, e := a.check(ctx, c, token, p, ident.Manage, in.AgencyID, true); return e }, func(c *sql.Conn) (string, error) {
		var org string
		e := c.QueryRowContext(ctx, "SELECT id FROM ref_org WHERE directory_epoch=? AND source_group_id=?", snap.DirectoryEpoch, snap.GroupID).Scan(&org)
		if errors.Is(e, sql.ErrNoRows) {
			if snap.Deleted {
				return "", ErrNotFound
			}
			org, e = newID()
			if e != nil {
				return "", e
			}
			_, e = c.ExecContext(ctx, "INSERT INTO ref_org VALUES(?,?,?,?,?,?,?,?)", org, snap.DirectoryEpoch, snap.GroupID, snap.Name, d, in.EvidenceRef, p.Principal(), a.now().Unix())
			if e != nil {
				return "", e
			}
		} else if e != nil {
			return "", e
		}
		var prev, oldDigest string
		var oldDeleted bool
		var rev int64
		e = c.QueryRowContext(ctx, `SELECT v.id,v.revision,v.snapshot_digest,v.deleted FROM ref_org_head h JOIN ref_org_version v ON v.id=h.version_id WHERE h.org_id=? AND h.site_id=? AND h.source_epoch=?`, org, a.site, a.epoch).Scan(&prev, &rev, &oldDigest, &oldDeleted)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return "", e
		}
		if rev > 0 {
			var allowed int
			if e = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_org_context WHERE org_id=? AND site_id=? AND source_epoch=? AND agency_id=?", org, a.site, a.epoch, in.AgencyID).Scan(&allowed); e != nil {
				return "", e
			}
			if allowed != 1 {
				return "", ident.ErrForbidden
			}
		}
		if rev != in.ExpectedRevision {
			return "", ErrConflict
		}
		if oldDeleted && !snap.Deleted {
			return "", ErrConflict
		} // ID reuse/restore requires separately reviewed mapping.
		if oldDigest == d {
			return prev, nil
		}
		id, e := newID()
		if e != nil {
			return "", e
		}
		var previous any
		if rev > 0 {
			previous = prev
		}
		_, e = c.ExecContext(ctx, "INSERT INTO ref_org_version VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,0)", id, org, a.site, a.epoch, rev+1, previous, snap.Name, snap.Deleted, d, snap.ObservedAt, a.now().Unix(), p.Principal(), in.EvidenceRef, in.Reason)
		if e != nil {
			return "", e
		}
		for _, uid := range snap.Members {
			if _, e = c.ExecContext(ctx, "INSERT INTO ref_org_member VALUES(?,?)", id, uid); e != nil {
				return "", e
			}
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_org_version SET sealed=1 WHERE id=?", id); e != nil {
			return "", e
		}
		if rev == 0 {
			if _, e = c.ExecContext(ctx, "INSERT INTO ref_org_context VALUES(?,?,?,?,?,?,NULL)", org, a.site, a.epoch, in.AgencyID, in.EvidenceRef, id); e != nil {
				return "", e
			}
			_, e = c.ExecContext(ctx, "INSERT INTO ref_org_head VALUES(?,?,?,?)", org, a.site, a.epoch, id)
		} else {
			_, e = c.ExecContext(ctx, "UPDATE ref_org_head SET version_id=? WHERE org_id=? AND site_id=? AND source_epoch=? AND version_id=?", id, org, a.site, a.epoch, prev)
		}
		return id, e
	})
}

const orgVersionColumns = `v.id,v.org_id,o.directory_epoch,o.source_group_id,v.name,v.snapshot_digest,COALESCE(v.previous_id,''),v.evidence_ref,v.revision,v.observed_at,v.recorded_at,v.deleted`
const orgVersionSelect = `SELECT ` + orgVersionColumns + ` FROM ref_org_version v JOIN ref_org o ON o.id=v.org_id WHERE v.site_id=? AND v.source_epoch=? AND v.sealed=1`
const orgPageSelect = `SELECT ` + orgVersionColumns + ` FROM ref_org_context c JOIN ref_org_head h ON h.org_id=c.org_id AND h.site_id=c.site_id AND h.source_epoch=c.source_epoch JOIN ref_org_version v ON v.id=h.version_id AND v.sealed=1 JOIN ref_org o ON o.id=v.org_id WHERE c.site_id=? AND c.source_epoch=? AND c.agency_id=? AND c.org_id>? ORDER BY c.org_id LIMIT ?`

func scanOrgVersion(row interface{ Scan(...any) error }) (OrganizationVersion, error) {
	var v OrganizationVersion
	e := row.Scan(&v.ID, &v.OrganizationID, &v.DirectoryEpoch, &v.SourceGroupID, &v.Name, &v.Digest, &v.PreviousID, &v.EvidenceRef, &v.Revision, &v.ObservedAt, &v.RecordedAt, &v.Deleted)
	if errors.Is(e, sql.ErrNoRows) {
		e = ErrNotFound
	}
	return v, e
}
func (a *ContractTerms) OrganizationVersion(ctx context.Context, token string, p ident.Proof, id string) (OrganizationVersion, error) {
	var out OrganizationVersion
	if !validID(id) {
		return out, ErrInvalid
	}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := directorySession(ctx, tx, token, p, ident.Read)
		if e != nil {
			return e
		}
		if row.Subject.SiteID != a.site || row.Subject.SourceEpoch != a.epoch {
			return ident.ErrForbidden
		}
		out, e = scanOrgVersion(tx.QueryRowContext(ctx, orgVersionSelect+" AND v.id=?", a.site, a.epoch, id))
		if e != nil {
			return e
		}
		if e = a.orgAccess(ctx, tx, row.ScopeRef, out.OrganizationID); e != nil {
			return e
		}
		out.Members = []int64{}
		rows, e := tx.QueryContext(ctx, "SELECT user_id FROM ref_org_member WHERE version_id=? ORDER BY user_id", id)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var uid int64
			if e = rows.Scan(&uid); e != nil {
				return e
			}
			out.Members = append(out.Members, uid)
		}
		return rows.Err()
	})
	if e != nil {
		return OrganizationVersion{}, e
	}
	return out, nil
}
func (a *ContractTerms) Organizations(ctx context.Context, token string, p ident.Proof, agency, after string, limit int) (DirectoryPage[OrganizationVersion], error) {
	out := DirectoryPage[OrganizationVersion]{Items: []OrganizationVersion{}}
	if !validID(agency) || !directoryLimit(after, limit) {
		return out, ErrInvalid
	}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		if _, e := a.check(ctx, tx, token, p, ident.Read, agency, false); e != nil {
			return e
		}
		rows, e := tx.QueryContext(ctx, orgPageSelect, a.site, a.epoch, agency, after, limit+1)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			v, e := scanOrgVersion(rows)
			if e != nil {
				return e
			}
			out.Items = append(out.Items, v)
		}
		return rows.Err()
	})
	if e != nil {
		return DirectoryPage[OrganizationVersion]{}, e
	}
	if len(out.Items) > limit {
		out.Items = out.Items[:limit]
		out.Next = out.Items[limit-1].OrganizationID
	}
	return out, nil
}
