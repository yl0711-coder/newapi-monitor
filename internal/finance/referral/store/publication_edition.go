//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func insertEdition(ctx context.Context, c *sql.Conn, agency, month, purpose string, revision, now int64) (string, error) {
	id, e := newID()
	if e != nil {
		return "", e
	}
	_, e = c.ExecContext(ctx, "INSERT INTO ref_edition VALUES(?,?,?,?,?,?)", id, agency, month, purpose, revision, now)
	return id, e
}
func carryEdition(ctx context.Context, c *sql.Conn, from, to, excludeOrg string) error {
	if from == "" {
		return nil
	}
	_, e := c.ExecContext(ctx, "INSERT INTO ref_edition_membership SELECT ?,agency_id,month,purpose,org_id,item_id FROM ref_edition_membership WHERE edition_id=? AND org_id<>?", to, from, excludeOrg)
	return e
}
func setEditionHead(ctx context.Context, c *sql.Conn, agency, month, purpose, id string, revision int64) error {
	_, e := c.ExecContext(ctx, "INSERT INTO ref_edition_live VALUES(?,?,?,?,?) ON CONFLICT(agency_id,month,purpose) DO UPDATE SET edition_id=excluded.edition_id,revision=excluded.revision", agency, month, purpose, id, revision)
	return e
}
func revokeEditionSlot(ctx context.Context, c *sql.Conn, old, org string) error {
	if old == "" {
		return nil
	}
	_, e := c.ExecContext(ctx, "UPDATE ref_edition_guard SET revoked=1 WHERE revoked=0 AND item_id IN(SELECT item_id FROM ref_edition_membership WHERE edition_id=? AND org_id=?)", old, org)
	return e
}

// PublishPublication replaces one reviewed slot in an immutable collection,
// retaining all unselected slots. It never publishes an internal trial.
func (a *ContractTerms) PublishPublication(ctx context.Context, token string, p ident.Proof, key, reason, id string) (Outcome, error) {
	if !validID(id) {
		return Outcome{}, ErrInvalid
	}
	cmd := adminCommand(p, "publication.publish", key, reason, id)
	var r PublicationReview
	var replay *Outcome
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		var e error
		r, e = a.publicationReview(ctx, tx, id)
		if e != nil {
			return e
		}
		if _, e = a.publicationStaff(ctx, tx, token, p, ident.Publish, r); e != nil {
			return e
		}
		var hash, ref string
		e = tx.QueryRowContext(ctx, "SELECT request_digest,result_ref FROM ref_dedup WHERE actor=? AND action=? AND key=?", cmd.Actor, cmd.Action, cmd.Key).Scan(&hash, &ref)
		if e == nil {
			if hash != cmd.fingerprint() {
				return ErrConflict
			}
			replay = &Outcome{Resource: ref, Replayed: true}
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		return nil
	})
	if e != nil {
		return Outcome{}, e
	}
	if replay != nil {
		return *replay, nil
	}
	apps, checked, e := a.qualifyPublication(ctx, r)
	if e != nil {
		return Outcome{}, e
	}
	return a.s.executeChecked(ctx, cmd, false, func(c *sql.Conn) error { _, e := a.publicationStaff(ctx, c, token, p, ident.Publish, r); return e }, func(c *sql.Conn) (string, error) {
		if e := a.checkPublicationApprovals(ctx, c, r, apps, checked); e != nil {
			return "", e
		}
		if e := a.checkPublication(ctx, c, r.Plan); e != nil {
			return "", e
		}
		var n int
		if e := c.QueryRowContext(ctx, "SELECT count(*) FROM ref_publication_adoption WHERE review_id=?", r.ID).Scan(&n); e != nil {
			return "", e
		}
		if n != 0 {
			return "", ErrConflict
		}
		old, rev, e := publicationHead(ctx, c, r.AgencyID, r.Month, r.Purpose)
		if e != nil {
			return "", e
		}
		if rev != r.BaseRevision || rev == math.MaxInt64 {
			return "", ErrConflict
		}
		if old != "" {
			var same string
			e = c.QueryRowContext(ctx, "SELECT i.id FROM ref_edition_membership m JOIN ref_edition_item i ON i.id=m.item_id JOIN ref_edition_guard g ON g.item_id=i.id WHERE m.edition_id=? AND m.org_id=? AND i.digest=? AND g.revoked=0", old, r.OrganizationID, r.Digest).Scan(&same)
			if e == nil {
				_, e = c.ExecContext(ctx, "INSERT INTO ref_publication_adoption VALUES(?,?)", r.ID, old)
				return old, e
			}
			if !errors.Is(e, sql.ErrNoRows) {
				return "", e
			}
		}
		edition, e := insertEdition(ctx, c, r.AgencyID, r.Month, r.Purpose, rev+1, a.s.now().Unix())
		if e != nil {
			return "", e
		}
		if e = carryEdition(ctx, c, old, edition, r.OrganizationID); e != nil {
			return "", e
		}
		item, e := newID()
		if e != nil {
			return "", e
		}
		public := r.Plan.Public
		public.Ref = item
		raw, _ := json.Marshal(public)
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_edition_item VALUES(?,?,?,?,?,?,?,?)", item, r.ID, r.AgencyID, r.Month, r.Purpose, r.OrganizationID, string(raw), r.Digest); e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_edition_guard VALUES(?,0)", item); e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_edition_membership VALUES(?,?,?,?,?,?)", edition, r.AgencyID, r.Month, r.Purpose, r.OrganizationID, item); e != nil {
			return "", e
		}
		if e = revokeEditionSlot(ctx, c, old, r.OrganizationID); e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_edition_seal VALUES(?)", edition); e != nil {
			return "", e
		}
		if e = setEditionHead(ctx, c, r.AgencyID, r.Month, r.Purpose, edition, rev+1); e != nil {
			return "", e
		}
		_, e = c.ExecContext(ctx, "INSERT INTO ref_publication_adoption VALUES(?,?)", r.ID, edition)
		return edition, e
	})
}

// WithdrawPublication creates a new collection and irreversibly revokes the
// selected slot. Republishing requires a new review/approval.
func (a *ContractTerms) WithdrawPublication(ctx context.Context, token string, p ident.Proof, key, reason, agency, org, month, purpose string, expected int64) (Outcome, error) {
	if !validID(agency) || !validID(org) || !(EngineScope{SiteID: a.site, SourceEpoch: a.epoch, OriginalMonth: month}).valid() || !publicationPurpose(purpose) || expected < 1 || expected == math.MaxInt64 {
		return Outcome{}, ErrInvalid
	}
	in := struct {
		Agency, Org, Month, Purpose string
		Expected                    int64
	}{agency, org, month, purpose, expected}
	r := PublicationReview{AgencyID: agency, OrganizationID: org}
	return a.s.executeChecked(ctx, adminCommand(p, "publication.withdraw", key, reason, in), false, func(c *sql.Conn) error { _, e := a.publicationStaff(ctx, c, token, p, ident.Publish, r); return e }, func(c *sql.Conn) (string, error) {
		old, rev, e := publicationHead(ctx, c, agency, month, purpose)
		if e != nil {
			return "", e
		}
		if rev != expected {
			return "", ErrConflict
		}
		var n int
		if e = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_edition_membership WHERE edition_id=? AND org_id=?", old, org).Scan(&n); e != nil {
			return "", e
		}
		if n != 1 {
			return "", ErrNotFound
		}
		id, e := insertEdition(ctx, c, agency, month, purpose, rev+1, a.s.now().Unix())
		if e != nil {
			return "", e
		}
		if e = carryEdition(ctx, c, old, id, org); e != nil {
			return "", e
		}
		if e = revokeEditionSlot(ctx, c, old, org); e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_edition_seal VALUES(?)", id); e != nil {
			return "", e
		}
		e = setEditionHead(ctx, c, agency, month, purpose, id, rev+1)
		return id, e
	})
}
