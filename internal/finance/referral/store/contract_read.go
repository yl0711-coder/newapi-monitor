package store

import (
	"context"
	"database/sql"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

type DefaultTermsView struct {
	AgencyID, HeadID string
	HeadRevision     int64
	Items            []TermRevision
	Next             int64
	Synthetic        bool
	BusinessEnabled  bool
	Actions          ident.Capability
	PersonID         string
}

// Defaults uses keyset pagination across immutable proposals, not OFFSET.
func (a *ContractTerms) Defaults(ctx context.Context, token string, p ident.Proof, agency string, before int64, limit int) (DefaultTermsView, error) {
	out := DefaultTermsView{AgencyID: agency, Items: []TermRevision{}, Synthetic: a.s.Identity().Environment == "synthetic"}
	if !validID(agency) || before < 0 || limit < 1 || limit > 100 {
		return out, ErrInvalid
	}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		current, e := a.check(ctx, tx, token, p, ident.Read, agency, false)
		if e != nil {
			return e
		}
		out.PersonID = current.PersonID
		out.BusinessEnabled, e = a.businessEnabled(ctx, tx)
		if e != nil {
			return e
		}
		var enabled bool
		if e = tx.QueryRowContext(ctx, "SELECT enabled FROM ref_agency WHERE id=?", agency).Scan(&enabled); e != nil {
			return e
		}
		if out.BusinessEnabled && enabled {
			out.Actions = current.Capabilities & (ident.Manage | ident.Approve)
		}
		var scope string
		e = tx.QueryRowContext(ctx, `SELECT id FROM ref_timeline_key WHERE kind='default' AND site_id=? AND source_epoch=? AND agency_id=?`, a.site, a.epoch, agency).Scan(&scope)
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		out.HeadID, out.HeadRevision, e = termHead(ctx, tx, scope)
		if e != nil {
			return e
		}
		query := termSelect + " AND r.scope_id=?"
		args := []any{a.site, a.epoch, scope}
		if before > 0 {
			query += " AND r.revision<?"
			args = append(args, before)
		}
		query += " ORDER BY r.revision DESC LIMIT ?"
		args = append(args, limit+1)
		rows, e := tx.QueryContext(ctx, query, args...)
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
func (a *ContractTerms) Revision(ctx context.Context, token string, p ident.Proof, id string) (TermRevision, error) {
	var out TermRevision
	if !validID(id) {
		return out, ErrInvalid
	}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		var e error
		out, e = a.readRevision(ctx, tx, id)
		if e != nil {
			return e
		}
		if _, e = a.checkRevision(ctx, tx, token, p, ident.Read, out, false); e != nil {
			return e
		}
		out.Intervals, e = loadIntervals(ctx, tx, id)
		if e != nil {
			return e
		}
		app, e := readTermApproval(ctx, tx, id)
		if e == nil {
			out.Approval = &app
			return nil
		}
		if errors.Is(e, ErrNotFound) {
			return nil
		}
		return e
	})
	if e != nil {
		return TermRevision{}, e
	}
	return out, nil
}
