package store

import (
	"context"
	"database/sql"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

type PublicationStatus struct {
	EditionID, ReviewID string
	Revision            int64
	Actions             ident.Capability
}

// PublicationStatus returns the collection revision and this selected slot only.
func (a *ContractTerms) PublicationStatus(ctx context.Context, token string, p ident.Proof, agency, org, month, purpose string) (PublicationStatus, error) {
	var out PublicationStatus
	if !validID(agency) || !validID(org) || !publicationPurpose(purpose) {
		return out, ErrInvalid
	}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := a.publicationStaff(ctx, tx, token, p, ident.Read, PublicationReview{AgencyID: agency, OrganizationID: org})
		if e != nil {
			return e
		}
		out.Actions = row.Capabilities & (ident.Prepare | ident.Review | ident.Approve | ident.Publish)
		out.EditionID, out.Revision, e = publicationHead(ctx, tx, agency, month, purpose)
		if e != nil || out.EditionID == "" {
			return e
		}
		e = tx.QueryRowContext(ctx, "SELECT i.review_id FROM ref_edition_membership m JOIN ref_edition_item i ON i.id=m.item_id WHERE m.edition_id=? AND m.org_id=?", out.EditionID, org).Scan(&out.ReviewID)
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		return e
	})
	return out, e
}
