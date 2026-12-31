package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

// Real business operations require the independently registered namespace.
// Registration is neither a staff grant, a history approval nor a disclosure.
func (a *ContractTerms) businessSource(ctx context.Context, q queryer) (string, error) {
	if a.s.id.Environment == "synthetic" {
		return "", nil
	}
	if a.s.id.Environment != "real" {
		return "", ErrIdentity
	}
	var id string
	err := q.QueryRowContext(ctx, "SELECT id FROM ref_source_binding WHERE site_id=? AND source_epoch=?", a.site, a.epoch).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ident.ErrForbidden
	}
	if err != nil {
		return "", err
	}
	b, err := readSourceBinding(ctx, q, id)
	if err != nil {
		return "", err
	}
	if b.DatabaseID != a.s.id.DatabaseID || b.SiteID != a.site || b.SourceEpoch != a.epoch {
		return "", ErrIdentity
	}
	if _, err = activeRecovery(ctx, q); err != nil {
		return "", err
	}
	return id, nil
}

func (a *ContractTerms) businessEnabled(ctx context.Context, q queryer) (bool, error) {
	_, err := a.businessSource(ctx, q)
	if errors.Is(err, ident.ErrForbidden) || errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Pin a particular admission, not just "some current permission". Revoking
// one admission cannot resurrect its old publication by issuing another one.
func (a *ContractTerms) checkBusinessBatch(ctx context.Context, q queryer, agency, batch, pinned string) (string, error) {
	if a.s.id.Environment == "synthetic" {
		if pinned != "" {
			return "", ErrIdentity
		}
		return "", nil
	}
	binding, err := a.businessSource(ctx, q)
	if err != nil {
		return "", err
	}
	var raw string
	err = q.QueryRowContext(ctx, "SELECT b.receipt_json FROM ref_source_batch b JOIN ref_source_acceptance x ON x.batch_id=b.id WHERE b.id=? AND b.site_id=? AND b.source_epoch=?", batch, a.site, a.epoch).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	var receipt recon.Receipt
	if json.Unmarshal([]byte(raw), &receipt) != nil || receipt.ID != batch {
		return "", ErrSchema
	}
	check := func(id string) (string, error) {
		in, err := a.s.checkImportAdmission(ctx, q, id)
		if err != nil {
			return "", err
		}
		if in.Kind != "monthly" || in.BindingID != binding || in.AgencyID != agency || in.ReceiptID != batch || in.Permit != receipt.Permit || in.EvidenceSHA256 != receipt.EvidenceSHA256 {
			return "", ErrIdentity
		}
		return id, nil
	}
	if pinned != "" {
		return check(pinned)
	}
	reader, ok := q.(interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	})
	if !ok {
		return "", ErrInvalid
	}
	rows, err := reader.QueryContext(ctx, "SELECT id FROM ref_import_admission WHERE binding_id=? AND agency_id=? AND json_extract(payload,'$.ReceiptID')=? ORDER BY recorded_at DESC,id LIMIT 33", binding, agency, batch)
	if err != nil {
		return "", err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			break
		}
		ids = append(ids, id)
	}
	if err == nil {
		err = rows.Err()
	}
	_ = rows.Close()
	if err != nil {
		return "", err
	}
	if len(ids) > 32 {
		return "", ErrSourceLimit
	}
	for _, id := range ids {
		found, err := check(id)
		if err == nil {
			return found, nil
		}
		if !errors.Is(err, ident.ErrForbidden) {
			return "", err
		}
	}
	return "", ident.ErrForbidden
}
