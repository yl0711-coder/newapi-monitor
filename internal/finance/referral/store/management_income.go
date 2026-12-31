package store

import (
	"context"
	"database/sql"
	"strings"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

type ManagementUserIncome struct {
	Revenue, Cost int64
	Unknown       bool
}

// Current-directory INTERNAL analysis only. The caller obtains user IDs from
// its trusted Monitor directory, never from an HTTP body. Existing per-source
// permission/admission and current-head checks remain mandatory. This is not
// an organization-history approval, settlement, or external disclosure.
func (a *ContractTerms) ManagementIncome(ctx context.Context, token string, p ident.Proof, sourceAgency, batch, month string, users []int64) (map[int64]ManagementUserIncome, error) {
	out := map[int64]ManagementUserIncome{}
	if !validID(sourceAgency) || !validDigest(batch) || len(users) > 5000 || !(EngineScope{a.site, a.epoch, month}).valid() {
		return nil, ErrInvalid
	}
	for _, id := range users {
		if id <= 0 {
			return nil, ErrInvalid
		}
	}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		if _, e := a.check(ctx, tx, token, p, ident.Read, sourceAgency, false); e != nil {
			return e
		}
		if _, e := a.checkBusinessBatch(ctx, tx, sourceAgency, batch, ""); e != nil {
			return e
		}
		var n int
		if e := tx.QueryRowContext(ctx, `SELECT count(*) FROM ref_source_head h JOIN ref_source_acceptance x ON x.batch_id=h.batch_id WHERE h.site_id=? AND h.source_epoch=? AND h.month=? AND h.batch_id=?`, a.site, a.epoch, month, batch).Scan(&n); e != nil {
			return e
		}
		if n != 1 {
			return ErrNotFound
		}
		if len(users) == 0 {
			return nil
		}
		args := []any{batch}
		for _, id := range users {
			args = append(args, id)
		}
		rows, e := tx.QueryContext(ctx, `SELECT user_id,SUM(revenue_micro),SUM(cost_micro),MAX(CASE WHEN kind='unknown' THEN 1 ELSE 0 END) FROM ref_source_fact WHERE batch_id=? AND source IN ('usage','subscription') AND user_id IN (`+strings.TrimSuffix(strings.Repeat("?,", len(users)), ",")+`) GROUP BY user_id`, args...)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var id int64
			var v ManagementUserIncome
			if e = rows.Scan(&id, &v.Revenue, &v.Cost, &v.Unknown); e != nil {
				return e
			}
			out[id] = v
		}
		return rows.Err()
	})
	if e != nil {
		return nil, e
	}
	return out, nil
}
