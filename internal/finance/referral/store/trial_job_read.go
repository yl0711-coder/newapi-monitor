package store

import (
	"context"
	"database/sql"
	"errors"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

// TrialJobState exposes progress and an internal result reference after checks.
type TrialJobState struct {
	ID, State, Result string
	Attempts          int64
}

// TrialJob reads only the requested organization's matching calculation job.
func (a *ContractTerms) TrialJob(ctx context.Context, token string, p ident.Proof, agency, org, batch, id string) (TrialJobState, error) {
	if !validID(id) || !validID(org) || !validDigest(batch) {
		return TrialJobState{}, ErrInvalid
	}
	var out TrialJobState
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := a.check(ctx, tx, token, p, ident.Read, agency, false)
		if e != nil {
			return e
		}
		if e = a.organizationContext(ctx, tx, row, org, agency); e != nil {
			return e
		}
		var action, scope, checkpoint string
		e = tx.QueryRowContext(ctx, "SELECT id,state,result_ref,attempts,action,scope,checkpoint FROM ref_job WHERE id=?", id).Scan(&out.ID, &out.State, &out.Result, &out.Attempts, &action, &scope, &checkpoint)
		if errors.Is(e, sql.ErrNoRows) {
			return ErrNotFound
		}
		if e != nil {
			return e
		}
		if action != "trial.calculate" || scope != digest(agency+"\x00"+org) || checkpoint != "trial:"+batch {
			return ErrNotFound
		}
		return nil
	})
	if e != nil {
		return TrialJobState{}, e
	}
	return out, nil
}
