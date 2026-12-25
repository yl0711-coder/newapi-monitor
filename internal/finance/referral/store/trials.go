//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

// TrialJobInput keeps an admitted calculation separate from source import.
// Actor + command key admits a rerun, while result reuse is input-version based.
func TrialJobInput(actor string, in TrialRequest, batch string) JobInput {
	b, _ := json.Marshal(struct {
		Actor   string
		Request TrialRequest
		Batch   string
	}{actor, in, batch})
	return JobInput{"trial.calculate", digest(in.AgencyID + "\x00" + in.OrganizationID), digest(string(b))}
}

// EnqueueTrial admits a named, scope-checked internal calculation job.
func (a *ContractTerms) EnqueueTrial(ctx context.Context, token string, p ident.Proof, in TrialRequest, batch string) (Outcome, error) {
	if !in.valid() || !validDigest(batch) {
		return Outcome{}, ErrInvalid
	}
	job := TrialJobInput(p.Principal(), in, batch)
	return a.s.executeChecked(ctx, adminCommand(p, "trial.enqueue", in.Key, in.Reason, job), false,
		func(c *sql.Conn) error {
			row, e := a.check(ctx, c, token, p, ident.Prepare, in.AgencyID, true)
			if e != nil {
				return e
			}
			return a.organizationContext(ctx, c, row, in.OrganizationID, in.AgencyID)
		}, func(c *sql.Conn) (string, error) {
			if _, err := a.checkBusinessBatch(ctx, c, in.AgencyID, batch, ""); err != nil {
				return "", err
			}
			var n int
			if e := c.QueryRowContext(ctx, "SELECT count(*) FROM ref_source_acceptance x JOIN ref_source_batch b ON b.id=x.batch_id WHERE b.id=? AND b.site_id=? AND b.source_epoch=?", batch, a.site, a.epoch).Scan(&n); e != nil {
				return "", e
			}
			if n != 1 {
				return "", ErrNotFound
			}
			var id string
			e := c.QueryRowContext(ctx, "SELECT id FROM ref_job WHERE action=? AND scope=? AND input_digest=?", job.Action, job.Scope, job.InputDigest).Scan(&id)
			if e == nil {
				return id, nil
			}
			if !errors.Is(e, sql.ErrNoRows) {
				return "", e
			}
			if e = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_job WHERE state IN ('ready','running','staged','retry_wait')").Scan(&n); e != nil {
				return "", e
			}
			if n >= 32 {
				return "", ErrBusy
			}
			id, e = newID()
			if e != nil {
				return "", e
			}
			_, e = c.ExecContext(ctx, "INSERT INTO ref_job(id,action,scope,input_digest,state,checkpoint,created_at) VALUES(?,?,?,?,'ready',?,?)", id, job.Action, job.Scope, job.InputDigest, "trial:"+batch, a.s.now().Unix())
			return id, e
		})
}

func (s *Store) trialLease(ctx context.Context, c *sql.Conn, l Lease, expected JobInput) error {
	if !validID(l.ID) || !validID(l.RecoveryID) || !validText(l.Owner, 160) || l.Fence < 1 {
		return ErrInvalid
	}
	r, e := activeRecovery(ctx, c)
	if e != nil {
		return e
	}
	if r.Incarnation != l.RecoveryID {
		return ErrConflict
	}
	var action, scope, hash, state, owner, recovery string
	var fence, until int64
	e = c.QueryRowContext(ctx, "SELECT action,scope,input_digest,state,owner,recovery_id,fence,lease_until FROM ref_job WHERE id=?", l.ID).Scan(&action, &scope, &hash, &state, &owner, &recovery, &fence, &until)
	if e != nil {
		return e
	}
	if action != expected.Action || scope != expected.Scope || hash != expected.InputDigest || state != "running" || owner != l.Owner || recovery != l.RecoveryID || fence != l.Fence || until <= s.now().Unix() {
		return ErrConflict
	}
	return nil
}

// CalculateTrialSynthetic freezes a versioned INTERNAL what-if result. It does
// not approve a cost policy, confirm a bill, or allow portal access.
func (a *ContractTerms) CalculateTrialSynthetic(ctx context.Context, token string, p ident.Proof, in TrialRequest, batch string, l Lease, deadline int64, reauthorize func(context.Context) (ident.Proof, error)) (Outcome, error) {
	if a.s.id.Environment != "synthetic" {
		return Outcome{}, ErrInvalid
	}
	return a.calculateTrial(ctx, token, p, in, batch, l, deadline, reauthorize)
}
func (a *ContractTerms) CalculateTrialApproved(ctx context.Context, token string, p ident.Proof, in TrialRequest, batch string, l Lease, deadline int64, reauthorize func(context.Context) (ident.Proof, error)) (Outcome, error) {
	if a.s.id.Environment != "real" {
		return Outcome{}, ErrInvalid
	}
	return a.calculateTrial(ctx, token, p, in, batch, l, deadline, reauthorize)
}
func (a *ContractTerms) calculateTrial(ctx context.Context, token string, p ident.Proof, in TrialRequest, batch string, l Lease, deadline int64, reauthorize func(context.Context) (ident.Proof, error)) (Outcome, error) {
	if !in.valid() || !validDigest(batch) || deadline <= time.Now().Unix() || reauthorize == nil {
		return Outcome{}, ErrInvalid
	}
	view, e := a.makeTrial(ctx, token, p, in, batch)
	if e != nil {
		return Outcome{}, e
	}
	raw, e := json.Marshal(view)
	if e != nil {
		return Outcome{}, e
	}
	// No issuance time or random ID in the calculation input: unchanged economic
	// inputs can reuse an immutable result without multiplying the amount.
	identity := digest(string(raw))
	fresh, e := reauthorize(ctx)
	if e != nil {
		return Outcome{}, e
	}
	if fresh.Principal() != p.Principal() {
		return Outcome{}, ident.ErrForbidden
	}
	expected := TrialJobInput(p.Principal(), in, batch)
	cmd := Command{l.Owner, "trial.complete", l.ID, identity, "synthetic internal comparison"}
	return a.s.executeChecked(ctx, cmd, false, func(c *sql.Conn) error {
		row, err := a.check(ctx, c, token, fresh, ident.Prepare, in.AgencyID, true)
		if err != nil {
			return err
		}
		if err = a.organizationContext(ctx, c, row, in.OrganizationID, in.AgencyID); err != nil {
			return err
		}
		if deadline <= time.Now().Unix() {
			return ident.ErrForbidden
		}
		return a.s.trialLease(ctx, c, l, expected)
	}, func(c *sql.Conn) (string, error) {
		dependency, err := a.trialDependencies(ctx, c, in, batch, view.SourceUsers)
		if err != nil {
			return "", err
		}
		if dependency != view.Dependencies {
			return "", ErrConflict
		}
		var id string
		err = c.QueryRowContext(ctx, "SELECT id FROM ref_calc_trial WHERE input_digest=?", identity).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			id, err = newID()
			if err != nil {
				return "", err
			}
			_, err = c.ExecContext(ctx, "INSERT INTO ref_calc_trial VALUES(?,?,?,?,?,?,?,?,?,?)", id, a.site, a.epoch, in.AgencyID, in.OrganizationID, batch, identity, view.Dependencies, string(raw), a.s.now().Unix())
		}
		if err != nil {
			return "", err
		}
		_, err = c.ExecContext(ctx, "UPDATE ref_job SET state='accepted',result_ref=?,completed_at=?,owner='',lease_until=0 WHERE id=?", id, a.s.now().Unix(), l.ID)
		return id, err
	})
}

// ReadTrial returns a stored result, never starts work or silently recomputes.
// Changed historical dependencies mask the old numeric result.
func (a *ContractTerms) ReadTrial(ctx context.Context, token string, p ident.Proof, id, batch, agency string) (TrialView, error) {
	if !validID(id) || !validDigest(batch) || !validID(agency) {
		return TrialView{}, ErrInvalid
	}
	var out TrialView
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := a.check(ctx, tx, token, p, ident.Read, agency, false)
		if e != nil {
			return e
		}
		var raw, org string
		e = tx.QueryRowContext(ctx, "SELECT payload,org_id FROM ref_calc_trial WHERE id=? AND site_id=? AND source_epoch=? AND agency_id=? AND batch_id=?", id, a.site, a.epoch, agency, batch).Scan(&raw, &org)
		if errors.Is(e, sql.ErrNoRows) {
			return ErrNotFound
		}
		if e != nil {
			return e
		}
		if e = a.organizationContext(ctx, tx, row, org, agency); e != nil {
			return e
		}
		if json.Unmarshal([]byte(raw), &out) != nil {
			return ErrSchema
		}
		current, e := a.trialDependencies(ctx, tx, TrialRequest{AgencyID: agency, OrganizationID: org}, batch, out.SourceUsers)
		if e != nil {
			return e
		}
		if current != out.Dependencies || !validTrialVersion(out) {
			out = TrialView{ID: id, Status: "stale", Reason: "dependencies_changed"}
		} else {
			out.ID = id
		}
		return nil
	})
	if e != nil {
		return TrialView{}, e
	}
	return out, nil
}
