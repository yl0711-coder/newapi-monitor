package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

// ReconJobState is deliberately status-only. Source bodies and financial facts
// are not returned by a job-status query.
type ReconJobState struct {
	ID, State string
	Attempts  int64
}

func (a *ContractTerms) EnqueueRecon(ctx context.Context, token string, p ident.Proof, agency, key, reason string, permit recon.Permit, receipt string, revision int64) (Outcome, error) {
	if !validDigest(receipt) || revision < 0 || revision == math.MaxInt64 {
		return Outcome{}, ErrInvalid
	}
	in := ReconJobInput(permit, receipt)
	body, _ := json.Marshal(struct {
		ID       string
		Revision int64
	}{receipt, revision})
	checkpoint := "recon:" + digest(string(body))
	payload := struct {
		Input              JobInput
		Agency, Checkpoint string
	}{in, agency, checkpoint}
	return a.s.executeChecked(ctx, adminCommand(p, "recon.enqueue", key, reason, payload), false,
		func(c *sql.Conn) error { return a.RequireAgency(ctx, c, token, p, ident.Prepare, agency, true) },
		func(c *sql.Conn) (string, error) {
			var id, old string
			e := c.QueryRowContext(ctx, "SELECT id,checkpoint FROM ref_job WHERE action=? AND scope=? AND input_digest=?", in.Action, in.Scope, in.InputDigest).Scan(&id, &old)
			if e == nil {
				if old != checkpoint {
					return "", ErrConflict
				}
				return id, nil
			}
			if !errors.Is(e, sql.ErrNoRows) {
				return "", e
			}
			var n int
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
			_, e = c.ExecContext(ctx, "INSERT INTO ref_job(id,action,scope,input_digest,state,checkpoint,created_at) VALUES(?,?,?,?,'ready',?,?)", id, in.Action, in.Scope, in.InputDigest, checkpoint, a.s.now().Unix())
			return id, e
		})
}

func (a *ContractTerms) ReconJob(ctx context.Context, token string, p ident.Proof, agency, id string, expected JobInput) (ReconJobState, error) {
	if !validID(id) {
		return ReconJobState{}, ErrInvalid
	}
	var out ReconJobState
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		if err := a.RequireAgency(ctx, tx, token, p, ident.Read, agency, false); err != nil {
			return err
		}
		var action, scope, hash string
		err := tx.QueryRowContext(ctx, "SELECT id,state,attempts,action,scope,input_digest FROM ref_job WHERE id=?", id).Scan(&out.ID, &out.State, &out.Attempts, &action, &scope, &hash)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if action != expected.Action || scope != expected.Scope || hash != expected.InputDigest {
			return ErrNotFound
		}
		return nil
	})
	if e != nil {
		return ReconJobState{}, e
	}
	return out, nil
}

// ClaimRecon is an INTERNAL executor primitive and cannot claim unrelated jobs.
// The application must check its current catalog and staff authorization first.
func (s *Store) ClaimRecon(ctx context.Context, id, owner string, expected JobInput) (Lease, error) {
	if !validID(id) || !validText(owner, 160) {
		return Lease{}, ErrInvalid
	}
	var out Lease
	err := s.write(ctx, func(c *sql.Conn) error {
		r, e := activeRecovery(ctx, c)
		if e != nil {
			return e
		}
		var action, scope, hash, state string
		var fence, until, next, attempts int64
		e = c.QueryRowContext(ctx, "SELECT action,scope,input_digest,state,fence,lease_until,next_at,attempts FROM ref_job WHERE id=?", id).Scan(&action, &scope, &hash, &state, &fence, &until, &next, &attempts)
		if e != nil {
			return e
		}
		if (action != "recon.import" && action != "trial.calculate" && action != "daily.import" && action != "daily.calculate") || action != expected.Action || scope != expected.Scope || hash != expected.InputDigest {
			return ErrNotFound
		}
		now := s.now().Unix()
		if attempts >= 3 || fence == math.MaxInt64 || next > now || !(state == "ready" || state == "retry_wait" || (state == "running" || state == "staged") && until <= now) {
			return ErrConflict
		}
		out = Lease{ID: id, Owner: owner, RecoveryID: r.Incarnation, Fence: fence + 1, Until: now + 60}
		_, e = c.ExecContext(ctx, "UPDATE ref_job SET state='running',owner=?,recovery_id=?,fence=?,lease_until=?,attempts=attempts+1 WHERE id=?", owner, r.Incarnation, out.Fence, out.Until, id)
		return e
	})
	if err != nil {
		return Lease{}, err
	}
	return out, nil
}
