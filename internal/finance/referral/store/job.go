package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
)

type JobInput struct{ Action, Scope, InputDigest string }
type Lease struct {
	ID, Owner, RecoveryID string
	Fence, Until          int64
}

// Enqueue persists at most 32 dispatchable jobs. Duplicate input does not reset
// attempts, checkpoints, or completion time. No worker is started by this API.
func (s *Store) Enqueue(ctx context.Context, actor, key, reason string, in JobInput) (Outcome, error) {
	if !validText(in.Action, 80) || !validText(in.Scope, 160) || !validDigest(in.InputDigest) {
		return Outcome{}, ErrInvalid
	}
	b, _ := json.Marshal(in)
	return s.Execute(ctx, Command{actor, "job.enqueue", key, digest(string(b)), reason}, func(c *sql.Conn) (string, error) {
		var id string
		e := c.QueryRowContext(ctx, "SELECT id FROM ref_job WHERE action=? AND scope=? AND input_digest=?", in.Action, in.Scope, in.InputDigest).Scan(&id)
		if e == nil {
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
		_, e = c.ExecContext(ctx, "INSERT INTO ref_job(id,action,scope,input_digest,state,created_at) VALUES(?,?,?,?,'ready',?)", id, in.Action, in.Scope, in.InputDigest, s.now().Unix())
		return id, e
	})
}
func (s *Store) Claim(ctx context.Context, owner string) (Lease, error) {
	if !validText(owner, 160) {
		return Lease{}, ErrInvalid
	}
	var out Lease
	e := s.write(ctx, func(c *sql.Conn) error {
		recovery, e := activeRecovery(ctx, c)
		if e != nil {
			return e
		}
		now := s.now().Unix()
		// Exhausted crash takeovers remain explicitly unresolved, not busy
		// forever and not silently accepted.
		if _, e := c.ExecContext(ctx, "UPDATE ref_job SET state='reconcile',owner='',lease_until=0 WHERE state IN ('running','staged') AND lease_until<=? AND attempts>=3", now); e != nil {
			return e
		}
		var f int64
		e = c.QueryRowContext(ctx, `SELECT id,fence FROM ref_job WHERE attempts<3 AND
            ((state IN ('ready','retry_wait') AND next_at<=?) OR
             (state IN ('running','staged') AND lease_until<=?))
            ORDER BY created_at,id LIMIT 1`, now, now).Scan(&out.ID, &f)
		// No work is not an error inside the transaction: exhaustion updates
		// above must still commit.
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		if f == math.MaxInt64 {
			return ErrConflict
		}
		out.Owner = owner
		out.Fence = f + 1
		out.Until = now + 60
		out.RecoveryID = recovery.Incarnation
		_, e = c.ExecContext(ctx, "UPDATE ref_job SET state='running',owner=?,fence=?,lease_until=?,attempts=attempts+1,recovery_id=? WHERE id=?", owner, out.Fence, out.Until, out.RecoveryID, out.ID)
		return e
	})
	if e != nil {
		return Lease{}, e
	}
	if out.ID == "" {
		return Lease{}, ErrNotFound
	}
	return out, nil
}
func (s *Store) leaseUpdate(ctx context.Context, l Lease, query string, args ...any) error {
	if !validID(l.ID) || !validText(l.Owner, 160) || l.Fence < 1 || !validID(l.RecoveryID) {
		return ErrInvalid
	}
	return s.write(ctx, func(c *sql.Conn) error {
		recovery, e := activeRecovery(ctx, c)
		if e != nil {
			return e
		}
		if recovery.Incarnation != l.RecoveryID {
			return ErrConflict
		}
		args = append(args, l.ID, l.Owner, l.Fence, s.now().Unix(), l.RecoveryID)
		r, e := c.ExecContext(ctx, query+" WHERE id=? AND owner=? AND fence=? AND lease_until>? AND recovery_id=? AND state IN ('running','staged')", args...)
		if e != nil {
			return e
		}
		n, e := r.RowsAffected()
		if e != nil {
			return e
		}
		if n != 1 {
			return ErrConflict
		}
		return nil
	})
}
func (s *Store) Heartbeat(ctx context.Context, l Lease) error {
	return s.leaseUpdate(ctx, l, "UPDATE ref_job SET lease_until=?", s.now().Unix()+60)
}
func (s *Store) Checkpoint(ctx context.Context, l Lease, checkpoint string) error {
	if len(checkpoint) > 4096 {
		return ErrInvalid
	}
	return s.leaseUpdate(ctx, l, "UPDATE ref_job SET checkpoint=?,state='staged'", checkpoint)
}
func (s *Store) Finish(ctx context.Context, l Lease, result string) error {
	if !validText(result, 160) {
		return ErrInvalid
	}
	return s.leaseUpdate(ctx, l, "UPDATE ref_job SET state='accepted',result_ref=?,completed_at=?,owner='',lease_until=0", result, s.now().Unix())
}

// FailTransient consumes the same total 3-attempt budget as crash takeover.
// Deterministic source quarantine and resolution will be implemented by the
// source module; a timeout is NEVER classified as corrupt evidence here.
func (s *Store) FailTransient(ctx context.Context, l Lease) error {
	if !validID(l.ID) || !validText(l.Owner, 160) || l.Fence < 1 {
		return ErrInvalid
	}
	return s.leaseUpdate(ctx, l, `UPDATE ref_job SET
        state=CASE WHEN attempts>=3 THEN 'reconcile' ELSE 'retry_wait' END,
        next_at=?+CASE WHEN attempts=1 THEN 5 ELSE 30 END,owner='',lease_until=0`, s.now().Unix())
}
