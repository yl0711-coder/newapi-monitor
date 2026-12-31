package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"math"
)

type queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}
type Recovery struct {
	Epoch       int64
	Incarnation string
	State       string
}

func ReadRecovery(ctx context.Context, q queryer) (Recovery, error) {
	var r Recovery
	e := q.QueryRowContext(ctx, `SELECT c.recovery_epoch,r.incarnation,r.state
      FROM ref_control c JOIN ref_recovery r ON r.singleton=c.singleton WHERE c.singleton=1`).Scan(&r.Epoch, &r.Incarnation, &r.State)
	if e != nil {
		return Recovery{}, e
	}
	if r.Epoch < 1 || !validID(r.Incarnation) || (r.State != "active" && r.State != "quarantined") {
		return Recovery{}, ErrSchema
	}
	return r, nil
}
func activeRecovery(ctx context.Context, q queryer) (Recovery, error) {
	r, e := ReadRecovery(ctx, q)
	if e != nil {
		return r, e
	}
	if r.State != "active" {
		return r, ErrRecovery
	}
	return r, nil
}
func (s *Store) Recovery(ctx context.Context) (Recovery, error) {
	var r Recovery
	e := s.Read(ctx, func(tx *sql.Tx) error { var e error; r, e = ReadRecovery(ctx, tx); return e })
	return r, e
}

type RecoveryRequest struct {
	ExpectedIncarnation string
	ExpectedEpoch       int64
	EvidenceRef         string
}

// BeginRecovery is an OFFLINE operator primitive, never a public/admin route.
// The CLI must obtain the same writer lock, so a live runtime must first stop.
// It records no approval of balances, rights, external payments or evidence.
func (s *Store) BeginRecovery(ctx context.Context, actor, key, reason string, in RecoveryRequest) (Outcome, error) {
	if !validID(in.ExpectedIncarnation) || in.ExpectedEpoch < 1 || in.ExpectedEpoch == math.MaxInt64 || !validText(in.EvidenceRef, 160) {
		return Outcome{}, ErrInvalid
	}
	b, _ := json.Marshal(in)
	return s.execute(ctx, Command{actor, "recovery.begin", key, digest(string(b)), reason}, true, func(tx *sql.Conn) (string, error) {
		current, e := ReadRecovery(ctx, tx)
		if e != nil {
			return "", e
		}
		if current.Incarnation != in.ExpectedIncarnation || current.Epoch != in.ExpectedEpoch {
			return "", ErrConflict
		}
		next, e := newID()
		if e != nil {
			return "", e
		}
		if _, e = tx.ExecContext(ctx, "UPDATE ref_control SET recovery_epoch=recovery_epoch+1 WHERE singleton=1"); e != nil {
			return "", e
		}
		if _, e = tx.ExecContext(ctx, "UPDATE ref_recovery SET incarnation=?,state='quarantined',proof_ref=?,updated_at=? WHERE singleton=1", next, in.EvidenceRef, s.now().Unix()); e != nil {
			return "", e
		}
		// Existing accepted results remain financial evidence; all unfinished
		// work requires explicit review, never automatic rerun on restore.
		if _, e = tx.ExecContext(ctx, `UPDATE ref_job SET state='reconcile',owner='',lease_until=0
          WHERE state IN ('ready','running','staged','retry_wait')`); e != nil {
			return "", e
		}
		return next, nil
	})
}

type RecoveryClearance struct {
	ExpectedIncarnation                   string
	ExpectedEpoch                         int64
	DataProof, AccessProof, InFlightProof string
}

// CompleteRecovery only records an operator's explicit clearance references.
// Actual cross-checks/authorizers are the recovery runbook's responsibility.
// It cannot restore old credentials, leases, or business grants.
func (s *Store) CompleteRecovery(ctx context.Context, actor, key, reason string, in RecoveryClearance) (Outcome, error) {
	if !validID(in.ExpectedIncarnation) || in.ExpectedEpoch < 1 || !validText(in.DataProof, 160) || !validText(in.AccessProof, 160) || !validText(in.InFlightProof, 160) {
		return Outcome{}, ErrInvalid
	}
	b, _ := json.Marshal(in)
	return s.execute(ctx, Command{actor, "recovery.complete", key, digest(string(b)), reason}, true, func(tx *sql.Conn) (string, error) {
		r, e := ReadRecovery(ctx, tx)
		if e != nil {
			return "", e
		}
		if r.Incarnation != in.ExpectedIncarnation || r.Epoch != in.ExpectedEpoch || r.State != "quarantined" {
			return "", ErrConflict
		}
		_, e = tx.ExecContext(ctx, "UPDATE ref_recovery SET state='active',proof_ref=?,updated_at=? WHERE singleton=1", digest(string(b)), s.now().Unix())
		return r.Incarnation, e
	})
}
