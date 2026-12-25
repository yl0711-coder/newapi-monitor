package store

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type Command struct {
	Actor, Action, Key, RequestDigest, Reason string
}
type Outcome struct {
	Resource string
	Replayed bool
}

func validDigest(v string) bool {
	b, e := hex.DecodeString(v)
	return e == nil && len(b) == 32 && fmt.Sprintf("%x", b) == v
}
func (c Command) valid() bool {
	return validText(c.Actor, 160) && validText(c.Action, 80) && validText(c.Key, 96) && validText(c.Reason, 500) && validDigest(c.RequestDigest)
}
func (c Command) fingerprint() string { return digest(c.RequestDigest + "\x00" + c.Reason) }

// Execute is an INTERNAL storage primitive, not an authorization boundary.
// Every caller must authenticate before replay lookup and revalidate its live
// authorization/revision inside apply. Only resource IDs may be returned.
func (s *Store) Execute(ctx context.Context, c Command, apply func(*sql.Conn) (string, error)) (Outcome, error) {
	return s.execute(ctx, c, false, apply)
}
func (s *Store) execute(ctx context.Context, c Command, recoveryOperation bool, apply func(*sql.Conn) (string, error)) (Outcome, error) {
	return s.executeChecked(ctx, c, recoveryOperation, nil, apply)
}
func (s *Store) executeChecked(ctx context.Context, c Command, recoveryOperation bool, check func(*sql.Conn) error, apply func(*sql.Conn) (string, error)) (Outcome, error) {
	if !c.valid() || apply == nil {
		return Outcome{}, ErrInvalid
	}
	var out Outcome
	e := s.write(ctx, func(tx *sql.Conn) error {
		if !recoveryOperation {
			if _, e := activeRecovery(ctx, tx); e != nil {
				return e
			}
		}
		// Permission revalidation also precedes replay lookup. A replay must
		// never bypass a revocation which raced the preceding HTTP request.
		if check != nil {
			if e := check(tx); e != nil {
				return e
			}
		}
		var oldDigest, ref string
		e := tx.QueryRowContext(ctx, "SELECT request_digest,result_ref FROM ref_dedup WHERE actor=? AND action=? AND key=?", c.Actor, c.Action, c.Key).Scan(&oldDigest, &ref)
		if e == nil {
			if oldDigest != c.fingerprint() {
				return ErrConflict
			}
			out = Outcome{ref, true}
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		ref, e = apply(tx)
		if e != nil {
			return e
		}
		if !validText(ref, 160) {
			return ErrInvalid
		}
		r, e := tx.ExecContext(ctx, "INSERT INTO ref_audit(actor,action,resource,reason,occurred_at) VALUES(?,?,?,?,?)", c.Actor, c.Action, ref, c.Reason, s.now().Unix())
		if e != nil {
			return e
		}
		seq, e := r.LastInsertId()
		if e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, "INSERT INTO ref_dedup VALUES(?,?,?,?,?,?)", c.Actor, c.Action, c.Key, c.fingerprint(), ref, seq); e != nil {
			return e
		}
		out = Outcome{Resource: ref}
		return nil
	})
	if e != nil {
		return Outcome{}, e
	}
	return out, nil
}

// LookupCommand is the reconciliation path after an uncertain COMMIT. It does
// not retry the callback; a failed query must never be treated as "not committed".
func (s *Store) LookupCommand(ctx context.Context, c Command) (Outcome, error) {
	if !c.valid() {
		return Outcome{}, ErrInvalid
	}
	var out Outcome
	e := s.Read(ctx, func(tx *sql.Tx) error {
		var d string
		e := tx.QueryRowContext(ctx, "SELECT request_digest,result_ref FROM ref_dedup WHERE actor=? AND action=? AND key=?", c.Actor, c.Action, c.Key).Scan(&d, &out.Resource)
		if errors.Is(e, sql.ErrNoRows) {
			return ErrNotFound
		}
		if e != nil {
			return e
		}
		if d != c.fingerprint() {
			return ErrConflict
		}
		out.Replayed = true
		return nil
	})
	return out, e
}

type EngineScope struct{ SiteID, SourceEpoch, OriginalMonth string }

func (s EngineScope) valid() bool {
	t, e := time.Parse("2006-01", s.OriginalMonth)
	return e == nil && t.Year() >= 1970 && t.Format("2006-01") == s.OriginalMonth && validText(s.SiteID, 80) && validText(s.SourceEpoch, 80)
}

// RegisterEngine is write-once per original source month. Re-registering an
// identical lock is harmless; changing engines requires a separate reviewed
// migration/correction command which is intentionally not provided here.
func (s *Store) RegisterEngine(ctx context.Context, actor, key, reason string, scope EngineScope, engine, proof string) (Outcome, error) {
	if !scope.valid() || (engine != "legacy" && engine != "referral" && engine != "frozen") || !validText(proof, 160) {
		return Outcome{}, ErrInvalid
	}
	b, _ := json.Marshal(struct {
		Scope         EngineScope
		Engine, Proof string
	}{scope, engine, proof})
	c := Command{actor, "engine.register", key, digest(string(b)), reason}
	return s.Execute(ctx, c, func(tx *sql.Conn) (string, error) {
		var old, p string
		e := tx.QueryRowContext(ctx, "SELECT engine,proof_ref FROM ref_engine_lock WHERE site_id=? AND source_epoch=? AND original_month=?", scope.SiteID, scope.SourceEpoch, scope.OriginalMonth).Scan(&old, &p)
		if e == nil {
			if old != engine || p != proof {
				return "", ErrConflict
			}
		} else if errors.Is(e, sql.ErrNoRows) {
			_, e = tx.ExecContext(ctx, "INSERT INTO ref_engine_lock VALUES(?,?,?,?,?,1)", scope.SiteID, scope.SourceEpoch, scope.OriginalMonth, engine, proof)
			if e != nil {
				return "", e
			}
		} else {
			return "", e
		}
		return "engine:" + digest(string(b)), nil
	})
}
