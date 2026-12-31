//go:build unix

package store

import (
	"database/sql"
	"errors"
	"math"
	"testing"
)

func clearance(r Recovery) RecoveryClearance {
	return RecoveryClearance{r.Incarnation, r.Epoch, "data:checked", "access:checked", "in-flight:checked"}
}
func TestRecoveryRotatesIdentityAndStopsOldWork(t *testing.T) {
	s, _, _, _ := queued(t)
	old, e := s.Recovery(bg)
	if e != nil {
		t.Fatal(e)
	}
	lease, e := s.Claim(bg, "worker")
	if e != nil {
		t.Fatal(e)
	}
	in := RecoveryRequest{old.Incarnation, old.Epoch, "closed-backup:checked"}
	first, e := s.BeginRecovery(bg, "operator", "begin", "isolated restore", in)
	if e != nil {
		t.Fatal(e)
	}
	changed, e := s.Recovery(bg)
	if e != nil || changed.Epoch != old.Epoch+1 || changed.Incarnation == old.Incarnation || changed.State != "quarantined" {
		t.Fatal(changed, e)
	}
	replay, e := s.BeginRecovery(bg, "operator", "begin", "isolated restore", in)
	if e != nil || !replay.Replayed || replay.Resource != first.Resource {
		t.Fatal(replay, e)
	}
	if _, e = s.BeginRecovery(bg, "operator", "different-key", "stale restore", in); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	if _, e = s.Claim(bg, "new-worker"); !errors.Is(e, ErrRecovery) {
		t.Fatal("quarantine ran worker", e)
	}
	if e = s.Finish(bg, lease, "wrong-result"); !errors.Is(e, ErrRecovery) {
		t.Fatal(e)
	}
	if _, e = s.Execute(bg, command("blocked"), apply("blocked")); !errors.Is(e, ErrRecovery) {
		t.Fatal(e)
	}
	if _, e = s.CompleteRecovery(bg, "operator", "end", "explicit clearance", clearance(changed)); e != nil {
		t.Fatal(e)
	}
	if e = s.Heartbeat(bg, lease); !errors.Is(e, ErrConflict) {
		t.Fatal("old lease revived", e)
	}
	current, _ := s.Recovery(bg)
	if current.Incarnation != changed.Incarnation || current.State != "active" {
		t.Fatal(current)
	}
	if _, e = s.Claim(bg, "worker"); !errors.Is(e, ErrNotFound) {
		t.Fatal("old work rerun", e)
	}
	var state string
	if e := s.Read(bg, func(tx *sql.Tx) error { return tx.QueryRow("SELECT state FROM ref_job").Scan(&state) }); e != nil {
		t.Fatal(e)
	}
	if state != "reconcile" {
		t.Fatal(state)
	}
	if count(t, s, "ref_audit") != 3 {
		t.Fatal("missing/replayed recovery audit")
	}
}
func TestRecoveryClearanceMustMatchAndHaveAllProofs(t *testing.T) {
	s, _ := fixture(t)
	r, _ := s.Recovery(bg)
	in := RecoveryRequest{r.Incarnation, r.Epoch, "proof"}
	if _, e := s.BeginRecovery(bg, "operator", "one", "restore", in); e != nil {
		t.Fatal(e)
	}
	r, _ = s.Recovery(bg)
	for _, v := range []RecoveryClearance{
		{r.Incarnation, r.Epoch, "", "access", "bank"},
		{in.ExpectedIncarnation, r.Epoch, "data", "access", "bank"},
		{r.Incarnation, r.Epoch - 1, "data", "access", "bank"},
	} {
		if _, e := s.CompleteRecovery(bg, "operator", "bad", "not-cleared", v); e == nil {
			t.Fatal("bad clearance", v)
		}
	}
	now, _ := s.Recovery(bg)
	if now.State != "quarantined" {
		t.Fatal("cleared without proof")
	}
}
func TestRecoveryAtomicFailureAndOverflow(t *testing.T) {
	for _, failure := range []string{"audit", "overflow"} {
		t.Run(failure, func(t *testing.T) {
			s, _ := fixture(t)
			r, _ := s.Recovery(bg)
			e := s.write(bg, func(c *sql.Conn) error {
				if failure == "audit" {
					_, e := c.ExecContext(bg, "CREATE TRIGGER fail_recovery_audit BEFORE INSERT ON ref_audit BEGIN SELECT RAISE(ABORT,'fixture'); END")
					return e
				}
				_, e := c.ExecContext(bg, "UPDATE ref_control SET recovery_epoch=?", int64(math.MaxInt64))
				return e
			})
			if e != nil {
				t.Fatal(e)
			}
			r, _ = s.Recovery(bg)
			if _, e = s.BeginRecovery(bg, "operator", "one", "restore", RecoveryRequest{r.Incarnation, r.Epoch, "proof"}); e == nil {
				t.Fatal("fault ignored")
			}
			after, _ := s.Recovery(bg)
			if after != r {
				t.Fatal("partial epoch", after, r)
			}
		})
	}
}
func TestRecoveryTokenPreventsSnapshotEpochReuse(t *testing.T) {
	s, _ := fixture(t)
	before, _ := s.Recovery(bg)
	if _, e := s.BeginRecovery(bg, "operator", "first", "restore", RecoveryRequest{before.Incarnation, before.Epoch, "proof"}); e != nil {
		t.Fatal(e)
	}
	first, _ := s.Recovery(bg)
	// Simulate a restored older control state in this isolated fixture. Reusing
	// epoch+1 alone would return the same number as the first recovery.
	e := s.write(bg, func(c *sql.Conn) error {
		if _, e := c.ExecContext(bg, "UPDATE ref_control SET recovery_epoch=?", before.Epoch); e != nil {
			return e
		}
		_, e := c.ExecContext(bg, "UPDATE ref_recovery SET incarnation=?,state='active'", before.Incarnation)
		return e
	})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.BeginRecovery(bg, "operator", "second", "second restore", RecoveryRequest{before.Incarnation, before.Epoch, "proof"}); e != nil {
		t.Fatal(e)
	}
	second, _ := s.Recovery(bg)
	if first.Epoch != second.Epoch || first.Incarnation == second.Incarnation {
		t.Fatal("snapshot token reuse", first, second)
	}
}
