//go:build unix

package store

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func queued(t *testing.T) (*Store, JobInput, Outcome, *int64) {
	t.Helper()
	s, _ := fixture(t)
	now := int64(1796083200)
	s.now = func() time.Time { return time.Unix(now, 0) }
	in := JobInput{"import", "main:e1:2026-11", digest("source-fixture")}
	out, e := s.Enqueue(bg, "worker:operator", "enqueue", "synthetic import", in)
	if e != nil {
		t.Fatal(e)
	}
	return s, in, out, &now
}
func TestJobLeaseTakeoverFencesEveryWrite(t *testing.T) {
	s, _, out, now := queued(t)
	a, e := s.Claim(bg, "worker-a")
	if e != nil || a.ID != out.Resource || a.Fence != 1 {
		t.Fatal(a, e)
	}
	if e = s.Checkpoint(bg, a, "page-1"); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Claim(bg, "worker-b"); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
	*now += 60
	if e = s.Heartbeat(bg, a); !errors.Is(e, ErrConflict) {
		t.Fatal("expired revived", e)
	}
	b, e := s.Claim(bg, "worker-b")
	if e != nil || b.Fence != 2 || b.ID != a.ID {
		t.Fatal(b, e)
	}
	for _, op := range []func() error{
		func() error { return s.Heartbeat(bg, a) },
		func() error { return s.Checkpoint(bg, a, "stale") },
		func() error { return s.Finish(bg, a, "bad") },
		func() error { return s.FailTransient(bg, a) },
	} {
		if e = op(); !errors.Is(e, ErrConflict) {
			t.Fatal("stale writer accepted", e)
		}
	}
	var checkpoint string
	if e := s.Read(bg, func(tx *sql.Tx) error { return tx.QueryRow("SELECT checkpoint FROM ref_job").Scan(&checkpoint) }); e != nil {
		t.Fatal(e)
	}
	if checkpoint != "page-1" {
		t.Fatal("lost checkpoint", checkpoint)
	}
	if e = s.Heartbeat(bg, b); e != nil {
		t.Fatal(e)
	}
	if e = s.Finish(bg, b, "accepted:batch-1"); e != nil {
		t.Fatal(e)
	}
	if e = s.Finish(bg, b, "again"); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
}
func TestJobDuplicateKeepsCompletionAndCheckpoint(t *testing.T) {
	s, in, first, now := queued(t)
	l, e := s.Claim(bg, "worker")
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Finish(bg, l, "batch-one"); e != nil {
		t.Fatal(e)
	}
	*now += 3600
	duplicate, e := s.Enqueue(bg, "worker:operator", "another-command", "replay input", in)
	if e != nil || first.Resource != duplicate.Resource || count(t, s, "ref_job") != 1 {
		t.Fatal(duplicate, e)
	}
	var stamp int64
	if e = s.Read(bg, func(tx *sql.Tx) error { return tx.QueryRow("SELECT completed_at FROM ref_job").Scan(&stamp) }); e != nil || stamp != *now-3600 {
		t.Fatal("completion changed", stamp, e)
	}
	if _, e = s.Claim(bg, "worker"); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
}
func TestJobBoundedRetriesAndBackoff(t *testing.T) {
	s, _, _, now := queued(t)
	for attempt := int64(1); attempt <= 3; attempt++ {
		l, e := s.Claim(bg, "worker")
		if e != nil {
			t.Fatal(e)
		}
		if e = s.FailTransient(bg, l); e != nil {
			t.Fatal(e)
		}
		if _, e = s.Claim(bg, "worker"); !errors.Is(e, ErrNotFound) {
			t.Fatal("backoff ignored", e)
		}
		if attempt == 1 {
			*now += 5
		} else {
			*now += 30
		}
	}
	var state string
	if e := s.Read(bg, func(tx *sql.Tx) error { return tx.QueryRow("SELECT state FROM ref_job").Scan(&state) }); e != nil || state != "reconcile" {
		t.Fatal(state, e)
	}
	if _, e := s.Claim(bg, "worker"); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
}
func TestExhaustedCrashJobDoesNotBlockNextJob(t *testing.T) {
	s, _, _, now := queued(t)
	for i := 0; i < 3; i++ {
		if _, e := s.Claim(bg, "crashed"); e != nil {
			t.Fatal(e)
		}
		*now += 61
	}
	if _, e := s.Claim(bg, "cleanup"); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
	var state string
	if e := s.Read(bg, func(tx *sql.Tx) error { return tx.QueryRow("SELECT state FROM ref_job").Scan(&state) }); e != nil {
		t.Fatal(e)
	}
	if state != "reconcile" {
		t.Fatal("exhaustion rollback", state)
	}
	n, e := s.Enqueue(bg, "actor", "second", "new input", JobInput{"import", "other", digest("other")})
	if e != nil {
		t.Fatal(e)
	}
	l, e := s.Claim(bg, "normal")
	if e != nil || l.ID != n.Resource {
		t.Fatal("normal blocked", l, e)
	}
}
func TestQueueBudgetAndRejections(t *testing.T) {
	s, in, _, _ := queued(t)
	for i := 1; i < 32; i++ {
		in.Scope = fmt.Sprint("scope-", i)
		if _, e := s.Enqueue(bg, "actor", fmt.Sprint("key-", i), "fixture", in); e != nil {
			t.Fatal(i, e)
		}
	}
	in.Scope = "overflow"
	if _, e := s.Enqueue(bg, "actor", "overflow", "fixture", in); !errors.Is(e, ErrBusy) {
		t.Fatal(e)
	}
	if count(t, s, "ref_job") != 32 || count(t, s, "ref_audit") != 32 {
		t.Fatal("partial overflow")
	}
	if _, e := s.Enqueue(bg, "actor", "invalid", "fixture", JobInput{}); !errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
	if e := s.Checkpoint(bg, Lease{}, ""); !errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
}
func TestMigrationFailureIsAtomicAndRetryable(t *testing.T) {
	original := foundationSQL
	defer func() { foundationSQL = original }()
	foundationSQL = original + "; INVALID SYNTHETIC MIGRATION"
	o := Options{Directory: filepath.Join(t.TempDir(), "referral"), Environment: "synthetic"}
	if _, e := Initialize(bg, o); e == nil {
		t.Fatal("broken migration installed")
	}
	foundationSQL = original
	id, e := Initialize(bg, o)
	if e != nil {
		t.Fatal("could not resume", e)
	}
	o.DatabaseID = id.DatabaseID
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if count(t, s, "ref_schema_migration") != SchemaVersion {
		t.Fatal("partial migration")
	}
}
