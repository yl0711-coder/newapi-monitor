//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"sync"
	"testing"
	"time"
)

func TestPGAuthJournalReplayMismatchAndAuditAtomicity(t *testing.T) {
	f, b, m, s := authRolesFixture(t)
	ctx := context.Background()
	db := f.client(t, s.Admin)
	a := AuthMaintenance{db, m}
	c := AuthMutation{ID: "pause_audited", Subject: b.Subject, ApprovalRef: "approved", Principal: &PrincipalMutation{Expected: 1, Active: false}}
	r, e := a.ExecuteAuth(ctx, c)
	reviewOK(t, e)
	if r.Replay || r.Revision != 2 || r.Operation != "principal" {
		t.Fatal(r)
	}
	snapshot := func() (int, int) {
		var receipts, audits int
		reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.auth_command_receipts WHERE command_id=$1", c.ID).Scan(&receipts))
		reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.auth_mutation_audit WHERE actor=$1", s.Admin+"_login").Scan(&audits))
		return receipts, audits
	}
	nr, na := snapshot()
	if nr != 1 || na != 2 {
		t.Fatal(nr, na)
	} // principal pause and session revoke
	r, e = a.ExecuteAuth(ctx, c)
	reviewOK(t, e)
	if !r.Replay || r.Revision != 2 {
		t.Fatal(r)
	}
	if x, y := snapshot(); x != nr || y != na {
		t.Fatal("replay changed audit", x, y)
	}
	other := c
	other.ApprovalRef = "different"
	if _, e = a.ExecuteAuth(ctx, other); !errors.Is(e, ErrAuthCommandMismatch) {
		t.Fatal(e)
	}
	a.Main = nil // reconciliation never depends on upstream availability
	recovered, e := a.ReconcileAuth(ctx, c)
	reviewOK(t, e)
	if recovered.Revision != 2 || recovered.Replay {
		t.Fatal(recovered)
	}
	if _, e = a.ReconcileAuth(ctx, other); !errors.Is(e, ErrAuthCommandMismatch) {
		t.Fatal(e)
	}
	var linked int
	reviewOK(t, f.db.QueryRow(`SELECT count(*) FROM site_usage.auth_mutation_audit a
 JOIN site_usage.auth_command_receipts r USING(actor,transaction_id) WHERE r.command_id=$1`, c.ID).Scan(&linked))
	if linked != 2 {
		t.Fatal("audit not same transaction", linked)
	}
	for _, q := range []string{"DELETE FROM site_usage.auth_command_receipts", "UPDATE site_usage.auth_mutation_audit SET active=true"} {
		if _, e = db.ExecContext(ctx, q); e == nil {
			t.Fatal("journal mutable")
		}
	}
}
func TestPGAuthJournalConcurrentSameCommand(t *testing.T) {
	f, b, m, s := authRolesFixture(t)
	a := AuthMaintenance{f.client(t, s.Admin), m}
	ctx := context.Background()
	c := AuthMutation{ID: "same_concurrent", Subject: b.Subject, ApprovalRef: "approved", Principal: &PrincipalMutation{Expected: 1, Active: false}}
	var wg sync.WaitGroup
	wg.Add(2)
	start := make(chan struct{})
	results := make(chan AuthReceipt, 2)
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { defer wg.Done(); <-start; r, e := a.ExecuteAuth(ctx, c); results <- r; errs <- e }()
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)
	for e := range errs {
		reviewOK(t, e)
	}
	replay := 0
	for r := range results {
		if r.Replay {
			replay++
		}
	}
	if replay != 1 {
		t.Fatal(replay)
	}
	var version int
	reviewOK(t, f.db.QueryRow("SELECT revision FROM site_usage.auth_principals").Scan(&version))
	if version != 2 {
		t.Fatal(version)
	}
}
func TestPGAuthJournalFailedMutationLeavesNoReceipt(t *testing.T) {
	f, b, m, s := authRolesFixture(t)
	ctx := context.Background()
	a := AuthMaintenance{f.client(t, s.Admin), m}
	c := AuthMutation{ID: "failed_atomic", Subject: b.Subject, ApprovalRef: "approved", Principal: &PrincipalMutation{Expected: 99, Active: false}}
	if _, e := a.ExecuteAuth(ctx, c); !errors.Is(e, ErrAuthConflict) {
		t.Fatal(e)
	}
	if _, e := a.ReconcileAuth(ctx, c); !errors.Is(e, ErrAuthReceiptMissing) {
		t.Fatal(e)
	}
	execSQL(t, f.db, "ALTER TABLE site_usage.auth_mutation_audit ADD CONSTRAINT synthetic_audit_failure CHECK(user_id<>7) NOT VALID")
	c.Principal.Expected = 1
	if _, e := a.ExecuteAuth(ctx, c); e == nil {
		t.Fatal("audit failure committed")
	}
	if _, e := a.ReconcileAuth(ctx, c); !errors.Is(e, ErrAuthReceiptMissing) {
		t.Fatal(e)
	}
	var active bool
	var revision int
	reviewOK(t, f.db.QueryRow("SELECT active,revision FROM site_usage.auth_principals").Scan(&active, &revision))
	if !active || revision != 1 {
		t.Fatal("partial mutation", active, revision)
	}
}
func TestPGAuthJournalQualifiedIssueAndActorIsolation(t *testing.T) {
	f, b, base, s := authRolesFixture(t)
	ctx := context.Background()
	m := &qualifiedFake{fakeLiveMain: base, q: su.MainQualification{Subject: b.Subject, SourceRevision: 7, Role: 10, Enabled: true}}
	a := AuthMaintenance{f.client(t, s.Session), m}
	c := AuthMutation{ID: "qualified_issue", Subject: b.Subject, ApprovalRef: "login", Issue: &SessionIssue{PrincipalVersion: 1, SessionID: "journal_session", TTL: time.Hour, Credential: su.MainCredential{Subject: b.Subject, SourceRevision: 7}}}
	r, e := a.ExecuteAuth(ctx, c)
	reviewOK(t, e)
	if r.Session == nil || r.Session.SessionID != "journal_session" {
		t.Fatal(r)
	}
	r, e = a.ExecuteAuth(ctx, c)
	reviewOK(t, e)
	if !r.Replay {
		t.Fatal("not replay")
	}
	var revision int
	reviewOK(t, f.db.QueryRow("SELECT source_revision FROM site_usage.auth_session_sources WHERE session_id='journal_session'").Scan(&revision))
	if revision != 7 {
		t.Fatal(revision)
	}
	other := AuthMaintenance{f.client(t, s.Admin), m}
	if _, e = other.ReconcileAuth(ctx, c); !errors.Is(e, ErrAuthReceiptMissing) {
		t.Fatal("other actor receipt leaked", e)
	}
	// A denied operation must not leave a misleading committed reservation.
	bad := AuthMutation{ID: "session_cannot_pause", Subject: b.Subject, ApprovalRef: "bad-role", Principal: &PrincipalMutation{Expected: 1, Active: false}}
	if _, e = a.ExecuteAuth(ctx, bad); e == nil {
		t.Fatal("session capability changed principal")
	}
	if _, e = a.ReconcileAuth(ctx, bad); !errors.Is(e, ErrAuthReceiptMissing) {
		t.Fatal(e)
	}
}
