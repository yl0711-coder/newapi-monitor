//go:build unix

package store

import (
	"context"
	"database/sql"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"strings"
	"testing"
	"time"
)

type testAuthority struct{}

func (testAuthority) Qualify(_ context.Context, subject ident.Subject) (ident.Qualification, error) {
	return ident.Qualification{Subject: subject, Enabled: true, Role: 100, AuthVersion: 7}, nil
}
func authFixture(t *testing.T, caps ...ident.Capability) (*Store, Options, *ident.Service, string, string) {
	t.Helper()
	s, o := fixture(t)
	recovery, e := s.Recovery(bg)
	if e != nil {
		t.Fatal(e)
	}
	staff, agency, principal := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("c", 32)
	staffToken, agentToken := strings.Repeat("e", 64), strings.Repeat("f", 64)
	issued := time.Now().Unix()
	capability := ident.Read | ident.Manage
	if len(caps) > 0 {
		capability = caps[0]
	}
	e = s.write(bg, func(c *sql.Conn) error {
		steps := []struct {
			sql  string
			args []any
		}{
			{"INSERT INTO ref_agency VALUES(?,?,1,1)", []any{agency, "synthetic agency"}},
			{"INSERT INTO ref_staff VALUES(?,'main','e1',101,'natural-person-1',1,1,1)", []any{staff}},
			{"INSERT INTO ref_grant_rev VALUES(?,1,?,'explicit-scope-1','operator','fixture')", []any{staff, int64(capability)}},
			{"INSERT INTO ref_scope VALUES('explicit-scope-1',0)", nil},
			{"INSERT INTO ref_scope_agency VALUES('explicit-scope-1',?)", []any{agency}},
			{"UPDATE ref_scope SET sealed=1 WHERE id='explicit-scope-1'", nil},
			{"INSERT INTO ref_grant_validity VALUES(?,1,'explicit-scope-1',?,?,'fixture-approval','another-person')", []any{staff, issued, issued + 86400}},
			{"INSERT INTO ref_principal VALUES(?,?,'synthetic-agent','',1,1,1)", []any{principal, agency}},
			{"INSERT INTO ref_session VALUES(0,?,?,'staff',?,NULL,1,1,7,?,?,?, ?,?)", []any{ident.Digest(staffToken), strings.Repeat("1", 32), staff, ident.Digest("monitor-instance-1"), recovery.Incarnation, strings.Repeat("2", 64), issued, issued + 3600}},
			{"INSERT INTO ref_session VALUES(1,?,?,'agent',NULL,?,1,1,0,'',?,?,?,?)", []any{ident.Digest(agentToken), strings.Repeat("3", 32), principal, recovery.Incarnation, strings.Repeat("4", 64), issued, issued + 3600}},
		}
		for _, step := range steps {
			if _, e := c.ExecContext(bg, step.sql, step.args...); e != nil {
				return e
			}
		}
		return nil
	})
	if e != nil {
		t.Fatal(e)
	}
	svc, e := ident.New(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	return s, o, svc, staffToken, agentToken
}
func TestCredentialChangesMustAdvanceVersions(t *testing.T) {
	s, _, _, _, _ := authFixture(t)
	for _, q := range []string{
		"UPDATE ref_staff SET enabled=0",
		"UPDATE ref_staff SET person_id='another-natural-person'",
		"UPDATE ref_staff SET source_epoch='e2'",
		"UPDATE ref_staff SET credential_revision=0",
		"UPDATE ref_principal SET enabled=0",
		"UPDATE ref_principal SET password_record='replaced'",
		"UPDATE ref_principal SET login_norm='another-agent'",
		"UPDATE ref_agency SET enabled=0",
		"UPDATE ref_grant_rev SET capabilities=1",
	} {
		t.Run(q, func(t *testing.T) {
			e := s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, q); return e })
			if e == nil {
				t.Fatal("revision/identity guard bypassed")
			}
		})
	}
}

func TestPersistentIdentityReadsLiveGrantAndAgency(t *testing.T) {
	s, _, svc, staffToken, agentToken := authFixture(t)
	proof, e := svc.AuthorizeStaff(bg, staffToken, "monitor-instance-1", ident.Manage)
	if e != nil || proof.Person() != "natural-person-1" || proof.Scope() != "explicit-scope-1" {
		t.Fatal(e)
	}
	agent, e := svc.AuthorizeAgent(bg, agentToken)
	if e != nil || agent.Agency() != strings.Repeat("b", 32) {
		t.Fatal(e)
	}
	if _, e = svc.AuthorizeStaff(bg, agentToken, "monitor-instance-1", ident.Read); e == nil {
		t.Fatal("portal crossed realm")
	}
	if _, e = svc.AuthorizeAgent(bg, staffToken); e == nil {
		t.Fatal("staff crossed realm")
	}
	e = s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "UPDATE ref_agency SET enabled=0,revision=revision+1")
		return e
	})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = svc.AuthorizeAgent(bg, agentToken); e == nil {
		t.Fatal("agency disable cached")
	}
	if e = s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "UPDATE ref_agency SET enabled=1,revision=revision+1")
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if _, e = svc.AuthorizeAgent(bg, agentToken); e == nil {
		t.Fatal("agency reenable revived old session")
	}
}
func TestIdentityRevalidationInWriteTransactionPreventsStaleProof(t *testing.T) {
	s, _, svc, staffToken, _ := authFixture(t)
	proof, e := svc.AuthorizeStaff(bg, staffToken, "monitor-instance-1", ident.Manage)
	if e != nil {
		t.Fatal(e)
	}
	e = s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "UPDATE ref_staff SET enabled=0,credential_revision=credential_revision+1")
		return e
	})
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.Execute(bg, command("requires-current-authority"), func(c *sql.Conn) (string, error) {
		current, e := ReadIdentitySession(bg, c, ident.Digest(staffToken))
		if e != nil {
			return "", e
		}
		if e = proof.Check(current, ident.Manage, time.Now()); e != nil {
			return "", e
		}
		return apply("should-not-write")(c)
	})
	if !errors.Is(e, ident.ErrForbidden) || count(t, s, "ref_engine_lock") != 0 || count(t, s, "ref_audit") != 0 {
		t.Fatal("stale proof wrote", e)
	}
	if e = s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "UPDATE ref_staff SET enabled=1,credential_revision=credential_revision+1")
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if _, e = svc.AuthorizeStaff(bg, staffToken, "monitor-instance-1", ident.Read); e == nil {
		t.Fatal("enable revived old credential")
	}
}
func TestPersistentIdentityRecoveryInvalidatesEvenAfterClearance(t *testing.T) {
	s, o, svc, staffToken, agentToken := authFixture(t)
	old, e := s.Recovery(bg)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.BeginRecovery(bg, "operator", "begin", "restore", RecoveryRequest{old.Incarnation, old.Epoch, "proof"}); e != nil {
		t.Fatal(e)
	}
	next, _ := s.Recovery(bg)
	if _, e = svc.AuthorizeAgent(bg, agentToken); e == nil {
		t.Fatal("quarantine allowed")
	}
	if _, e = s.CompleteRecovery(bg, "operator", "complete", "reviewed", clearance(next)); e != nil {
		t.Fatal(e)
	}
	for _, realm := range []string{"staff", "agent"} {
		if realm == "staff" {
			_, e = svc.AuthorizeStaff(bg, staffToken, "monitor-instance-1", ident.Read)
		} else {
			_, e = svc.AuthorizeAgent(bg, agentToken)
		}
		if e == nil {
			t.Fatal("old session revived", realm)
		}
	}
	s.Close()
	reopened, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close()
	restoredSvc, _ := ident.New(reopened, testAuthority{})
	if _, e = restoredSvc.AuthorizeAgent(bg, agentToken); e == nil {
		t.Fatal("restart revived session")
	}
}
func TestSessionSnapshotSurvivesNormalRestartAndCannotRebind(t *testing.T) {
	s, o, _, _, agentToken := authFixture(t)
	e := s.write(bg, func(c *sql.Conn) error {
		if _, e := c.ExecContext(bg, "INSERT INTO ref_agency VALUES(?,'other',1,1)", strings.Repeat("d", 32)); e != nil {
			return e
		}
		_, e := c.ExecContext(bg, "UPDATE ref_principal SET agency_id=?", strings.Repeat("d", 32))
		return e
	})
	if e == nil {
		t.Fatal("principal rebound")
	}
	s.Close()
	r, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	svc, _ := ident.New(r, testAuthority{})
	p, e := svc.AuthorizeAgent(bg, agentToken)
	if e != nil || p.Agency() != strings.Repeat("b", 32) {
		t.Fatal(p, e)
	}
}
