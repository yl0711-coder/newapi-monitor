//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
	"time"
)

func authRolesFixture(t *testing.T) (*accessFixtureState, su.SessionBinding, *fakeLiveMain, AuthAccessSpec) {
	t.Helper()
	f, b, m := authFixture(t)
	s := AuthAccessSpec{"site_usage_test_auth_read", "site_usage_test_auth_session", "site_usage_test_auth_admin", "local-synthetic"}
	for _, r := range s.roles() {
		f.roles = append(f.roles, r.name)
		execSQL(t, f.db, "CREATE ROLE "+quoteAccessIdentifier(r.name)+" NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS")
	}
	reviewOK(t, InstallAuthAccess(context.Background(), f.db, s))
	return f, b, m, s
}
func TestPGAuthDedicatedCapabilities(t *testing.T) {
	f, b, m, s := authRolesFixture(t)
	ctx := context.Background()
	read := f.client(t, s.Read)
	session := f.client(t, s.Session)
	admin := f.client(t, s.Admin)
	authority := ledgerAuthority{read, m}
	if _, e := authority.LoadAuthorization(ctx, b, hkScope); e != nil {
		t.Fatal(e)
	}
	maker := AuthMaintenance{session, m}
	issued, e := maker.CreateSession(ctx, b.Subject, 1, "role_bound_session", time.Hour)
	reviewOK(t, e)
	if issued.Subject != b.Subject {
		t.Fatal(issued)
	}
	// Session service cannot enroll principals or modify grants.
	if e = maker.SetPrincipal(ctx, b.Subject, 1, false, "not-session-capability"); e == nil {
		t.Fatal("session role changed principal")
	}
	g := AuthGrant{Scope: hkScope, Active: true, UsageRead: true, TTL: time.Hour, ApprovalRef: "synthetic"}
	if e = maker.SetGrant(ctx, b.Subject, 1, 1, g); e == nil {
		t.Fatal("session role changed grant")
	}
	maint := AuthMaintenance{admin, m}
	if _, e = maint.CreateSession(ctx, b.Subject, 1, "admin_must_not_issue", time.Hour); e == nil {
		t.Fatal("admin issued session")
	}
	reviewOK(t, maint.SetGrant(ctx, b.Subject, 1, 1, g))
	reviewOK(t, maker.RevokeSession(ctx, issued))
	if _, e = authority.LoadAuthorization(ctx, issued, hkScope); !errors.Is(e, su.ErrUnauthenticated) {
		t.Fatal(e)
	}
	reviewOK(t, maint.SetPrincipal(ctx, b.Subject, 1, false, "pause"))
	var count int
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.auth_sessions WHERE active").Scan(&count))
	if count != 0 {
		t.Fatal("pause left valid sessions", count)
	}
	// Every capability lacks arbitrary business/DDL and cannot mutate the registry.
	for _, db := range []*sql.DB{read, session, admin} {
		for _, q := range []string{"SELECT * FROM site_usage.profile_versions", "SELECT * FROM site_usage.accounts", "DELETE FROM site_usage.auth_access", "CREATE TABLE site_usage.should_not_exist(id int)"} {
			if _, e = db.ExecContext(ctx, q); e == nil {
				t.Fatal("excess privilege", q)
			}
		}
	}
	for _, db := range []*sql.DB{session, admin} {
		if _, e = (ledgerAuthority{db, m}).LoadAuthorization(ctx, b, hkScope); !errors.Is(e, su.ErrAuthorityUnavailable) {
			t.Fatal("wrong authority capability", e)
		}
	}
	if e = (AuthMaintenance{read, m}).SetPrincipal(ctx, b.Subject, 2, false, "bad-role"); !errors.Is(e, ErrAccessUnsafe) {
		t.Fatal(e)
	}
	// Installing ordinary scoped roles must still understand auth ACLs.
	reviewOK(t, InstallAccess(ctx, f.db, f.spec))
	reviewOK(t, InstallAuthAccess(ctx, f.db, s))
}
func TestPGAuthAccessRefusesDriftWithoutRepair(t *testing.T) {
	f, _, _, s := authRolesFixture(t)
	ctx := context.Background()
	execSQL(t, f.db, "GRANT SELECT ON site_usage.accounts TO "+quoteAccessIdentifier(s.Read))
	if e := InstallAuthAccess(ctx, f.db, s); !errors.Is(e, ErrAccessUnsafe) {
		t.Fatal(e)
	}
	var has bool
	reviewOK(t, f.db.QueryRow("SELECT has_table_privilege($1,'site_usage.accounts','SELECT')", s.Read).Scan(&has))
	if !has {
		t.Fatal("silently repaired drift")
	}
	execSQL(t, f.db, "REVOKE SELECT ON site_usage.accounts FROM "+quoteAccessIdentifier(s.Read))
	reviewOK(t, InstallAuthAccess(ctx, f.db, s))
	bad := s
	bad.Read = s.Session
	if e := InstallAuthAccess(ctx, f.db, bad); !errors.Is(e, ErrAccessSpec) {
		t.Fatal(e)
	}
	bad = s
	bad.ApprovalRef = "bad\nref"
	if e := InstallAuthAccess(ctx, f.db, bad); !errors.Is(e, ErrAccessSpec) {
		t.Fatal(e)
	}
}
func TestPGAuthAccessRefusesOIDReplacement(t *testing.T) {
	f, _, _, s := authRolesFixture(t)
	ctx := context.Background()
	execSQL(t, f.db, "DROP OWNED BY "+quoteAccessIdentifier(s.Read)+";DROP ROLE "+quoteAccessIdentifier(s.Read)+";CREATE ROLE "+quoteAccessIdentifier(s.Read)+" NOLOGIN NOINHERIT")
	if e := InstallAuthAccess(ctx, f.db, s); !errors.Is(e, ErrAccessBound) {
		t.Fatal("OID silently rebound", e)
	}
}

func TestPGAuthRuntimeRefusesMembershipAndOwnershipDrift(t *testing.T) {
	f, b, m, s := authRolesFixture(t)
	ctx := context.Background()
	reader := f.client(t, s.Read)
	a := ledgerAuthority{reader, m}
	check := func(want bool) {
		_, e := a.LoadAuthorization(ctx, b, hkScope)
		if want && e != nil || !want && !errors.Is(e, su.ErrAuthorityUnavailable) {
			t.Fatal(want, e)
		}
	}
	check(true)
	execSQL(t, f.db, "GRANT "+quoteAccessIdentifier(f.spec.Writer)+" TO "+quoteAccessIdentifier(s.Read+"_login"))
	check(false)
	execSQL(t, f.db, "REVOKE "+quoteAccessIdentifier(f.spec.Writer)+" FROM "+quoteAccessIdentifier(s.Read+"_login"))
	check(true)
	execSQL(t, f.db, "CREATE TABLE public.p02_unrelated(id int);ALTER TABLE public.p02_unrelated OWNER TO "+quoteAccessIdentifier(s.Read))
	check(false)
	execSQL(t, f.db, "DROP TABLE public.p02_unrelated")
	check(true)
	execSQL(t, f.db, "GRANT "+quoteAccessIdentifier(f.spec.Writer)+" TO "+quoteAccessIdentifier(s.Read))
	check(false)
	if e := InstallAuthAccess(ctx, f.db, s); !errors.Is(e, ErrAccessUnsafe) {
		t.Fatal(e)
	}
	execSQL(t, f.db, "REVOKE "+quoteAccessIdentifier(f.spec.Writer)+" FROM "+quoteAccessIdentifier(s.Read))
	check(true)
}
