//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
	"time"
)

type qualifiedFake struct {
	*fakeLiveMain
	q   su.MainQualification
	err error
}

func (m *qualifiedFake) ReadMainQualification(context.Context, su.AccountRef) (su.MainQualification, error) {
	return m.q, m.err
}
func TestPGQualifiedSessionsPersistSourceAndNeverRestoreOldTickets(t *testing.T) {
	f, b, base, s := authRolesFixture(t)
	ctx := context.Background()
	m := &qualifiedFake{fakeLiveMain: base, q: su.MainQualification{Subject: b.Subject, SourceRevision: 7, Role: 10, Enabled: true}}
	session := f.client(t, s.Session)
	reader := f.client(t, s.Read)
	a := AuthMaintenance{session, m}
	cred := su.MainCredential{Subject: b.Subject, SourceRevision: 7}
	bound, e := a.CreateQualifiedSession(ctx, cred, 1, "source_bound", time.Hour)
	reviewOK(t, e)
	auth := QualifiedAuthority{reader, m}
	read := func(context.Context) (int, error) { return 42, nil }
	if got, e := su.WithAuthorizedRead(ctx, auth, bound, hkScope, false, read); e != nil || got != 42 {
		t.Fatal(got, e)
	}
	if _, e := auth.LoadAuthorization(ctx, b, hkScope); !errors.Is(e, su.ErrUnauthenticated) {
		t.Fatal("unbound legacy accepted", e)
	}
	got, e := su.WithAuthorizedRead(ctx, auth, bound, hkScope, false, func(context.Context) (int, error) {
		m.q.SourceRevision = 8
		m.q.Role = 1
		m.q.SourceRevision = 9
		m.q.Role = 10
		return 42, nil
	})
	if got != 0 || !errors.Is(e, su.ErrUnauthenticated) {
		t.Fatal("old source ticket restored", got, e)
	}
	if _, e = auth.LoadAuthorization(ctx, bound, hkScope); !errors.Is(e, su.ErrUnauthenticated) {
		t.Fatal(e)
	}
	cred.SourceRevision = 9
	fresh, e := a.CreateQualifiedSession(ctx, cred, 1, "fresh_source", time.Hour)
	reviewOK(t, e)
	if got, e = su.WithAuthorizedRead(ctx, auth, fresh, hkScope, false, read); got != 42 || e != nil {
		t.Fatal(got, e)
	}
	m.q.SourceRevision = 6 // positive version rollback must also reject
	if _, e = auth.LoadAuthorization(ctx, fresh, hkScope); !errors.Is(e, su.ErrUnauthenticated) {
		t.Fatal(e)
	}
	m.q.SourceRevision = 9
	m.err = errors.New("synthetic source unavailable")
	if _, e = auth.LoadAuthorization(ctx, fresh, hkScope); !errors.Is(e, su.ErrAuthorityUnavailable) {
		t.Fatal(e)
	}
	m.err = nil
	m.err = su.ErrUnauthenticated
	if _, e = auth.LoadAuthorization(ctx, fresh, hkScope); !errors.Is(e, su.ErrUnauthenticated) {
		t.Fatal(e)
	}
	m.err = nil
	m.q.Subject.SourceEpoch = 2
	if _, e = auth.LoadAuthorization(ctx, fresh, hkScope); !errors.Is(e, su.ErrAuthorityUnavailable) {
		t.Fatal(e)
	}
	// Binding is permanent even to the trusted maintenance identity.
	rejectSQL(t, f.db, "UPDATE site_usage.auth_session_sources SET source_revision=9 WHERE session_id='source_bound'", "23514")
	rejectSQL(t, f.db, "DELETE FROM site_usage.auth_session_sources WHERE session_id='source_bound'", "23514")
}
func TestPGQualifiedSessionSourceInsertFailureRollsBackSession(t *testing.T) {
	f, b, base, s := authRolesFixture(t)
	ctx := context.Background()
	m := &qualifiedFake{fakeLiveMain: base, q: su.MainQualification{Subject: b.Subject, SourceRevision: 7, Role: 10, Enabled: true}}
	execSQL(t, f.db, "ALTER TABLE site_usage.auth_session_sources ADD CONSTRAINT synthetic_failure CHECK(source_revision<>7)")
	a := AuthMaintenance{f.client(t, s.Session), m}
	if _, e := a.CreateQualifiedSession(ctx, su.MainCredential{Subject: b.Subject, SourceRevision: 7}, 1, "must_rollback", time.Hour); e == nil {
		t.Fatal("forced failure accepted")
	}
	var n int
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.auth_sessions WHERE session_id='must_rollback'").Scan(&n))
	if n != 0 {
		t.Fatal("session survived failed source binding")
	}
}
