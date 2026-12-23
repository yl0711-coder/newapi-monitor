//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
	"time"
)

func TestPGAuthCommandsPersistAndRevoke(t *testing.T) {
	f, b, m := authFixture(t)
	a := AuthMaintenance{DB: f.db, Main: m}
	ctx := context.Background()
	bind, e := a.CreateSession(ctx, b.Subject, 1, "new_session", time.Hour)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = a.CreateSession(ctx, b.Subject, 1, "new_session", time.Hour); !errors.Is(e, ErrAuthConflict) {
		t.Fatal("sid reused", e)
	}
	g := AuthGrant{Scope: hkScope, Active: false, UsageRead: true, TTL: time.Hour, ApprovalRef: "test-command"}
	if e = a.SetGrant(ctx, b.Subject, 1, 1, g); e != nil {
		t.Fatal(e)
	}
	if e = a.SetGrant(ctx, b.Subject, 1, 1, g); !errors.Is(e, ErrAuthConflict) {
		t.Fatal(e)
	}
	g.Active = true
	if e = a.SetGrant(ctx, b.Subject, 1, 2, g); e != nil {
		t.Fatal(e)
	}
	if e = a.SetPrincipal(ctx, b.Subject, 1, false, "revoke"); e != nil {
		t.Fatal(e)
	}
	if e = a.SetPrincipal(ctx, b.Subject, 2, true, "readmit"); e != nil {
		t.Fatal(e)
	}
	authority := ledgerAuthority{DB: f.db, Main: m}
	if _, e = authority.LoadAuthorization(ctx, bind, hkScope); !errors.Is(e, siteusage.ErrUnauthenticated) {
		t.Fatal("old session revived", e)
	}
	if _, e = a.CreateSession(ctx, b.Subject, 1, "stale", time.Hour); !errors.Is(e, ErrAuthConflict) {
		t.Fatal(e)
	}
	fresh, e := a.CreateSession(ctx, b.Subject, 3, "fresh_session", time.Hour)
	if e != nil {
		t.Fatal(e)
	}
	if st, e := authority.LoadAuthorization(ctx, fresh, hkScope); e != nil || !st.SessionActive || st.MainRevision != 3 || st.GrantRevision != 3 {
		t.Fatal(st, e)
	}
	if e = a.RevokeSession(ctx, fresh); e != nil {
		t.Fatal(e)
	}
	if e = a.RevokeSession(ctx, fresh); !errors.Is(e, ErrAuthConflict) {
		t.Fatal(e)
	}
	if _, e = authority.LoadAuthorization(ctx, fresh, hkScope); !errors.Is(e, siteusage.ErrUnauthenticated) {
		t.Fatal(e)
	}
}
func TestPGAuthEnrollmentAndFailures(t *testing.T) {
	f, b, m := authFixture(t)
	ctx := context.Background()
	a := AuthMaintenance{DB: f.db, Main: m}
	other := b.Subject
	other.UserID = 8
	execSQL(t, f.db, "INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('main',1,8,'source')")
	if e := a.SetPrincipal(ctx, other, 0, true, "new-subject"); e != nil {
		t.Fatal(e)
	}
	if e := a.SetPrincipal(ctx, other, 0, true, "duplicate"); !errors.Is(e, ErrAuthConflict) {
		t.Fatal(e)
	}
	g := AuthGrant{Scope: hkScope, Active: true, UsageRead: true, TTL: time.Hour, ApprovalRef: "new-grant"}
	if e := a.SetGrant(ctx, other, 1, 0, g); e != nil {
		t.Fatal(e)
	}
	g.Scope.SourceEpoch = 99
	if e := a.SetGrant(ctx, other, 1, 0, g); e == nil {
		t.Fatal("missing origin")
	}
	var count int
	if e := f.db.QueryRow("SELECT count(*) FROM site_usage.auth_grants WHERE user_id=8").Scan(&count); e != nil || count != 1 {
		t.Fatal(count, e)
	}
	m.admin = false
	if _, e := a.CreateSession(ctx, other, 1, "forbidden", time.Hour); !errors.Is(e, siteusage.ErrForbidden) {
		t.Fatal(e)
	}
	if e := a.SetPrincipal(ctx, other, 1, true, "not-admin"); !errors.Is(e, siteusage.ErrForbidden) {
		t.Fatal(e)
	}
	if e := a.SetPrincipal(ctx, other, 1, false, "still-can-revoke"); e != nil {
		t.Fatal(e)
	}
}
