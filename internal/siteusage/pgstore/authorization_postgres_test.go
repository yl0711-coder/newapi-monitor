//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"os"
	"testing"
)

// Main primary adapter uses a connection-local synthetic users table; never a
// real source. The MySQL SQL spelling is checked separately before rollout.
func TestPGLiveMainIdentityAdapter(t *testing.T) {
	f, b, _ := authFixture(t)
	db, e := sql.Open("pgx", os.Getenv("SITE_USAGE_TEST_DSN"))
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	execSQL(t, db, "CREATE TEMP TABLE users(id bigint,role integer,status integer,deleted_at timestamptz);INSERT INTO users VALUES(7,10,1,NULL)")
	a := MainSQLIdentity{DB: db, Epoch: 1, Dialect: "postgres"}
	ctx := context.Background()
	if ok, e := a.IsMainAdministrator(ctx, b.Subject); !ok || e != nil {
		t.Fatal(ok, e)
	}
	for _, q := range []string{"UPDATE users SET role=1", "UPDATE users SET role=100,status=2", "UPDATE users SET status=1,deleted_at=clock_timestamp()", "DELETE FROM users"} {
		execSQL(t, db, q)
		if ok, e := a.IsMainAdministrator(ctx, b.Subject); ok || e != nil {
			t.Fatal(ok, e)
		}
	}
	b.Subject.SourceEpoch = 2
	if ok, e := a.IsMainAdministrator(ctx, b.Subject); ok || e == nil {
		t.Fatal(ok, e)
	}
	_ = f
}

type fakeLiveMain struct{ admin bool }

func (m *fakeLiveMain) IsMainAdministrator(context.Context, siteusage.AccountRef) (bool, error) {
	return m.admin, nil
}
func authFixture(t *testing.T) (*accessFixtureState, siteusage.SessionBinding, *fakeLiveMain) {
	f := accessFixture(t, true)
	execSQL(t, f.db, `INSERT INTO site_usage.auth_principals VALUES('main',1,7,1,true,'synthetic');
 INSERT INTO site_usage.auth_sessions VALUES('synthetic_session',1,7,1,true,clock_timestamp()+interval '1 hour');
 INSERT INTO site_usage.auth_grants VALUES(1,7,'aliyun-hk',1,1,true,true,false,clock_timestamp()+interval '1 hour','synthetic')`)
	return f, siteusage.SessionBinding{Subject: siteusage.AccountRef{Scope: siteusage.Scope{SiteID: siteusage.MainSite, SourceEpoch: 1}, UserID: 7}, SessionID: "synthetic_session", SessionVersion: 1}, &fakeLiveMain{true}
}
func TestPGPersistentAuthorization(t *testing.T) {
	f, b, m := authFixture(t)
	ctx := context.Background()
	a := ledgerAuthority{f.db, m}
	read := func(context.Context) (string, error) { return "result", nil }
	if got, e := siteusage.WithAuthorizedRead(ctx, a, b, hkScope, false, read); e != nil || got != "result" {
		t.Fatal(got, e)
	}
	// A fresh pool resolves durable rows without any memory-held grant cache.
	other, e := sql.Open("pgx", os.Getenv("SITE_USAGE_TEST_DSN"))
	if e != nil {
		t.Fatal(e)
	}
	defer other.Close()
	other.SetMaxOpenConns(1)
	fresh := ledgerAuthority{other, m}
	if st, e := fresh.LoadAuthorization(ctx, b, hkScope); e != nil || st.GrantRevision != 1 {
		t.Fatal(st, e)
	}
	execSQL(t, f.db, "UPDATE site_usage.auth_grants SET active=false,revision=revision+1")
	if got, e := siteusage.WithAuthorizedRead(ctx, fresh, b, hkScope, false, read); got != "" || !errors.Is(e, siteusage.ErrForbidden) {
		t.Fatal(got, e)
	}
	execSQL(t, f.db, "UPDATE site_usage.auth_grants SET active=true,revision=revision+1")
	if st, e := fresh.LoadAuthorization(ctx, b, hkScope); e != nil || st.GrantRevision != 3 {
		t.Fatal(st, e)
	}
	got, e := siteusage.WithAuthorizedRead(ctx, a, b, hkScope, false, func(context.Context) (string, error) {
		execSQL(t, f.db, "UPDATE site_usage.auth_grants SET active=false,revision=revision+1;UPDATE site_usage.auth_grants SET active=true,revision=revision+1")
		return "secret", nil
	})
	if got != "" || !errors.Is(e, siteusage.ErrAuthorizationChanged) {
		t.Fatal(got, e)
	}
	m.admin = false
	if got, e := siteusage.WithAuthorizedRead(ctx, a, b, hkScope, false, read); got != "" || !errors.Is(e, siteusage.ErrForbidden) {
		t.Fatal(got, e)
	}
	m.admin = true
	execSQL(t, f.db, "UPDATE site_usage.auth_sessions SET active=false,revision=revision+1")
	if _, e := a.LoadAuthorization(ctx, b, hkScope); !errors.Is(e, siteusage.ErrUnauthenticated) {
		t.Fatal(e)
	}
}
func TestPGAuthLedgerConstraintsAndServiceIsolation(t *testing.T) {
	f, _, _ := authFixture(t)
	for _, q := range []string{
		"UPDATE site_usage.auth_grants SET revision=1",
		"DELETE FROM site_usage.auth_sessions",
		"UPDATE site_usage.auth_sessions SET user_id=8,revision=revision+1",
		"UPDATE site_usage.auth_grants SET source_epoch=2,revision=revision+1",
		"UPDATE site_usage.auth_principals SET main_epoch=2,revision=revision+1",
		"UPDATE site_usage.auth_principals SET active=false",
		"UPDATE site_usage.auth_grants SET directory_read=true,usage_read=false,revision=revision+1",
	} {
		rejectSQL(t, f.db, q, "23514")
	}
	for _, role := range []string{f.spec.Writer, f.spec.Report, f.spec.Directory, f.spec.Ops} {
		db := f.client(t, role)
		for _, table := range []string{"auth_principals", "auth_sessions", "auth_grants"} {
			rejectSQL(t, db, "SELECT * FROM site_usage."+table, "42501")
		}
	}
	if e := InstallAccess(context.Background(), f.db, f.spec); e != nil {
		t.Fatal(e)
	}
}
