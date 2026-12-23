//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
	"time"
)

func TestPGAuthReviewOutcome(t *testing.T) {
	f, b, m := authFixture(t)
	ctx := context.Background()
	a := AuthMaintenance{DB: f.db, Main: m}
	s := ledgerAuthority{DB: f.db, Main: m}
	read := func(t *testing.T, bb su.SessionBinding, k su.Scope, want error) {
		t.Helper()
		called := false
		result, e := su.WithAuthorizedRead(ctx, s, bb, k, false, func(context.Context) (int, error) { called = true; return 42, nil })
		if result != 0 || called || !errors.Is(e, want) {
			t.Errorf("want=%v got=%v result=%d called=%t", want, e, result, called)
		}
	}
	t.Run("missingGrant", func(t *testing.T) {
		other := b.Subject
		other.UserID = 8
		execSQL(t, f.db, "INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('main',1,8,'source')")
		if e := a.SetPrincipal(ctx, other, 0, true, "case-8"); e != nil {
			t.Fatal(e)
		}
		bb, e := a.CreateSession(ctx, other, 1, "case8", time.Hour)
		if e != nil {
			t.Fatal(e)
		}
		read(t, bb, hkScope, su.ErrForbidden)
	})
	t.Run("revoked", func(t *testing.T) {
		if e := a.RevokeSession(ctx, b); e != nil {
			t.Fatal(e)
		}
		read(t, b, hkScope, su.ErrUnauthenticated)
	})
	t.Run("revokeDuringRead", func(t *testing.T) {
		bb, e := a.CreateSession(ctx, b.Subject, 1, "case7", time.Hour)
		if e != nil {
			t.Fatal(e)
		}
		result, e := su.WithAuthorizedRead(ctx, s, bb, hkScope, false, func(context.Context) (int, error) {
			if e := a.RevokeSession(ctx, bb); e != nil {
				t.Fatal(e)
			}
			return 42, nil
		})
		if result != 0 || !errors.Is(e, su.ErrUnauthenticated) {
			t.Errorf("want unauthenticated got=%v result=%d", e, result)
		}
	})
}
func TestPGAuthReviewPaused(t *testing.T) {
	f, b, m := authFixture(t)
	ctx := context.Background()
	a := AuthMaintenance{DB: f.db, Main: m}
	if e := a.SetPrincipal(ctx, b.Subject, 1, false, "pause"); e != nil {
		t.Fatal(e)
	}
	g := AuthGrant{Scope: hkScope, Active: false, TTL: time.Hour, ApprovalRef: "remove-hk"}
	revoke := a.SetGrant(ctx, b.Subject, 2, 1, g)
	if e := a.SetPrincipal(ctx, b.Subject, 2, true, "resume-main"); e != nil {
		t.Fatal(e)
	}
	fresh, e := a.CreateSession(ctx, b.Subject, 3, "fresh", time.Hour)
	if e != nil {
		t.Fatal(e)
	}
	s := ledgerAuthority{DB: f.db, Main: m}
	if _, e = s.LoadAuthorization(ctx, b, hkScope); !errors.Is(e, su.ErrUnauthenticated) {
		t.Fatal("old binding", e)
	}
	result, e := su.WithAuthorizedRead(ctx, s, fresh, hkScope, false, func(context.Context) (int, error) { return 42, nil })
	if revoke != nil || result != 0 || !errors.Is(e, su.ErrForbidden) {
		t.Errorf("remove=%v after readmission fresh session: result=%d err=%v", revoke, result, e)
	}
}
func TestPGAuthReviewApproval(t *testing.T) {
	f, b, m := authFixture(t)
	ctx := context.Background()
	a := AuthMaintenance{DB: f.db, Main: m}
	if e := a.SetPrincipal(ctx, b.Subject, 1, true, "   "); !errors.Is(e, ErrAuthCommand) {
		t.Errorf("blank principal ref: %v", e)
	}
	var v int64
	if e := f.db.QueryRow("SELECT revision FROM site_usage.auth_principals WHERE user_id=7").Scan(&v); e != nil {
		t.Fatal(e)
	}
	if e := a.SetGrant(ctx, b.Subject, v, 1, AuthGrant{Scope: hkScope, Active: true, UsageRead: true, TTL: time.Hour, ApprovalRef: "　"}); !errors.Is(e, ErrAuthCommand) {
		t.Errorf("blank grant ref: %v", e)
	}
	var count int
	if e := f.db.QueryRow("SELECT count(*) FROM (SELECT approval_ref FROM site_usage.auth_principals UNION ALL SELECT approval_ref FROM site_usage.auth_grants) a WHERE approval_ref IN ('   ','　')").Scan(&count); e != nil {
		t.Fatal(e)
	}
	if count != 0 {
		t.Fatal("stored blank references", count)
	}
}
func TestPGAuthReviewB1EvidenceOnlySource(t *testing.T) {
	f, b, _ := authFixture(t)
	ctx := context.Background()
	source := syntheticDB(t)
	source.SetMaxOpenConns(1)
	source.SetMaxIdleConns(1)
	execSQL(t, source, "CREATE TEMP TABLE users(id bigint,role integer,status integer,deleted_at timestamptz);INSERT INTO users VALUES(7,10,1,NULL)")
	s := ledgerAuthority{DB: f.db, Main: MainSQLIdentity{DB: source, Epoch: 1, Dialect: "postgres"}}
	read := func(context.Context) (int, error) { return 42, nil }
	check := func() (int, error) { return su.WithAuthorizedRead(ctx, s, b, hkScope, false, read) }
	if n, e := check(); n != 42 || e != nil {
		t.Fatal(n, e)
	}
	t.Run("lowerAtFinal", func(t *testing.T) {
		n, e := su.WithAuthorizedRead(ctx, s, b, hkScope, false, func(context.Context) (int, error) {
			execSQL(t, source, "UPDATE users SET role=1")
			return 42, nil
		})
		if n != 0 || !errors.Is(e, su.ErrForbidden) {
			t.Fatal(n, e)
		}
	})
	t.Run("restoreAfterObserved", func(t *testing.T) {
		execSQL(t, source, "UPDATE users SET role=10")
		if n, e := check(); n != 42 || e != nil {
			t.Errorf("old binding after observed change result=%d err=%v", n, e)
		}
	})
	t.Run("betweenReads", func(t *testing.T) {
		a := AuthMaintenance{DB: f.db, Main: s.Main}
		bb, e := a.CreateSession(ctx, b.Subject, 1, "fresh_before_cycle", time.Hour)
		if e != nil {
			t.Fatal(e)
		}
		n, e := su.WithAuthorizedRead(ctx, s, bb, hkScope, false, func(context.Context) (int, error) {
			execSQL(t, source, "UPDATE users SET role=1")
			execSQL(t, source, "UPDATE users SET role=10")
			return 42, nil
		})
		if n != 42 || e != nil {
			t.Errorf("result after two commits=%d err=%v", n, e)
		}
	})
}
func TestPGAuthReviewWriter(t *testing.T) {
	f, b, m := authFixture(t)
	ctx := context.Background()
	w, e := NewWriter(f.client(t, f.spec.Writer), hkScope, testWriterBudget())
	if e != nil {
		t.Fatal(e)
	}
	tx, e := w.begin(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = tx.Rollback() }()
	a := AuthMaintenance{DB: f.db, Main: m}
	e = a.RevokeSession(ctx, b)
	if e != nil {
		t.Fatal("revoke with unrelated writer failed", e)
	}
	if e = tx.Rollback(); e != nil {
		t.Fatal(e)
	}
	if e != nil {
		return
	}
	var active bool
	if e = f.db.QueryRow("SELECT active FROM site_usage.auth_sessions WHERE session_id=$1", b.SessionID).Scan(&active); e != nil {
		t.Fatal(e)
	}
	t.Log("active after attempt", active)
	if active {
		t.Fatal("session remains active")
	}
}
func TestPGAuthReviewCAS(t *testing.T) {
	f, b, m := authFixture(t)
	ctx := context.Background()
	a := AuthMaintenance{DB: f.db, Main: m}
	s := ledgerAuthority{DB: f.db, Main: m}
	for i := 0; i < 3; i++ {
		_, e := a.CreateSession(ctx, b.Subject, 1, []string{"otherA", "otherB", "otherC"}[i], time.Hour)
		if e != nil {
			t.Fatal(e)
		}
	}
	if e := a.SetPrincipal(ctx, b.Subject, 1, false, "pause"); e != nil {
		t.Fatal(e)
	}
	if e := a.SetPrincipal(ctx, b.Subject, 2, true, "resume"); e != nil {
		t.Fatal(e)
	}
	var n int
	if e := f.db.QueryRow("SELECT count(*) FROM site_usage.auth_sessions WHERE NOT active AND revision=2").Scan(&n); e != nil || n != 4 {
		t.Fatal(n, e)
	}
	if _, e := s.LoadAuthorization(ctx, b, hkScope); !errors.Is(e, su.ErrUnauthenticated) {
		t.Fatal(e)
	}
	if _, e := a.CreateSession(ctx, b.Subject, 3, "otherB", time.Hour); !errors.Is(e, ErrAuthConflict) {
		t.Fatal(e)
	}
}
func TestPGAuthReviewRealMigration(t *testing.T) {
	f, b, m := authFixture(t)
	tx, e := f.db.Begin()
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = tx.Rollback() }()
	if _, e = tx.Exec("SELECT pg_catalog.pg_advisory_xact_lock($1)", MigrationLock); e != nil {
		t.Fatal(e)
	}
	a := AuthMaintenance{DB: f.db, Main: m}
	if e = a.RevokeSession(context.Background(), b); !errors.Is(e, ErrMigrationBusy) {
		t.Fatal(e)
	}
}
func TestPGAuthReviewDenyActiveGrantToPaused(t *testing.T) {
	f, b, m := authFixture(t)
	ctx := context.Background()
	a := AuthMaintenance{DB: f.db, Main: m}
	if e := a.SetPrincipal(ctx, b.Subject, 1, false, "pause"); e != nil {
		t.Fatal(e)
	}
	g := AuthGrant{Scope: hkScope, Active: true, UsageRead: true, TTL: time.Hour, ApprovalRef: "extend"}
	if e := a.SetGrant(ctx, b.Subject, 2, 1, g); !errors.Is(e, su.ErrForbidden) {
		t.Fatal(e)
	}
}
func TestPGAuthReviewNoSource(t *testing.T) {
	f, b, _ := authFixture(t)
	s := ledgerAuthority{DB: f.db}
	got, e := su.WithAuthorizedRead(context.Background(), s, b, hkScope, false, func(context.Context) (int, error) { t.Fatal("unexpected read"); return 1, nil })
	if got != 0 || !errors.Is(e, su.ErrAuthorityUnavailable) {
		t.Fatal(got, e)
	}
}
