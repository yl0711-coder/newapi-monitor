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

func reviewOK(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func TestPGReviewMigrationLegacyCommitDuringWait(t *testing.T) {
	for _, iso := range []string{"READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE", "shared"} {
		t.Run(iso, func(t *testing.T) {
			f := legacyDirectoryFixture(t)
			migrateThrough(t, f.db, 5)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			db := syntheticDB(t)
			db.SetMaxOpenConns(1)
			if iso != "shared" {
				execSQL(t, db, "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL "+iso)
			}
			var mp, hp int
			var before string
			reviewOK(t, db.QueryRow("SHOW default_transaction_isolation").Scan(&before))
			reviewOK(t, db.QueryRow("SELECT pg_backend_pid()").Scan(&mp))
			old, e := f.db.BeginTx(ctx, nil)
			reviewOK(t, e)
			defer func() { _ = old.Rollback() }()
			reviewOK(t, old.QueryRow("SELECT pg_backend_pid()").Scan(&hp))
			if iso == "shared" {
				_, e = old.Exec("SELECT pg_advisory_xact_lock_shared($1)", MigrationLock)
				reviewOK(t, e)
			}
			name := "A"
			reviewOK(t, writeProfileVersion(ctx, old, 1, &name, true, true))
			type res struct {
				n int
				e error
			}
			done := make(chan res, 1)
			go func() { n, e := Migrate(ctx, db); done <- res{n, e} }()
			var got res
			if iso == "shared" {
				got = <-done
				if !errors.Is(got.e, ErrMigrationBusy) || got.n != 0 {
					t.Fatal(got)
				}
				reviewOK(t, old.Commit())
				got.n, got.e = Migrate(ctx, db)
			} else {
				blocked := false
				end := time.Now().Add(190 * time.Millisecond)
				for !blocked && time.Now().Before(end) {
					reviewOK(t, f.db.QueryRowContext(ctx, "SELECT $1::int=ANY(pg_blocking_pids($2::int))", hp, mp).Scan(&blocked))
					if !blocked {
						time.Sleep(time.Millisecond)
					}
				}
				if !blocked {
					reviewOK(t, old.Rollback())
					t.Fatal("barrier absent", <-done)
				}
				reviewOK(t, old.Commit())
				got = <-done
			}
			var version, rows int
			reviewOK(t, f.db.QueryRow("SELECT max(version),(SELECT count(*) FROM site_usage.profile_versions) FROM site_usage.schema_migrations").Scan(&version, &rows))
			var after string
			reviewOK(t, db.QueryRow("SHOW default_transaction_isolation").Scan(&after))
			if before != after {
				t.Fatal("default isolation changed", before, after)
			}
			t.Logf("steps=%d ledger=%d profiles=%d err=%v", got.n, version, rows, got.e)
			if version != 5 || rows != 1 || got.n != 0 || !errors.Is(got.e, ErrDirectoryHistoryUnverified) {
				t.Error("expected legacy history gate")
			}
		})
	}
}
func TestPGReviewEpochCutoverKeepsIdentities(t *testing.T) {
	f, _, w, l := realDirectoryWriter(t)
	ctx := context.Background()
	execSQL(t, f.db, "UPDATE site_usage.sites SET domain='renamed.test' WHERE site_id='aliyun-hk'")
	l, e := w.Renew(ctx, l, time.Minute)
	reviewOK(t, e)
	execSQL(t, f.db, "UPDATE site_usage.origins SET state='frozen' WHERE site_id='aliyun-hk' AND source_epoch=1; UPDATE site_usage.origins SET state='active' WHERE site_id='aliyun-hk' AND source_epoch=2")
	if _, e = w.Renew(ctx, l, time.Minute); !errors.Is(e, ErrSourceInactive) {
		t.Fatal(e)
	}
	reviewOK(t, w.Release(ctx, l))
	r, e := ReadScopeStatus(ctx, f.client(t, f.spec.Report), hkScope)
	reviewOK(t, e)
	if r.SourceState != "frozen" {
		t.Fatal(r)
	}
	b := f.spec
	b.Scope.SourceEpoch = 2
	b.Writer += "_b"
	b.Report += "_b"
	b.Ops += "_b"
	b.Directory += "_b"
	b.ReaderOwner += "_b"
	f.createGroups(t, b)
	reviewOK(t, InstallAccess(ctx, f.db, b))
	w2, e := NewWriter(f.client(t, b.Writer), b.Scope, testWriterBudget())
	reviewOK(t, e)
	l2 := acquireTestLease(t, w2, "second")
	if l2.Term != 1 {
		t.Fatal(l2)
	}
	r2, e := ReadScopeStatus(ctx, f.client(t, b.Report), b.Scope)
	reviewOK(t, e)
	if r2.SourceState != "active" || r.Scope == r2.Scope {
		t.Fatal(r, r2)
	}
	var n int
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.accounts WHERE user_id=7").Scan(&n))
	if n != 3 {
		t.Fatal(n)
	}
}
func TestPGReviewProfileRollbackIsAtomic(t *testing.T) {
	_, db, w, l := realDirectoryWriter(t)
	ctx := context.Background()
	stop := errors.New("synthetic rollback")
	publish := func(seq int64, name string, profile bool) error {
		return w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
			if e := writeProfileVersion(ctx, tx, seq, &name, profile, true); e != nil {
				return e
			}
			if seq == 2 {
				return stop
			}
			return nil
		})
	}
	reviewOK(t, publish(1, "A", true))
	if e := publish(2, "B", true); !errors.Is(e, stop) {
		t.Fatal(e)
	}
	reviewOK(t, publish(3, "A", false))
	nm, st := profileAt(t, db, hkScope, 7, 1, 3)
	if nm.String != "A" || st != "known" {
		t.Fatal(nm, st)
	}
	var n int
	reviewOK(t, db.QueryRow("SELECT count(*) FROM site_usage.directory_runs WHERE seq=2").Scan(&n))
	if n != 0 {
		t.Fatal(n)
	}
}
func TestPGReviewApprovalConsistentWithAuth(t *testing.T) {
	f := accessFixture(t, false)
	s := f.spec
	s.ApprovalRef = "review\n42"
	e := InstallAccess(context.Background(), f.db, s)
	var n int
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.access_bindings WHERE approval_ref=$1", s.ApprovalRef).Scan(&n))
	t.Logf("approval()=%t InstallAccess=%v persisted=%d", approval(s.ApprovalRef), e, n)
	if !approval(s.ApprovalRef) && (e == nil || n != 0) {
		t.Error("audit consistency difference")
	}
}
func TestPGReviewRegrantInvalidatesInFlightRead(t *testing.T) {
	f, b, m := authFixture(t)
	ctx := context.Background()
	a := ledgerAuthority{f.db, m}
	cmd := AuthMaintenance{f.db, m}
	g := AuthGrant{Scope: hkScope, UsageRead: true, TTL: time.Hour, ApprovalRef: "synthetic"}
	got, e := su.WithAuthorizedRead(ctx, a, b, hkScope, false, func(c context.Context) (int, error) {
		if e := cmd.SetGrant(c, b.Subject, 1, 1, g); e != nil {
			return 0, e
		}
		g.Active = true
		return 7, cmd.SetGrant(c, b.Subject, 1, 2, g)
	})
	if got != 0 || !errors.Is(e, su.ErrAuthorizationChanged) {
		t.Fatal(got, e)
	}
	got, e = su.WithAuthorizedRead(ctx, a, b, hkScope, false, func(context.Context) (int, error) { return 8, nil })
	if got != 8 || e != nil {
		t.Fatal(got, e)
	}
}
