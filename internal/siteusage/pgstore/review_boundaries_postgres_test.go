//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"testing"
	"time"
)

func waitSourceLock(ctx context.Context, t *testing.T, tx *sql.Tx, login string) {
	t.Helper()
	for {
		if _, e := tx.ExecContext(ctx, "SELECT pg_stat_clear_snapshot()"); e != nil {
			t.Fatal(e)
		}
		var seen bool
		e := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename=$1 AND wait_event_type='Lock' AND query LIKE '%site_usage.origins%FOR SHARE%')", login).Scan(&seen)
		if e != nil {
			t.Fatal(e)
		}
		if seen {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}

// Locks following the initial fence check must not cause an expired callback.
// Observe the PG lock barrier before releasing it; do not guess goroutine timing.
func TestPGReviewR2SourceWaitRechecksLease(t *testing.T) {
	for _, table := range []string{"origins", "sites"} {
		for _, expire := range []bool{false, true} {
			t.Run(table+strconv.FormatBool(expire), func(t *testing.T) {
				f := accessFixture(t, true)
				db := f.client(t, f.spec.Writer)
				b := testWriterBudget()
				b.LockTimeout = 2 * time.Second
				b.TransactionTimeout = 4 * time.Second
				w, e := NewWriter(db, hkScope, b)
				if e != nil {
					t.Fatal(e)
				}
				l := acquireTestLease(t, w, "source-wait")
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				lock, e := f.db.BeginTx(ctx, nil)
				if e != nil {
					t.Fatal(e)
				}
				defer func() { _ = lock.Rollback() }()
				if _, e = lock.ExecContext(ctx, "SELECT site_id FROM site_usage."+table+" WHERE site_id='aliyun-hk' FOR UPDATE"); e != nil {
					t.Fatal(e)
				}
				if expire {
					execSQL(t, f.db, "UPDATE site_usage.writer_fence SET expires_at=clock_timestamp()+interval '350 milliseconds'")
				}
				type result struct {
					err          error
					called, live bool
				}
				done := make(chan result, 1)
				go func() {
					r := result{}
					r.err = w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
						r.called = true
						if e := tx.QueryRowContext(ctx, "SELECT expires_at>clock_timestamp() FROM site_usage.writer_fence").Scan(&r.live); e != nil {
							return e
						}
						_, e := tx.ExecContext(ctx, "INSERT INTO site_usage.accounts VALUES('aliyun-hk',1,44,'source')")
						return e
					})
					done <- r
				}()
				waitSourceLock(ctx, t, lock, f.spec.Writer+"_login")
				if expire {
					if _, e = lock.ExecContext(ctx, "SELECT pg_sleep(0.04+greatest(0,extract(epoch FROM expires_at-clock_timestamp()))::float8) FROM site_usage.writer_fence"); e != nil {
						t.Fatal(e)
					}
				}
				if e = lock.Rollback(); e != nil {
					t.Fatal(e)
				}
				r := <-done
				if expire {
					if !errors.Is(r.err, ErrLeaseLost) || r.called {
						t.Fatal("expired callback", r)
					}
					noAccount(t, f.db, 44)
				} else {
					if r.err != nil || !r.called || !r.live {
						t.Fatal("valid callback refused", r)
					}
					var n int
					if e = f.db.QueryRow("SELECT count(*) FROM site_usage.accounts WHERE user_id=44").Scan(&n); e != nil || n != 1 {
						t.Fatal(n, e)
					}
				}
			})
		}
	}
}

func TestPGReviewR3LargeEpochIdempotenceAndDrift(t *testing.T) {
	for _, epoch := range []int64{2147483647, 2147483648, 9007199254740993, 9223372036854775807} {
		t.Run(strconv.FormatInt(epoch, 10), func(t *testing.T) {
			f := accessFixture(t, false)
			s := f.spec
			s.Scope.SourceEpoch = epoch
			execSQL(t, f.db, "INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES('aliyun-hk',$1,'large','preparing','synthetic')", epoch)
			ctx := context.Background()
			if e := InstallAccess(ctx, f.db, s); e != nil {
				t.Fatal(e)
			}
			db := f.client(t, s.Report)
			for n := 0; n < 2; n++ {
				if e := InstallAccess(ctx, f.db, s); e != nil {
					t.Fatal("same large K rejected", e)
				}
				got, e := ReadScopeStatus(ctx, db, s.Scope)
				if e != nil || got.Scope != s.Scope {
					t.Fatal(got, e)
				}
			}
			steps, e := loadMigrations(migrationFiles)
			if e != nil {
				t.Fatal(e)
			}
			// Execute the granted function with the wrong K. A wrapper for an
			// uninstalled epoch would only test "function does not exist".
			_, e = db.ExecContext(ctx, "SELECT * FROM site_usage."+quoteAccessIdentifier(statusFunction(s.Scope))+
				"('aliyun-hk',1,$1,$2::jsonb)", len(steps), readerManifest(steps))
			wantedPGState(t, e, "42501")
			policy := quoteAccessIdentifier(policyName(f.rolesOID(t, s.Writer)))
			execSQL(t, f.db, "ALTER POLICY "+policy+" ON site_usage.accounts USING (site_id='aliyun-hk' AND source_epoch=1)")
			if e = InstallAccess(ctx, f.db, s); !errors.Is(e, ErrAccessUnsafe) {
				t.Fatal("real expression drift accepted", e)
			}
			var expr string
			if e = f.db.QueryRow("SELECT qual FROM pg_policies WHERE schemaname='site_usage' AND tablename='accounts' AND policyname=$1", policyName(f.rolesOID(t, s.Writer))).Scan(&expr); e != nil {
				t.Fatal(e)
			}
			if expr != expectedPolicyExpression("accounts", 1) {
				t.Fatal("external drift silently repaired", expr)
			}
		})
	}
}

func TestPGReviewR4MaintenancePrerequisiteIsExplicit(t *testing.T) {
	for _, perm := range []struct{ inherit, set, ok bool }{{false, true, false}, {true, false, false}, {true, true, true}} {
		t.Run(strconv.FormatBool(perm.inherit)+strconv.FormatBool(perm.set), func(t *testing.T) {
			f, db := maintenanceFixture(t)
			execSQL(t, f.db, "GRANT site_usage_test_reader_owner TO p02_maint WITH INHERIT "+strconv.FormatBool(perm.inherit)+", SET "+strconv.FormatBool(perm.set))
			before := accessCatalogSnapshot(t, db)
			var initialPolicies int
			reviewOK(t, db.QueryRow("SELECT count(*) FROM pg_policies WHERE schemaname='site_usage'").Scan(&initialPolicies))
			ctx := context.Background()
			e := InstallAccess(ctx, db, f.spec)
			if !perm.ok {
				if !errors.Is(e, ErrAccessMaintenance) {
					t.Fatal("prerequisite not detected", e)
				}
				var count, policies int
				var create, usage bool
				if e = db.QueryRow(`SELECT (SELECT count(*) FROM site_usage.access_bindings),
     (SELECT count(*) FROM pg_policies WHERE schemaname='site_usage'),
     has_schema_privilege($1,'site_usage','CREATE'),has_schema_privilege($2,'site_usage','USAGE')`, f.spec.ReaderOwner, f.spec.Report).Scan(&count, &policies, &create, &usage); e != nil || count != 0 || policies != initialPolicies || create || usage {
					t.Fatal("preflight changed privileges", count, policies, create, usage, e)
				}
				if accessCatalogSnapshot(t, db) != before {
					t.Fatal("preflight failure changed catalog")
				}
				execSQL(t, f.db, "GRANT site_usage_test_reader_owner TO p02_maint WITH INHERIT TRUE, SET TRUE")
			} else if e != nil {
				t.Fatal(e)
			}
			for n := 0; n < 2; n++ {
				if e = InstallAccess(ctx, db, f.spec); e != nil {
					t.Fatal(e)
				}
				var count int
				var create, super bool
				if e = db.QueryRow("SELECT count(*),has_schema_privilege($1,'site_usage','CREATE'),(SELECT rolsuper FROM pg_roles WHERE rolname=current_user) FROM site_usage.access_bindings", f.spec.ReaderOwner).Scan(&count, &create, &super); e != nil || count != 5 || create || super {
					t.Fatal(count, create, super, e)
				}
			}
		})
	}
}
