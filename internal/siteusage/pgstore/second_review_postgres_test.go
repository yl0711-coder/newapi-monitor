//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func ordinaryLegacyFixture(t *testing.T) (*accessFixtureState, *sql.DB) {
	t.Helper()
	f := &accessFixtureState{db: syntheticDB(t), spec: testAccessSpec()}
	f.createGroups(t, f.spec)
	execSQL(t, f.db, `CREATE ROLE p02_maint LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD 'p02-local-service';
 GRANT CREATE ON DATABASE p02 TO p02_maint; GRANT site_usage_test_reader_owner TO p02_maint`)
	t.Cleanup(func() {
		execSQL(t, f.db, `DROP SCHEMA IF EXISTS site_usage CASCADE; REVOKE CREATE ON DATABASE p02 FROM p02_maint; DROP ROLE p02_maint`)
		for i := len(f.roles) - 1; i >= 0; i-- {
			execSQL(t, f.db, "DROP ROLE IF EXISTS "+quoteAccessIdentifier(f.roles[i]))
		}
	})
	u, _ := url.Parse(os.Getenv("SITE_USAGE_TEST_DSN"))
	u.User = url.UserPassword("p02_maint", "p02-local-service")
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	migrateThrough(t, db, 4)
	execSQL(t, db, `INSERT INTO site_usage.sites VALUES('aliyun-hk','HK','hk.test',true);
 INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES('aliyun-hk',1,'hk','active','synthetic');
 INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('aliyun-hk',1,7,'source');
 INSERT INTO site_usage.bindings VALUES('aliyun-hk',1,'dir','directory','synthetic',decode(repeat('01',32),'hex'),'project','directory','bucket','directory/',1,'active');
 INSERT INTO site_usage.directory_producers(site_id,source_epoch,term,binding_id,state,approval_ref) VALUES('aliyun-hk',1,1,'dir','active','synthetic')`)
	return f, db
}

func TestPGSecondReviewLegacy(t *testing.T) {
	for _, variant := range []string{"ordinary", "forced_owner_policy", "incomplete_restore", "partial_policy", "one_visible", "restrictive_policy", "empty", "empty_missing", "cli", "cli_hidden"} {
		t.Run(variant, func(t *testing.T) {
			f, db := ordinaryLegacyFixture(t)
			a, b := "A", "B"
			empty := strings.HasPrefix(variant, "empty")
			if !empty {
				legacyVersion(t, db, 1, &a, true, true)
				legacyVersion(t, db, 2, &b, true, false)
			}
			migrateThrough(t, db, 5)
			if variant != "ordinary" {
				execSQL(t, db, "ALTER TABLE site_usage.profile_versions ENABLE ROW LEVEL SECURITY; ALTER TABLE site_usage.profile_versions FORCE ROW LEVEL SECURITY")
				if variant != "incomplete_restore" && variant != "partial_policy" && variant != "one_visible" && variant != "empty_missing" && variant != "cli_hidden" {
					execSQL(t, db, "CREATE POLICY site_usage_maintenance ON site_usage.profile_versions TO p02_maint USING(true) WITH CHECK(true)")
				}
			}
			if variant == "partial_policy" {
				execSQL(t, db, "CREATE POLICY partial ON site_usage.profile_versions TO p02_maint USING(user_id=999)")
			}
			if variant == "one_visible" {
				execSQL(t, db, "CREATE POLICY partial ON site_usage.profile_versions TO p02_maint USING(seq=1)")
			}
			if variant == "restrictive_policy" {
				execSQL(t, db, "CREATE POLICY veto ON site_usage.profile_versions AS RESTRICTIVE TO p02_maint USING(user_id=999)")
			}
			actual, seen := assertLegacyVisibility(t, f.db, db, variant)
			before := legacyState(t, f.db)
			if strings.HasPrefix(variant, "cli") {
				u, _ := url.Parse(os.Getenv("SITE_USAGE_TEST_DSN"))
				u.User = url.UserPassword("p02_maint", "p02-local-service")
				cmd := exec.Command(os.Getenv("SITE_USAGE_MIGRATE_BINARY"), "--apply", "--confirm=APPLY_SITE_USAGE_SCHEMA")
				cmd.Env = []string{"SITE_USAGE_DATABASE_URL=" + u.String()}
				out, e := cmd.CombinedOutput()
				t.Logf("rc=%v, expected legacy notice=%t", e, strings.HasPrefix(string(out), "legacy directory publication requires verification;"))
				if e == nil || cmd.ProcessState.ExitCode() != 1 || string(out) != "legacy directory publication requires verification; original data retained; use a separately reviewed recovery procedure\n" || legacyState(t, f.db) != before {
					t.Fatal("wrong CLI response/state")
				}
				return
			}
			n, e := Migrate(context.Background(), db)
			var ledger int
			if err := f.db.QueryRow("SELECT max(version) FROM site_usage.schema_migrations").Scan(&ledger); err != nil {
				t.Fatal(err)
			}
			t.Logf("profiles actual=%d visible=%d steps=%d ledger=%d err=%v", actual, seen, n, ledger, e)
			if variant == "empty" {
				steps, err := loadMigrations(migrationFiles)
				if err != nil {
					t.Fatal(err)
				}
				if e != nil || n != len(steps)-5 || ledger != len(steps) {
					t.Fatal(n, e, ledger)
				}
				if n, e = Migrate(context.Background(), db); e != nil || n != 0 {
					t.Fatal(n, e)
				}
				return
			}

			if n != 0 || !errors.Is(e, ErrDirectoryHistoryUnverified) || ledger != 5 || legacyState(t, f.db) != before {
				t.Error("pre-v6 profiles must not be certified")
			}
			if variant == "empty_missing" {
				execSQL(t, db, "CREATE POLICY site_usage_maintenance ON site_usage.profile_versions TO p02_maint USING(true) WITH CHECK(true)")
				steps, err := loadMigrations(migrationFiles)
				if err != nil {
					t.Fatal(err)
				}
				if n, e = Migrate(context.Background(), db); e != nil || n != len(steps)-5 {
					t.Fatal("empty verified history refused", n, e)
				}
				return
			}
			if variant == "incomplete_restore" || variant == "partial_policy" || variant == "one_visible" || variant == "restrictive_policy" {
				execSQL(t, db, "DROP POLICY IF EXISTS partial ON site_usage.profile_versions; DROP POLICY IF EXISTS veto ON site_usage.profile_versions; DROP POLICY IF EXISTS site_usage_maintenance ON site_usage.profile_versions; CREATE POLICY site_usage_maintenance ON site_usage.profile_versions TO p02_maint USING(true) WITH CHECK(true)")
				assertLegacyVisibility(t, f.db, db, "forced_owner_policy")
				fixed := legacyState(t, f.db)
				if n, e = Migrate(context.Background(), db); n != 0 || !errors.Is(e, ErrDirectoryHistoryUnverified) || fixed != legacyState(t, f.db) {
					t.Fatal("visibility repair is not history proof", n, e)
				}
			}
			if e = CheckCompatibility(context.Background(), db); !errors.Is(e, ErrVersion) {
				t.Fatal("reader passed", e)
			}
			if e = InstallAccess(context.Background(), db, f.spec); !errors.Is(e, ErrVersion) {
				t.Fatal("access passed", e)
			}
		})
	}
}

// Assert the fixture before either migration entry point. A rejected migration
// alone cannot distinguish hidden old rows from fully visible old rows.
func assertLegacyVisibility(t *testing.T, control, maintenance *sql.DB, variant string) (int, int) {
	t.Helper()
	want := map[string][2]int{
		"ordinary": {2, 2}, "forced_owner_policy": {2, 2}, "cli": {2, 2},
		"incomplete_restore": {2, 0}, "partial_policy": {2, 0},
		"restrictive_policy": {2, 0}, "cli_hidden": {2, 0},
		"one_visible": {2, 1}, "empty": {0, 0}, "empty_missing": {0, 0},
	}
	expected, ok := want[variant]
	if !ok {
		t.Fatal("unknown visibility fixture", variant)
	}
	var got [2]int
	for i, db := range []*sql.DB{control, maintenance} {
		if e := db.QueryRow("SELECT count(*) FROM site_usage.profile_versions").Scan(&got[i]); e != nil {
			t.Fatal(e)
		}
	}
	if got != expected {
		t.Fatalf("%s visibility actual/seen=%v want=%v", variant, got, expected)
	}
	t.Logf("%s fixture actual=%d seen=%d", variant, got[0], got[1])
	return got[0], got[1]
}

func TestPGSecondReviewReinstall(t *testing.T) {
	f, db := maintenanceFixture(t)
	ctx := context.Background()
	if e := InstallAccess(ctx, db, f.spec); e != nil {
		t.Fatal(e)
	}
	execSQL(t, f.db, "GRANT site_usage_test_reader_owner TO p02_maint WITH INHERIT FALSE, SET TRUE")
	if e := InstallAccess(ctx, db, f.spec); !errors.Is(e, ErrAccessMaintenance) {
		t.Fatal(e)
	}
	if _, e := ReadScopeStatus(ctx, f.client(t, f.spec.Report), hkScope); e != nil {
		t.Fatal(e)
	}
}
func TestPGSecondReviewLiteral(t *testing.T) {
	for _, field := range []string{"USING", "WITH CHECK"} {
		for _, literal := range []string{"aliyun-hk ", " aliyun-hk", "aliyun-(hk)", "aliyun-hk::text", "aliyun-hk\t", "aliyun-hk'"} {
			t.Run(field+"/"+literal, func(t *testing.T) {
				f := accessFixture(t, true)
				name := policyName(f.rolesOID(t, f.spec.Writer))
				p := quoteAccessIdentifier(name)
				original := readAccountPolicy(t, f.db, name)
				execSQL(t, f.db, "ALTER POLICY "+p+" ON site_usage.accounts "+field+" (site_id="+quoteAccessLiteral(literal)+" AND source_epoch=1)")
				drift := readAccountPolicy(t, f.db, name)
				target, untouched := 0, 1
				if field == "WITH CHECK" {
					target, untouched = 1, 0
				}
				if drift[target] == original[target] || drift[untouched] != original[untouched] {
					t.Fatal("fixture must change only the selected policy expression")
				}
				before := legacyState(t, f.db)
				e := InstallAccess(context.Background(), f.db, f.spec)
				if !errors.Is(e, ErrAccessUnsafe) || before != legacyState(t, f.db) || drift != readAccountPolicy(t, f.db, name) {
					t.Fatal("literal difference silently changed", e)
				}
			})
		}
	}
}

// Read both expressions through the control connection, independently of the
// implementation's expectedPolicyExpression and the data-only legacyState.
func readAccountPolicy(t *testing.T, db *sql.DB, name string) [2]string {
	t.Helper()
	var expr [2]string
	e := db.QueryRow(`SELECT qual,with_check FROM pg_catalog.pg_policies
 WHERE schemaname='site_usage' AND tablename='accounts' AND policyname=$1`, name).Scan(&expr[0], &expr[1])
	if e != nil {
		t.Fatal(e)
	}
	return expr
}
func TestPGSecondReviewRenew(t *testing.T) {
	f := accessFixture(t, true)
	db := f.client(t, f.spec.Writer)
	b := testWriterBudget()
	b.LockTimeout = time.Second
	w, e := NewWriter(db, hkScope, b)
	if e != nil {
		t.Fatal(e)
	}
	l := acquireTestLease(t, w, "renew")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	lock, e := f.db.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = lock.Rollback() }()
	if _, e = lock.ExecContext(ctx, "SELECT site_id FROM site_usage.sites FOR UPDATE"); e != nil {
		t.Fatal(e)
	}
	execSQL(t, f.db, "UPDATE site_usage.writer_fence SET expires_at=clock_timestamp()+interval '350 milliseconds'")
	done := make(chan error, 1)
	go func() { _, err := w.Renew(ctx, l, 2*time.Second); done <- err }()
	waitSourceLock(ctx, t, lock, f.spec.Writer+"_login")
	if _, e = lock.ExecContext(ctx, "SELECT pg_sleep(0.03+greatest(0,extract(epoch FROM expires_at-clock_timestamp()))::float8) FROM site_usage.writer_fence"); e != nil {
		t.Fatal(e)
	}
	if e = lock.Rollback(); e != nil {
		t.Fatal(e)
	}
	if e = <-done; !errors.Is(e, ErrLeaseLost) {
		t.Fatal(e)
	}
	next := acquireTestLease(t, w, "next")
	if next.Term != l.Term+1 {
		t.Fatal("term")
	}
}
