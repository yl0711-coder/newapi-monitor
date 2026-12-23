//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"testing"
	"time"
)

func statusSQL(args string) string {
	steps, _ := loadMigrations(migrationFiles)
	return "SELECT * FROM site_usage.hk_scope_status_e1(" + args + fmt.Sprintf(",%d,", len(steps)) + quoteAccessLiteral(readerManifest(steps)) + "::jsonb)"
}

// Astra MetadataACL: installation must not certify PUBLIC's inherited rights.
func TestPGAccessRejectsPublicMetadataACL(t *testing.T) {
	f := accessFixture(t, true)
	execSQL(t, f.db, "GRANT SELECT ON site_usage.schema_migrations TO PUBLIC")
	if err := InstallAccess(context.Background(), f.db, f.spec); !errors.Is(err, ErrAccessUnsafe) {
		t.Fatal("PUBLIC drift accepted", err)
	}
	var granted bool
	if err := f.db.QueryRow("SELECT has_table_privilege($1,'site_usage.schema_migrations','SELECT')", f.spec.Report).Scan(&granted); err != nil || !granted {
		t.Fatal("external grant silently removed", err)
	}
	execSQL(t, f.db, "REVOKE SELECT ON site_usage.schema_migrations FROM PUBLIC")
	if err := InstallAccess(context.Background(), f.db, f.spec); err != nil {
		t.Fatal(err)
	}
}

func nextAccessSpec(f *accessFixtureState) AccessSpec {
	n := f.spec
	n.Scope.SourceEpoch = 2
	n.Writer += "_e2"
	n.Report += "_e2"
	n.Directory += "_e2"
	n.Ops += "_e2"
	n.ReaderOwner += "_e2"
	return n
}

// Astra ReinstallRoleMatrix: audit object grantees, not just the selected groups.
func TestPGAccessRejectsOtherEpochFunctionACL(t *testing.T) {
	f := accessFixture(t, true)
	n := nextAccessSpec(f)
	f.createGroups(t, n)
	if err := InstallAccess(context.Background(), f.db, n); err != nil {
		t.Fatal(err)
	}
	fn := "site_usage.hk_scope_status_e1(text,bigint,integer,jsonb)"
	execSQL(t, f.db, "GRANT EXECUTE ON FUNCTION "+fn+" TO "+quoteAccessIdentifier(n.Report))
	if err := InstallAccess(context.Background(), f.db, f.spec); !errors.Is(err, ErrAccessUnsafe) {
		t.Fatal("cross-epoch grant accepted", err)
	}
	execSQL(t, f.db, "REVOKE EXECUTE ON FUNCTION "+fn+" FROM "+quoteAccessIdentifier(n.Report))
	if err := InstallAccess(context.Background(), f.db, f.spec); err != nil {
		t.Fatal(err)
	}
	_, err := ReadScopeStatus(context.Background(), f.client(t, n.Report), hkScope)
	wantedPGState(t, err, "42501")
}

func maintenanceFixture(t *testing.T) (*accessFixtureState, *sql.DB) {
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
	if _, err := Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, `INSERT INTO site_usage.sites VALUES('aliyun-hk','HK','hk.test',true);
 INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES('aliyun-hk',1,'hk','active','synthetic')`)
	return f, db
}

// Astra Maintenance: no superuser dependency, including re-installation.
func TestPGAccessNonSuperOwnerInstallAndRollback(t *testing.T) {
	f, db := maintenanceFixture(t)
	for i := 0; i < 2; i++ {
		if err := InstallAccess(context.Background(), db, f.spec); err != nil {
			t.Fatal("ordinary owner install", err)
		}
		var create, super bool
		if err := db.QueryRow("SELECT has_schema_privilege($1,'site_usage','CREATE'),(SELECT rolsuper FROM pg_roles WHERE rolname=current_user)", f.spec.ReaderOwner).Scan(&create, &super); err != nil || create || super {
			t.Fatal("owner privilege leak", create, super, err)
		}
	}
	// Fail after GRANT/RLS/function creation, not before any effects. This
	// operator-created fixture throws at the function's PUBLIC revoke.
	execSQL(t, f.db, `CREATE FUNCTION public.p02_reject_revoke() RETURNS event_trigger LANGUAGE plpgsql AS $$
 BEGIN IF tg_tag='REVOKE' THEN RAISE EXCEPTION 'synthetic late failure' USING ERRCODE='P0001'; END IF; END $$;
 CREATE EVENT TRIGGER p02_late_failure ON ddl_command_start EXECUTE FUNCTION public.p02_reject_revoke()`)
	err := InstallAccess(context.Background(), db, f.spec)
	execSQL(t, f.db, "DROP EVENT TRIGGER p02_late_failure; DROP FUNCTION public.p02_reject_revoke()")
	wantedPGState(t, err, "P0001")
	var create bool
	if err := db.QueryRow("SELECT has_schema_privilege($1,'site_usage','CREATE')", f.spec.ReaderOwner).Scan(&create); err != nil || create {
		t.Fatal("temporary permission survived rollback", err)
	}
	if err := InstallAccess(context.Background(), db, f.spec); err != nil {
		t.Fatal(err)
	}
}

// Both versions run this same test in isolated processes. The second binary
// embeds one extra no-op migration; no environment switch changes real SQL.
func TestPGAccessReaderChecksCallerAfterNewInstaller(t *testing.T) {
	if os.Getenv("SITE_USAGE_SCHEMA_FIXTURE") == "NEXT" {
		db := syntheticDB(t)
		if n, e := Migrate(context.Background(), db); e != nil || n != 1 {
			t.Fatal("next migrate", n, e)
		}
		if e := InstallAccess(context.Background(), db, testAccessSpec()); e != nil {
			t.Fatal(e)
		}
		return
	}
	next := os.Getenv("SITE_USAGE_NEXT_TEST_BINARY")
	if next == "" {
		t.Fatal("build next-version fixture with dev/run-siteusage-pg-tests.sh first")
	}
	f := accessFixture(t, true)
	steps, _ := loadMigrations(migrationFiles)
	future := len(steps) + 1
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, next, "-test.run=^TestPGAccessReaderChecksCallerAfterNewInstaller$", "-test.v")
	cmd.Env = append(os.Environ(), "SITE_USAGE_SCHEMA_FIXTURE=NEXT")
	if out, e := cmd.CombinedOutput(); e != nil {
		t.Fatalf("new installer %v: %s", e, out)
	}
	var floor int
	if e := f.db.QueryRow("SELECT min_reader FROM site_usage.schema_migrations WHERE version=$1", future).Scan(&floor); e != nil || floor != future {
		t.Fatal(floor, e)
	}
	report := f.client(t, f.spec.Report)
	_, err := ReadScopeStatus(ctx, report, hkScope)
	wantedPGState(t, err, "55000")
	if e := CheckCompatibility(ctx, f.db); !errors.Is(e, ErrVersion) {
		t.Fatal("old direct reader", e)
	}
	// An explicitly compatible expansion must still work with the installed new
	// body, and a changed known migration must not be hidden by that compatibility.
	execSQL(t, f.db, "UPDATE site_usage.schema_migrations SET min_reader=1 WHERE version=$1", future)
	if _, e := ReadScopeStatus(ctx, report, hkScope); e != nil {
		t.Fatal("compatible old reader", e)
	}
	execSQL(t, f.db, "UPDATE site_usage.schema_migrations SET checksum=decode(repeat('00',32),'hex') WHERE version=1")
	_, err = ReadScopeStatus(ctx, report, hkScope)
	wantedPGState(t, err, "55000")
}
