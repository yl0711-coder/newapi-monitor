//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	"testing"
)

func TestPGAccessRejectsManagedPolicyDefinitionDrift(t *testing.T) {
	f := accessFixture(t, true)
	name := quoteAccessIdentifier(policyName(f.rolesOID(t, f.spec.Writer)))
	execSQL(t, f.db, "ALTER POLICY "+name+" ON site_usage.accounts USING (true)")
	if err := InstallAccess(context.Background(), f.db, f.spec); !errors.Is(err, ErrAccessUnsafe) {
		t.Fatal("same-name policy drift accepted", err)
	}
	// It must not silently repair an externally changed policy.
	var expr string
	if e := f.db.QueryRow("SELECT qual FROM pg_policies WHERE schemaname='site_usage' AND tablename='accounts' AND policyname=$1", policyName(f.rolesOID(t, f.spec.Writer))).Scan(&expr); e != nil || expr != "true" {
		t.Fatal("external policy changed", expr, e)
	}
}

func (f *accessFixtureState) rolesOID(t *testing.T, name string) int64 {
	t.Helper()
	var oid int64
	if err := f.db.QueryRow("SELECT oid::bigint FROM pg_roles WHERE rolname=$1", name).Scan(&oid); err != nil {
		t.Fatal(err)
	}
	return oid
}

func TestPGAccessRejectsDefaultFunctionGrantsAndRollsBackLate(t *testing.T) {
	f := accessFixture(t, false)
	// Default ACL only becomes visible on the new function, after the table
	// grants and RLS have been created. Post-audit must detect it and roll back.
	execSQL(t, f.db, "ALTER DEFAULT PRIVILEGES IN SCHEMA site_usage GRANT EXECUTE ON FUNCTIONS TO "+quoteAccessIdentifier(f.spec.Writer))
	before := accessCatalogSnapshot(t, f.db)
	var initialPolicies int
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM pg_policies WHERE schemaname='site_usage'").Scan(&initialPolicies))
	if err := InstallAccess(context.Background(), f.db, f.spec); !errors.Is(err, ErrAccessUnsafe) {
		t.Fatal("new function default grant accepted", err)
	}
	var bindings, policies, functions int
	var create, usage bool
	if err := f.db.QueryRow(`SELECT (SELECT count(*) FROM site_usage.access_bindings),
 (SELECT count(*) FROM pg_policies WHERE schemaname='site_usage'),
 (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='site_usage' AND p.proname='hk_scope_status_e1'),
 has_schema_privilege($1,'site_usage','CREATE'),has_schema_privilege($2,'site_usage','USAGE')`, f.spec.ReaderOwner, f.spec.Report).Scan(&bindings, &policies, &functions, &create, &usage); err != nil || bindings != 0 || policies != initialPolicies || functions != 0 || create || usage {
		t.Fatal("late failure survived", bindings, policies, functions, create, usage, err)
	}
	if accessCatalogSnapshot(t, f.db) != before {
		t.Fatal("late failure changed catalog")
	}
	execSQL(t, f.db, "ALTER DEFAULT PRIVILEGES IN SCHEMA site_usage REVOKE EXECUTE ON FUNCTIONS FROM "+quoteAccessIdentifier(f.spec.Writer))
	if err := InstallAccess(context.Background(), f.db, f.spec); err != nil {
		t.Fatal(err)
	}
}

func TestPGAccessLegacyStatusRequiresHandshakeAfterUpgrade(t *testing.T) {
	f := accessFixture(t, true)
	// Reconstruct the old pre-review signature under the same dedicated owner.
	execSQL(t, f.db, `CREATE FUNCTION site_usage.hk_scope_status_e1(p_site text,p_epoch bigint)
 RETURNS TABLE(site_id text,source_epoch bigint,enabled boolean,source_state text,schema_version integer)
 LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog SET row_security=on AS $$
 SELECT 'aliyun-hk'::text,1::bigint,true,'active'::text,4 $$;
 REVOKE ALL ON FUNCTION site_usage.hk_scope_status_e1(text,bigint) FROM PUBLIC;
 ALTER FUNCTION site_usage.hk_scope_status_e1(text,bigint) OWNER TO site_usage_test_reader_owner;
 GRANT EXECUTE ON FUNCTION site_usage.hk_scope_status_e1(text,bigint) TO site_usage_test_report`)
	if err := InstallAccess(context.Background(), f.db, f.spec); err != nil {
		t.Fatal(err)
	}
	report := f.client(t, f.spec.Report)
	rejectSQL(t, report, "SELECT * FROM site_usage.hk_scope_status_e1('aliyun-hk',1)", "55000")
	if _, err := ReadScopeStatus(context.Background(), report, hkScope); err != nil {
		t.Fatal("new reader failed", err)
	}
}

func TestPGAccessMultipleMembershipCannotAdoptFunctionOwner(t *testing.T) {
	f := accessFixture(t, true)
	db := f.client(t, f.spec.Report)
	login := f.spec.Report + "_login"
	// There must never be a login which can adopt reader_owner, including through
	// a second membership while retaining a valid report membership.
	execSQL(t, f.db, "GRANT "+quoteAccessIdentifier(f.spec.ReaderOwner)+" TO "+quoteAccessIdentifier(login))
	if err := InstallAccess(context.Background(), f.db, f.spec); !errors.Is(err, ErrAccessUnsafe) {
		t.Fatal("runtime owner membership accepted", err)
	}
	execSQL(t, f.db, "REVOKE "+quoteAccessIdentifier(f.spec.ReaderOwner)+" FROM "+quoteAccessIdentifier(login))
	rejectSQL(t, db, "SET ROLE "+quoteAccessIdentifier(f.spec.ReaderOwner), "42501")
}
