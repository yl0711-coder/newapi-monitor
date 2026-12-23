//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

type accessFixtureState struct {
	db    *sql.DB
	spec  AccessSpec
	roles []string
}

func accessFixture(t *testing.T, install bool) *accessFixtureState {
	t.Helper()
	f := &accessFixtureState{db: syntheticDB(t), spec: testAccessSpec()}
	t.Cleanup(func() {
		execSQL(t, f.db, `DROP SCHEMA IF EXISTS site_usage CASCADE`)
		execSQL(t, f.db, `DROP TABLE IF EXISTS public.p02_unrelated`)
		for i := len(f.roles) - 1; i >= 0; i-- {
			execSQL(t, f.db, `DROP ROLE IF EXISTS `+quoteAccessIdentifier(f.roles[i]))
		}
	})
	if _, err := Migrate(context.Background(), f.db); err != nil {
		t.Fatal(err)
	}
	execSQL(t, f.db, `INSERT INTO site_usage.sites VALUES('main','Main','main.test',true),('aliyun-hk','HK','hk.test',true);
 INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES
 ('main',1,'main-private-source','active','synthetic'),('aliyun-hk',1,'hk-private-source','active','synthetic'),('aliyun-hk',2,'hk-next','preparing','synthetic');
 INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES
 ('main',1,7,'source'),('aliyun-hk',1,7,'source'),('aliyun-hk',2,7,'source');
 INSERT INTO site_usage.bindings VALUES('aliyun-hk',1,'dir','directory','private-producer',decode(repeat('01',32),'hex'),'project','directory','bucket','directory/',1,'active');
 INSERT INTO site_usage.directory_producers(site_id,source_epoch,term,binding_id,state,approval_ref) VALUES('aliyun-hk',1,1,'dir','active','synthetic')`)
	f.createGroups(t, f.spec)
	if install {
		if err := InstallAccess(context.Background(), f.db, f.spec); err != nil {
			t.Fatal("install access", err)
		}
	}
	return f
}

func (f *accessFixtureState) createGroups(t *testing.T, spec AccessSpec) {
	t.Helper()
	for _, role := range spec.roles() {
		f.roles = append(f.roles, role.name)
		execSQL(t, f.db, `CREATE ROLE `+quoteAccessIdentifier(role.name)+` NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS`)
	}
}

func (f *accessFixtureState) client(t *testing.T, role string) *sql.DB {
	t.Helper()
	if !accessRoleName.MatchString(role) {
		t.Fatal("refuse unknown synthetic group")
	}
	login := role + "_login"
	f.roles = append(f.roles, login)
	execSQL(t, f.db, `CREATE ROLE `+quoteAccessIdentifier(login)+` LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'p02-local-service'; GRANT `+
		quoteAccessIdentifier(role)+` TO `+quoteAccessIdentifier(login))
	// syntheticDB already requires this exact isolated host, DB and confirmation;
	// changing only the user still cannot target any real database.
	u, err := url.Parse(os.Getenv("SITE_USAGE_TEST_DSN"))
	if err != nil || u == nil || u.Host != "127.0.0.1:5432" || u.Path != "/p02" {
		t.Fatal("refuse non-synthetic role target")
	}
	u.User = url.UserPassword(login, "p02-local-service")
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal("open synthetic service")
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func wantedPGState(t *testing.T, err error, code string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code {
		t.Fatalf("wanted PG %s, got %v", code, err)
	}
}

func TestPGAccessRealServiceLoginsHaveSeparateCapabilities(t *testing.T) {
	f := accessFixture(t, true)
	steps, _ := loadMigrations(migrationFiles)
	for _, role := range []string{f.spec.Report, f.spec.Directory, f.spec.Ops} {
		db := f.client(t, role)
		status, err := ReadScopeStatus(context.Background(), db, hkScope)
		if err != nil || status.Scope != hkScope || !status.Enabled || status.SourceState != "active" || status.SchemaVersion != len(steps) {
			t.Fatal("controlled status failed", status, err)
		}
		for _, table := range []string{"accounts", "profile_versions", "directory_chunks", "schema_migrations", "access_bindings"} {
			rejectSQL(t, db, `SELECT * FROM site_usage.`+quoteAccessIdentifier(table), "42501")
		}
		for _, args := range []string{"'main',1", "'aliyun-hk',2", "NULL,1", "'aliyun-hk',NULL"} {
			rejectSQL(t, db, statusSQL(args), "42501")
		}
		rejectSQL(t, db, `SET ROLE `+quoteAccessIdentifier(f.spec.ReaderOwner), "42501")
		var privileged bool
		if err := db.QueryRow(`SELECT rolsuper OR rolcreaterole OR rolbypassrls FROM pg_catalog.pg_roles WHERE rolname=current_user`).Scan(&privileged); err != nil || privileged {
			t.Fatal("runtime login is privileged", privileged, err)
		}
	}
	var definer, safeOwner, safePath bool
	err := f.db.QueryRow(`SELECT p.prosecdef,NOT(r.rolsuper OR r.rolbypassrls OR r.rolcanlogin),
 p.proconfig@>ARRAY['search_path=pg_catalog','row_security=on'] FROM pg_catalog.pg_proc p
 JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace JOIN pg_catalog.pg_roles r ON r.oid=p.proowner
 WHERE n.nspname='site_usage' AND p.proname='hk_scope_status_e1'`).Scan(&definer, &safeOwner, &safePath)
	if err != nil || !definer || !safeOwner || !safePath {
		t.Fatal("unsafe definer configuration", definer, safeOwner, safePath, err)
	}
}

func TestPGAccessWriterUsesFencingAndCannotCrossSiteOrEpoch(t *testing.T) {
	f := accessFixture(t, true)
	db := f.client(t, f.spec.Writer)
	w, err := NewWriter(db, hkScope, testWriterBudget())
	if err != nil {
		t.Fatal(err)
	}
	lease := acquireTestLease(t, w, "real-writer-login")
	err = w.withWriterTx(context.Background(), lease, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('aliyun-hk',1,8,'source');
 INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,manifest_seen,observed_at,digest,row_count,chunks,owner_term)
 VALUES('aliyun-hk',1,1,1,'dir',true,1797732000,decode(repeat('00',32),'hex'),0,0,1);
 INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,7,1,1,NULL,'missing');
 UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp();
 INSERT INTO site_usage.directory_head VALUES('aliyun-hk',1,1,1)`)
		return err
	})
	if err != nil {
		t.Fatal("least-privilege writer cannot commit", err)
	}
	execSQL(t, db, `SELECT pg_catalog.set_config('site_usage.site_id','main',false),pg_catalog.set_config('site_usage.source_epoch','2',false)`)
	var rows, foreign int
	if err := db.QueryRow(`SELECT count(*),count(*) FILTER(WHERE site_id<>'aliyun-hk' OR source_epoch<>1) FROM site_usage.accounts`).Scan(&rows, &foreign); err != nil || rows != 2 || foreign != 0 {
		t.Fatal("RLS scope leak", rows, foreign, err)
	}
	for _, q := range []string{
		`INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('main',1,8,'source')`,
		`INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('aliyun-hk',2,8,'source')`,
		`UPDATE site_usage.sites SET enabled=false`, `UPDATE site_usage.origins SET state='frozen'`,
		`DELETE FROM site_usage.accounts`, `TRUNCATE site_usage.accounts`, `UPDATE site_usage.schema_migrations SET min_reader=1`,
		`ALTER TABLE site_usage.accounts DISABLE ROW LEVEL SECURITY`,
		statusSQL("'aliyun-hk',1"),
	} {
		rejectSQL(t, db, q, "42501")
	}
	for _, scope := range []siteusage.Scope{{SiteID: siteusage.MainSite, SourceEpoch: 1}, {SiteID: siteusage.HongKongSite, SourceEpoch: 2}} {
		other, _ := NewWriter(db, scope, testWriterBudget())
		_, err := other.Acquire(context.Background(), "wrong-scope", testWriterBudget().MaxLeaseTTL)
		wantedPGState(t, err, "42501")
	}
	if err := w.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
}

func TestPGAccessInstallIsIdempotentButRefusesDriftAndRebinding(t *testing.T) {
	f := accessFixture(t, true)
	ctx := context.Background()
	if err := InstallAccess(ctx, f.db, f.spec); err != nil {
		t.Fatal("repeat install", err)
	}
	var count int
	if err := f.db.QueryRow(`SELECT count(*) FROM site_usage.access_bindings`).Scan(&count); err != nil || count != 5 {
		t.Fatal("repeat changed bindings", count, err)
	}
	for _, role := range []string{f.spec.Report, f.spec.ReaderOwner} {
		execSQL(t, f.db, `ALTER ROLE `+quoteAccessIdentifier(role)+` LOGIN`)
		if err := InstallAccess(ctx, f.db, f.spec); !errors.Is(err, ErrAccessUnsafe) {
			t.Fatal("LOGIN group accepted", err)
		}
		execSQL(t, f.db, `ALTER ROLE `+quoteAccessIdentifier(role)+` NOLOGIN`)
	}
	execSQL(t, f.db, `GRANT `+quoteAccessIdentifier(f.spec.ReaderOwner)+` TO `+quoteAccessIdentifier(f.spec.Report))
	if err := InstallAccess(ctx, f.db, f.spec); !errors.Is(err, ErrAccessUnsafe) {
		t.Fatal("application can become function owner", err)
	}
	execSQL(t, f.db, `REVOKE `+quoteAccessIdentifier(f.spec.ReaderOwner)+` FROM `+quoteAccessIdentifier(f.spec.Report))
	execSQL(t, f.db, `CREATE TABLE public.p02_unrelated(id bigint); GRANT SELECT ON public.p02_unrelated TO `+quoteAccessIdentifier(f.spec.Report))
	if err := InstallAccess(ctx, f.db, f.spec); !errors.Is(err, ErrAccessUnsafe) {
		t.Fatal("foreign grant adopted", err)
	}
	execSQL(t, f.db, `REVOKE SELECT ON public.p02_unrelated FROM `+quoteAccessIdentifier(f.spec.Report))
	rejectSQL(t, f.db, `UPDATE site_usage.access_bindings SET role_oid=0 WHERE kind='report'`, "23514")
	changed := f.spec
	changed.Report = "site_usage_test_report_v2"
	f.roles = append(f.roles, changed.Report)
	execSQL(t, f.db, `CREATE ROLE `+quoteAccessIdentifier(changed.Report)+` NOLOGIN NOINHERIT`)
	if err := InstallAccess(ctx, f.db, changed); !errors.Is(err, ErrAccessBound) {
		t.Fatal("role replaced without explicit maintenance", err)
	}
	if err := InstallAccess(ctx, f.db, f.spec); err != nil {
		t.Fatal("valid bindings no longer usable", err)
	}
}

func TestPGAccessFailureRollsBackPoliciesGrantsAndRegistration(t *testing.T) {
	f := accessFixture(t, false)
	execSQL(t, f.db, `CREATE POLICY unrecognized ON site_usage.accounts USING(true)`)
	before := accessCatalogSnapshot(t, f.db)
	var initialEnabled int
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='site_usage' AND c.relrowsecurity").Scan(&initialEnabled))
	if err := InstallAccess(context.Background(), f.db, f.spec); !errors.Is(err, ErrAccessUnsafe) {
		t.Fatal("unknown policy accepted", err)
	}
	var count, enabled int
	var usage bool
	if err := f.db.QueryRow(`SELECT count(*) FROM site_usage.access_bindings`).Scan(&count); err != nil || count != 0 {
		t.Fatal("partial registration survived", count, err)
	}
	if err := f.db.QueryRow(`SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='site_usage' AND c.relrowsecurity`).Scan(&enabled); err != nil || enabled != initialEnabled {
		t.Fatal("partial RLS survived", enabled, err)
	}
	if err := f.db.QueryRow(`SELECT has_schema_privilege($1,'site_usage','USAGE')`, f.spec.Report).Scan(&usage); err != nil || usage {
		t.Fatal("partial grant survived", usage, err)
	}
	if accessCatalogSnapshot(t, f.db) != before {
		t.Fatal("failed installation changed catalog")
	}
	execSQL(t, f.db, `DROP POLICY unrecognized ON site_usage.accounts`)
	if err := InstallAccess(context.Background(), f.db, f.spec); err != nil {
		t.Fatal(err)
	}
}

func TestPGAccessScopesWithFreshRolesRemainIndependent(t *testing.T) {
	f := accessFixture(t, true)
	next := f.spec
	next.Scope.SourceEpoch = 2
	next.Writer += "_e2"
	next.Report += "_e2"
	next.Directory += "_e2"
	next.Ops += "_e2"
	next.ReaderOwner += "_e2"
	f.createGroups(t, next)
	if err := InstallAccess(context.Background(), f.db, next); err != nil {
		t.Fatal("second scope install", err)
	}
	old := f.client(t, f.spec.Report)
	current := f.client(t, next.Report)
	for _, tc := range []struct {
		db    *sql.DB
		scope siteusage.Scope
	}{{old, f.spec.Scope}, {current, next.Scope}} {
		status, err := ReadScopeStatus(context.Background(), tc.db, tc.scope)
		if err != nil || status.Scope != tc.scope {
			t.Fatal("scope status crossed", status, err)
		}
	}
	_, err := ReadScopeStatus(context.Background(), old, next.Scope)
	wantedPGState(t, err, "42501")
	_, err = ReadScopeStatus(context.Background(), current, f.spec.Scope)
	wantedPGState(t, err, "42501")
}

func TestPGAccessControlledReadChecksSchemaWithoutRawGrants(t *testing.T) {
	f := accessFixture(t, true)
	db := f.client(t, f.spec.Report)
	steps, _ := loadMigrations(migrationFiles)
	future := len(steps) + 1
	execSQL(t, f.db, `INSERT INTO site_usage.schema_migrations(version,name,checksum,min_reader) VALUES($1,'future',decode(repeat('11',32),'hex'),$2)`, future, len(steps))
	status, err := ReadScopeStatus(context.Background(), db, hkScope)
	if err != nil || status.SchemaVersion != future {
		t.Fatal("compatible expansion rejected", status, err)
	}
	if err := InstallAccess(context.Background(), f.db, f.spec); !errors.Is(err, ErrVersion) {
		t.Fatal("old grant installer accepted future schema", err)
	}
	execSQL(t, f.db, `UPDATE site_usage.schema_migrations SET min_reader=$1 WHERE version=$1`, future)
	_, err = ReadScopeStatus(context.Background(), db, hkScope)
	wantedPGState(t, err, "55000")
	execSQL(t, f.db, `DELETE FROM site_usage.schema_migrations WHERE version=$1`, future)
	execSQL(t, f.db, `UPDATE site_usage.schema_migrations SET checksum=decode(repeat('00',32),'hex') WHERE version=1`)
	_, err = ReadScopeStatus(context.Background(), db, hkScope)
	wantedPGState(t, err, "55000")
}

func TestPGAccessRoleOIDIsNotSilentlyReused(t *testing.T) {
	f := accessFixture(t, true)
	// Explicitly simulate operator-side replacement inside the isolated cluster.
	execSQL(t, f.db, `DROP OWNED BY `+quoteAccessIdentifier(f.spec.Report)+`; DROP ROLE `+quoteAccessIdentifier(f.spec.Report)+`;
 CREATE ROLE `+quoteAccessIdentifier(f.spec.Report)+` NOLOGIN NOINHERIT`)
	if err := InstallAccess(context.Background(), f.db, f.spec); !errors.Is(err, ErrAccessBound) {
		t.Fatal("same-name new role adopted", err)
	}
	var refs int
	if err := f.db.QueryRow(`SELECT count(*) FROM site_usage.access_bindings WHERE role_name=$1 AND role_oid<>(SELECT oid FROM pg_catalog.pg_roles WHERE rolname=$1)`, f.spec.Report).Scan(&refs); err != nil || refs != 1 {
		t.Fatal("old role binding overwritten", refs, err)
	}
}

func TestPGAccessStatusDoesNotIncludeBusinessFields(t *testing.T) {
	f := accessFixture(t, true)
	db := f.client(t, f.spec.Ops)
	rows, err := db.Query(statusSQL("'aliyun-hk',1"))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil || strings.Join(columns, ",") != "site_id,source_epoch,enabled,source_state,schema_version" {
		t.Fatal("unexpected status fields", columns, err)
	}
}
