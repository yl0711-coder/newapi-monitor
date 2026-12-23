package pgstore

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
)

var scopeAccessTables = []string{"sites", "origins", "bindings", "binding_shards", "accounts", "writer_fence",
	"directory_producers", "directory_runs", "directory_chunks", "profile_versions", "directory_head",
	"hour_state", "builds", "build_holds", "directory_holds", "directory_payload_state", "view_state", "view_revisions", "gc_runs",
	"scan_state", "ingest_jobs", "scan_pages", "token_refs", "channel_refs", "imports", "events", "batch_hours", "ingest_conflicts", "ingest_rejections", "conflict_dispositions"}

func accessTablePrivileges(kind, table string) []string {
	if kind == "reader_owner" {
		if table == "sites" || table == "origins" || table == "schema_migrations" || table == "view_state" {
			return []string{"SELECT"}
		}
		return nil
	}
	if kind != "writer" {
		return nil
	}
	privileges := []string{"SELECT"}
	switch table {
	case "accounts", "directory_chunks", "profile_versions", "token_refs", "channel_refs", "imports", "events", "batch_hours", "ingest_conflicts", "ingest_rejections", "conflict_dispositions":
		privileges = append(privileges, "INSERT")
	case "writer_fence", "directory_runs", "directory_head", "hour_state", "builds", "build_holds", "directory_holds", "view_state", "scan_state", "ingest_jobs":
		privileges = append(privileges, "INSERT", "UPDATE")
	case "view_revisions", "scan_pages":
		privileges = append(privileges, "INSERT")
	case "directory_payload_state":
		privileges = append(privileges, "UPDATE")
	}
	if table == "schema_migrations" {
		return privileges
	}
	for _, allowed := range scopeAccessTables {
		if table == allowed {
			return privileges
		}
	}
	return nil
}

func allowedRolePrivilege(role accessRole, kind, schema, object, column, privilege, function string) bool {
	if schema != "site_usage" {
		return false
	}
	if role.kind == "auth_read" || role.kind == "session_write" || role.kind == "grant_admin" {
		switch kind {
		case "schema":
			return privilege == "USAGE"
		case "table":
			return authTablePrivilege(role.kind, object, privilege)
		case "column":
			return authColumnPrivilege(role.kind, object, column, privilege)
		default:
			return false
		}
	}
	switch kind {
	case "schema":
		return privilege == "USAGE"
	case "function":
		if role.kind == "writer" {
			return object == "lock_directory_source" && column == "25 20 20 25" && privilege == "EXECUTE"
		}
		return privilege == "EXECUTE" && (object == function && (column == "25 20" || column == "25 20 23 3802") || object == revisionFromStatus(function) && column == "25 20 23 3802")
	case "column":
		return role.kind == "writer" && privilege == "UPDATE" &&
			(object == "sites" && column == "site_id" || object == "origins" && column == "source_epoch" ||
				object == "bindings" && column == "binding_id" || object == "directory_producers" && column == "term")
	case "table":
		for _, allowed := range accessTablePrivileges(role.kind, object) {
			if privilege == allowed {
				return true
			}
		}
	}
	return false
}

// Reject explicit grants outside the managed footprint, including grant options.
// PUBLIC's unrelated database defaults are not mistaken for explicit role grants.
func checkRoleFootprint(ctx context.Context, tx *sql.Tx, role accessRole, function string) error {
	rows, err := tx.QueryContext(ctx, `SELECT 'table',n.nspname,c.relname,'',a.privilege_type,a.is_grantable
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace,
 LATERAL pg_catalog.aclexplode(c.relacl) a WHERE a.grantee=$1::oid
 UNION ALL SELECT 'column',n.nspname,c.relname,t.attname,a.privilege_type,a.is_grantable
 FROM pg_catalog.pg_attribute t JOIN pg_catalog.pg_class c ON c.oid=t.attrelid
 JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace,
 LATERAL pg_catalog.aclexplode(t.attacl) a WHERE a.grantee=$1::oid
 UNION ALL SELECT 'schema',n.nspname,n.nspname,'',a.privilege_type,a.is_grantable
 FROM pg_catalog.pg_namespace n,LATERAL pg_catalog.aclexplode(n.nspacl) a WHERE a.grantee=$1::oid
 UNION ALL SELECT 'function',n.nspname,p.proname,p.proargtypes::text,a.privilege_type,a.is_grantable
 FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace,
 LATERAL pg_catalog.aclexplode(p.proacl) a WHERE a.grantee=$1::oid`, role.oid)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var kind, schema, object, column, privilege string
		var grantable bool
		if err := rows.Scan(&kind, &schema, &object, &column, &privilege, &grantable); err != nil {
			return err
		}
		if grantable || !allowedRolePrivilege(role, kind, schema, object, column, privilege, function) {
			return ErrAccessUnsafe
		}
	}
	return rows.Err()
}

func policyName(oid int64) string { return "su_access_" + strconv.FormatInt(oid, 10) }

func checkAccessPolicies(ctx context.Context, tx *sql.Tx, table string) error {
	var unknown bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_policies p
 WHERE p.schemaname='site_usage' AND p.tablename=$1 AND p.policyname<>'site_usage_maintenance'
 AND NOT EXISTS(SELECT 1 FROM site_usage.access_bindings b WHERE b.kind IN ('writer','reader_owner')
 AND p.policyname='su_access_'||b.role_oid::text))`, table).Scan(&unknown)
	if err != nil {
		return err
	}
	if unknown {
		return ErrAccessUnsafe
	}
	return checkPolicyDefinitions(ctx, tx, table)
}

func applyAccessPolicies(ctx context.Context, tx *sql.Tx, spec AccessSpec, roles []accessRole, owner string) error {
	for _, table := range scopeAccessTables {
		if err := checkAccessPolicies(ctx, tx, table); err != nil {
			return err
		}
		qualified := "site_usage." + quoteAccessIdentifier(table)
		maintenance := `DROP POLICY IF EXISTS site_usage_maintenance ON ` + qualified + `;
 CREATE POLICY site_usage_maintenance ON ` + qualified + ` TO ` + quoteAccessIdentifier(owner) + ` USING(true) WITH CHECK(true);
 ALTER TABLE ` + qualified + ` ENABLE ROW LEVEL SECURITY; ALTER TABLE ` + qualified + ` FORCE ROW LEVEL SECURITY;`
		if _, err := tx.ExecContext(ctx, maintenance); err != nil {
			return err
		}
		for _, role := range roles {
			if role.kind != "writer" && role.kind != "reader_owner" {
				continue
			}
			expr := `site_id='aliyun-hk'`
			if table != "sites" {
				expr += ` AND source_epoch=` + strconv.FormatInt(spec.Scope.SourceEpoch, 10)
			}
			policy := quoteAccessIdentifier(policyName(role.oid))
			command := `DROP POLICY IF EXISTS ` + policy + ` ON ` + qualified + `;
 CREATE POLICY ` + policy + ` ON ` + qualified + ` FOR ALL TO ` + quoteAccessIdentifier(role.name) + ` USING(` + expr + `) WITH CHECK(` + expr + `)`
			if _, err := tx.ExecContext(ctx, command); err != nil {
				return err
			}
		}
	}
	for _, role := range roles {
		if err := grantAccessRole(ctx, tx, role); err != nil {
			return err
		}
	}
	return nil
}

func grantAccessRole(ctx context.Context, tx *sql.Tx, role accessRole) error {
	grantee := quoteAccessIdentifier(role.name)
	if _, err := tx.ExecContext(ctx, `GRANT USAGE ON SCHEMA site_usage TO `+grantee); err != nil {
		return err
	}
	for _, table := range append([]string{"schema_migrations"}, scopeAccessTables...) {
		privileges := accessTablePrivileges(role.kind, table)
		if len(privileges) == 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx, `GRANT `+strings.Join(privileges, ",")+` ON site_usage.`+quoteAccessIdentifier(table)+` TO `+grantee); err != nil {
			return err
		}
	}
	if role.kind == "writer" {
		// PG row locking needs UPDATE on at least one column. These identity
		// columns cannot be changed across scope (RLS and immutable-key guards).
		_, err := tx.ExecContext(ctx, `GRANT UPDATE(site_id) ON site_usage.sites TO `+grantee+`;
 GRANT UPDATE(source_epoch) ON site_usage.origins TO `+grantee+`;
 GRANT UPDATE(binding_id) ON site_usage.bindings TO `+grantee+`;
 GRANT UPDATE(term) ON site_usage.directory_producers TO `+grantee+`;
 GRANT EXECUTE ON FUNCTION site_usage.lock_directory_source(text,bigint,bigint,text) TO `+grantee)
		return err
	}
	return nil
}

// The caller supplies its compiled manifest, not the installer's version. This
// check remains valid after a newer installer replaces the function body.
const readerSchemaAssertion = `IF p_reader IS NULL OR p_reader<1 OR p_reader>1000
 OR jsonb_typeof(p_manifest) IS DISTINCT FROM 'array' THEN
 RAISE EXCEPTION 'site usage reader schema incompatible' USING ERRCODE='55000'; END IF;
 IF jsonb_array_length(p_manifest)<>p_reader OR
 NOT coalesce((SELECT count(*)=max(version) AND max(version)>=p_reader
 AND bool_and(min_reader<=p_reader) FROM site_usage.schema_migrations),false)
 OR EXISTS(SELECT 1 FROM generate_series(1,p_reader) v
 LEFT JOIN site_usage.schema_migrations m ON m.version=v
 WHERE NOT EXISTS(SELECT 1 FROM jsonb_to_recordset(p_manifest) e(version integer,name text,checksum text)
 WHERE e.version=v AND e.name=m.name AND e.checksum=encode(m.checksum,'hex'))) THEN
 RAISE EXCEPTION 'site usage reader schema incompatible' USING ERRCODE='55000'; END IF;`

func installScopeStatus(ctx context.Context, tx *sql.Tx, spec AccessSpec) error {
	owner := quoteAccessIdentifier(spec.ReaderOwner)
	// PostgreSQL requires CREATE for the new owner at transfer time. This temporary
	// grant is inside the same transaction and is always removed before commit.
	if _, err := tx.ExecContext(ctx, "GRANT CREATE ON SCHEMA site_usage TO "+owner); err != nil {
		return err
	}
	function := "site_usage." + quoteAccessIdentifier(statusFunction(spec.Scope)) + "(text,bigint,integer,jsonb)"
	ddl := fmt.Sprintf(`CREATE OR REPLACE FUNCTION site_usage.%s(p_site text,p_epoch bigint,p_reader integer,p_manifest jsonb)
 RETURNS TABLE(site_id text,source_epoch bigint,enabled boolean,source_state text,schema_version integer)
 LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog SET row_security=on AS $status$
 BEGIN
 IF p_site IS DISTINCT FROM 'aliyun-hk' OR p_epoch IS DISTINCT FROM %d::bigint THEN
 RAISE EXCEPTION 'site usage scope denied' USING ERRCODE='42501'; END IF;
 %s
 RETURN QUERY SELECT o.site_id,o.source_epoch,s.enabled,o.state,(SELECT max(m.version) FROM site_usage.schema_migrations m)
 FROM site_usage.origins o JOIN site_usage.sites s USING(site_id)
 WHERE o.site_id=p_site AND o.source_epoch=p_epoch;
 END $status$;
 REVOKE ALL ON FUNCTION %s FROM PUBLIC;
 ALTER FUNCTION %s OWNER TO %s;`, quoteAccessIdentifier(statusFunction(spec.Scope)), spec.Scope.SourceEpoch,
		readerSchemaAssertion, function, function, owner)
	if _, err := tx.ExecContext(ctx, ddl); err != nil {
		return err
	}
	if err := retireLegacyStatus(ctx, tx, spec); err != nil {
		return err
	}
	for _, role := range []string{spec.Report, spec.Directory, spec.Ops} {
		if _, err := tx.ExecContext(ctx, "GRANT EXECUTE ON FUNCTION "+function+" TO "+quoteAccessIdentifier(role)); err != nil {
			return err
		}
	}
	if err := installViewRevisions(ctx, tx, spec); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "REVOKE CREATE ON SCHEMA site_usage FROM "+owner)
	return err
}

// The pre-review two-argument function did not identify the caller version.
// Preserve its identity/ACL but make it fail closed, never silently upgrade it.
func retireLegacyStatus(ctx context.Context, tx *sql.Tx, spec AccessSpec) error {
	name := "site_usage." + quoteAccessIdentifier(statusFunction(spec.Scope))
	var exists bool
	if err := tx.QueryRowContext(ctx, "SELECT pg_catalog.to_regprocedure($1) IS NOT NULL", name+"(text,bigint)").Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return nil
	}
	_, err := tx.ExecContext(ctx, `CREATE OR REPLACE FUNCTION `+name+`(p_site text,p_epoch bigint)
 RETURNS TABLE(site_id text,source_epoch bigint,enabled boolean,source_state text,schema_version integer)
 LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog SET row_security=on AS $status$
 BEGIN RAISE EXCEPTION 'reader handshake required' USING ERRCODE='55000'; END $status$`)
	return err
}
