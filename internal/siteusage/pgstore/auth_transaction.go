package pgstore

import (
	"context"
	"database/sql"
)

// This remains a trusted maintenance primitive, not runtime role provisioning.
// Ordinary writers use the same shared gate; actual migrations stay exclusive.
// Owner is reserved for explicit maintenance/tests; runtime identities must be
// registered dedicated session or grant capabilities, never schema owners.
func prepareAuthCommand(ctx context.Context, tx *sql.Tx) error {
	if _, e := tx.ExecContext(ctx, `SET LOCAL statement_timeout='2s'; SET LOCAL lock_timeout='250ms'; SET LOCAL idle_in_transaction_session_timeout='2s'`); e != nil {
		return e
	}
	var locked bool
	if e := tx.QueryRowContext(ctx, `SELECT pg_catalog.pg_try_advisory_xact_lock_shared($1)`, MigrationLock).Scan(&locked); e != nil {
		return e
	}
	if !locked {
		return ErrMigrationBusy
	}
	steps, e := loadMigrations(migrationFiles)
	if e != nil {
		return e
	}
	n, e := history(ctx, tx, steps, false)
	if e != nil {
		return e
	}
	if n != len(steps) {
		return ErrVersion
	}
	var owner, actor string
	if e = tx.QueryRowContext(ctx, `SELECT pg_catalog.pg_get_userbyid(nspowner),current_user FROM pg_catalog.pg_namespace WHERE nspname='site_usage'`).Scan(&owner, &actor); e != nil {
		return e
	}
	if owner == actor {
		return nil
	}
	return checkAuthRuntime(ctx, tx, false)
}

func checkAuthRuntime(ctx context.Context, tx *sql.Tx, read bool) error {
	var registryRead bool
	if e := tx.QueryRowContext(ctx, "SELECT has_table_privilege(current_user,'site_usage.auth_access','SELECT')").Scan(&registryRead); e != nil {
		return e
	}
	if !registryRead {
		return ErrAccessUnsafe
	}
	var unsafe bool
	if e := tx.QueryRowContext(ctx, "SELECT rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls OR NOT rolcanlogin OR current_user<>session_user FROM pg_roles WHERE rolname=current_user").Scan(&unsafe); e != nil {
		return e
	}
	if unsafe {
		return ErrAccessUnsafe
	}
	rows, e := tx.QueryContext(ctx, `SELECT a.kind,a.role_name::text,a.role_oid::bigint,
 r.oid::bigint,r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolcanlogin OR r.rolinherit OR r.rolreplication OR r.rolbypassrls
 FROM site_usage.auth_access a LEFT JOIN pg_roles r ON r.rolname=a.role_name
 WHERE r.oid IS NOT NULL AND pg_has_role(current_user,r.oid,'USAGE')`)
	if e != nil {
		return e
	}
	var found []accessRole
	for rows.Next() {
		var r accessRole
		var actual int64
		var bad bool
		if e = rows.Scan(&r.kind, &r.name, &r.oid, &actual, &bad); e != nil {
			rows.Close()
			return e
		}
		if bad || actual != r.oid {
			rows.Close()
			return ErrAccessUnsafe
		}
		found = append(found, r)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return e
	}
	if len(found) != 1 {
		return ErrAccessUnsafe
	}
	r := found[0]
	// A registered OID alone is not a capability certificate. Refuse effective
	// membership additions and ownership drift instead of combining privileges.
	var drift bool
	if e = tx.QueryRowContext(ctx, `SELECT
 EXISTS(SELECT 1 FROM pg_auth_members WHERE member=$1::oid)
 OR EXISTS(SELECT 1 FROM pg_auth_members WHERE member=(SELECT oid FROM pg_roles WHERE rolname=current_user) AND roleid<>$1::oid)
 OR EXISTS(SELECT 1 FROM pg_class WHERE relowner IN ($1::oid,(SELECT oid FROM pg_roles WHERE rolname=current_user)))
 OR EXISTS(SELECT 1 FROM pg_namespace WHERE nspowner IN ($1::oid,(SELECT oid FROM pg_roles WHERE rolname=current_user)))
 OR EXISTS(SELECT 1 FROM pg_proc WHERE proowner IN ($1::oid,(SELECT oid FROM pg_roles WHERE rolname=current_user)))`, r.oid).Scan(&drift); e != nil {
		return e
	}
	if drift {
		return ErrAccessUnsafe
	}
	if read && r.kind != "auth_read" || !read && (r.kind != "session_write" && r.kind != "grant_admin") {
		return ErrAccessUnsafe
	}
	return checkRoleFootprint(ctx, tx, r, "")
}
