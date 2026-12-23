package pgstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"
)

// AuthAccessSpec binds existing NOLOGIN groups. Provisioning LOGINs and their
// membership is a separately audited deployment action. No password is handled.
// These are primary-admin authority capabilities, not business report readers.
type AuthAccessSpec struct{ Read, Session, Admin, ApprovalRef string }

var authManagedTables = []string{"schema_migrations", "auth_access", "auth_principals", "auth_sessions", "auth_grants", "auth_session_sources", "auth_command_receipts", "auth_mutation_audit"}

func (s AuthAccessSpec) roles() []accessRole {
	return []accessRole{{kind: "auth_read", name: s.Read}, {kind: "session_write", name: s.Session}, {kind: "grant_admin", name: s.Admin}}
}
func (s AuthAccessSpec) validate() error {
	if !approval(s.ApprovalRef) {
		return ErrAccessSpec
	}
	seen := map[string]bool{}
	for _, r := range s.roles() {
		if !accessRoleName.MatchString(r.name) || seen[r.name] {
			return ErrAccessSpec
		}
		seen[r.name] = true
	}
	return nil
}

// InstallAuthAccess is owner-only maintenance. It refuses drift rather than
// repairing grants, changing memberships or silently replacing role OIDs.
func InstallAuthAccess(ctx context.Context, db *sql.DB, s AuthAccessSpec) error {
	if db == nil || s.validate() != nil {
		return ErrAccessSpec
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, e := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	owner, e := prepareAccess(ctx, tx)
	if e != nil {
		return e
	}
	roles := s.roles()
	if e = inspectAccessRoles(ctx, tx, roles, owner, ""); e != nil {
		return e
	}
	// Validate old managed ACLs before installing any new privilege.
	if e = checkAccessObjects(ctx, tx, owner); e != nil {
		return e
	}
	var registered int
	if e = tx.QueryRowContext(ctx, "SELECT count(*) FROM site_usage.auth_access").Scan(&registered); e != nil {
		return e
	}
	if registered != 0 && registered != len(roles) {
		return ErrAccessBound
	}
	for _, r := range roles {
		var exists bool
		if e = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM site_usage.access_bindings WHERE role_oid=$1::oid OR role_name=$2)", r.oid, r.name).Scan(&exists); e != nil {
			return e
		}
		if exists {
			return ErrAccessBound
		}
		var name string
		var oid int64
		e = tx.QueryRowContext(ctx, "SELECT role_name::text,role_oid::bigint FROM site_usage.auth_access WHERE kind=$1", r.kind).Scan(&name, &oid)
		if e == nil {
			if name != r.name || oid != r.oid {
				return ErrAccessBound
			}
		} else if errors.Is(e, sql.ErrNoRows) {
			if _, e = tx.ExecContext(ctx, "INSERT INTO site_usage.auth_access(kind,role_name,role_oid,approval_ref) VALUES($1,$2,$3::oid,$4)", r.kind, r.name, r.oid, s.ApprovalRef); e != nil {
				return e
			}
		} else {
			return e
		}
	}
	if registered != 0 {
		for _, r := range roles {
			if e = checkRequiredAuthPrivileges(ctx, tx, r); e != nil {
				return e
			}
			if e = certifyAuthPrivileges(ctx, tx, r, s.ApprovalRef); e != nil {
				return e
			}
		}
	}
	for _, r := range roles {
		g := quoteAccessIdentifier(r.name)
		if _, e = tx.ExecContext(ctx, "GRANT USAGE ON SCHEMA site_usage TO "+g); e != nil {
			return e
		}
		for _, table := range authManagedTables {
			for _, priv := range []string{"SELECT", "INSERT", "UPDATE"} {
				if authTablePrivilege(r.kind, table, priv) {
					if _, e = tx.ExecContext(ctx, "GRANT "+priv+" ON site_usage."+quoteAccessIdentifier(table)+" TO "+g); e != nil {
						return e
					}
				}
			}
		}
		for _, col := range []struct{ table, columns string }{
			{"auth_principals", "user_id"}, {"auth_sessions", "revision,active"}, {"auth_principals", "revision,active,approval_ref"}, {"auth_grants", "revision,active,usage_read,directory_read,expires_at,approval_ref"},
		} {
			// Use exactly the same per-column contract as the drift inspector.
			allowed := true
			for _, c := range strings.Split(col.columns, ",") {
				if !authColumnPrivilege(r.kind, col.table, c, "UPDATE") {
					allowed = false
				}
			}
			if allowed {
				if _, e = tx.ExecContext(ctx, "GRANT UPDATE("+col.columns+") ON site_usage."+col.table+" TO "+g); e != nil {
					return e
				}
			}
		}
	}
	if e = checkAccessObjects(ctx, tx, owner); e != nil {
		return e
	}
	for _, r := range roles {
		if e = checkRequiredAuthPrivileges(ctx, tx, r); e != nil {
			return e
		}
		if e = certifyAuthPrivileges(ctx, tx, r, s.ApprovalRef); e != nil {
			return e
		}
	}
	return commitWriter(tx)
}

// Existing bindings do not authorize repairing an intentional privilege
// revocation. Verify both required grants and the already-audited upper bound.
type authPrivilege struct {
	Object    string `json:"object"`
	Column    string `json:"column"`
	Privilege string `json:"privilege"`
	Expected  bool   `json:"expected"`
}

func requiredAuthManifest(kind string) []authPrivilege {
	var manifest []authPrivilege
	for _, table := range authManagedTables {
		for _, p := range []string{"SELECT", "INSERT", "UPDATE"} {
			manifest = append(manifest, authPrivilege{"site_usage." + table, "", p, authTablePrivilege(kind, table, p)})
		}
	}
	for table, cols := range map[string][]string{
		"auth_principals": {"user_id", "revision", "active", "approval_ref"},
		"auth_sessions":   {"revision", "active"},
		"auth_grants":     {"revision", "active", "usage_read", "directory_read", "expires_at", "approval_ref"},
	} {
		for _, c := range cols {
			manifest = append(manifest, authPrivilege{"site_usage." + table, c, "UPDATE", authColumnPrivilege(kind, table, c, "UPDATE")})
		}
	}
	sort.Slice(manifest, func(i, j int) bool {
		a, b := manifest[i], manifest[j]
		if a.Object != b.Object {
			return a.Object < b.Object
		}
		if a.Column != b.Column {
			return a.Column < b.Column
		}
		return a.Privilege < b.Privilege
	})
	return manifest
}
func checkRequiredAuthPrivileges(ctx context.Context, tx *sql.Tx, r accessRole) error {
	b, e := json.Marshal(requiredAuthManifest(r.kind))
	if e != nil {
		return e
	}
	var complete bool
	e = tx.QueryRowContext(ctx, `SELECT has_schema_privilege($1::oid,'site_usage','USAGE') AND NOT EXISTS(
 SELECT 1 FROM jsonb_to_recordset($2::jsonb) x(object text,"column" text,privilege text,expected boolean)
 WHERE (CASE WHEN x."column"='' THEN has_table_privilege($1::oid,x.object,x.privilege)
 ELSE has_column_privilege($1::oid,x.object,x."column",x.privilege) END) IS DISTINCT FROM x.expected)`, r.oid, string(b)).Scan(&complete)
	if e != nil {
		return e
	}
	if !complete {
		return ErrAccessUnsafe
	}
	return nil
}

// Profile 1 is an explicit capability definition, independent of schema number.
// Future capability changes require a reviewed profile migration, not automatic
// re-granting. An unversioned installation can be certified only if its complete
// current footprint has already passed both bound and required-grant checks.
func certifyAuthPrivileges(ctx context.Context, tx *sql.Tx, r accessRole, ref string) error {
	b, e := json.Marshal(struct {
		Version    int
		Kind       string
		Privileges []authPrivilege
	}{1, r.kind, requiredAuthManifest(r.kind)})
	if e != nil {
		return e
	}
	digest := sha256.Sum256(b)
	var version int
	var prior []byte
	e = tx.QueryRowContext(ctx, "SELECT profile_version,definition_digest FROM site_usage.auth_access_certificates WHERE role_oid=$1::oid", r.oid).Scan(&version, &prior)
	if e == nil {
		if version != 1 || !bytes.Equal(prior, digest[:]) {
			return ErrAccessBound
		}
		return nil
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	_, e = tx.ExecContext(ctx, "INSERT INTO site_usage.auth_access_certificates(role_oid,profile_version,definition_digest,approval_ref) VALUES($1::oid,1,$2,$3)", r.oid, digest[:], ref)
	return e
}

func authTablePrivilege(kind, table, priv string) bool {
	if kind != "auth_read" && kind != "session_write" && kind != "grant_admin" {
		return false
	}
	if table == "auth_command_receipts" {
		return priv == "SELECT" || priv == "INSERT" && (kind == "session_write" || kind == "grant_admin")
	}
	if table == "auth_mutation_audit" {
		return priv == "SELECT" && (kind == "auth_read" || kind == "grant_admin")
	}
	if table == "auth_session_sources" {
		return kind == "auth_read" && priv == "SELECT" || kind == "session_write" && (priv == "SELECT" || priv == "INSERT")
	}
	if table == "schema_migrations" || table == "auth_access" {
		return priv == "SELECT"
	}
	if table != "auth_principals" && table != "auth_sessions" && table != "auth_grants" {
		return false
	}
	if priv == "SELECT" {
		return kind != "session_write" || table != "auth_grants"
	}
	if priv == "INSERT" {
		return kind == "session_write" && table == "auth_sessions" || kind == "grant_admin" && (table == "auth_principals" || table == "auth_grants")
	}
	return false
}
func authColumnPrivilege(kind, table, col, priv string) bool {
	if priv != "UPDATE" {
		return false
	}
	if kind == "session_write" && table == "auth_principals" {
		return col == "user_id"
	} // row locking only; key immutable
	if (kind == "session_write" || kind == "grant_admin") && table == "auth_sessions" {
		return col == "active" || col == "revision"
	}
	if kind == "grant_admin" && table == "auth_principals" {
		return col == "active" || col == "revision" || col == "approval_ref"
	}
	if kind == "grant_admin" && table == "auth_grants" {
		return col == "active" || col == "revision" || col == "usage_read" || col == "directory_read" || col == "expires_at" || col == "approval_ref"
	}
	return false
}
