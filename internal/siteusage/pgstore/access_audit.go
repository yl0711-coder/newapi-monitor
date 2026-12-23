package pgstore

import (
	"context"
	"database/sql"
	"strconv"
)

type registeredAccessRole struct {
	accessRole
	epoch int64
}

// Check the managed objects as well as the selected role's footprint. Inspecting
// only a role misses PUBLIC and grants to other scope groups or unrelated users.
// No unknown ACL/policy is silently removed.
func checkAccessObjects(ctx context.Context, tx *sql.Tx, owner string) error {
	roles, err := registeredAccessRoles(ctx, tx)
	if err != nil {
		return err
	}
	if err := checkManagedOwnership(ctx, tx, owner, roles); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT 'schema',n.nspname,'',pg_catalog.pg_get_userbyid(n.nspowner),
 a.grantee::bigint,a.privilege_type,a.is_grantable FROM pg_catalog.pg_namespace n,
 LATERAL pg_catalog.aclexplode(coalesce(n.nspacl,pg_catalog.acldefault('n',n.nspowner))) a WHERE n.nspname='site_usage'
 UNION ALL SELECT 'table',c.relname,'',pg_catalog.pg_get_userbyid(c.relowner),a.grantee::bigint,a.privilege_type,a.is_grantable
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace,
 LATERAL pg_catalog.aclexplode(coalesce(c.relacl,pg_catalog.acldefault('r',c.relowner))) a WHERE n.nspname='site_usage' AND c.relkind IN ('r','p','v','m','S','f')
 UNION ALL SELECT 'column',c.relname,t.attname,pg_catalog.pg_get_userbyid(c.relowner),a.grantee::bigint,a.privilege_type,a.is_grantable
 FROM pg_catalog.pg_attribute t JOIN pg_catalog.pg_class c ON c.oid=t.attrelid
 JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace,
 LATERAL pg_catalog.aclexplode(t.attacl) a WHERE n.nspname='site_usage'
 UNION ALL SELECT 'function',p.proname,p.proargtypes::text,pg_catalog.pg_get_userbyid(p.proowner),
 a.grantee::bigint,a.privilege_type,a.is_grantable FROM pg_catalog.pg_proc p
 JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace,
 LATERAL pg_catalog.aclexplode(coalesce(p.proacl,pg_catalog.acldefault('f',p.proowner))) a WHERE n.nspname='site_usage'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var kind, object, column, objectOwner, privilege string
		var oid int64
		var grantable bool
		if err := rows.Scan(&kind, &object, &column, &objectOwner, &oid, &privilege, &grantable); err != nil {
			return err
		}
		r, known := roles[oid]
		if !safeObjectOwner(kind, object, column, objectOwner, owner, roles) {
			return ErrAccessUnsafe
		}
		if oid == 0 {
			return ErrAccessUnsafe
		}
		if objectOwner == owner {
			// Owner OID was resolved before opening the ACL row stream.
			isOwner := r.name == owner && r.kind == "maintenance"
			if isOwner {
				continue
			}
		} else if r.name == objectOwner && kind == "function" {
			continue
		}
		if !known || grantable || !allowedRolePrivilege(r.accessRole, kind, "site_usage", object, column, privilege, statusName(r.epoch)) {
			return ErrAccessUnsafe
		}
	}
	return rows.Err()
}

func statusName(epoch int64) string { return "hk_scope_status_e" + strconv.FormatInt(epoch, 10) }

// Empty ACLs still have owners. Do not let an empty grant list hide an object
// owned by an unrelated or privileged function role.
func checkManagedOwnership(ctx context.Context, tx *sql.Tx, owner string, roles map[int64]registeredAccessRole) error {
	rows, err := tx.QueryContext(ctx, `SELECT 'table',c.relname,'',pg_catalog.pg_get_userbyid(c.relowner)
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='site_usage'
 UNION ALL SELECT 'function',p.proname,p.proargtypes::text,pg_catalog.pg_get_userbyid(p.proowner)
 FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='site_usage'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var kind, object, sig, actual string
		if err := rows.Scan(&kind, &object, &sig, &actual); err != nil {
			return err
		}
		if !safeObjectOwner(kind, object, sig, actual, owner, roles) {
			return ErrAccessUnsafe
		}
	}
	return rows.Err()
}

func registeredAccessRoles(ctx context.Context, tx *sql.Tx) (map[int64]registeredAccessRole, error) {
	rows, err := tx.QueryContext(ctx, `SELECT b.role_oid::bigint,b.role_name::text,b.kind,b.source_epoch
 FROM site_usage.access_bindings b
 UNION ALL SELECT a.role_oid::bigint,a.role_name::text,a.kind,0 FROM site_usage.auth_access a
 UNION ALL SELECT n.nspowner::bigint,pg_catalog.pg_get_userbyid(n.nspowner),'maintenance',0
 FROM pg_catalog.pg_namespace n WHERE n.nspname='site_usage'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]registeredAccessRole{}
	for rows.Next() {
		var r registeredAccessRole
		if err := rows.Scan(&r.oid, &r.name, &r.kind, &r.epoch); err != nil {
			return nil, err
		}
		out[r.oid] = r
	}
	return out, rows.Err()
}

func safeObjectOwner(kind, object, sig, actual, owner string, roles map[int64]registeredAccessRole) bool {
	if actual == owner {
		return true
	}
	if kind != "function" {
		return false
	}
	for _, r := range roles {
		if r.kind == "reader_owner" && r.name == actual &&
			(object == statusName(r.epoch) && (sig == "25 20" || sig == "25 20 23 3802") || object == revisionFromStatus(statusName(r.epoch)) && sig == "25 20 23 3802") {
			return true
		}
	}
	return false
}

// Exact PG17 deparse of our generated fixed expression. Never normalize input:
// whitespace, parentheses and casts inside literals are data, not formatting.
func expectedPolicyExpression(table string, epoch int64) string {
	expr := "(site_id = 'aliyun-hk'::text)"
	if table != "sites" {
		expr = "(" + expr + " AND (source_epoch = " + policyEpochLiteral(epoch) + "))"
	}
	return expr
}

// PG deparses uncast integer literals above int32 as quoted bigint constants.
// Compare that exact typed form; never strip arbitrary quotes/casts from input.
func policyEpochLiteral(epoch int64) string {
	n := strconv.FormatInt(epoch, 10)
	if epoch > 2147483647 {
		return quoteAccessLiteral(n) + "::bigint"
	}
	return n
}

func checkPolicyDefinitions(ctx context.Context, tx *sql.Tx, table string) error {
	roles, err := registeredAccessRoles(ctx, tx)
	if err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT p.polname,p.polpermissive,p.polcmd::text,
 p.polroles::text,coalesce(pg_catalog.pg_get_expr(p.polqual,p.polrelid),''),
 coalesce(pg_catalog.pg_get_expr(p.polwithcheck,p.polrelid),'')
 FROM pg_catalog.pg_policy p JOIN pg_catalog.pg_class c ON c.oid=p.polrelid
 JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='site_usage' AND c.relname=$1`, table)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name, command, ids, using, check string
		var permissive bool
		if err := rows.Scan(&name, &permissive, &command, &ids, &using, &check); err != nil {
			return err
		}
		if !permissive || command != "*" {
			return ErrAccessUnsafe
		}
		found := false
		for _, r := range roles {
			expr := "true"
			expected := "site_usage_maintenance"
			if r.kind != "maintenance" {
				if r.kind != "writer" && r.kind != "reader_owner" {
					continue
				}
				expected = policyName(r.oid)
				expr = expectedPolicyExpression(table, r.epoch)
			}
			if name == expected && ids == "{"+strconv.FormatInt(r.oid, 10)+"}" &&
				using == expr && check == expr {
				found = true
				break
			}
		}
		if !found {
			return ErrAccessUnsafe
		}
	}
	return rows.Err()
}
