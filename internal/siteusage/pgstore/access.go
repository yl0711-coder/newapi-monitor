package pgstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

var (
	ErrAccessSpec        = errors.New("invalid site usage access specification")
	ErrAccessUnsafe      = errors.New("site usage role or policy is not dedicated and safe")
	ErrAccessBound       = errors.New("site usage role identity is already bound differently")
	ErrAccessMaintenance = errors.New("site usage maintainer must have SET and inherited reader owner privileges")
)

var accessRoleName = regexp.MustCompile(`^site_usage_[a-z0-9_]{1,52}$`)

// AccessSpec binds five existing dedicated NOLOGIN groups to one explicit HK
// origin. It neither creates login accounts nor changes their memberships or
// passwords. ReaderOwner owns only managed read functions, never business tables.
type AccessSpec struct {
	Scope       siteusage.Scope
	Writer      string
	Report      string
	Directory   string
	Ops         string
	ReaderOwner string
	ApprovalRef string
}

type accessRole struct {
	kind, name string
	oid        int64
}

func (s AccessSpec) roles() []accessRole {
	return []accessRole{{kind: "writer", name: s.Writer}, {kind: "report", name: s.Report},
		{kind: "directory", name: s.Directory}, {kind: "ops", name: s.Ops}, {kind: "reader_owner", name: s.ReaderOwner}}
}

func (s AccessSpec) validate() error {
	if s.Scope.Validate() != nil || s.Scope.SiteID != siteusage.HongKongSite ||
		!approval(s.ApprovalRef) {
		return ErrAccessSpec
	}
	seen := make(map[string]bool)
	for _, role := range s.roles() {
		if !accessRoleName.MatchString(role.name) || seen[role.name] {
			return ErrAccessSpec
		}
		seen[role.name] = true
	}
	return nil
}

func quoteAccessIdentifier(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
func quoteAccessLiteral(s string) string    { return `'` + strings.ReplaceAll(s, `'`, `''`) + `'` }

func statusFunction(scope siteusage.Scope) string {
	return "hk_scope_status_e" + strconv.FormatInt(scope.SourceEpoch, 10)
}

func accessDigest(spec AccessSpec) [32]byte {
	// Approval is an audit reference, not permission to change an existing map.
	b, _ := json.Marshal(struct {
		Scope siteusage.Scope
		Roles []accessRoleDigest
	}{spec.Scope, []accessRoleDigest{{"writer", spec.Writer}, {"report", spec.Report},
		{"directory", spec.Directory}, {"ops", spec.Ops}, {"reader_owner", spec.ReaderOwner}}})
	return sha256.Sum256(b)
}

type accessRoleDigest struct{ Kind, Name string }

// InstallAccess is an explicitly invoked maintenance action, not application
// startup. It requires schema ownership, existing safe roles and an approval
// reference. Registration and all policy/grant changes commit atomically. Role
// rotation/OID rebinding is deliberately a separate reviewed maintenance task.
func InstallAccess(ctx context.Context, db *sql.DB, spec AccessSpec) error {
	if db == nil || spec.validate() != nil {
		return ErrAccessSpec
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	owner, err := prepareAccess(ctx, tx)
	if err != nil {
		return err
	}
	roles := spec.roles()
	if err := inspectAccessRoles(ctx, tx, roles, owner, statusFunction(spec.Scope)); err != nil {
		return err
	}
	if err := bindAccessRoles(ctx, tx, spec, roles); err != nil {
		return err
	}
	if err := checkAccessObjects(ctx, tx, owner); err != nil {
		return err
	}
	if err := applyAccessPolicies(ctx, tx, spec, roles, owner); err != nil {
		return err
	}
	if err := installScopeStatus(ctx, tx, spec); err != nil {
		return err
	}
	if err := checkAccessObjects(ctx, tx, owner); err != nil {
		return err
	}
	return commitWriter(tx)
}

func prepareAccess(ctx context.Context, tx *sql.Tx) (string, error) {
	if _, err := tx.ExecContext(ctx, `SET LOCAL statement_timeout='5s'; SET LOCAL lock_timeout='250ms'`); err != nil {
		return "", err
	}
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_catalog.pg_try_advisory_xact_lock($1)`, MigrationLock).Scan(&locked); err != nil {
		return "", err
	}
	if !locked {
		return "", ErrMigrationBusy
	}
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		return "", err
	}
	n, err := history(ctx, tx, steps, false)
	if err != nil {
		return "", err
	}
	if n != len(steps) {
		return "", ErrVersion
	}
	var owner, actor string
	err = tx.QueryRowContext(ctx, `SELECT pg_catalog.pg_get_userbyid(nspowner),current_user
 FROM pg_catalog.pg_namespace WHERE nspname='site_usage'`).Scan(&owner, &actor)
	if err != nil {
		return "", err
	}
	if actor != owner {
		return "", ErrAccessUnsafe
	}
	return owner, nil
}

func inspectAccessRoles(ctx context.Context, tx *sql.Tx, roles []accessRole, owner, function string) error {
	for i := range roles {
		var unsafe, membership, owned bool
		err := tx.QueryRowContext(ctx, `SELECT r.oid::bigint,
 (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolcanlogin OR r.rolreplication OR r.rolbypassrls OR r.rolinherit),
 EXISTS(SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member=r.oid)
 OR ($2 AND EXISTS(SELECT 1 FROM pg_catalog.pg_auth_members m
     WHERE m.roleid=r.oid AND m.member<>(SELECT oid FROM pg_catalog.pg_roles WHERE rolname=$3))),
 EXISTS(SELECT 1 FROM pg_catalog.pg_class c WHERE c.relowner=r.oid)
 OR EXISTS(SELECT 1 FROM pg_catalog.pg_namespace n WHERE n.nspowner=r.oid)
 OR EXISTS(SELECT 1 FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
     WHERE p.proowner=r.oid AND NOT($2 AND n.nspname='site_usage'
       AND ((p.proname=$4 AND p.proargtypes IN ('25 20'::oidvector,'25 20 23 3802'::oidvector))
        OR (p.proname=replace($4,'hk_scope_status_','hk_view_revisions_') AND p.proargtypes='25 20 23 3802'::oidvector))))
 FROM pg_catalog.pg_roles r WHERE r.rolname=$1`, roles[i].name, roles[i].kind == "reader_owner", owner, function).
			Scan(&roles[i].oid, &unsafe, &membership, &owned)
		if errors.Is(err, sql.ErrNoRows) || err == nil && (unsafe || membership || owned) {
			return ErrAccessUnsafe
		}
		if err != nil {
			return err
		}
		if roles[i].kind == "reader_owner" {
			var capable bool
			if err := tx.QueryRowContext(ctx, `SELECT pg_catalog.pg_has_role(current_user,$1::oid,'SET')
 AND pg_catalog.pg_has_role(current_user,$1::oid,'USAGE')`, roles[i].oid).Scan(&capable); err != nil {
				return err
			}
			if !capable {
				return ErrAccessMaintenance
			}
		}
		if err := checkRoleFootprint(ctx, tx, roles[i], function); err != nil {
			return err
		}
	}
	return nil
}

func bindAccessRoles(ctx context.Context, tx *sql.Tx, spec AccessSpec, roles []accessRole) error {
	var count int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM site_usage.access_bindings WHERE site_id=$1 AND source_epoch=$2`, spec.Scope.SiteID, spec.Scope.SourceEpoch).Scan(&count); err != nil {
		return err
	}
	if count != 0 && count != len(roles) {
		return ErrAccessBound
	}
	digest := accessDigest(spec)
	for _, role := range roles {
		var name string
		var oid int64
		var prior []byte
		err := tx.QueryRowContext(ctx, `SELECT role_name::text,role_oid::bigint,config_digest FROM site_usage.access_bindings
 WHERE site_id=$1 AND source_epoch=$2 AND kind=$3`, spec.Scope.SiteID, spec.Scope.SourceEpoch, role.kind).Scan(&name, &oid, &prior)
		if err == nil {
			if name != role.name || oid != role.oid || string(prior) != string(digest[:]) {
				return ErrAccessBound
			}
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var exists bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM site_usage.access_bindings WHERE role_name=$1 OR role_oid=$2::oid)`, role.name, role.oid).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return ErrAccessBound
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO site_usage.access_bindings
 (site_id,source_epoch,kind,role_name,role_oid,config_digest,approval_ref) VALUES($1,$2,$3,$4,$5::oid,$6,$7)`,
			spec.Scope.SiteID, spec.Scope.SourceEpoch, role.kind, role.name, role.oid, digest[:], spec.ApprovalRef); err != nil {
			return err
		}
	}
	return nil
}
