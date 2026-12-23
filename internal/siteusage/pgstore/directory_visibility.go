package pgstore

import (
	"context"
	"database/sql"
)

// Same explicit maintenance transaction and conflicting table lock as step 6.
// A filtered EXISTS is not evidence of emptiness. Do not change RLS, grants or
// policies to obtain a convenient answer. Unknown visibility fails closed.
func lockDirectoryVisibility(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, "LOCK TABLE site_usage.profile_versions IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		return err
	}
	var active bool
	if err := tx.QueryRowContext(ctx, "SELECT pg_catalog.row_security_active('site_usage.profile_versions'::regclass)").Scan(&active); err != nil {
		return err
	}
	if !active {
		return nil
	}
	// PG combines applicable permissive policies with OR, restrictive ones
	// with AND. Require an unconditional SELECT allow and no filtering veto.
	// Membership uses effective inheritance, not SET capability.
	var complete bool
	err := tx.QueryRowContext(ctx, `WITH applicable AS (
 SELECT p.polpermissive,pg_catalog.pg_get_expr(p.polqual,p.polrelid) AS qual
 FROM pg_catalog.pg_policy p
 WHERE p.polrelid='site_usage.profile_versions'::regclass AND p.polcmd IN ('*','r')
 AND EXISTS(SELECT 1 FROM unnest(p.polroles) r(oid)
 WHERE CASE WHEN r.oid=0 THEN true ELSE pg_catalog.pg_has_role(current_user,r.oid,'USAGE') END)
)
 SELECT coalesce(bool_or(polpermissive AND qual='true'),false)
 AND NOT EXISTS(SELECT 1 FROM applicable WHERE NOT polpermissive AND qual IS DISTINCT FROM 'true')
 FROM applicable`).Scan(&complete)
	if err != nil {
		return err
	}
	if !complete {
		return ErrDirectoryHistoryUnverified
	}
	return nil
}
