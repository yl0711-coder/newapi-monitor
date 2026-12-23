//go:build siteusage_pgtest

package pgstore

import (
	"database/sql"
	"testing"
)

// Exact catalog preservation, independent of legitimate baseline RLS added by
// newer migrations (for example the actor-private command receipt policy).
func accessCatalogSnapshot(t *testing.T, db *sql.DB) string {
	t.Helper()
	var s string
	reviewOK(t, db.QueryRow(`SELECT jsonb_build_array(
 (SELECT jsonb_agg(to_jsonb(p) ORDER BY tablename,policyname) FROM pg_policies p WHERE schemaname='site_usage'),
 (SELECT jsonb_agg(jsonb_build_array(c.relname,c.relacl::text,c.relrowsecurity,c.relforcerowsecurity,c.relowner) ORDER BY c.relname) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='site_usage'),
 (SELECT jsonb_agg(jsonb_build_array(p.proname,p.proargtypes::text,p.proacl::text,p.proowner,p.prosrc) ORDER BY p.proname,p.proargtypes::text) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='site_usage'),
 (SELECT jsonb_agg(to_jsonb(b) ORDER BY kind) FROM site_usage.access_bindings b),
 (SELECT nspacl::text FROM pg_namespace WHERE nspname='site_usage'))::text`).Scan(&s))
	return s
}
