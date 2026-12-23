//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	"testing"
)

func TestPGInvalidApprovalPreservesInstalledAccess(t *testing.T) {
	f := accessFixture(t, true)
	snapshot := func() string {
		var s string
		reviewOK(t, f.db.QueryRow(`SELECT jsonb_build_array(
   (SELECT jsonb_agg(to_jsonb(p) ORDER BY tablename,policyname) FROM pg_policies p WHERE schemaname='site_usage'),
   (SELECT jsonb_agg(jsonb_build_array(c.relname,c.relacl::text) ORDER BY c.relname) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='site_usage'),
   (SELECT jsonb_agg(to_jsonb(b) ORDER BY kind) FROM site_usage.access_bindings b))::text`).Scan(&s))
		return s
	}
	before := snapshot()
	for _, ref := range []string{"review\n42", "a\x7fb", "　"} {
		spec := f.spec
		spec.ApprovalRef = ref
		if e := InstallAccess(context.Background(), f.db, spec); !errors.Is(e, ErrAccessSpec) {
			t.Fatal(e)
		}
		if after := snapshot(); before != after {
			t.Fatal("invalid approval mutated policies, ACLs or bindings")
		}
	}
	reviewOK(t, InstallAccess(context.Background(), f.db, f.spec))
	if after := snapshot(); before != after {
		t.Fatal("reinstall changed policy or binding")
	}
}
