//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	"testing"
)

func TestPGReviewNonemptyRootDamageRemainsRejected(t *testing.T) {
	f := legacyDirectoryFixture(t)
	execSQL(t, f.db, "ALTER TABLE site_usage.schema_migrations DROP CONSTRAINT schema_migrations_name_key")
	before := legacyState(t, f.db)
	if n, e := Migrate(context.Background(), f.db); n != 0 || !errors.Is(e, ErrUnmanaged) {
		t.Fatal(n, e)
	}
	if before != legacyState(t, f.db) {
		t.Fatal("malformed nonempty root changed")
	}
}

func TestPGReviewSourceHelperAndApprovalRemainNarrow(t *testing.T) {
	f := accessFixture(t, true)
	var invoker, path, writer, report bool
	e := f.db.QueryRow(`SELECT NOT prosecdef,proconfig @> ARRAY['search_path=pg_catalog'],
 has_function_privilege($1,oid,'EXECUTE'),has_function_privilege($2,oid,'EXECUTE')
 FROM pg_proc WHERE oid='site_usage.lock_directory_source(text,bigint,bigint,text)'::regprocedure`, f.spec.Writer, f.spec.Report).Scan(&invoker, &path, &writer, &report)
	if e != nil || !invoker || !path || !writer || report {
		t.Fatal(invoker, path, writer, report, e)
	}
	s := f.spec
	s.ApprovalRef = "another-reference"
	if e = InstallAccess(context.Background(), f.db, s); e != nil {
		t.Fatal(e)
	}
	var approval string
	if e = f.db.QueryRow("SELECT DISTINCT approval_ref FROM site_usage.access_bindings").Scan(&approval); e != nil || approval != f.spec.ApprovalRef {
		t.Fatal(approval, e)
	}
}
