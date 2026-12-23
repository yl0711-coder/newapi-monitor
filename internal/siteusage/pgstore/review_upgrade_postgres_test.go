//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"testing/fstest"
)

func migrateThrough(t *testing.T, db *sql.DB, version int) {
	t.Helper()
	steps, e := loadMigrations(migrationFiles)
	if e != nil {
		t.Fatal(e)
	}
	files := fstest.MapFS{}
	for _, s := range steps[:version] {
		files[s.Name] = &fstest.MapFile{Data: []byte(s.SQL)}
	}
	if _, e = migrate(context.Background(), db, files); e != nil {
		t.Fatal(e)
	}
}

func legacyDirectoryFixture(t *testing.T) *accessFixtureState {
	t.Helper()
	f := &accessFixtureState{db: syntheticDB(t), spec: testAccessSpec()}
	f.createGroups(t, f.spec)
	t.Cleanup(func() {
		execSQL(t, f.db, "DROP SCHEMA IF EXISTS site_usage CASCADE")
		for i := len(f.roles) - 1; i >= 0; i-- {
			execSQL(t, f.db, "DROP ROLE IF EXISTS "+quoteAccessIdentifier(f.roles[i]))
		}
	})
	migrateThrough(t, f.db, 4)
	execSQL(t, f.db, `INSERT INTO site_usage.sites VALUES('aliyun-hk','HK','hk.test',true);
 INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES('aliyun-hk',1,'hk','active','synthetic');
 INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('aliyun-hk',1,7,'source');
 INSERT INTO site_usage.bindings VALUES('aliyun-hk',1,'dir','directory','synthetic',decode(repeat('01',32),'hex'),'project','directory','bucket','directory/',1,'active');
 INSERT INTO site_usage.directory_producers(site_id,source_epoch,term,binding_id,state,approval_ref) VALUES('aliyun-hk',1,1,'dir','active','synthetic')`)
	return f
}

func legacyVersion(t *testing.T, db *sql.DB, seq int64, name *string, profile, publish bool) {
	t.Helper()
	tx, e := db.BeginTx(context.Background(), nil)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = tx.Rollback() }()
	if e = writeProfileVersion(context.Background(), tx, seq, name, profile, publish); e != nil {
		t.Fatal(e)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
}

// Include receipts, payload and schema objects: rejection must not merely leave
// the same row count, and a rolled-back 0005 must not change the old guards.
func legacyState(t *testing.T, db *sql.DB) string {
	t.Helper()
	var out string
	e := db.QueryRow(`SELECT jsonb_build_object(
 'ledger',(SELECT jsonb_agg(to_jsonb(m) ORDER BY version) FROM site_usage.schema_migrations m),
 'profiles',(SELECT jsonb_agg(to_jsonb(p) ORDER BY term,seq,user_id) FROM site_usage.profile_versions p),
 'runs',(SELECT jsonb_agg(to_jsonb(r) ORDER BY term,seq) FROM site_usage.directory_runs r),
 'heads',(SELECT jsonb_agg(to_jsonb(h) ORDER BY site_id,source_epoch) FROM site_usage.directory_head h),
 'chunks',(SELECT jsonb_agg(to_jsonb(c) ORDER BY term,seq,chunk_no) FROM site_usage.directory_chunks c),
 'accounts',(SELECT jsonb_agg(to_jsonb(a) ORDER BY user_id) FROM site_usage.accounts a),
 'functions',(SELECT jsonb_agg(pg_get_functiondef(p.oid) ORDER BY p.oid) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='site_usage'),
 'triggers',(SELECT jsonb_agg(pg_get_triggerdef(t.oid) ORDER BY t.oid) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='site_usage')
 )::text`).Scan(&out)
	if e != nil {
		t.Fatal(e)
	}
	return out
}

func assertLegacyRefused(t *testing.T, f *accessFixtureState) {
	t.Helper()
	before := legacyState(t, f.db)
	n, e := Migrate(context.Background(), f.db)
	wantedPGState(t, e, "55000")
	if n != 0 || !errors.Is(e, ErrDirectoryHistoryUnverified) || !strings.Contains(e.Error(), "legacy directory publication requires verification") {
		t.Fatal(n, e)
	}
	if after := legacyState(t, f.db); before != after {
		t.Fatal("legacy data, receipts or schema changed")
	}
	if e = CheckCompatibility(context.Background(), f.db); !errors.Is(e, ErrVersion) {
		t.Fatal("new reader accepted pre-gate schema", e)
	}
	if e = InstallAccess(context.Background(), f.db, f.spec); !errors.Is(e, ErrVersion) {
		t.Fatal("permission install bypassed gate", e)
	}
	w, e := NewWriter(f.db, hkScope, testWriterBudget())
	if e != nil {
		t.Fatal(e)
	}
	if _, e = w.Acquire(context.Background(), "legacy", testWriterBudget().MaxLeaseTTL); !errors.Is(e, ErrVersion) {
		t.Fatal("writer bypassed gate", e)
	}
}

func TestPGReviewR1LegacyProfilesRequireExplicitRecovery(t *testing.T) {
	for _, tc := range []string{"no_head", "above_head", "below_head", "old_term", "missing", "deleted", "apparently_published", "already_v5"} {
		t.Run(tc, func(t *testing.T) {
			f := legacyDirectoryFixture(t)
			a, b := "A", "B"
			if tc == "already_v5" {
				migrateThrough(t, f.db, 5)
			}
			if tc != "no_head" {
				legacyVersion(t, f.db, 1, &a, true, true)
			}
			switch tc {
			case "above_head", "no_head":
				legacyVersion(t, f.db, 2, &b, true, false)
			case "below_head":
				legacyVersion(t, f.db, 2, &b, true, false)
				legacyVersion(t, f.db, 3, &a, false, true)
			case "missing", "deleted":
				execSQL(t, f.db, `INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,manifest_seen,observed_at,digest,row_count,chunks,owner_term)
      VALUES('aliyun-hk',1,1,2,'dir',true,1797732002,decode(repeat('00',32),'hex'),0,0,1);
      INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,7,1,2,NULL,`+quoteAccessLiteral(tc)+`);
      UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp() WHERE seq=2`)
			case "old_term":
				legacyVersion(t, f.db, 2, &b, true, false)
				execSQL(t, f.db, `UPDATE site_usage.directory_producers SET state='frozen';
     INSERT INTO site_usage.directory_producers(site_id,source_epoch,term,binding_id,state,approval_ref) VALUES('aliyun-hk',1,2,'dir','active','synthetic');
     INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,manifest_seen,observed_at,digest,row_count,chunks,owner_term)
      VALUES('aliyun-hk',1,2,1,'dir',true,1797732003,decode(repeat('00',32),'hex'),0,0,1);
     UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp() WHERE term=2;
     UPDATE site_usage.directory_head SET term=2,seq=1`)
			}
			assertLegacyRefused(t, f)
		})
	}
}

func TestPGReviewR1CleanDataUpgradeAndPublishedReinstall(t *testing.T) {
	f := legacyDirectoryFixture(t)
	a := "A"
	// Nonempty identity, archived chunk, accepted receipt and a head are preserved.
	// No pre-gate profile can be certified by a legacy head alone.
	legacyVersion(t, f.db, 1, &a, false, true)
	before := legacyState(t, f.db)
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		t.Fatal(err)
	}
	if n, e := Migrate(context.Background(), f.db); e != nil || n != len(steps)-4 {
		t.Fatal(n, e)
	}
	var old, next map[string]json.RawMessage
	if e := json.Unmarshal([]byte(before), &old); e != nil {
		t.Fatal(e)
	}
	if e := json.Unmarshal([]byte(legacyState(t, f.db)), &next); e != nil {
		t.Fatal(e)
	}
	for _, key := range []string{"profiles", "runs", "heads", "chunks", "accounts"} {
		if string(old[key]) != string(next[key]) {
			t.Fatal("upgrade changed existing " + key)
		}
	}
	if e := InstallAccess(context.Background(), f.db, f.spec); e != nil {
		t.Fatal(e)
	}
	db := f.client(t, f.spec.Writer)
	w, e := NewWriter(db, hkScope, testWriterBudget())
	if e != nil {
		t.Fatal(e)
	}
	l := acquireTestLease(t, w, "clean-upgrade")
	if e = w.withWriterTx(context.Background(), l, func(ctx context.Context, tx *sql.Tx) error { return writeProfileVersion(ctx, tx, 3, &a, true, true) }); e != nil {
		t.Fatal(e)
	}
	name, _ := profileAt(t, db, hkScope, 7, 1, 3)
	if name.String != "A" {
		t.Fatal(name)
	}
	published := legacyState(t, f.db)
	if n, e := Migrate(context.Background(), f.db); e != nil || n != 0 {
		t.Fatal("reinstall scanned/rejected legitimate v6 data", n, e)
	}
	if published != legacyState(t, f.db) {
		t.Fatal("reinstall changed published data")
	}
}
