//go:build siteusage_pgtest

package pgstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

func directoryFixture(t *testing.T) (*sql.DB, *Writer) {
	t.Helper()
	db, w := writerFixture(t)
	execSQL(t, db, `INSERT INTO site_usage.bindings VALUES
 ('aliyun-hk',1,'directory','directory','dir-producer',decode(repeat('01',32),'hex'),'project','dir-hk','bucket','directory/hk/1/',1,'active'),
 ('aliyun-hk',1,'directory-other','directory','dir-other',decode(repeat('02',32),'hex'),'project','dir-hk-other','bucket','directory/hk/other/',1,'active'),
 ('aliyun-hk',1,'usage','usage','usage-producer',decode(repeat('03',32),'hex'),'project','usage-hk','bucket','usage/hk/1/',1,'active'),
 ('main',1,'directory','directory','main-dir',decode(repeat('04',32),'hex'),'project','dir-main','bucket','directory/main/1/',1,'active'),
 ('aliyun-hk',2,'directory','directory','next-dir',decode(repeat('05',32),'hex'),'project','dir-hk-next','bucket','directory/hk/2/',1,'active');
 INSERT INTO site_usage.directory_producers(site_id,source_epoch,term,binding_id,state,approval_ref) VALUES
 ('aliyun-hk',1,1,'directory','active','synthetic'),('main',1,1,'directory','active','synthetic'),('aliyun-hk',2,1,'directory','active','synthetic');
 INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES
 ('aliyun-hk',1,0,'unknown'),('aliyun-hk',1,7,'source'),('aliyun-hk',1,8,'source'),('main',1,7,'source'),('main',1,9,'source')`)
	return db, w
}

func stageDirectory(t *testing.T, db *sql.DB, scope siteusage.Scope, term, seq, rows, chunks int64, manifest bool) {
	t.Helper()
	var observed, digest, rowCount, chunkCount any
	if manifest {
		observed, digest, rowCount, chunkCount = int64(1797732000), make([]byte, 32), rows, chunks
	}
	execSQL(t, db, `INSERT INTO site_usage.directory_runs
 (site_id,source_epoch,term,seq,binding_id,manifest_seen,observed_at,digest,row_count,chunks,owner_term)
 VALUES($1,$2,$3,$4,'directory',$5,$6,$7,$8,$9,1)`, scope.SiteID, scope.SourceEpoch, term, seq, manifest, observed, digest, rowCount, chunkCount)
}

// Payload hashes here are structurally stored. Full canonical row decoding,
// complete-snapshot digest verification and duplicate-ID checks belong to H05-b.
func putDirectoryChunk(t *testing.T, db *sql.DB, scope siteusage.Scope, term, seq, no, rows int64) {
	t.Helper()
	payload := []byte("[\"7\",\"synthetic\",false]\n")
	digest := sha256.Sum256(payload)
	execSQL(t, db, `INSERT INTO site_usage.directory_chunks VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, scope.SiteID, scope.SourceEpoch, term, seq, no, digest[:], rows, payload)
}

func acceptDirectory(t *testing.T, db *sql.DB, scope siteusage.Scope, term, seq int64) {
	t.Helper()
	execSQL(t, db, `UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp()
 WHERE site_id=$1 AND source_epoch=$2 AND term=$3 AND seq=$4`, scope.SiteID, scope.SourceEpoch, term, seq)
}

func TestPGDirectoryProducerBindingAndTermRegistration(t *testing.T) {
	db, _ := directoryFixture(t)
	for _, q := range []string{
		`INSERT INTO site_usage.directory_producers(site_id,source_epoch,term,binding_id,state,approval_ref) VALUES('aliyun-hk',1,2,'usage','active','synthetic')`,
		`UPDATE site_usage.directory_producers SET binding_id='directory-other' WHERE site_id='aliyun-hk' AND source_epoch=1`,
		`UPDATE site_usage.directory_producers SET term=2 WHERE site_id='aliyun-hk' AND source_epoch=1`,
		`DELETE FROM site_usage.directory_producers WHERE site_id='aliyun-hk' AND source_epoch=1`,
		`INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,owner_term) VALUES('aliyun-hk',1,1,1,'directory-other',1)`,
	} {
		rejectSQL(t, db, q, "23514")
	}
	rejectSQL(t, db, `INSERT INTO site_usage.directory_producers(site_id,source_epoch,term,binding_id,state,approval_ref) VALUES('aliyun-hk',1,2,'directory-other','active','synthetic')`, "23505")
	execSQL(t, db, `UPDATE site_usage.directory_producers SET state='frozen' WHERE site_id='aliyun-hk' AND source_epoch=1;
 INSERT INTO site_usage.directory_producers(site_id,source_epoch,term,binding_id,state,approval_ref) VALUES('aliyun-hk',1,2,'directory-other','active','synthetic')`)
	rejectSQL(t, db, `UPDATE site_usage.directory_producers SET state='active' WHERE site_id='aliyun-hk' AND source_epoch=1 AND term=1`, "23514")
}

func TestPGDirectoryAllowsEitherDeliveryOrderButNotIncompleteAcceptance(t *testing.T) {
	db, _ := directoryFixture(t)
	stageDirectory(t, db, hkScope, 1, 1, 0, 0, false)
	putDirectoryChunk(t, db, hkScope, 1, 1, 1, 1)
	var unknown bool
	if err := db.QueryRow(`SELECT row_count IS NULL AND chunks IS NULL AND digest IS NULL FROM site_usage.directory_runs`).Scan(&unknown); err != nil || !unknown {
		t.Fatal("unknown manifest became zero", err)
	}
	rejectSQL(t, db, `UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp()`, "23514")
	execSQL(t, db, `UPDATE site_usage.directory_runs SET manifest_seen=true,observed_at=1797732000,digest=decode(repeat('00',32),'hex'),row_count=2,chunks=2`)
	rejectSQL(t, db, `UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp()`, "23514")
	putDirectoryChunk(t, db, hkScope, 1, 1, 0, 1)
	acceptDirectory(t, db, hkScope, 1, 1)
	execSQL(t, db, `INSERT INTO site_usage.directory_head VALUES('aliyun-hk',1,1,1)`)
	stageDirectory(t, db, hkScope, 1, 2, 1, 1, true)
	rejectSQL(t, db, `INSERT INTO site_usage.directory_head VALUES('aliyun-hk',1,1,2) ON CONFLICT(site_id,source_epoch) DO UPDATE SET seq=EXCLUDED.seq`, "23514")
	putDirectoryChunk(t, db, hkScope, 1, 2, 0, 1)
	acceptDirectory(t, db, hkScope, 1, 2)
	execSQL(t, db, `UPDATE site_usage.directory_head SET seq=2`)
	var head int64
	if err := db.QueryRow(`SELECT seq FROM site_usage.directory_head`).Scan(&head); err != nil || head != 2 {
		t.Fatal("manifest-first completion failed", err)
	}
}

func TestPGDirectoryManifestAndChunkBoundsAreImmutable(t *testing.T) {
	db, _ := directoryFixture(t)
	stageDirectory(t, db, hkScope, 1, 1, 1, 1, true)
	for _, set := range []string{"row_count=2", "digest=decode(repeat('01',32),'hex')", "binding_id='directory-other'", "manifest_seen=false", "seq=2", "owner_term=0"} {
		rejectSQL(t, db, `UPDATE site_usage.directory_runs SET `+set, "23514")
	}
	stageDirectory(t, db, hkScope, 1, 2, 0, 0, false)
	for _, set := range []string{
		"manifest_seen=true", "row_count=0", "manifest_seen=true,observed_at=1,digest=decode(repeat('01',31),'hex'),row_count=0,chunks=0",
		"manifest_seen=true,observed_at=1,digest=decode(repeat('01',32),'hex'),row_count=5001,chunks=1",
		"manifest_seen=true,observed_at=1,digest=decode(repeat('01',32),'hex'),row_count=1,chunks=33",
	} {
		rejectSQL(t, db, `UPDATE site_usage.directory_runs SET `+set+` WHERE seq=2`, "23514")
	}
	for _, values := range []string{
		"32,decode(repeat('00',32),'hex'),1,decode('00','hex')", "0,decode(repeat('00',31),'hex'),1,decode('00','hex')",
		"0,decode(repeat('00',32),'hex'),0,decode('00','hex')", "0,decode(repeat('00',32),'hex'),1,decode(repeat('00',131073),'hex')",
	} {
		rejectSQL(t, db, `INSERT INTO site_usage.directory_chunks VALUES('aliyun-hk',1,1,1,`+values+`)`, "23514")
	}
	putDirectoryChunk(t, db, hkScope, 1, 1, 0, 1)
	rejectSQL(t, db, `INSERT INTO site_usage.directory_chunks SELECT * FROM site_usage.directory_chunks`, "23505")
	rejectSQL(t, db, `UPDATE site_usage.directory_chunks SET payload=decode('01','hex')`, "23514")
	rejectSQL(t, db, `DELETE FROM site_usage.directory_chunks`, "23514")
	acceptDirectory(t, db, hkScope, 1, 1)
	rejectSQL(t, db, `UPDATE site_usage.directory_runs SET status='rejected' WHERE seq=1`, "23514")
	rejectSQL(t, db, `DELETE FROM site_usage.directory_runs WHERE seq=1`, "23514")
}

func TestPGDirectoryProfilesRequireAtomicAcceptedVersionAndSameScope(t *testing.T) {
	db, w := directoryFixture(t)
	stageDirectory(t, db, hkScope, 1, 1, 1, 1, true)
	putDirectoryChunk(t, db, hkScope, 1, 1, 0, 1)
	rejectSQL(t, db, `INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,7,1,1,'synthetic','known')`, "23514")
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM site_usage.profile_versions`).Scan(&count); err != nil || count != 0 {
		t.Fatal("partial profile committed", err)
	}
	lease := acquireTestLease(t, w, "directory-test")
	err := w.withWriterTx(context.Background(), lease, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,7,1,1,'synthetic','known');
 UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp();
 INSERT INTO site_usage.directory_head VALUES('aliyun-hk',1,1,1)`)
		return err
	})
	if err != nil {
		t.Fatal("atomic accept failed", err)
	}
	stageDirectory(t, db, hkScope, 1, 2, 0, 0, true)
	for _, row := range []string{
		"'aliyun-hk',1,0,1,2,'unknown','known'", "'aliyun-hk',1,7,1,2,NULL,'known'",
		"'aliyun-hk',1,7,1,2,'','known'", "'aliyun-hk',1,7,1,2,'old','missing'",
		"'aliyun-hk',1,7,1,2,'old','deleted'", "'aliyun-hk',1,7,1,2,repeat('x',513),'known'",
	} {
		rejectSQL(t, db, `INSERT INTO site_usage.profile_versions VALUES(`+row+`)`, "23514")
	}
	rejectSQL(t, db, `INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,9,1,2,'main-only','known')`, "23503")
	stageDirectory(t, db, siteusage.Scope{SiteID: siteusage.HongKongSite, SourceEpoch: 2}, 1, 1, 0, 0, true)
	rejectSQL(t, db, `INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',2,7,1,1,'other-epoch','known')`, "23503")
	rejectSQL(t, db, `INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,8,1,1,'late','known')`, "23514")
	rejectSQL(t, db, `UPDATE site_usage.profile_versions SET username='rewritten'`, "23514")
	rejectSQL(t, db, `DELETE FROM site_usage.profile_versions`, "23514")
}

func profileAt(t *testing.T, db *sql.DB, scope siteusage.Scope, user, term, seq int64) (sql.NullString, string) {
	t.Helper()
	var name sql.NullString
	var state string
	err := db.QueryRow(`SELECT username,state FROM site_usage.profile_versions
 WHERE site_id=$1 AND source_epoch=$2 AND user_id=$3 AND (term,seq)<=($4,$5)
 ORDER BY term DESC,seq DESC LIMIT 1`, scope.SiteID, scope.SourceEpoch, user, term, seq).Scan(&name, &state)
	if err != nil {
		t.Fatal(err)
	}
	return name, state
}

func TestPGDirectoryNamesAreVersionedWithoutCrossSiteFallback(t *testing.T) {
	db, _ := directoryFixture(t)
	for _, scope := range []siteusage.Scope{hkScope, {SiteID: siteusage.MainSite, SourceEpoch: 1}} {
		rows := int64(1)
		if scope == hkScope {
			rows = 2
		}
		stageDirectory(t, db, scope, 1, 1, rows, 1, true)
		putDirectoryChunk(t, db, scope, 1, 1, 0, rows)
	}
	execSQL(t, db, `INSERT INTO site_usage.profile_versions VALUES
 ('aliyun-hk',1,7,1,1,'same-name','known'),('aliyun-hk',1,8,1,1,'same-name','known'),('main',1,7,1,1,'main-name','known');
 UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp();
 INSERT INTO site_usage.directory_head VALUES('aliyun-hk',1,1,1),('main',1,1,1)`)
	stageDirectory(t, db, hkScope, 1, 2, 1, 1, true)
	putDirectoryChunk(t, db, hkScope, 1, 2, 0, 1)
	execSQL(t, db, `INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,7,1,2,'renamed','known'),('aliyun-hk',1,8,1,2,NULL,'missing');
 UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp() WHERE site_id='aliyun-hk' AND seq=2;
 UPDATE site_usage.directory_head SET seq=2 WHERE site_id='aliyun-hk'`)
	stageDirectory(t, db, hkScope, 1, 3, 2, 1, true)
	putDirectoryChunk(t, db, hkScope, 1, 3, 0, 2)
	execSQL(t, db, `INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,8,1,3,NULL,'deleted');
 UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp() WHERE site_id='aliyun-hk' AND seq=3;
 UPDATE site_usage.directory_head SET seq=3 WHERE site_id='aliyun-hk'`)
	for _, tc := range []struct {
		scope       siteusage.Scope
		user, seq   int64
		name, state string
		known       bool
	}{
		{hkScope, 7, 1, "same-name", "known", true}, {hkScope, 8, 1, "same-name", "known", true},
		{hkScope, 7, 3, "renamed", "known", true}, {hkScope, 8, 2, "", "missing", false}, {hkScope, 8, 3, "", "deleted", false},
		{siteusage.Scope{SiteID: siteusage.MainSite, SourceEpoch: 1}, 7, 3, "main-name", "known", true},
	} {
		name, state := profileAt(t, db, tc.scope, tc.user, 1, tc.seq)
		if name.Valid != tc.known || name.String != tc.name || state != tc.state {
			t.Fatal("wrong version or cross-site name", tc, name, state)
		}
	}
}

func TestPGDirectoryHeadOnlyMovesForwardToAcceptedVersions(t *testing.T) {
	db, _ := directoryFixture(t)
	for seq := int64(1); seq <= 3; seq++ {
		stageDirectory(t, db, hkScope, 1, seq, 0, 0, true)
	}
	acceptDirectory(t, db, hkScope, 1, 1)
	acceptDirectory(t, db, hkScope, 1, 2)
	execSQL(t, db, `INSERT INTO site_usage.directory_head VALUES('aliyun-hk',1,1,2)`)
	for _, q := range []string{
		`UPDATE site_usage.directory_head SET seq=1`, `UPDATE site_usage.directory_head SET seq=3`,
		`UPDATE site_usage.directory_head SET site_id='main'`, `DELETE FROM site_usage.directory_head`,
	} {
		rejectSQL(t, db, q, "23514")
	}
	execSQL(t, db, `UPDATE site_usage.directory_runs SET status='rejected',finished_at=clock_timestamp() WHERE seq=3`)
	rejectSQL(t, db, `UPDATE site_usage.directory_head SET seq=3`, "23514")
	stageDirectory(t, db, hkScope, 1, 4, 0, 0, true)
	execSQL(t, db, `UPDATE site_usage.bindings SET state='frozen' WHERE site_id='aliyun-hk' AND source_epoch=1 AND binding_id='directory'`)
	rejectSQL(t, db, `UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp() WHERE seq=4`, "23514")
	execSQL(t, db, `UPDATE site_usage.bindings SET state='active' WHERE site_id='aliyun-hk' AND source_epoch=1 AND binding_id='directory'`)
	execSQL(t, db, `UPDATE site_usage.directory_producers SET state='frozen' WHERE site_id='aliyun-hk' AND source_epoch=1`)
	rejectSQL(t, db, `UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp() WHERE seq=4`, "23514")
	execSQL(t, db, `INSERT INTO site_usage.directory_producers(site_id,source_epoch,term,binding_id,state,approval_ref) VALUES('aliyun-hk',1,2,'directory','active','synthetic')`)
	stageDirectory(t, db, hkScope, 2, 1, 0, 0, true)
	acceptDirectory(t, db, hkScope, 2, 1)
	execSQL(t, db, `UPDATE site_usage.directory_head SET term=2,seq=1`)
	rejectSQL(t, db, `UPDATE site_usage.directory_head SET term=1,seq=2`, "23514")
}

func TestPGDirectoryExpansionPreservesExistingIdentityAndFence(t *testing.T) {
	db := syntheticDB(t)
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		t.Fatal(err)
	}
	old := fstest.MapFS{}
	for _, step := range steps[:2] {
		old[step.Name] = &fstest.MapFile{Data: []byte(step.SQL)}
	}
	if _, err := migrate(context.Background(), db, old); err != nil {
		t.Fatal(err)
	}
	defer execSQL(t, db, `DROP SCHEMA site_usage CASCADE`)
	execSQL(t, db, `INSERT INTO site_usage.sites VALUES('aliyun-hk','HK','kept.test',true);
 INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES('aliyun-hk',1,'hk','active','synthetic');
 INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('aliyun-hk',1,7,'source');
 INSERT INTO site_usage.writer_fence VALUES('aliyun-hk',1,'prior',7,clock_timestamp()-interval '1 second')`)
	if n, err := Migrate(context.Background(), db); err != nil || n != len(steps)-2 {
		t.Fatal(n, err)
	}
	for _, step := range steps[:2] {
		var digest []byte
		if err := db.QueryRow(`SELECT checksum FROM site_usage.schema_migrations WHERE version=$1`, step.Version).Scan(&digest); err != nil || !bytes.Equal(digest, step.Digest[:]) {
			t.Fatal("old migration changed", err)
		}
	}
	w, _ := NewWriter(db, hkScope, testWriterBudget())
	lease := acquireTestLease(t, w, "after-directory-expand")
	if lease.Term != 8 {
		t.Fatal("writer term reset", lease)
	}
	var id int64
	if err := db.QueryRow(`SELECT user_id FROM site_usage.accounts`).Scan(&id); err != nil || id != 7 {
		t.Fatal("account changed", id, err)
	}
}

func TestPGDirectoryUsesScopedVersionIndexAndDeniesPublicReads(t *testing.T) {
	db, _ := directoryFixture(t)
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`SET LOCAL enable_seqscan=off`); err != nil {
		t.Fatal(err)
	}
	var plan []byte
	err = tx.QueryRow(`EXPLAIN (FORMAT JSON) SELECT username,state FROM site_usage.profile_versions
 WHERE site_id='aliyun-hk' AND source_epoch=1 AND user_id=7 AND (term,seq)<=(1,10)
 ORDER BY term DESC,seq DESC LIMIT 1`).Scan(&plan)
	var decoded any
	if err != nil || json.Unmarshal(plan, &decoded) != nil || !strings.Contains(string(plan), "profile_versions_pkey") || strings.Contains(string(plan), "Seq Scan") {
		t.Fatal("version lookup lacks composite index path", string(plan), err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, `CREATE ROLE p02_directory_public NOLOGIN`)
	defer execSQL(t, db, `DROP ROLE p02_directory_public`)
	for _, table := range []string{"directory_producers", "directory_runs", "directory_chunks", "profile_versions", "directory_head"} {
		var allowed bool
		err := db.QueryRow(`SELECT has_table_privilege('p02_directory_public',$1,'SELECT')`, "site_usage."+table).Scan(&allowed)
		if err != nil || allowed {
			t.Fatal("PUBLIC data access", table, err)
		}
	}
	var execute bool
	if err := db.QueryRow(`SELECT has_function_privilege('p02_directory_public','site_usage.guard_directory_head()','EXECUTE')`).Scan(&execute); err != nil || execute {
		t.Fatal("PUBLIC function access", execute, err)
	}
}
