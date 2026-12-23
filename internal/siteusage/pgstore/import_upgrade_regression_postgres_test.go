//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"fmt"
	"testing"
	"testing/fstest"
	"time"
)

func TestPGIntakeUpgradePreservesV16V17TaskStates(t *testing.T) {
	steps, e := loadMigrations(migrationFiles)
	reviewOK(t, e)
	for _, version := range []int{16, 17} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			db := syntheticDB(t)
			f := &accessFixtureState{db: db, spec: testAccessSpec()}
			t.Cleanup(func() {
				execSQL(t, db, "DROP SCHEMA site_usage CASCADE")
				for i := len(f.roles) - 1; i >= 0; i-- {
					execSQL(t, db, "DROP ROLE "+quoteAccessIdentifier(f.roles[i]))
				}
			})
			old := fstest.MapFS{}
			for _, s := range steps[:version] {
				old[s.Name] = &fstest.MapFile{Data: []byte(s.SQL)}
			}
			_, e := migrate(context.Background(), db, old)
			reviewOK(t, e)
			tr := discoveryTrust()
			execSQL(t, db, `INSERT INTO site_usage.sites VALUES('aliyun-hk','HK','hk.test',true);
 INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES('aliyun-hk',1,'hk-source','active','synthetic')`)
			execSQL(t, db, "INSERT INTO site_usage.bindings VALUES('aliyun-hk',1,'hk_usage','usage','synthetic',decode(repeat('05',32),'hex'),'example-hk-project','hk-usage','usage-test',$1,1,'active')", tr.Prefix)
			execSQL(t, db, `INSERT INTO site_usage.binding_shards VALUES('aliyun-hk',1,'hk_usage',0);
 INSERT INTO site_usage.scan_state(site_id,source_epoch,binding_id) VALUES('aliyun-hk',1,'hk_usage')`)
			for i, state := range []string{"pending", "retry", "in_flight", "imported", "quarantined"} {
				// These are real old tables, not current DDL with a forged version ledger.
				key := tr.Prefix + "batch=" + fmt.Sprintf("%064d", i+1) + ".json"
				execSQL(t, db, "INSERT INTO site_usage.ingest_jobs(site_id,source_epoch,binding_id,object_key,size,etag,modified_at,state) VALUES('aliyun-hk',1,'hk_usage',$1,100,'old','2026-12-23Z',$2)", key, state)
				if version == 17 && state == "imported" {
					execSQL(t, db, `INSERT INTO site_usage.imports(site_id,source_epoch,batch_id,binding_id,shard_id,object_key,body_sha,from_cursor_digest,to_cursor_digest,schema_version,new_count,dup_count,smoke_count,row_count)
 VALUES('aliyun-hk',1,$1,'hk_usage',0,$2,decode(repeat('00',32),'hex'),decode(repeat('01',32),'hex'),decode(repeat('02',32),'hex'),1,0,0,1,0)`, fmt.Sprintf("%064d", i+1), key)
				}
			}
			n, e := Migrate(t.Context(), db)
			reviewOK(t, e)
			if n != len(steps)-version {
				t.Fatal(n)
			}
			var states string
			var unverified int
			reviewOK(t, db.QueryRow("SELECT string_agg(state,',' ORDER BY object_key),count(*) FILTER(WHERE verified_at IS NULL) FROM site_usage.ingest_jobs").Scan(&states, &unverified))
			if states != "pending,retry,in_flight,imported,quarantined" || unverified != 5 {
				t.Fatal(states, unverified)
			}
			f.createGroups(t, f.spec)
			reviewOK(t, InstallAccess(t.Context(), db, f.spec))
			w, e := NewWriter(f.client(t, f.spec.Writer), hkScope, testWriterBudget())
			reviewOK(t, e)
			l := acquireTestLease(t, w, "upgraded")
			c, e := w.ClaimNextImport(t.Context(), l, tr, true, time.Hour)
			reviewOK(t, e)
			if c.Key != tr.Prefix+"batch="+fmt.Sprintf("%064d", 4)+".json" || c.Revision < 1 {
				t.Fatal(c)
			}
			var quarantined int
			reviewOK(t, db.QueryRow("SELECT count(*) FROM site_usage.ingest_jobs WHERE state='quarantined'").Scan(&quarantined))
			if quarantined != 1 {
				t.Fatal("migration scheduled old quarantined evidence", quarantined)
			}
		})
	}
}
