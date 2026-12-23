//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	"fmt"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"math"
	"math/big"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

func TestPGDeepRecoveryFaults(t *testing.T) {
	for _, tab := range []string{"accounts", "channel_refs", "token_refs", "imports", "events", "batch_hours", "hour_state", "ingest_jobs"} {
		t.Run(tab, func(t *testing.T) {
			f, w, l, tr, _ := discoveryFixture(t)
			b := importBatches(t)[0]
			c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
			check := "false"
			if tab == "ingest_jobs" {
				check = "state<>'imported'"
			}
			execSQL(t, f.db, "ALTER TABLE site_usage."+tab+" ADD CONSTRAINT failthis CHECK("+check+") NOT VALID")
			before := intakeStateSnapshot(t, f)
			res, e := w.Import(t.Context(), l, c, ev)
			if e == nil || res.Inserted != 0 || res.Receipt.BatchID != "" || intakeStateSnapshot(t, f) != before {
				t.Fatal("failed write left partial data or reported success", e)
			}
			execSQL(t, f.db, "ALTER TABLE site_usage."+tab+" DROP CONSTRAINT failthis")
			c, e = w.ClaimNextImport(t.Context(), l, tr, false, time.Minute)
			reviewOK(t, e)
			res, e = w.Import(t.Context(), l, c, ev)
			reviewOK(t, e)
			if res.Inserted != 5 {
				t.Fatal(res)
			}
			r, e := w.Import(t.Context(), l, c, ev)
			reviewOK(t, e)
			if r.Inserted != 0 || !r.Replay || r.Receipt != res.Receipt {
				t.Fatal(r)
			}
		})
	}
}
func TestPGDeepRanges(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	ctx := t.Context()
	b := importBatches(t)[0]
	b.Records = nil
	b.SmokeExcluded = 0
	expect := map[int64]wirev1.Record{}
	rev := map[int64]int64{}
	q := new(big.Int)
	for i := int64(1); i <= 500; i++ {
		r := modelRecord(i)
		r.CreatedAt = i*3600 - 1
		r.Quota = math.MaxInt64
		r.PromptTokens = math.MaxInt64
		r.CompletionTokens = math.MaxInt64
		if i%3 == 0 {
			r.EventType = "refund"
			r.Quota = math.MinInt64
		}
		r.Group = strings.Repeat("界", 85) + "a"
		r.Model = strings.Repeat("M", 256)
		r.RequestID = strings.Repeat("R", 256)
		if i == 1 {
			r.SourceLogID = math.MaxInt64
			r.UserID = math.MaxInt64
			r.ChannelID = math.MaxInt64
			r.TokenID = math.MaxInt64
			n := strings.Repeat("中", 682) + "aa"
			r.ChannelName = &n
		}
		if i == 500 {
			r.CreatedAt = math.MaxInt64
		}
		expect[r.SourceLogID] = r
		rev[r.CreatedAt/3600*3600] = 1
		q.Add(q, big.NewInt(r.Quota))
		b.Records = append(b.Records, r)
	}
	c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
	out, e := w.Import(ctx, l, c, ev)
	reviewOK(t, e)
	if out.Inserted != 500 || len(out.DirtyHours) != 500 {
		t.Fatal(out.Inserted, len(out.DirtyHours))
	}
	assertModel(t, f, expect, 1, rev)
	t.Log("quota", q.String())
	b.FromCursor = "again"
	b.ToCursor = "end"
	for i := 0; i < 250; i++ {
		b.Records[i], b.Records[499-i] = b.Records[499-i], b.Records[i]
	}
	c, ev = discoverImport(t, w, l, tr, testArchive(t, tr, b))
	out, e = w.Import(ctx, l, c, ev)
	reviewOK(t, e)
	if out.Inserted != 0 || out.Receipt.Duplicate != 500 || len(out.DirtyHours) != 0 {
		t.Fatal(out)
	}
	assertModel(t, f, expect, 2, rev)
}
func TestPGDeepNoReceiptChange(t *testing.T) {
	for _, mode := range []string{"event_conflict", "invalid_archive", "batch_conflict", "same_original"} {
		t.Run(mode, func(t *testing.T) {
			f, w, l, tr, _ := discoveryFixture(t)
			ctx := t.Context()
			b := importBatches(t)[0]
			b.Records = b.Records[:1]
			c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
			_, e := w.Import(ctx, l, c, ev)
			reviewOK(t, e)
			if mode == "event_conflict" || mode == "invalid_archive" {
				b.FromCursor = "distinct"
			}
			b.Records[0].Quota++
			c, ev = discoverImport(t, w, l, tr, testArchive(t, tr, b))
			if mode == "invalid_archive" {
				reviewOK(t, w.RejectImport(ctx, l, c))
			} else {
				_, e = w.Import(ctx, l, c, ev)
				if !errors.Is(e, ErrImportConflict) {
					t.Fatal(e)
				}
			}
			if mode == "same_original" {
				b.Records[0].Quota--
			} else {
				b.Records[0] = modelRecord(771)
				b.Records[0].CreatedAt = 1797728400 + 86400
			}
			c, ev = discoverImport(t, w, l, tr, testArchive(t, tr, b))
			out, e := w.Import(ctx, l, c, ev)
			var summary string
			reviewOK(t, f.db.QueryRow(`select concat('risk=',coalesce((select blocked_reason from site_usage.view_state),'none'),',blocked=',(select count(*) from site_usage.hour_state where blocked_reason is not null),',facts=',(select count(*) from site_usage.events),',jobs_quarantined=',(select count(*) from site_usage.ingest_jobs where state='quarantined'))`).Scan(&summary))
			t.Log(mode, "inserted", out.Inserted, "replay", out.Replay, e, summary)
			if mode == "event_conflict" && out.Inserted != 0 {
				t.Error("verified conflicted key changed body then got first receipt automatically")
			}
			if mode == "batch_conflict" && !errors.Is(e, ErrImportConflict) {
				t.Error("accepted changed batch")
			}
			if mode == "same_original" && (e != nil || !out.Replay) {
				t.Error("lost old receipt")
			}
		})
	}
}
func TestPGDeepReclaimDiscovery(t *testing.T) {
	f, w, l, tr, p := discoveryFixture(t)
	ctx := t.Context()
	a, b := discovered("a"), discovered("b")
	page := su.ArchivePage{Objects: []su.ArchiveCandidate{a, b}, Next: "first"}
	bad := uncertainImportWriter(t, f)
	_, e := bad.Discover(ctx, l, tr, p, page)
	if !errors.Is(e, ErrCommitUnknown) {
		t.Fatal(e)
	}
	reviewOK(t, bad.db.Close())
	reviewOK(t, w.Release(ctx, l))
	l = acquireTestLease(t, w, "renewed")
	page.Objects[0], page.Objects[1] = b, a
	rec, e := w.Discover(ctx, l, tr, p, page)
	reviewOK(t, e)
	if !rec.Replay {
		t.Fatal(rec)
	}
	bad = uncertainImportWriter(t, f)
	_, e = bad.RestartScan(ctx, l, tr, rec.Position)
	if !errors.Is(e, ErrCommitUnknown) {
		t.Fatal(e)
	}
	reviewOK(t, bad.db.Close())
	s, e := w.RestartScan(ctx, l, tr, rec.Position)
	reviewOK(t, e)
	if !s.Replay || s.Position.Continuation != "" || s.Position.Round != 2 {
		t.Fatal(s)
	}
	n, j := scanCounts(t, f)
	if n != 2 || j != 2 {
		t.Fatal(n, j)
	}
}
func TestPGDeepPriorReceipts(t *testing.T) {
	steps, e := loadMigrations(migrationFiles)
	reviewOK(t, e)
	for _, version := range []int{17, 18, 19} {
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
				if version >= 17 && state == "imported" {
					execSQL(t, db, `INSERT INTO site_usage.imports(site_id,source_epoch,batch_id,binding_id,shard_id,object_key,body_sha,from_cursor_digest,to_cursor_digest,schema_version,new_count,dup_count,smoke_count,row_count)
 VALUES('aliyun-hk',1,$1,'hk_usage',0,$2,decode(repeat('00',32),'hex'),decode(repeat('01',32),'hex'),decode(repeat('02',32),'hex'),1,0,0,1,0)`, fmt.Sprintf("%064d", i+1), key)
				}
			}
			query := "SELECT to_jsonb(i)::text FROM site_usage.imports i"
			var oldRow, newRow string
			reviewOK(t, db.QueryRow(query).Scan(&oldRow))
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
			var untagged int
			reviewOK(t, db.QueryRow("SELECT count(*) FROM site_usage.ingest_jobs WHERE verified_etag IS NULL").Scan(&untagged))
			if untagged != 5 {
				t.Fatal("migration invented GET evidence", untagged)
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
			reviewOK(t, db.QueryRow(query).Scan(&newRow))
			if oldRow != newRow || len(newRow) == 0 {
				t.Fatal("receipt changed")
			}
			var quarantined int
			reviewOK(t, db.QueryRow("SELECT count(*) FROM site_usage.ingest_jobs WHERE state='quarantined'").Scan(&quarantined))
			if quarantined != 1 {
				t.Fatal("migration scheduled old quarantined evidence", quarantined)
			}
		})
	}
}
