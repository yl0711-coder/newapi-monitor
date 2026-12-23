//go:build siteusage_pgtest

package pgstore

import (
	"database/sql"
	"errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"math"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPGImportLostAckReconcilesOriginalReceipt(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	b := importBatches(t)[0]
	c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
	u, e := url.Parse(os.Getenv("SITE_USAGE_TEST_DSN"))
	reviewOK(t, e)
	u.User = url.UserPassword(f.spec.Writer+"_login", "p02-local-service")
	cfg, e := pgx.ParseConfig(u.String())
	reviewOK(t, e)
	var lose atomic.Bool
	lose.Store(true)
	db := sql.OpenDB(lostAckConnector{stdlib.GetConnector(*cfg), &lose})
	db.SetMaxOpenConns(1)
	defer db.Close()
	uncertain, e := NewWriter(db, hkScope, testWriterBudget())
	reviewOK(t, e)
	r, e := uncertain.Import(t.Context(), l, c, ev)
	if !errors.Is(e, ErrCommitUnknown) || r.Receipt.BatchID != "" {
		t.Fatal(r, e)
	}
	facts, receipts := rawCounts(t, f)
	if facts != 5 || receipts != 1 {
		t.Fatal("not a committed fault", facts, receipts)
	}
	recovered, e := w.ReconcileImport(t.Context(), l, ev.Archive)
	reviewOK(t, e)
	if !recovered.Replay || recovered.Inserted != 0 || recovered.Receipt.New != 5 {
		t.Fatal(recovered)
	}
	replay, e := w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	if !replay.Replay || replay.Receipt != recovered.Receipt {
		t.Fatal(replay)
	}
}
func TestPGImportObservationAndLeaseFence(t *testing.T) {
	for _, mode := range []string{"observation", "claim", "lease", "binding", "retry"} {
		t.Run(mode, func(t *testing.T) {
			f, w, l, tr, _ := discoveryFixture(t)
			v := testArchive(t, tr, importBatches(t)[0])
			c, ev := discoverImport(t, w, l, tr, v)
			switch mode {
			case "observation":
				p, e := w.ScanPosition(t.Context(), l, tr)
				reviewOK(t, e)
				_, e = w.Discover(t.Context(), l, tr, p, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{{Key: c.Key, Size: c.Size, ETag: "new-etag", ModifiedAt: c.ModifiedAt}}})
				reviewOK(t, e)
			case "claim":
				c.Revision++
			case "lease":
				l.Term++
			case "binding":
				execSQL(t, f.db, "UPDATE site_usage.bindings SET state='frozen' WHERE binding_id='hk_usage'")
			case "retry":
				reviewOK(t, w.RetryImport(t.Context(), l, c, time.Minute))
				if _, e := w.ClaimImport(t.Context(), l, tr, c.Key, c.Observation, false); !errors.Is(e, ErrImportJob) {
					t.Fatal("retry due too early", e)
				}
			}
			got, e := w.Import(t.Context(), l, c, ev)
			if e == nil || got.Inserted != 0 {
				t.Fatal(got, e)
			}
			facts, receipts := rawCounts(t, f)
			if facts != 0 || receipts != 0 {
				t.Fatal(facts, receipts)
			}
		})
	}
}
func TestPGImportUnknownBucketSignedIntegersAndEpochHour(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	b := importBatches(t)[0]
	b.SmokeExcluded = 0
	r := b.Records[0]
	r.SourceLogID = math.MaxInt64
	r.CreatedAt = 1
	r.UserID = 0
	r.TokenID = 0
	r.ChannelID = 0
	r.EventType = "refund"
	r.Quota = math.MinInt64
	b.Records = []wirev1.Record{r}
	c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
	_, e := w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	var id, q, kind string
	reviewOK(t, f.db.QueryRow("SELECT e.source_log_id::text,e.quota::text,a.identity_kind FROM site_usage.events e JOIN site_usage.accounts a USING(site_id,source_epoch,user_id)").Scan(&id, &q, &kind))
	if id != "9223372036854775807" || q != "-9223372036854775808" || kind != "unknown" {
		t.Fatal(id, q, kind)
	}
	var h int64
	reviewOK(t, f.db.QueryRow("SELECT hour_start FROM site_usage.hour_state").Scan(&h))
	if h != 0 {
		t.Fatal(h)
	}
	// Valid source int64s are not summed inside the importer.
	b.FromCursor = "large"
	b.ToCursor = "large_end"
	r.CreatedAt = 1797728401
	r.EventType = "consume"
	r.PromptTokens = math.MaxInt64
	r.CompletionTokens = math.MaxInt64
	r.SourceLogID = 1
	r2 := r
	r2.SourceLogID = 2
	b.Records = []wirev1.Record{r, r2}
	c, ev = discoverImport(t, w, l, tr, testArchive(t, tr, b))
	_, e = w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	var sum string
	reviewOK(t, f.db.QueryRow("SELECT sum(prompt_tokens::numeric)::text FROM site_usage.events WHERE event_type='consume'").Scan(&sum))
	if sum != "18446744073709551614" {
		t.Fatal("integer loss", sum)
	}
}
func TestPGImportSmokeAndSameBatchDuplicates(t *testing.T) {
	for _, smoke := range []bool{false, true} {
		t.Run(map[bool]string{true: "smoke", false: "duplicate"}[smoke], func(t *testing.T) {
			f, w, l, tr, _ := discoveryFixture(t)
			b := importBatches(t)[0]
			b.Records = []wirev1.Record{b.Records[0], b.Records[0]}
			b.SmokeExcluded = 0
			if smoke {
				b.Records = []wirev1.Record{}
				b.SmokeExcluded = 500
			}
			c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
			r, e := w.Import(t.Context(), l, c, ev)
			reviewOK(t, e)
			if smoke {
				if r.Receipt.New != 0 || r.Receipt.Smoke != 500 || len(r.DirtyHours) != 0 {
					t.Fatal(r)
				}
			} else if r.Receipt.New != 1 || r.Receipt.Duplicate != 1 || len(r.DirtyHours) != 1 {
				t.Fatal(r)
			}
			var count int
			reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.events").Scan(&count))
			if smoke && count != 0 || !smoke && count != 1 {
				t.Fatal(count)
			}
		})
	}
}
func TestPGImportPermanentFactsAndScopedCapabilities(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, importBatches(t)[0]))
	_, e := w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	execSQL(t, f.db, `INSERT INTO site_usage.bindings VALUES('main',1,'main_usage','usage','main-test',decode(repeat('02',32),'hex'),'main-project','main-usage','main-bucket','main/',1,'active');
 INSERT INTO site_usage.binding_shards VALUES('main',1,'main_usage',0);
 INSERT INTO site_usage.token_refs VALUES('main',1,10); INSERT INTO site_usage.channel_refs VALUES('main',1,5);
 INSERT INTO site_usage.imports(site_id,source_epoch,batch_id,binding_id,shard_id,object_key,body_sha,from_cursor_digest,to_cursor_digest,schema_version,new_count,dup_count,smoke_count,row_count)
 VALUES('main',1,repeat('a',64),'main_usage',0,'main-test',decode(repeat('00',32),'hex'),decode(repeat('00',32),'hex'),decode(repeat('01',32),'hex'),1,1,0,0,1);
 INSERT INTO site_usage.events(site_id,source_epoch,source_log_id,first_batch_id,fingerprint,fingerprint_ver,schema_version,record_kind,created_at,event_type,user_id,token_id,channel_id,group_name,model,request_id,quota,prompt_tokens,completion_tokens)
 VALUES('main',1,100,repeat('a',64),decode(repeat('00',32),'hex'),1,1,'usage',1797728402,'consume',7,10,5,'A','demo','main-control',8000,300,10)`)
	_, e = w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	var mainQuota int
	reviewOK(t, f.db.QueryRow("SELECT quota FROM site_usage.events WHERE site_id='main' AND source_log_id=100").Scan(&mainQuota))
	if mainQuota != 8000 {
		t.Fatal("main was changed", mainQuota)
	}
	for _, table := range []string{"events", "imports", "batch_hours", "token_refs", "channel_refs", "ingest_conflicts"} {
		rejectSQL(t, w.db, "DELETE FROM site_usage."+table, "42501")
	}
	for _, role := range []string{f.spec.Report, f.spec.Directory, f.spec.Ops} {
		db := f.client(t, role)
		for _, table := range []string{"events", "imports", "batch_hours", "token_refs", "channel_refs", "ingest_conflicts"} {
			rejectSQL(t, db, "SELECT * FROM site_usage."+table, "42501")
		}
	}
	rejectSQL(t, f.db, "UPDATE site_usage.events SET quota=quota+1", "23514")
	rejectSQL(t, f.db, "UPDATE site_usage.imports SET new_count=new_count+1,row_count=row_count+1", "23514")
	var n int
	reviewOK(t, w.db.QueryRow("SELECT count(*) FROM site_usage.events WHERE site_id<>'aliyun-hk' OR source_epoch<>1").Scan(&n))
	if n != 0 {
		t.Fatal(n)
	}
	// The wire contract's case distinctions are not folded in storage.
	var names string
	reviewOK(t, f.db.QueryRow("SELECT string_agg(DISTINCT model,',' ORDER BY model) FROM site_usage.events").Scan(&names))
	if !strings.Contains(names, "Demo") || !strings.Contains(names, "demo") {
		t.Fatal(names)
	}
}

func TestPGImportInFlightTakeoverFencesOldClaim(t *testing.T) {
	_, w, l, tr, _ := discoveryFixture(t)
	v := testArchive(t, tr, importBatches(t)[0])
	c, ev := discoverImport(t, w, l, tr, v)
	same, e := w.ClaimImport(t.Context(), l, tr, c.Key, c.Observation, false)
	reviewOK(t, e)
	if same.Revision != c.Revision {
		t.Fatal("same attempt reminted", same)
	}
	reviewOK(t, w.Release(t.Context(), l))
	next := acquireTestLease(t, w, "takeover-import")
	if _, e = w.Import(t.Context(), next, c, ev); !errors.Is(e, ErrImportJob) {
		t.Fatal("old claim survived takeover", e)
	}
	current, e := w.ClaimImport(t.Context(), next, tr, c.Key, c.Observation, false)
	reviewOK(t, e)
	if current.Revision <= c.Revision || current.Term == c.Term {
		t.Fatal(current)
	}
	_, e = w.Import(t.Context(), next, current, ev)
	reviewOK(t, e)
}

func TestPGImportUnknownConflictEscalatesScope(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	b := importBatches(t)[0]
	b.Records = []wirev1.Record{}
	b.SmokeExcluded = 1
	c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
	_, e := w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	reviewOK(t, w.EnsureViewState(t.Context(), l))
	before, e := viewRevisionRow(t.Context(), f.db, hkScope, false)
	reviewOK(t, e)
	b.SmokeExcluded = 2
	c, ev = discoverImport(t, w, l, tr, testArchive(t, tr, b))
	_, e = w.Import(t.Context(), l, c, ev)
	if !errors.Is(e, ErrImportConflict) {
		t.Fatal(e)
	}
	after, e := viewRevisionRow(t.Context(), f.db, hkScope, false)
	reviewOK(t, e)
	if !errors.Is(CheckViewRevision(before, after, false), ErrViewBlocked) || after.Global != before.Global+1 {
		t.Fatal("unknown conflict not blocked", after)
	}
}
