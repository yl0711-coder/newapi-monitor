//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

func TestPGImportQueueClaimsRetryReclaimAndAuditLanes(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	ctx := t.Context()
	v := testArchive(t, tr, importBatches(t)[0])
	old, ev := discoverImport(t, w, l, tr, v)
	c, e := w.ClaimNextImport(ctx, l, tr, false, time.Hour)
	reviewOK(t, e)
	if c.Key != old.Key || c.Revision != old.Revision+1 || c.Attempt != old.Attempt+1 {
		t.Fatal(c, old)
	}
	if _, e = w.Import(ctx, l, old, ev); !errors.Is(e, ErrImportJob) {
		t.Fatal("stale in-flight writer committed", e)
	}
	reviewOK(t, w.RetryImport(ctx, l, c, time.Minute))
	if _, e = w.ClaimNextImport(ctx, l, tr, false, time.Hour); !errors.Is(e, ErrNoImportWork) {
		t.Fatal("retry not due", e)
	}
	execSQL(t, f.db, "UPDATE site_usage.ingest_jobs SET next_retry=clock_timestamp()-interval '1 second'")
	c, e = w.ClaimNextImport(ctx, l, tr, false, time.Hour)
	reviewOK(t, e)
	_, e = w.Import(ctx, l, c, ev)
	reviewOK(t, e)
	if _, e = w.ClaimNextImport(ctx, l, tr, true, time.Hour); !errors.Is(e, ErrNoImportWork) {
		t.Fatal("premature audit", e)
	}
	var before time.Time
	reviewOK(t, f.db.QueryRow("SELECT verified_at FROM site_usage.ingest_jobs").Scan(&before))
	p, e := w.ScanPosition(ctx, l, tr)
	reviewOK(t, e)
	_, e = w.Discover(ctx, l, tr, p, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{{Key: c.Key, ETag: c.ETag, Size: c.Size, ModifiedAt: c.ModifiedAt}}})
	reviewOK(t, e)
	var after time.Time
	reviewOK(t, f.db.QueryRow("SELECT verified_at FROM site_usage.ingest_jobs").Scan(&after))
	if !after.Equal(before) {
		t.Fatal("listing extended content audit", before, after)
	}
	execSQL(t, f.db, "UPDATE site_usage.ingest_jobs SET verified_at=clock_timestamp()-interval '2 hours'")
	if _, e = w.ClaimNextImport(ctx, l, tr, false, time.Hour); !errors.Is(e, ErrNoImportWork) {
		t.Fatal("pending lane stole audit", e)
	}
	a, e := w.ClaimNextImport(ctx, l, tr, true, time.Hour)
	reviewOK(t, e)
	r, e := w.Import(ctx, l, a, ev)
	reviewOK(t, e)
	if !r.Replay || r.Inserted != 0 || len(r.DirtyHours) != 0 {
		t.Fatal(r)
	}
	if _, e = w.ClaimNextImport(ctx, l, tr, true, time.Hour); !errors.Is(e, ErrNoImportWork) {
		t.Fatal("audit repeated", e)
	}
	reviewOK(t, w.Release(ctx, l))
	next := acquireTestLease(t, w, "next-incarnation")
	// Explicit audit interrupted before network; the next writer reclaims it
	// through the pending lane and checks the original immutable receipt.
	a, e = w.ClaimImport(ctx, next, tr, c.Key, c.Observation, true)
	reviewOK(t, e)
	reviewOK(t, w.Release(ctx, next))
	third := acquireTestLease(t, w, "third-incarnation")
	current, e := w.ClaimNextImport(ctx, third, tr, false, time.Hour)
	reviewOK(t, e)
	if current.Term != third.Term || current.Revision <= a.Revision {
		t.Fatal(current, a)
	}
	if e = w.RejectImport(ctx, next, a); !errors.Is(e, ErrLeaseLost) {
		t.Fatal("old term rejected current job", e)
	}
	r, e = w.Import(ctx, third, current, ev)
	reviewOK(t, e)
	if !r.Replay || r.Inserted != 0 {
		t.Fatal(r)
	}
}

func TestPGImportRejectAtomicImmutableAndMetadataReopen(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	ctx := t.Context()
	v := testArchive(t, tr, importBatches(t)[0])
	c, ev := discoverImport(t, w, l, tr, v)
	reviewOK(t, w.EnsureViewState(ctx, l))
	before, e := viewRevisionRow(ctx, f.db, hkScope, false)
	reviewOK(t, e)
	// Failed revocation cannot leave the job rejected without a view block.
	execSQL(t, f.db, "ALTER TABLE site_usage.view_state ADD CONSTRAINT reject_synthetic_block CHECK(blocked_reason IS DISTINCT FROM 'invalid_archive') NOT VALID")
	if e = w.RejectImport(ctx, l, c); e == nil {
		t.Fatal("fault not reached")
	}
	var n int
	var state string
	reviewOK(t, f.db.QueryRow("SELECT (SELECT count(*) FROM site_usage.ingest_rejections),(SELECT state FROM site_usage.ingest_jobs)").Scan(&n, &state))
	if n != 0 || state != "in_flight" {
		t.Fatal("partial rejection", n, state)
	}
	execSQL(t, f.db, "ALTER TABLE site_usage.view_state DROP CONSTRAINT reject_synthetic_block")
	reviewOK(t, w.RejectImport(ctx, l, c))
	blocked, e := viewRevisionRow(ctx, f.db, hkScope, false)
	reviewOK(t, e)
	if blocked.Global != before.Global+1 || blocked.Control != before.Control+1 || blocked.BlockedReason != "invalid_archive" {
		t.Fatal(before, blocked)
	}
	reviewOK(t, w.RejectImport(ctx, l, c))
	again, e := viewRevisionRow(ctx, f.db, hkScope, false)
	reviewOK(t, e)
	if again != blocked {
		t.Fatal("rejection replay revoked twice", again)
	}
	if _, e = w.ClaimNextImport(ctx, l, tr, false, time.Hour); !errors.Is(e, ErrNoImportWork) {
		t.Fatal("quarantine selected", e)
	}
	rejectSQL(t, w.db, "UPDATE site_usage.ingest_rejections SET reason='unexpected_object'", "42501")
	rejectSQL(t, f.db, "DELETE FROM site_usage.ingest_rejections", "23514")
	rejectSQL(t, f.client(t, f.spec.Report), "SELECT * FROM site_usage.ingest_rejections", "42501")
	p, e := w.ScanPosition(ctx, l, tr)
	reviewOK(t, e)
	_, e = w.Discover(ctx, l, tr, p, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{{Key: c.Key, ETag: "new-tag", Size: c.Size, ModifiedAt: c.ModifiedAt}}})
	reviewOK(t, e)
	if e = w.RejectImport(ctx, l, c); !errors.Is(e, ErrImportJob) {
		t.Fatal("stale observation rejected new metadata", e)
	}
	newClaim, e := w.ClaimNextImport(ctx, l, tr, false, time.Hour)
	reviewOK(t, e)
	ev.ETag = "new-tag"
	_, e = w.Import(ctx, l, newClaim, ev)
	reviewOK(t, e)
	after, e := viewRevisionRow(ctx, f.db, hkScope, false)
	reviewOK(t, e)
	if after != blocked {
		t.Fatal("successful retry silently unblocked disputed K", after)
	}
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.ingest_rejections WHERE observation_rev=$1 AND observed_etag=$2", c.Observation, c.ETag).Scan(&n))
	if n != 1 {
		t.Fatal("old evidence lost", n)
	}
}

func TestPGImportUnexpectedDiscoveryBlocksInSameTransaction(t *testing.T) {
	f, w, l, tr, p := discoveryFixture(t)
	ctx := t.Context()
	o := discovered("a")
	o.Size = 0
	o.Unexpected = true
	execSQL(t, f.db, "ALTER TABLE site_usage.ingest_rejections ADD CONSTRAINT reject_synthetic_evidence CHECK(reason<>'unexpected_object') NOT VALID")
	page := su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{o}}
	if _, e := w.Discover(ctx, l, tr, p, page); e == nil {
		t.Fatal("fault not reached")
	}
	jobs, pages := scanCounts(t, f)
	if jobs != 0 || pages != 0 {
		t.Fatal("partial page", jobs, pages)
	}
	execSQL(t, f.db, "ALTER TABLE site_usage.ingest_rejections DROP CONSTRAINT reject_synthetic_evidence")
	_, e := w.Discover(ctx, l, tr, p, page)
	reviewOK(t, e)
	var n int
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.ingest_rejections WHERE reason='unexpected_object'").Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
	v, e := viewRevisionRow(ctx, f.db, hkScope, false)
	reviewOK(t, e)
	if v.BlockedReason != "invalid_archive" {
		t.Fatal(v)
	}
	now, e := w.ScanPosition(ctx, l, tr)
	reviewOK(t, e)
	_, e = w.Discover(ctx, l, tr, now, page)
	reviewOK(t, e)
	again, e := viewRevisionRow(ctx, f.db, hkScope, false)
	reviewOK(t, e)
	if again != v {
		t.Fatal("same metadata repeats revocation", v, again)
	}
}

func TestPGImportQueueBadInputsAndSourceGate(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	for _, d := range []time.Duration{0, time.Second, 8 * 24 * time.Hour, time.Minute + 1} {
		if _, e := w.ClaimNextImport(t.Context(), l, tr, false, d); !errors.Is(e, ErrImportJob) {
			t.Fatal(d, e)
		}
	}
	v := testArchive(t, tr, importBatches(t)[0])
	c, _ := discoverImport(t, w, l, tr, v)
	wrong := tr
	wrong.Scope.SourceEpoch = 2
	if _, e := w.ClaimNextImport(t.Context(), l, wrong, false, time.Hour); !errors.Is(e, ErrImportJob) {
		t.Fatal(e)
	}
	c.Trust = wrong
	if e := w.RejectImport(t.Context(), l, c); !errors.Is(e, ErrImportJob) {
		t.Fatal(e)
	}
	execSQL(t, f.db, "UPDATE site_usage.origins SET state='frozen' WHERE site_id='aliyun-hk' AND source_epoch=1")
	if _, e := w.ClaimNextImport(t.Context(), l, tr, false, time.Hour); !errors.Is(e, ErrSourceInactive) {
		t.Fatal(e)
	}
}

func TestPGImportQueueExplainBoundedFutureQueues(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	ctx := context.Background()
	// Synthetic metadata only: 3,000 small rows, no source payload or exports.
	execSQL(t, f.db, `INSERT INTO site_usage.ingest_jobs(site_id,source_epoch,binding_id,object_key,size,etag,modified_at,state,next_retry,verified_at)
 SELECT 'aliyun-hk',1,'hk_usage',$1||'batch='||lpad(to_hex(i),64,'0')||'.json',1,'tag',clock_timestamp(),
 CASE WHEN i<=1000 THEN 'retry' WHEN i<=2000 THEN 'imported' ELSE 'pending' END,
 CASE WHEN i<=1000 THEN clock_timestamp()+interval '1 hour' END,
 CASE WHEN i>1000 AND i<=2000 THEN clock_timestamp() END FROM generate_series(1,3000)i`, tr.Prefix)
	execSQL(t, f.db, "ANALYZE site_usage.ingest_jobs")
	for _, audit := range []bool{false, true} {
		query := importReadyQuery
		args := []any{hkScope.SiteID, hkScope.SourceEpoch, tr.BindingID}
		if audit {
			query = importAuditQuery
			args = append(args, int64(3600))
		}
		var plan string
		reviewOK(t, w.db.QueryRowContext(ctx, "EXPLAIN (ANALYZE,FORMAT JSON) "+query, args...).Scan(&plan))
		if !strings.Contains(plan, "ingest_jobs_") {
			t.Fatal("expected indexed lane", plan)
		}
		var tree []struct{ Plan map[string]any }
		reviewOK(t, json.Unmarshal([]byte(plan), &tree))
		var scanned float64
		var walk func(map[string]any)
		walk = func(n map[string]any) {
			if strings.Contains(n["Node Type"].(string), "Scan") {
				if rows, ok := n["Actual Rows"].(float64); ok {
					scanned += rows
				}
				if removed, ok := n["Rows Removed by Filter"].(float64); ok {
					scanned += removed
				}
			}
			if kids, ok := n["Plans"].([]any); ok {
				for _, kid := range kids {
					walk(kid.(map[string]any))
				}
			}
		}
		walk(tree[0].Plan)
		if scanned > 4 {
			t.Fatal("scanned backlog for one claim", scanned, plan)
		}
		t.Logf("QUEUE_PLAN audit=%v scanned=%v plan=%s", audit, scanned, plan)
	}
	if _, e := w.ClaimNextImport(ctx, l, tr, true, time.Hour); !errors.Is(e, ErrNoImportWork) {
		t.Fatal("future audit selected", e)
	}
}
