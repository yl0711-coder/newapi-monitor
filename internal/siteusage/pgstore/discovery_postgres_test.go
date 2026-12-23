//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

func discoveryTrust() wirev1.Trust {
	return wirev1.Trust{Scope: hkScope, BindingID: "hk_usage", Bucket: "usage-test", Prefix: wirev1.NamespacePrefix, Binding: wirev1.Binding{Site: su.HongKongSite, Project: "example-hk-project", Logstore: "hk-usage", ShardID: 0}}
}
func discoveryFixture(t *testing.T) (*accessFixtureState, *Writer, Lease, wirev1.Trust, ScanPosition) {
	t.Helper()
	f := accessFixture(t, true)
	ctx := context.Background()
	tr := discoveryTrust()
	execSQL(t, f.db, "INSERT INTO site_usage.bindings VALUES('aliyun-hk',1,'hk_usage','usage','test-producer',decode(repeat('05',32),'hex'),'example-hk-project','hk-usage','usage-test',$1,1,'active')", tr.Prefix)
	execSQL(t, f.db, "INSERT INTO site_usage.binding_shards VALUES('aliyun-hk',1,'hk_usage',0)")
	w, e := NewWriter(f.client(t, f.spec.Writer), hkScope, testWriterBudget())
	reviewOK(t, e)
	l := acquireTestLease(t, w, "discovery")
	p, e := w.ScanPosition(ctx, l, tr)
	reviewOK(t, e)
	return f, w, l, tr, p
}
func discovered(c string) su.ArchiveCandidate {
	return su.ArchiveCandidate{Key: wirev1.NamespacePrefix + "batch=" + strings.Repeat(c, 64) + ".json", Size: 32, ETag: "tag", ModifiedAt: time.Unix(1797732000, 0)}
}
func scanCounts(t *testing.T, f *accessFixtureState) (int, int) {
	t.Helper()
	var jobs, pages int
	reviewOK(t, f.db.QueryRow("SELECT (SELECT count(*) FROM site_usage.ingest_jobs),(SELECT count(*) FROM site_usage.scan_pages)").Scan(&jobs, &pages))
	return jobs, pages
}
func TestPGDiscoveryCommitReplayConflictAndRescan(t *testing.T) {
	f, w, l, tr, p := discoveryFixture(t)
	ctx := context.Background()
	page := su.ArchivePage{Objects: []su.ArchiveCandidate{discovered("b")}, Next: "next"}
	a, e := w.Discover(ctx, l, tr, p, page)
	reviewOK(t, e)
	if a.Replay || a.Position.Revision != 2 || a.Position.Round != 1 || a.Position.Continuation != "next" {
		t.Fatal(a)
	}
	again, e := w.Discover(ctx, l, tr, p, page)
	reviewOK(t, e)
	if !again.Replay || again.Position != a.Position {
		t.Fatal(again)
	}
	page.Objects[0].Size++
	if _, e = w.Discover(ctx, l, tr, p, page); !errors.Is(e, ErrScanConflict) {
		t.Fatal("different page replay", e)
	}
	b, e := w.Discover(ctx, l, tr, a.Position, su.ArchivePage{Complete: true})
	reviewOK(t, e)
	if b.Position.Round != 2 || b.Position.Continuation != "" {
		t.Fatal(b)
	}
	c, e := w.Discover(ctx, l, tr, b.Position, su.ArchivePage{Objects: []su.ArchiveCandidate{discovered("a"), discovered("b")}, Complete: true})
	reviewOK(t, e)
	var completed int64
	reviewOK(t, f.db.QueryRow("SELECT last_complete_round FROM site_usage.scan_state").Scan(&completed))
	if completed != 2 || c.Position.Round != 3 {
		t.Fatal(completed, c)
	}
	jobs, pages := scanCounts(t, f)
	if jobs != 2 || pages != 3 {
		t.Fatal("late smaller hash missed or duplicate", jobs, pages)
	}
	// Replaying an older accepted page must not rewind the current head.
	_, e = w.Discover(ctx, l, tr, p, su.ArchivePage{Objects: []su.ArchiveCandidate{discovered("b")}, Next: "next"})
	reviewOK(t, e)
	now, e := w.ScanPosition(ctx, l, tr)
	reviewOK(t, e)
	if now != c.Position {
		t.Fatal(now)
	}
}
func TestPGDiscoveryEntirePageRollsBackOnMiddleFailure(t *testing.T) {
	f, w, l, tr, p := discoveryFixture(t)
	ctx := context.Background()
	bad := discovered("b")
	execSQL(t, f.db, "ALTER TABLE site_usage.ingest_jobs ADD CONSTRAINT reject_synthetic_job CHECK(object_key<>"+quoteAccessLiteral(bad.Key)+") NOT VALID")
	page := su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{discovered("a"), bad}}
	r, e := w.Discover(ctx, l, tr, p, page)
	if e == nil || r.Position.Revision != 0 {
		t.Fatal("middle failure committed", r, e)
	}
	jobs, pages := scanCounts(t, f)
	if jobs != 0 || pages != 0 {
		t.Fatal("partial page", jobs, pages)
	}
	now, e := w.ScanPosition(ctx, l, tr)
	reviewOK(t, e)
	if now != p {
		t.Fatal("cursor advanced", now)
	}
	execSQL(t, f.db, "ALTER TABLE site_usage.ingest_jobs DROP CONSTRAINT reject_synthetic_job")
	_, e = w.Discover(ctx, l, tr, p, page)
	reviewOK(t, e)
	jobs, pages = scanCounts(t, f)
	if jobs != 2 || pages != 1 {
		t.Fatal(jobs, pages)
	}
}
func TestPGDiscoveryRestartDoesNotClaimAbandonedRoundComplete(t *testing.T) {
	f, w, l, tr, p := discoveryFixture(t)
	ctx := context.Background()
	a, e := w.Discover(ctx, l, tr, p, su.ArchivePage{Next: "expired", Objects: []su.ArchiveCandidate{discovered("b")}})
	reviewOK(t, e)
	r, e := w.RestartScan(ctx, l, tr, a.Position)
	reviewOK(t, e)
	if r.Position.Round != 2 || r.Position.Continuation != "" {
		t.Fatal(r)
	}
	again, e := w.RestartScan(ctx, l, tr, a.Position)
	reviewOK(t, e)
	if !again.Replay || again.Position != r.Position {
		t.Fatal(again)
	}
	var last int64
	var at *time.Time
	reviewOK(t, f.db.QueryRow("SELECT last_complete_round,last_complete_at FROM site_usage.scan_state").Scan(&last, &at))
	if last != 0 || at != nil {
		t.Fatal("abandoned scan declared complete", last, at)
	}
	jobs, _ := scanCounts(t, f)
	if jobs != 1 {
		t.Fatal("lost old jobs")
	}
	if _, e = w.RestartScan(ctx, l, tr, r.Position); !errors.Is(e, ErrScanInput) {
		t.Fatal("restart from empty", e)
	}
}
func TestPGDiscoveryMetadataReopensAndPreservesUnchangedState(t *testing.T) {
	f, w, l, tr, p := discoveryFixture(t)
	ctx := context.Background()
	o := discovered("a")
	a, e := w.Discover(ctx, l, tr, p, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{o}})
	reviewOK(t, e)
	execSQL(t, f.db, "UPDATE site_usage.ingest_jobs SET state='imported',attempt=3,object_version='v1'")
	b, e := w.Discover(ctx, l, tr, a.Position, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{o}})
	reviewOK(t, e)
	var state string
	var rev, attempt int64
	var version *string
	read := func() {
		reviewOK(t, f.db.QueryRow("SELECT state,observation_rev,attempt,object_version FROM site_usage.ingest_jobs").Scan(&state, &rev, &attempt, &version))
	}
	read()
	if state != "imported" || rev != 1 || attempt != 3 || version == nil {
		t.Fatal(state, rev, attempt, version)
	}
	o.ETag = "changed"
	_, e = w.Discover(ctx, l, tr, b.Position, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{o}})
	reviewOK(t, e)
	read()
	if state != "pending" || rev != 2 || attempt != 3 || version != nil {
		t.Fatal(state, rev, attempt, version)
	}
}
func TestPGDiscoveryRejectsFrozenWrongBindingAndLostLease(t *testing.T) {
	for _, mode := range []string{"project", "bucket", "prefix", "shard", "epoch", "frozen", "lease"} {
		t.Run(mode, func(t *testing.T) {
			f, w, l, tr, p := discoveryFixture(t)
			switch mode {
			case "project":
				tr.Binding.Project = "other-project"
			case "bucket":
				tr.Bucket = "other"
			case "prefix":
				tr.Prefix = "other/"
			case "shard":
				tr.Binding.ShardID = 1
			case "epoch":
				tr.Scope.SourceEpoch = 2
			case "frozen":
				execSQL(t, f.db, "UPDATE site_usage.bindings SET state='frozen' WHERE binding_id='hk_usage'")
			case "lease":
				l.Term++
			}
			r, e := w.Discover(t.Context(), l, tr, p, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{discovered("a")}})
			if e == nil || r.Position.Revision != 0 {
				t.Fatal("invalid state accepted", e)
			}
			jobs, pages := scanCounts(t, f)
			if jobs != 0 || pages != 0 {
				t.Fatal(jobs, pages)
			}
		})
	}
}
func TestPGDiscoveryUnexpectedJobsAndLeastPrivilege(t *testing.T) {
	f, w, l, tr, p := discoveryFixture(t)
	foreign := discovered("a")
	foreign.Key = wirev1.NamespacePrefix + "unknown.json"
	foreign.Unexpected = true
	_, e := w.Discover(t.Context(), l, tr, p, su.ArchivePage{Complete: true, Objects: []su.ArchiveCandidate{foreign}})
	reviewOK(t, e)
	var state, reason string
	reviewOK(t, f.db.QueryRow("SELECT state,error_kind FROM site_usage.ingest_jobs").Scan(&state, &reason))
	if state != "quarantined" || reason != "unexpected_object" {
		t.Fatal(state, reason)
	}
	for _, role := range []string{f.spec.Report, f.spec.Directory, f.spec.Ops} {
		db := f.client(t, role)
		for _, table := range []string{"scan_state", "scan_pages", "ingest_jobs"} {
			rejectSQL(t, db, "SELECT * FROM site_usage."+table, "42501")
		}
	}
	rejectSQL(t, w.db, "UPDATE site_usage.ingest_jobs SET source_epoch=2", "23514")
	rejectSQL(t, w.db, "DELETE FROM site_usage.ingest_jobs", "42501")
	rejectSQL(t, w.db, "UPDATE site_usage.scan_pages SET body_digest=decode(repeat('00',32),'hex')", "42501")
	rejectSQL(t, w.db, "INSERT INTO site_usage.scan_state(site_id,source_epoch,binding_id) VALUES('main',1,'hk_usage')", "42501")
	var cross int
	reviewOK(t, w.db.QueryRow("SELECT count(*) FROM site_usage.scan_state WHERE site_id<>'aliyun-hk' OR source_epoch<>1").Scan(&cross))
	if cross != 0 {
		t.Fatal(cross)
	}
}
