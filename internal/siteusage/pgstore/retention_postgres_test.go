//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
	"time"
)

const retentionHour int64 = 1797728400

func retentionFixture(t *testing.T) (*accessFixtureState, *Writer, Lease) {
	t.Helper()
	f, _, w, l := realDirectoryWriter(t)
	return f, w, l
}
func seedBuildMeta(t *testing.T, f *accessFixtureState, s su.Scope, state string, age time.Duration) VersionRef {
	t.Helper()
	execSQL(t, f.db, "INSERT INTO site_usage.hour_state(site_id,source_epoch,hour_start) VALUES($1,$2,$3) ON CONFLICT DO NOTHING", s.SiteID, s.SourceEpoch, retentionHour)
	var g int64
	reviewOK(t, f.db.QueryRow("SELECT next_generation FROM site_usage.hour_state WHERE site_id=$1 AND source_epoch=$2 AND hour_start=$3", s.SiteID, s.SourceEpoch, retentionHour).Scan(&g))
	execSQL(t, f.db, `INSERT INTO site_usage.builds(site_id,source_epoch,hour_start,generation,input_rev,policy_ref,cutoff,created_at,owner_term)
 VALUES($1,$2,$3,$4,1,'{}',$3::bigint+300,clock_timestamp()-interval '72 hours',1)`, s.SiteID, s.SourceEpoch, retentionHour, g)
	args := []any{s.SiteID, s.SourceEpoch, retentionHour, g}
	if state == "ready" || state == "retired" {
		execSQL(t, f.db, "UPDATE site_usage.builds SET state='ready',fact_digest=decode(repeat('00',32),'hex'),checked_at=clock_timestamp()-interval '71 hours',published_at=clock_timestamp()-interval '70 hours' WHERE site_id=$1 AND source_epoch=$2 AND hour_start=$3 AND generation=$4", args...)
	}
	if state == "retired" {
		execSQL(t, f.db, "UPDATE site_usage.builds SET state='retired',retired_at=clock_timestamp()-$5::bigint*interval '1 second' WHERE site_id=$1 AND source_epoch=$2 AND hour_start=$3 AND generation=$4", append(args, int64(age/time.Second))...)
	}
	if state == "failed" {
		execSQL(t, f.db, "UPDATE site_usage.builds SET state='failed',finished_at=clock_timestamp()-$5::bigint*interval '1 second' WHERE site_id=$1 AND source_epoch=$2 AND hour_start=$3 AND generation=$4", append(args, int64(age/time.Second))...)
	}
	return VersionRef{Scope: s, Kind: "build", HourStart: retentionHour, Generation: g}
}
func holdSpec() HoldSpec {
	return HoldSpec{Kind: "restore", RefID: "restore_task", OwnerRef: "owner", ReviewAt: time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)}
}
func markBuildPurging(ctx context.Context, w *Writer, l Lease, v VersionRef) error {
	return w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
		if _, e := lockVersion(ctx, tx, v); e != nil {
			return e
		}
		_, e := tx.ExecContext(ctx, "UPDATE site_usage.builds SET state='purging' WHERE site_id=$1 AND source_epoch=$2 AND hour_start=$3 AND generation=$4", v.Scope.SiteID, v.Scope.SourceEpoch, v.HourStart, v.Generation)
		return e
	})
}
func TestPGBuildHoldsArePermanentExplicitAndAtomic(t *testing.T) {
	f, w, l := retentionFixture(t)
	ctx := context.Background()
	a := seedBuildMeta(t, f, hkScope, "retired", 25*time.Hour)
	b := seedBuildMeta(t, f, hkScope, "retired", 26*time.Hour)
	// A later hold must defeat a previously eligible preview; the preview is
	// never reused as authority to advance a payload to purging.
	earlier, e := w.PlanGC(ctx, GCPolicy{"p", 24 * time.Hour}, GCBudget{MaxObjects: 100, MaxEstimatedBytes: 1024})
	reviewOK(t, e)
	if earlier.Eligible != 2 {
		t.Fatal(earlier)
	}
	s := holdSpec()
	reviewOK(t, w.HoldVersions(ctx, l, []VersionRef{b, a}, s))
	reviewOK(t, w.HoldVersions(ctx, l, []VersionRef{a, b}, s))
	rejectSQL(t, f.db, "UPDATE site_usage.build_holds SET released_at=clock_timestamp(),release_evidence=NULL", "23514")
	changed := s
	changed.OwnerRef = "other"
	if e := w.HoldVersions(ctx, l, []VersionRef{a}, changed); !errors.Is(e, ErrHoldConflict) {
		t.Fatal(e)
	}
	if e := markBuildPurging(ctx, w, l, a); e == nil {
		t.Fatal("held generation reclaimed")
	}
	release := HoldRelease{Kind: s.Kind, RefID: s.RefID, OwnerRef: s.OwnerRef, EvidenceRef: "restore_complete"}
	reviewOK(t, w.ReleaseHolds(ctx, l, []VersionRef{b, a}, release))
	reviewOK(t, w.ReleaseHolds(ctx, l, []VersionRef{a, b}, release))
	if e := w.HoldVersions(ctx, l, []VersionRef{a}, s); !errors.Is(e, ErrHoldConflict) {
		t.Fatal("hold resurrected", e)
	}
	reviewOK(t, markBuildPurging(ctx, w, l, a))
	s.RefID = "later"
	if e := w.HoldVersions(ctx, l, []VersionRef{a, b}, s); !errors.Is(e, ErrVersionProtected) {
		t.Fatal(e)
	}
	var n int
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.build_holds WHERE ref_id='later'").Scan(&n))
	if n != 0 {
		t.Fatal("partial multi-hold")
	}
	rejectSQL(t, f.db, "DELETE FROM site_usage.build_holds", "23514")
	rejectSQL(t, f.db, "UPDATE site_usage.build_holds SET released_at=NULL,release_evidence=NULL", "23514")
}
func TestPGGCPreviewIsReadOnlyBoundedAndScoped(t *testing.T) {
	f, w, l := retentionFixture(t)
	ctx := context.Background()
	held := seedBuildMeta(t, f, hkScope, "retired", 25*time.Hour)
	seedBuildMeta(t, f, hkScope, "retired", 25*time.Hour)
	seedBuildMeta(t, f, hkScope, "retired", time.Hour)
	seedBuildMeta(t, f, hkScope, "failed", 26*time.Hour)
	current := seedBuildMeta(t, f, hkScope, "ready", 0)
	seedBuildMeta(t, f, hkScope, "building", 0)
	seedBuildMeta(t, f, su.Scope{SiteID: su.MainSite, SourceEpoch: 1}, "retired", 25*time.Hour)
	execSQL(t, f.db, "UPDATE site_usage.hour_state SET current_gen=$1 WHERE site_id='aliyun-hk'", current.Generation)
	reviewOK(t, w.HoldVersions(ctx, l, []VersionRef{held}, holdSpec()))
	state := func() string {
		var s string
		reviewOK(t, f.db.QueryRow(`SELECT jsonb_build_array(
 (SELECT jsonb_agg(to_jsonb(b) ORDER BY site_id,source_epoch,hour_start,generation) FROM site_usage.builds b),
 (SELECT count(*) FROM site_usage.gc_runs),
 (SELECT jsonb_agg(to_jsonb(h) ORDER BY site_id,source_epoch,hour_start) FROM site_usage.hour_state h))::text`).Scan(&s))
		return s
	}
	before := state()
	policy := GCPolicy{"preview_v1", 24 * time.Hour}
	for i := 0; i < 2; i++ {
		p, e := w.PlanGC(ctx, policy, GCBudget{MaxObjects: 100, MaxEstimatedBytes: 1024})
		reviewOK(t, e)
		if p.Examined != 6 || p.Eligible != 2 || p.UnknownPayloadVersions != 2 || p.Skipped["held"] != 1 || p.Skipped["retention_window"] != 1 || p.Skipped["current_or_running"] != 1 || p.Skipped["not_terminal"] != 1 || p.Truncated {
			t.Fatal(p)
		}
	}
	if state() != before {
		t.Fatal("preview mutated metadata")
	}
	p, e := w.PlanGC(ctx, policy, GCBudget{MaxObjects: 2, MaxEstimatedBytes: 1024})
	reviewOK(t, e)
	if p.Examined != 2 || !p.Truncated || p.Resume == nil {
		t.Fatal(p)
	}
	q, e := w.PlanGC(ctx, policy, GCBudget{MaxObjects: 100, MaxEstimatedBytes: 1024, After: p.Resume})
	reviewOK(t, e)
	if q.Examined != 4 || q.Truncated {
		t.Fatal(q)
	}
}
func TestPGViewRevisionOrdinaryPublishAndRevocationReplay(t *testing.T) {
	f, w, l := retentionFixture(t)
	ctx := context.Background()
	reviewOK(t, w.EnsureViewState(ctx, l))
	before, e := viewRevisionRow(ctx, f.db, hkScope, false)
	reviewOK(t, e)
	reviewOK(t, w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error { return advanceVisibilityTx(ctx, tx, hkScope) }))
	published, e := viewRevisionRow(ctx, f.db, hkScope, false)
	reviewOK(t, e)
	if CheckViewRevision(before, published, true) != nil {
		t.Fatal("ordinary publish invalidated")
	}
	c := ViewChange{ID: "rename", Action: "directory", OwnerRef: "owner", ApprovalRef: "approved", ExpectedControl: 1}
	changed, replay, e := w.ReviseView(ctx, l, c)
	reviewOK(t, e)
	if replay {
		t.Fatal("first is replay")
	}
	if CheckViewRevision(before, changed, false) != nil || !errors.Is(CheckViewRevision(before, changed, true), ErrDirectoryRevoked) {
		t.Fatal(changed)
	}
	original, replay, e := w.ReviseView(ctx, l, c)
	reviewOK(t, e)
	if !replay || original != changed {
		t.Fatal(original)
	}
	c.Action = "global"
	if _, _, e = w.ReviseView(ctx, l, c); !errors.Is(e, ErrRevisionConflict) {
		t.Fatal(e)
	}
	block := ViewChange{ID: "block", Action: "block", OwnerRef: "owner", ApprovalRef: "approved", ExpectedControl: 2, BlockedReason: "conflict"}
	blocked, _, e := w.ReviseView(ctx, l, block)
	reviewOK(t, e)
	if !errors.Is(CheckViewRevision(changed, blocked, false), ErrViewBlocked) {
		t.Fatal(blocked)
	}
	unblock := block
	unblock.ID = "unblock"
	unblock.Action = "unblock"
	unblock.ExpectedControl = 3
	unblock.BlockedReason = ""
	now, _, e := w.ReviseView(ctx, l, unblock)
	reviewOK(t, e)
	if !errors.Is(CheckViewRevision(changed, now, false), ErrViewRevoked) {
		t.Fatal("old snapshot resurrected")
	}
	restore := unblock
	restore.ID = "restore"
	restore.Action = "recovery"
	restore.ExpectedControl = 4
	recovered, _, e := w.ReviseView(ctx, l, restore)
	reviewOK(t, e)
	if !errors.Is(CheckViewRevision(now, recovered, false), ErrViewRecovered) {
		t.Fatal("restore")
	}
	rejectSQL(t, f.db, "UPDATE site_usage.view_state SET recovery_rev=1", "23514")
}
