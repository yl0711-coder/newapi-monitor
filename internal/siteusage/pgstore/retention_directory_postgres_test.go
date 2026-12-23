//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

func seedDirectoryTerminal(t *testing.T, f *accessFixtureState, seq int64, profile, publish bool, state string) {
	t.Helper()
	ctx := context.Background()
	tx, e := f.db.BeginTx(ctx, nil)
	reviewOK(t, e)
	defer func() { _ = tx.Rollback() }()
	exec := func(q string, a ...any) { _, e := tx.ExecContext(ctx, q, a...); reviewOK(t, e) }
	exec(`INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,manifest_seen,observed_at,digest,row_count,chunks,owner_term,started_at)
 VALUES('aliyun-hk',1,1,$1,'dir',true,1797732000+$1::bigint,decode(repeat('00',32),'hex'),1,1,1,clock_timestamp()-interval '72 hours')`, seq)
	exec("INSERT INTO site_usage.directory_chunks VALUES('aliyun-hk',1,1,$1,0,decode(repeat('01',32),'hex'),1,convert_to('[]','UTF8'))", seq)
	if profile {
		exec("INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,7,1,$1,'A','known')", seq)
	}
	exec("UPDATE site_usage.directory_runs SET status=$2,finished_at=clock_timestamp()-interval '25 hours' WHERE seq=$1", seq, state)
	if publish {
		exec(`INSERT INTO site_usage.directory_head VALUES('aliyun-hk',1,1,$1)
 ON CONFLICT(site_id,source_epoch) DO UPDATE SET term=excluded.term,seq=excluded.seq`, seq)
	}
	exec("UPDATE site_usage.directory_payload_state SET evidence_ref='synthetic_restore_set' WHERE seq=$1", seq)
	reviewOK(t, tx.Commit())
}
func TestPGDirectoryHoldsProtectEarlierNamesAndChunks(t *testing.T) {
	f, w, l := retentionFixture(t)
	ctx := context.Background()
	seedDirectoryTerminal(t, f, 1, true, true, "accepted")
	seedDirectoryTerminal(t, f, 2, false, true, "accepted")
	seedDirectoryTerminal(t, f, 3, false, false, "rejected")
	older := VersionRef{Scope: hkScope, Kind: "directory", Term: 1, Sequence: 1}
	current := older
	current.Sequence = 2
	spec := holdSpec()
	reviewOK(t, w.HoldVersions(ctx, l, []VersionRef{current}, spec))
	beforeName, beforeState := profileAt(t, f.db, hkScope, 7, 1, 2)
	plan, e := w.PlanGC(ctx, GCPolicy{"p", 24 * time.Hour}, GCBudget{MaxObjects: 100, MaxEstimatedBytes: 1024})
	reviewOK(t, e)
	if plan.Examined != 3 || plan.Eligible != 1 || plan.KnownPayloadBytes != 2 || plan.Skipped["held"] != 1 || plan.Skipped["current_or_running"] != 1 {
		t.Fatal(plan)
	}
	mark := func(v VersionRef) error {
		return w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
			if _, e := lockVersion(ctx, tx, v); e != nil {
				return e
			}
			_, e := tx.ExecContext(ctx, "UPDATE site_usage.directory_payload_state SET state='purging' WHERE site_id=$1 AND source_epoch=$2 AND term=$3 AND seq=$4", v.Scope.SiteID, v.Scope.SourceEpoch, v.Term, v.Sequence)
			return e
		})
	}
	if e = mark(older); e == nil {
		t.Fatal("later hold failed to protect earlier version")
	}
	release := HoldRelease{Kind: spec.Kind, RefID: spec.RefID, OwnerRef: spec.OwnerRef, EvidenceRef: "completed"}
	reviewOK(t, w.ReleaseHolds(ctx, l, []VersionRef{current}, release))
	reviewOK(t, mark(older))
	if e = mark(current); e == nil {
		t.Fatal("current directory reclaimable")
	}
	spec.RefID = "new_hold"
	if e = w.HoldVersions(ctx, l, []VersionRef{current}, spec); !errors.Is(e, ErrVersionProtected) {
		t.Fatal("purging dependency admitted", e)
	}
	afterName, afterState := profileAt(t, f.db, hkScope, 7, 1, 2)
	if afterName != beforeName || afterState != beforeState || afterName.String != "A" {
		t.Fatal("old name projection lost")
	}
	var chunks int
	reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.directory_chunks").Scan(&chunks))
	if chunks != 3 {
		t.Fatal("payload deleted during metadata tests")
	}
	rejectSQL(t, f.db, "DELETE FROM site_usage.directory_chunks", "23514")
	rejectSQL(t, f.db, "DELETE FROM site_usage.profile_versions", "23514")
	plan, e = w.PlanGC(ctx, GCPolicy{"p", 24 * time.Hour}, GCBudget{MaxObjects: 100, MaxEstimatedBytes: 1})
	reviewOK(t, e)
	if plan.Truncated || plan.Skipped["object_byte_budget"] != 1 {
		t.Fatal(plan)
	}
}
func TestPGOverdueHoldRemainsProtected(t *testing.T) {
	f, w, l := retentionFixture(t)
	v := seedBuildMeta(t, f, hkScope, "failed", 25*time.Hour)
	execSQL(t, f.db, `INSERT INTO site_usage.build_holds VALUES('aliyun-hk',1,$1,$2,'review','overdue','owner',
 clock_timestamp()-interval '2 hours',clock_timestamp()-interval '1 hour',NULL,NULL)`, v.HourStart, v.Generation)
	if e := markBuildPurging(context.Background(), w, l, v); e == nil {
		t.Fatal("overdue hold expired automatically")
	}
	p, e := w.PlanGC(context.Background(), GCPolicy{"p", 24 * time.Hour}, GCBudget{MaxObjects: 100, MaxEstimatedBytes: 1024})
	reviewOK(t, e)
	if p.Eligible != 0 || p.Skipped["held"] != 1 {
		t.Fatal(p)
	}
}
