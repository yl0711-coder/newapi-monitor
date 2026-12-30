package monitor

import (
	"context"
	"testing"
	"time"
)

// A member whose verification cursor is ahead of its collection cursor cannot
// complete by verifying again. The job must return to collection; otherwise it
// is reclaimed every 10ms forever and keeps one CPU busy.
func TestUsageVerifyAheadOfTailReturnsToCollection(t *testing.T) {
	ctx := context.Background()
	m := newUsageHistoryTestMonitor(t)
	m.cfg.UsageFactsRawPageImportEnabled = true
	const uid int64 = 6101
	prepareUsageHistoryCommitMember(t, m, uid, 1)
	db := m.usageFactsStore()
	day := time.Date(2026, 11, 25, 0, 0, 0, 0, usageCST).Unix()
	now := time.Unix(day+15*usageFactHourSeconds+20*60, 0)
	target := m.usageFactFinalizedHour(now)
	floor, behind := day-10*usageFactDaySeconds, day-2*usageFactDaySeconds
	epoch, id := m.cfg.UsageFactsHistorySourceEpoch, uid
	member := UsageFactMemberState{
		UserID: uid, Active: true, TrackedRevision: 1, SourceEpoch: epoch,
		SourceFloorHour: int64Ptr(floor), SourceFloorCheckedAt: behind, SourceHistoryStatus: "no_history",
		ClassificationVersion: userTrafficClassificationVersion, QuerySemanticsVersion: usageFactQuerySemanticsVersion,
		TailThroughHour: int64Ptr(behind), CoverageThroughHour: int64Ptr(behind), VerifiedThroughHour: int64Ptr(day),
		VerifyNextHour: int64Ptr(day), VerificationStatus: "running", CoverageStatus: "verifying",
		LiveFromHour: int64Ptr(floor), LiveThroughHour: int64Ptr(target), LiveTargetHour: int64Ptr(target), LiveStatus: "ready",
	}
	if err := db.Save(&member).Error; err != nil {
		t.Fatal(err)
	}
	job := UsageFactJob{
		ID: usageFactHistoryJobID(uid, 1), UserID: &id, TrackedRevision: 1, Kind: usageFactHistoryKindVerify,
		SourceEpoch: epoch, Status: usageFactHistoryJobQueued, FromTs: floor, ThroughTs: target,
		NextHour: behind, VerifyNextHour: day,
	}
	if err := db.Create(&job).Error; err != nil {
		t.Fatal(err)
	}
	claim, err := m.claimUsageFactHistoryJobs(ctx, usageFactHistoryKindVerify, "fixture", 1, 14, now)
	if err != nil || len(claim.Jobs) != 1 {
		t.Fatalf("need one claimed verify: %+v, %v", claim, err)
	}
	if err := m.executeUsageFactHistoryVerify(ctx, claim, now); err != nil {
		t.Fatal(err)
	}
	if err := db.First(&job, "id = ?", job.ID).Error; err != nil {
		t.Fatal(err)
	}
	if job.Kind != usageFactHistoryKindBackfill || job.Status != usageFactHistoryJobQueued || job.NextHour != behind ||
		job.Attempts != 0 || job.CompletedAt != 0 {
		t.Fatalf("stalled verify must resume collection at its own cursor: %+v", job)
	}
	if again, err := m.claimUsageFactHistoryJobs(ctx, usageFactHistoryKindVerify, "fixture", 1, 14, now); err != nil || len(again.Jobs) != 0 {
		t.Fatalf("verify was immediately claimable again: %+v, %v", again, err)
	}
	// Drive the real Tail/Backfill lanes over an empty source to completion.
	m.prodDB = newFakeProdDB(t)
	for turn := 0; turn < 200 && job.Status != usageFactHistoryJobComplete; turn++ {
		for _, kind := range []string{usageFactHistoryKindTail, usageFactHistoryKindBackfill, usageFactHistoryKindVerify} {
			claim, err := m.claimUsageFactHistoryJobs(ctx, kind, "fixture", 1, 1, now)
			if err != nil {
				t.Fatal(err)
			}
			if len(claim.Jobs) == 0 {
				continue
			}
			switch kind {
			case usageFactHistoryKindTail:
				err = m.executeUsageFactHistoryTailRawPages(ctx, claim, now)
			case usageFactHistoryKindBackfill:
				err = m.executeUsageFactHistoryBackfillRawPages(ctx, claim, now)
			default:
				err = m.executeUsageFactHistoryVerify(ctx, claim, now)
			}
			if err != nil {
				t.Fatalf("%s turn %d: %v", kind, turn, err)
			}
			break
		}
		if err := db.First(&job, "id = ?", job.ID).Error; err != nil {
			t.Fatal(err)
		}
	}
	if job.Status != usageFactHistoryJobComplete || job.NextHour != target {
		t.Fatalf("member did not finish after resuming collection: %+v", job)
	}
}
