package monitor

import (
	"context"
	"strings"
	"testing"
	"time"
)

func seedPartialMigrationJob(t *testing.T, m *Monitor, failed []int64) StabilityBackfillJob {
	t.Helper()
	job := StabilityBackfillJob{ID: "job-fixture-1", Kind: stabilityMigrationJobKind, FromTs: 3_600_000, ToTs: 3_600_000 + 10*3600,
		Status: "partial", TotalHours: 10, CompletedHours: 10 - len(failed), FailedHours: len(failed), FailedHourTs: failed,
		UpdatedAt: 100, FinishedAt: 100, LastError: "source query timeout (fixture)"}
	if err := m.storeDB.Create(&job).Error; err != nil {
		t.Fatal(err)
	}
	return job
}

func seedHourState(t *testing.T, m *Monitor, hour int64, status string, version int, jobID string) {
	t.Helper()
	if err := m.storeDB.Create(&StabilityHourIngestState{HourTs: hour, Status: status, Requests: 3,
		TrafficClassVersion: version, JobID: jobID, UpdatedAt: 200, CompletedAt: 200}).Error; err != nil {
		t.Fatal(err)
	}
}

func loadFixtureJob(t *testing.T, m *Monitor) StabilityBackfillJob {
	t.Helper()
	var job StabilityBackfillJob
	if err := m.storeDB.First(&job, "id = ?", "job-fixture-1").Error; err != nil {
		t.Fatal(err)
	}
	return job
}

func TestPartialMigrationCompletesWhenAllFailedHoursWereRepaired(t *testing.T) {
	m := newTestMonitor(t)
	failed := []int64{3_600_000 + 2*3600, 3_600_000 + 5*3600}
	seedPartialMigrationJob(t, m, failed)
	seedHourState(t, m, failed[0], "complete", stabilityTrafficClassificationVersion, "auto-repair")
	seedHourState(t, m, failed[1], "complete", stabilityTrafficClassificationVersion, "auto-repair")
	resolved, err := m.resolveRepairedStabilityMigrationJobs(context.Background())
	if err != nil || len(resolved) != 1 {
		t.Fatalf("resolved=%v err=%v", resolved, err)
	}
	job := loadFixtureJob(t, m)
	if job.Status != "complete" || job.FailedHours != 0 || len(job.FailedHourTs) != 0 || job.CompletedHours != 10 ||
		job.LastError != "" || job.ProgressPercent != 100 || !strings.Contains(job.Resolution, "auto-repair") {
		t.Fatalf("job after resolve: %+v", job)
	}
	// Idempotent: a second pass changes nothing.
	again, err := m.resolveRepairedStabilityMigrationJobs(context.Background())
	if err != nil || len(again) != 0 {
		t.Fatalf("second pass resolved=%v err=%v", again, err)
	}
	if after := loadFixtureJob(t, m); after.UpdatedAt != job.UpdatedAt || after.Status != "complete" {
		t.Fatalf("second pass rewrote the job: %+v", after)
	}
}

func TestPartialMigrationStaysPartialWhenAFailedHourIsMissing(t *testing.T) {
	m := newTestMonitor(t)
	failed := []int64{3_600_000 + 2*3600, 3_600_000 + 5*3600}
	seedPartialMigrationJob(t, m, failed)
	seedHourState(t, m, failed[0], "complete", stabilityTrafficClassificationVersion, "auto-repair")
	seedHourState(t, m, failed[1], "failed", stabilityTrafficClassificationVersion, "job-fixture-1")
	resolved, err := m.resolveRepairedStabilityMigrationJobs(context.Background())
	if err != nil || len(resolved) != 0 {
		t.Fatalf("resolved=%v err=%v", resolved, err)
	}
	if job := loadFixtureJob(t, m); job.Status != "partial" || job.FailedHours != 2 || job.Resolution != "" {
		t.Fatalf("job changed: %+v", job)
	}
}

func TestPartialMigrationStaysPartialOnClassificationVersionMismatch(t *testing.T) {
	m := newTestMonitor(t)
	failed := []int64{3_600_000 + 2*3600, 3_600_000 + 5*3600}
	seedPartialMigrationJob(t, m, failed)
	seedHourState(t, m, failed[0], "complete", stabilityTrafficClassificationVersion, "auto-repair")
	seedHourState(t, m, failed[1], "complete", stabilityTrafficClassificationVersion-1, "auto-repair")
	resolved, err := m.resolveRepairedStabilityMigrationJobs(context.Background())
	if err != nil || len(resolved) != 0 {
		t.Fatalf("resolved=%v err=%v", resolved, err)
	}
	if job := loadFixtureJob(t, m); job.Status != "partial" {
		t.Fatalf("job changed: %+v", job)
	}
}

func TestPartialMigrationWithoutFailedHourListIsNotGuessedComplete(t *testing.T) {
	m := newTestMonitor(t)
	job := seedPartialMigrationJob(t, m, nil)
	if err := m.storeDB.Model(&job).Update("failed_hours", 2).Error; err != nil {
		t.Fatal(err)
	}
	resolved, err := m.resolveRepairedStabilityMigrationJobs(context.Background())
	if err != nil || len(resolved) != 0 {
		t.Fatalf("resolved=%v err=%v", resolved, err)
	}
	if got := loadFixtureJob(t, m); got.Status != "partial" {
		t.Fatalf("job changed: %+v", got)
	}
}

// Resolving a stale partial migration at startup must not turn into a new
// automatic migration: with both flags on and other hours in the window still
// incomplete, the startup path creates no job and reads nothing from source.
func TestStartupResolutionDoesNotStartNewMigrationJob(t *testing.T) {
	m := newStabilityTestMonitor(t)
	m.cfg.StabilityBackfillEnabled = true
	m.cfg.StabilityClassificationMigrationEnabled = true
	m.cfg.StabilityAutoRepair = true
	prod, counts := newCountingFakeProdDB(t)
	m.prodDB = prod
	to := finalizedStabilityHourTo(time.Now().Unix())
	failed := []int64{to - 2*3600, to - 5*3600}
	job := StabilityBackfillJob{ID: "job-fixture-1", Kind: stabilityMigrationJobKind, FromTs: to - 10*3600, ToTs: to,
		Status: "partial", TotalHours: 10, CompletedHours: 8, FailedHours: 2, FailedHourTs: failed,
		UpdatedAt: 100, FinishedAt: 100, LastError: "source query timeout (fixture)"}
	if err := m.storeDB.Create(&job).Error; err != nil {
		t.Fatal(err)
	}
	seedHourState(t, m, failed[0], "complete", stabilityTrafficClassificationVersion, "auto-repair")
	seedHourState(t, m, failed[1], "complete", stabilityTrafficClassificationVersion, "auto-repair")
	from := to - int64(m.cfg.stabilityStorageDays())*86400
	if cov := m.stabilityDataCoverage(context.Background(), from, to, time.Now().Unix()); cov.Complete {
		t.Fatal("fixture must leave other hours in the window incomplete")
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for restart := 0; restart < 2; restart++ {
		m.startStabilityBackfillMaintenance(ctx)
		if got := loadFixtureJob(t, m); got.Status != "complete" || got.Resolution == "" {
			t.Fatalf("restart %d: stale partial job not resolved: %+v", restart, got)
		}
		var jobs int64
		if err := m.storeDB.Model(&StabilityBackfillJob{}).Count(&jobs).Error; err != nil {
			t.Fatal(err)
		}
		if jobs != 1 || m.stabilityBackfillRunning.Load() {
			t.Fatalf("restart %d: resolution started a new job: jobs=%d running=%v", restart, jobs, m.stabilityBackfillRunning.Load())
		}
		if n := counts.logs.Load(); n != 0 {
			t.Fatalf("restart %d: source queried %d times", restart, n)
		}
	}
}

// A resolution recorded for an older classification version does not block
// the migration of the current version.
func TestResolvedJobOfOlderClassificationVersionDoesNotBlock(t *testing.T) {
	m := newStabilityTestMonitor(t)
	job := StabilityBackfillJob{ID: "job-old", Kind: stabilityMigrationJobKind, Status: "complete", UpdatedAt: 100,
		Resolution: "failed hours 1 completed later " + stabilityMigrationResolutionMarker(stabilityTrafficClassificationVersion-1) + "auto-repair"}
	if err := m.storeDB.Create(&job).Error; err != nil {
		t.Fatal(err)
	}
	if got, err := m.latestResolvedStabilityMigrationJob(); err != nil || got != nil {
		t.Fatalf("older-version resolution must not block: job=%+v err=%v", got, err)
	}
	if err := m.storeDB.Model(&job).Update("resolution",
		"failed hours 1 completed later "+stabilityMigrationResolutionMarker(stabilityTrafficClassificationVersion)+"auto-repair").Error; err != nil {
		t.Fatal(err)
	}
	if got, err := m.latestResolvedStabilityMigrationJob(); err != nil || got == nil || got.ID != "job-old" {
		t.Fatalf("current-version resolution must block: job=%+v err=%v", got, err)
	}
}
