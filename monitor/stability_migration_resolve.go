package monitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"gorm.io/gorm"
)

// A classification migration that ends "partial" waits for an explicit
// operator retry and warns on every start. Its failed hours are often
// completed later by the hourly auto-repair, which writes the same per-hour
// ingest state at the current classification version. Once every recorded
// failed hour is complete at the current version the job has nothing left to
// retry; it is marked complete so the warning stops and
// migration_ready_to_disable can become true. Any hour that is missing, not
// complete or complete only at an older version keeps the job partial.
// A resolved job keeps blocking automatic creation of a new migration job
// (see latestResolvedStabilityMigrationJob): resolution reads and writes only
// local state and never itself leads to a new source read.

// resolveRepairedStabilityMigrationJobs returns the IDs of jobs it completed.
// It reads and writes only the local SQLite store and is idempotent.
func (m *Monitor) resolveRepairedStabilityMigrationJobs(ctx context.Context) ([]string, error) {
	if m.storeDB == nil {
		return nil, nil
	}
	var jobs []StabilityBackfillJob
	if err := m.storeDB.WithContext(ctx).Where("kind = ? AND status = ?", stabilityMigrationJobKind, "partial").
		Order("updated_at DESC").Limit(16).Find(&jobs).Error; err != nil {
		return nil, err
	}
	var resolved []string
	for i := range jobs {
		ok, err := m.resolveRepairedStabilityMigrationJob(ctx, &jobs[i])
		if err != nil {
			return resolved, err
		}
		if ok {
			resolved = append(resolved, jobs[i].ID)
		}
	}
	return resolved, nil
}

func (m *Monitor) resolveRepairedStabilityMigrationJob(ctx context.Context, job *StabilityBackfillJob) (bool, error) {
	hours := uniqueStabilityHours(job.FailedHourTs)
	// Without the hour list there is no evidence to check; never guess.
	if len(hours) == 0 || len(hours) < job.FailedHours {
		return false, nil
	}
	var states []struct {
		HourTs int64
		JobID  string
	}
	query := `SELECT hs.hour_ts, hs.job_id FROM stability_hour_ingest_states hs
		WHERE hs.hour_ts IN ? AND ` + stabilityCompleteHourPredicateSQL("hs")
	if err := m.storeDB.WithContext(ctx).Raw(query, hours,
		stabilityTrafficClassificationVersion, stabilityTrafficClassificationVersion).Scan(&states).Error; err != nil {
		return false, err
	}
	if len(states) != len(hours) {
		return false, nil
	}
	by := map[string]bool{}
	for _, s := range states {
		id := strings.TrimSpace(s.JobID)
		if id == "" {
			id = "unknown"
		}
		by[id] = true
	}
	sources := make([]string, 0, len(by))
	for id := range by {
		sources = append(sources, id)
	}
	sort.Strings(sources)
	now := time.Now().Unix()
	resolution := clip(fmt.Sprintf("failed hours %d completed later %s%s",
		len(hours), stabilityMigrationResolutionMarker(stabilityTrafficClassificationVersion), strings.Join(sources, ",")), 256)
	updated := *job
	updated.Status, updated.LastError, updated.Resolution = "complete", "", resolution
	updated.CompletedHours = min(job.TotalHours, job.CompletedHours+len(hours))
	updated.FailedHours, updated.FailedHourTs = 0, nil
	updated.CurrentHourTs, updated.CurrentBatchHours = 0, 0
	updated.UpdatedAt, updated.FinishedAt = now, now
	m.refreshStabilityJobProgress(&updated, 1, now)
	var changed bool
	err := retryStabilityLocalWrite(ctx, func(attempt context.Context) error {
		// Conditional on the status still being partial: an operator retry
		// that requeued the job in the meantime wins.
		res := m.storeDB.WithContext(attempt).Model(&StabilityBackfillJob{}).
			Where("id = ? AND kind = ? AND status = ?", job.ID, stabilityMigrationJobKind, "partial").
			Select("status", "last_error", "resolution", "completed_hours", "failed_hours", "failed_hour_ts",
				"current_hour_ts", "current_batch_hours", "progress_percent", "failed_percent", "processed_percent",
				"remaining_hours", "estimated_remaining_seconds", "estimated_finish_at", "updated_at", "finished_at").
			Updates(&updated)
		changed = res.RowsAffected == 1
		return res.Error
	})
	if err != nil || !changed {
		return false, err
	}
	*job = updated
	return true, nil
}

// stabilityMigrationResolutionMarker tags a resolution with the
// classification version whose hours were verified complete.
func stabilityMigrationResolutionMarker(version int) string {
	return fmt.Sprintf("at traffic_class_version %d by ", version)
}

// latestResolvedStabilityMigrationJob returns the most recent migration job
// when it was completed by resolution at the current classification version,
// otherwise nil. Such a job blocks automatic re-creation exactly like the
// partial job it replaced: resolving it must never start a new source read.
// A later classification version is a new migration and is not blocked.
func (m *Monitor) latestResolvedStabilityMigrationJob() (*StabilityBackfillJob, error) {
	var latest StabilityBackfillJob
	err := m.storeDB.Where("kind = ?", stabilityMigrationJobKind).Order("updated_at DESC").First(&latest).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if latest.Status != "complete" || strings.TrimSpace(latest.Resolution) == "" ||
		!strings.Contains(latest.Resolution, stabilityMigrationResolutionMarker(stabilityTrafficClassificationVersion)) {
		return nil, nil
	}
	return &latest, nil
}

func (m *Monitor) resolveRepairedStabilityMigrationJobsLogged(ctx context.Context) {
	resolved, err := m.resolveRepairedStabilityMigrationJobs(ctx)
	if err != nil {
		slog.Warn("检查已修复的稳定性分类迁移任务失败(下次启动或修洞后再查)", "err", err)
	}
	for _, id := range resolved {
		slog.Info("稳定性分类迁移失败小时已全部补齐，任务标记完成", "job_id", id)
	}
}

// uniqueStabilityHours removes duplicates only; an unaligned value matches no
// ingest state and therefore keeps the job partial.
func uniqueStabilityHours(hours []int64) []int64 {
	seen := make(map[int64]bool, len(hours))
	out := make([]int64, 0, len(hours))
	for _, h := range hours {
		if seen[h] {
			continue
		}
		seen[h] = true
		out = append(out, h)
	}
	return out
}
