package monitor

// customer_health_source.go：8204/logchain-only 的客户维护只读采集通道。
//
// 完整来源 worker 需要 logs/channels/users/tokens/options 五张表；8204 的最小权限
// 账号只有 logs/channels。为了让客户维护能看到真实请求、稳定率、归因和金额，
// 本通道只读 logs(type=2/5/6)，并把分钟聚合写进 Monitor 自己的 SQLite。
// 它不读取用户/令牌表、不启动 Usage Facts、不调用 NewAPI 写接口。

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"time"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

const (
	// 单次最多读一个小时；SQL 自带 MAX_EXECUTION_TIME(8000)，并走后台低优先级
	// 单槽与 duty 限速，不能因为本地演示挤占客户排障的交互查询。
	customerHealthSourceSliceSeconds = int64(3600)
	// 每轮重读最近 20 分钟，接住长请求结束后才落库及短暂写入延迟。upsert 使重读幂等。
	customerHealthSourceReplaySeconds = int64(20 * 60)
	// 当前未结束的分钟不宣称完整；右水位固定落后两分钟。
	customerHealthSourceFinalizeDelay = 2 * time.Minute
	// 标准完整来源部署新口径时需要回算当天。启动瞬间的低优先级闸门繁忙或
	// 来源短抖动不能让页面一直 fail-closed 到次日；失败后在同一来源 epoch
	// 内低频重试，成功追平后仍按采样周期重放最近窗口，持续推进水位。
	customerHealthPolicyBackfillRetryDelay = time.Minute
)

type customerHealthSampleWindow struct {
	FromTs, ThroughTs int64
}

func customerHealthSourceRange(now time.Time) (int64, int64) {
	local := now.In(cstLocation)
	from := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, cstLocation).Unix()
	through := customerHealthSourceFinalizedThrough(now)
	if through < from {
		through = from
	}
	return from, through
}

func customerHealthSourceFinalizedThrough(now time.Time) int64 {
	return now.Add(-customerHealthSourceFinalizeDelay).Unix() / 60 * 60
}

func customerHealthSourceNext(from, through int64) int64 {
	next := from + customerHealthSourceSliceSeconds
	if next > through {
		return through
	}
	return next
}

// A timed-out hour is retried from its same left edge in smaller slices.
// Keep the learned width across source epochs; an intermittent connection must
// not reset every retry to the same expensive hour. The caller certifies only
// the returned successful prefix, after the sampler has committed its facts.
func (m *Monitor) sampleCustomerHealthSourcePrefix(ctx context.Context, from, target int64,
	sample metricRangeSampler) (rows int, through int64, err error) {
	width := m.customerHealthSourceReadSeconds.Load()
	if width < 60 || width > customerHealthSourceSliceSeconds {
		width = customerHealthSourceSliceSeconds
	}
	through = min(target, from+width)
	started := time.Now()
	rows, err = sample(ctx, from, through)
	if err == nil {
		if through >= target || through-from >= width && time.Since(started) < 10*time.Second {
			m.customerHealthSourceReadSeconds.Store(min(customerHealthSourceSliceSeconds, width+60))
		}
	} else if ctx.Err() == nil {
		var server *mysql.MySQLError
		var network net.Error
		if errors.Is(err, errCustomerHealthClassificationBudget) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &server) && server.Number == 3024 || errors.As(err, &network) && network.Timeout() {
			m.customerHealthSourceReadSeconds.Store(max(int64(60), (through-from)/2/60*60))
		}
	}
	return rows, through, err
}

// customerHealthSourceDayTransition decides whether a source loop may switch
// to the next CST day.  The previous day remains active until its finalized
// watermark reaches the natural day end; this is what closes the delayed tail
// that becomes visible just after midnight.
func customerHealthSourceDayTransition(dayStart, currentDay, currentTarget, cursor int64) (switchDay bool, target int64) {
	if currentDay == dayStart {
		return false, currentTarget
	}
	dayEnd := dayStart + 24*3600
	if cursor >= dayEnd && currentTarget >= dayEnd {
		return true, currentTarget
	}
	if currentTarget > dayEnd {
		currentTarget = dayEnd
	}
	return false, currentTarget
}

func (m *Monitor) customerHealthSourcePollEvery() time.Duration {
	d := time.Duration(m.cfg.SampleSeconds) * time.Second
	if d < 30*time.Second {
		return 30 * time.Second
	}
	return d
}

func (m *Monitor) saveCustomerHealthSourceCursor(dayStart, through int64) error {
	m.customerHealthCursorMu.Lock()
	defer m.customerHealthCursorMu.Unlock()
	return m.saveCustomerHealthSourceCursorLocked(dayStart, through)
}

func (m *Monitor) saveCustomerHealthSourceCursorLocked(dayStart, through int64) error {
	return m.saveCustomerHealthSourceProgressLocked(dayStart, through, 0)
}

func (m *Monitor) saveCustomerHealthSourceReadCursor(dayStart, through, target int64) error {
	if through < dayStart || target < through || target > dayStart+86400 {
		return errors.New("invalid customer-health read checkpoint")
	}
	m.customerHealthCursorMu.Lock()
	defer m.customerHealthCursorMu.Unlock()
	return m.saveCustomerHealthSourceProgressLocked(dayStart, through, target)
}

func (m *Monitor) saveCustomerHealthSourceProgressLocked(dayStart, through, readTarget int64) error {
	// 同一天的可信持久水位只增不减。系统时间短暂回拨时，页面可以把本轮可见
	// 右界夹到当前 target，但不能让随后较小的分片覆盖已经落盘的更高水位。
	// The standard source worker has both realtime and policy-backfill writers.
	// The caller holds customerHealthCursorMu across this read/merge/write.
	var current CustomerHealthSourceCursor
	tx := m.storeDB.Where("id = ?", 1).Limit(1).Find(&current)
	if tx.Error != nil {
		return tx.Error
	}
	hadCurrent := tx.RowsAffected > 0
	// A delayed callback from the previous CST day must never replace a newer
	// day's durable cursor.  This can happen around midnight when the realtime
	// sampler and the policy backfill finish overlapping work in different
	// goroutines.  Same-day writes are merged below; a genuinely newer day is
	// the only writer allowed to replace an older day.
	if tx.RowsAffected > 0 && current.DayTs > dayStart {
		return nil
	}
	currentMainSemantics := tx.RowsAffected > 0 && current.DayTs == dayStart &&
		current.SemanticsVersion == customerHealthStabilityPolicyVersion
	currentTTFTSemantics := currentMainSemantics && current.TTFTSemanticsVersion == ttftCoverageSemanticsVersion
	if readTarget == 0 && currentTTFTSemantics && current.TTFTCoverageFromTs == dayStart &&
		current.ThroughTs >= through &&
		current.TTFTCoverageThroughTs >= through {
		// Existing databases may predate the per-day ledger.  Even a no-op
		// cursor update must materialize its already proven day certificate.
		return m.runLocalWrite(context.Background(), localWriteNormal, func(tx *gorm.DB) error {
			return m.persistCustomerHealthDayCoverageTx(tx, current)
		})
	}
	mainThrough := through
	// Request-fact coverage is independent of the FRT/TTFT projection.  A
	// legacy TTFT version must trigger an FRT replay, but it must not rewind a
	// request watermark that was already proven complete.
	if currentMainSemantics && current.ThroughTs > mainThrough {
		mainThrough = current.ThroughTs
	}
	ttftFrom, ttftThrough := dayStart, through
	if currentTTFTSemantics {
		validCurrentTTFTRange := current.TTFTCoverageFromTs == dayStart &&
			current.TTFTCoverageThroughTs >= dayStart
		if validCurrentTTFTRange && current.TTFTCoverageFromTs <= through {
			ttftFrom = current.TTFTCoverageFromTs
		}
		if validCurrentTTFTRange && current.TTFTCoverageThroughTs > ttftThrough {
			ttftThrough = current.TTFTCoverageThroughTs
		}
	}
	next := CustomerHealthSourceCursor{
		ID: 1, DayTs: dayStart, ThroughTs: mainThrough,
		SemanticsVersion:     customerHealthStabilityPolicyVersion,
		TTFTSemanticsVersion: ttftCoverageSemanticsVersion,
		TTFTCoverageFromTs:   ttftFrom, TTFTCoverageThroughTs: ttftThrough,
		UpdatedAt: time.Now().Unix(),
	}
	if currentTTFTSemantics {
		next.ReadNextTs, next.ReadTargetTs = current.ReadNextTs, current.ReadTargetTs
	}
	if readTarget > 0 {
		next.ReadNextTs, next.ReadTargetTs = through, readTarget
	}
	return m.runLocalWrite(context.Background(), localWriteNormal, func(tx *gorm.DB) error {
		// A single-row cursor is about to move to a newer day.  Preserve the
		// outgoing day's certified interval before replacing that row, in the
		// same SQLite transaction as the incoming day's certificate.
		if hadCurrent && current.DayTs > 0 && current.DayTs < dayStart {
			if err := m.persistCustomerHealthDayCoverageTx(tx, current); err != nil {
				return err
			}
			// Preserve an unfinished tail replay separately from the coverage
			// proof. History resumes it without blocking the new day's reads.
			resume := max(current.DayTs, min(current.ThroughTs, current.TTFTCoverageThroughTs)-customerHealthSourceReplaySeconds)
			if current.ReadNextTs >= current.DayTs && current.ReadNextTs <= min(current.ThroughTs, current.TTFTCoverageThroughTs) &&
				current.ReadNextTs < current.ReadTargetTs && current.ReadTargetTs <= current.DayTs+86400 {
				resume = current.ReadNextTs
			}
			if current.ThroughTs < current.DayTs+86400 || current.TTFTCoverageThroughTs < current.DayTs+86400 {
				if err := tx.Model(&CustomerHealthDayCoverage{}).Where("day_ts = ?", current.DayTs).Update("replay_next_ts", resume).Error; err != nil {
					return err
				}
			}
		}
		if err := tx.Save(&next).Error; err != nil {
			return err
		}
		return m.persistCustomerHealthDayCoverageTx(tx, next)
	})
}

// publishCustomerHealthSourceThrough advances the in-memory watermark
// monotonically within one day.  The policy backfill and realtime sampler can
// both publish the same durable cursor; a late completion of an older slice
// must not overwrite the higher value already published by the other lane.
// The day transition is explicit through customerHealthSourceFrom, so a new
// CST day is allowed to reset the right edge to that day's start.
func (m *Monitor) publishCustomerHealthSourceThrough(dayStart, through int64) {
	if m == nil {
		return
	}
	if m.customerHealthSourceFrom.Load() != dayStart {
		// Publish the new day's right edge first.  A status reader that races the
		// transition will still see the old FromTs and therefore remain
		// incomplete; publishing FromTs first could pair the new day with the
		// previous day's larger ThroughTs for one read.
		m.customerHealthSourceThrough.Store(through)
		m.customerHealthSourceFrom.Store(dayStart)
		return
	}
	for {
		current := m.customerHealthSourceThrough.Load()
		if through <= current {
			return
		}
		if m.customerHealthSourceThrough.CompareAndSwap(current, through) {
			return
		}
	}
}

func (m *Monitor) resetCustomerHealthSourceWatermark(dayStart, through int64) {
	if m == nil {
		return
	}
	// See publishCustomerHealthSourceThrough: right edge first prevents a
	// transient cross-day pair from being reported as complete.
	m.customerHealthSourceThrough.Store(through)
	m.customerHealthSourceFrom.Store(dayStart)
}

// advanceCustomerHealthSourceCursorFromRealtime publishes the standard
// source_worker's successful live sample into the customer-maintenance cursor.
// The policy backfill owns large historical gaps; this small overlapping update
// keeps the durable [dayStart, through) proof moving after the backfill catches
// up, without ever bridging a disjoint outage window.
func (m *Monitor) advanceCustomerHealthSourceCursorFromRealtime(from, to int64) error {
	if m == nil || m.storeDB == nil || to <= from || !m.cfg.CapacityEnabled || m.cfg.CustomerHealthSourceEnabled {
		return nil
	}
	now := time.Now()
	dayStart, target := customerHealthSourceRange(now)
	through := to
	if through > target {
		through = target
	}
	if through <= dayStart {
		return nil
	}
	m.customerHealthCursorMu.Lock()
	defer m.customerHealthCursorMu.Unlock()
	var state CustomerHealthSourceCursor
	tx := m.storeDB.Where("id = ?", 1).Limit(1).Find(&state)
	if tx.Error != nil {
		return tx.Error
	}
	// A missing/legacy cursor is deliberately left to the policy backfill.  In
	// particular, a live window must not create a false day-start proof.
	if tx.RowsAffected == 0 || state.DayTs != dayStart ||
		state.SemanticsVersion != customerHealthStabilityPolicyVersion ||
		state.ThroughTs < dayStart {
		return nil
	}
	// The successful range must overlap the proven prefix.  If the worker was
	// offline long enough to leave a gap, retain the old watermark until the
	// contiguous backfill repairs that gap.
	if from > state.ThroughTs || through <= state.ThroughTs {
		return nil
	}
	var incomplete []CapacityUserMinuteSample
	if err := m.storeDB.Select("bucket_ts").Where("bucket_ts>=? AND bucket_ts<? AND customer_health_version<>?", from, through, customerHealthStabilityPolicyVersion).Limit(1).Find(&incomplete).Error; err != nil {
		return err
	}
	if len(incomplete) > 0 {
		return nil
	}
	// When FRT history is behind, the same successful live slice still proves
	// *request* facts. Publish request through_ts alone; extending the FRT
	// watermark here would bridge an unsampled historical FRT gap.
	if state.TTFTSemanticsVersion != ttftCoverageSemanticsVersion ||
		state.TTFTCoverageFromTs != dayStart || state.TTFTCoverageThroughTs < state.ThroughTs {
		state.ThroughTs = through
		state.UpdatedAt = time.Now().Unix()
		return m.runLocalWrite(context.Background(), localWriteNormal, func(tx *gorm.DB) error {
			if err := tx.Model(&CustomerHealthSourceCursor{}).Where("id = ?", 1).Updates(map[string]any{
				"through_ts": through, "updated_at": state.UpdatedAt,
			}).Error; err != nil {
				return err
			}
			return m.persistCustomerHealthDayCoverageTx(tx, state)
		})
	}
	return m.saveCustomerHealthSourceCursorLocked(dayStart, through)
}

func (m *Monitor) loadCustomerHealthSourceCursor(dayStart, target int64) (cursor, coveredThrough int64, err error) {
	m.customerHealthCursorMu.Lock()
	defer m.customerHealthCursorMu.Unlock()
	return m.loadCustomerHealthSourceCursorLocked(dayStart, target)
}

func (m *Monitor) loadCustomerHealthSourceCursorLocked(dayStart, target int64) (cursor, coveredThrough int64, err error) {
	var state CustomerHealthSourceCursor
	tx := m.storeDB.Where("id = ?", 1).Limit(1).Find(&state)
	if tx.Error != nil {
		return 0, 0, tx.Error
	}
	if tx.RowsAffected > 0 && state.DayTs > 0 && state.DayTs < dayStart {
		// Validate the outgoing day's independent FRT proof before archiving
		// it. Switching to today's lane must not preserve a legacy FRT prefix
		// that the old single-day startup path would have invalidated.
		if _, _, err := m.loadCustomerHealthSourceCursorLocked(state.DayTs, state.DayTs+86400); err != nil {
			return 0, 0, err
		}
	}
	if tx.RowsAffected == 0 || state.DayTs != dayStart || state.ThroughTs < dayStart ||
		state.SemanticsVersion != customerHealthStabilityPolicyVersion {
		if err := m.saveCustomerHealthSourceCursorLocked(dayStart, dayStart); err != nil {
			return 0, 0, err
		}
		return dayStart, dayStart, nil
	}
	coveredThrough = state.ThroughTs
	// A pre-TTFT cursor, a cursor with an empty TTFT watermark, or any legacy
	// capacity row in this day invalidates TTFT coverage. Rewind the same
	// source lane so the historical rows are replaced from logs.
	var legacyTTFTRowsInProof int64
	legacyProofEnd := min(target, state.TTFTCoverageThroughTs)
	if legacyProofEnd < dayStart {
		legacyProofEnd = dayStart
	}
	if err := m.storeDB.Model(&CapacityUserMinuteSample{}).
		Where("bucket_ts >= ? AND bucket_ts < ? AND COALESCE(ttft_semantics_version,0) <> ?", dayStart, legacyProofEnd, ttftCoverageSemanticsVersion).
		Count(&legacyTTFTRowsInProof).Error; err != nil {
		return 0, 0, err
	}
	ttftNeedsReplay := state.TTFTSemanticsVersion != ttftCoverageSemanticsVersion ||
		state.TTFTCoverageFromTs != dayStart || state.TTFTCoverageThroughTs < dayStart ||
		legacyTTFTRowsInProof > 0
	if ttftNeedsReplay {
		state.TTFTSemanticsVersion = ttftCoverageSemanticsVersion
		state.TTFTCoverageFromTs = dayStart
		state.TTFTCoverageThroughTs = dayStart
		state.UpdatedAt = time.Now().Unix()
		coveredThrough = dayStart
		if err := m.runLocalWrite(context.Background(), localWriteNormal, func(tx *gorm.DB) error {
			if err := tx.Model(&CustomerHealthSourceCursor{}).Where("id = ?", 1).Updates(map[string]any{
				"ttft_semantics_version":   ttftCoverageSemanticsVersion,
				"ttft_coverage_from_ts":    dayStart,
				"ttft_coverage_through_ts": dayStart,
				"read_next_ts":             0,
				"read_target_ts":           0,
				"updated_at":               state.UpdatedAt,
			}).Error; err != nil {
				return err
			}
			return m.persistCustomerHealthDayCoverageTx(tx, state)
		}); err != nil {
			return 0, 0, err
		}
	} else if state.TTFTCoverageThroughTs < coveredThrough {
		// A partially replayed FRT prefix is still valid.  Resume from its own
		// durable through_ts (with the normal small overlap), not from midnight
		// on every retry/restart merely because request facts are further ahead.
		coveredThrough = state.TTFTCoverageThroughTs
	}
	if coveredThrough > target {
		// 防系统时钟短暂回拨；不能把已持久化的可信水位写小。
		coveredThrough = target
	}
	cursor = coveredThrough - customerHealthSourceReplaySeconds
	if cursor < dayStart {
		cursor = dayStart
	}
	// Resume a partially completed read cycle, including its replay prefix.
	// Coverage can remain unchanged while those replay minutes are committed;
	// deriving the retry from coverage-20m would repeat the same prefix forever
	// when short source epochs cannot finish the whole overlap in one attempt.
	// Once a cycle is complete and its target has moved, start a fresh tail
	// replay so late source rows continue to be picked up normally.
	if !ttftNeedsReplay && state.ReadTargetTs >= dayStart && state.ReadTargetTs <= dayStart+86400 &&
		state.ReadNextTs >= dayStart && state.ReadNextTs <= coveredThrough &&
		state.ReadNextTs <= state.ReadTargetTs &&
		(state.ReadNextTs < state.ReadTargetTs || state.ReadTargetTs >= target) {
		cursor = state.ReadNextTs
	}
	return cursor, coveredThrough, nil
}

// finishPreviousCustomerHealthDay closes a previous-day cursor before a
// process that starts after midnight replaces it with the new day's cursor.
// Without this startup path, a restart between 00:00 and the normal two-minute
// finalization point could permanently lose the previous day's tail.
func (m *Monitor) finishPreviousCustomerHealthDay(ctx context.Context, currentDay int64) error {
	return m.finishPreviousCustomerHealthDayWith(ctx, currentDay, m.sampleCustomerHealthRangeLow)
}

func (m *Monitor) finishPreviousCustomerHealthDayWith(ctx context.Context, currentDay int64,
	sample func(context.Context, int64, int64) (int, error)) error {
	if currentDay <= 0 {
		return nil
	}
	var state CustomerHealthSourceCursor
	tx := m.storeDB.Where("id = ?", 1).Limit(1).Find(&state)
	if tx.Error != nil || tx.RowsAffected == 0 || state.DayTs != currentDay-24*3600 {
		return tx.Error
	}
	settleAt := time.Unix(currentDay, 0).Add(customerHealthSourceFinalizeDelay)
	if wait := time.Until(settleAt); wait > 0 {
		if !waitSourceLifecycle(ctx, wait) {
			return ctx.Err()
		}
	}
	dayStart := currentDay - 24*3600
	cursor, _, err := m.loadCustomerHealthSourceCursor(dayStart, currentDay)
	if err != nil {
		return err
	}
	for cursor < currentDay {
		_, to, err := m.sampleCustomerHealthSourcePrefix(ctx, cursor, currentDay, sample)
		if err != nil {
			return err
		}
		if err := m.saveCustomerHealthSourceReadCursor(dayStart, to, currentDay); err != nil {
			return err
		}
		cursor = to
	}
	return nil
}

// customerHealthCollectionStatus reports the *proven* local coverage for the
// customer-maintenance report.  A sampler heartbeat only says that one recent
// query succeeded; it cannot prove that every minute from midnight through
// the report target was sampled.  The customer-health cursor is advanced only
// after each contiguous slice has been written, so it is the source of truth
// for both the standard source worker and the logchain-only lane.
//
// targetTs is passed by the caller (rather than calculated again here) so the
// readiness decision and the query window use the same instant. Ready only
// means caught up to target; MetricsAvailable separately certifies a nonempty
// continuous prefix. Falling behind by a minute never erases that prefix.
func (m *Monitor) customerHealthCollectionStatus(dayStart, targetTs int64) CustomerHealthCollectionStatus {
	return m.customerHealthCollectionStatusWithContext(context.Background(), dayStart, targetTs)
}

// customerHealthCollectionStatusWithContext is used by the page read path so
// a locked local SQLite reader cannot outlive the request. Background status
// callers keep the compatibility wrapper above; page queries get the same
// bounded budget as the rest of the local report.
func (m *Monitor) customerHealthCollectionStatusWithContext(ctx context.Context, dayStart, targetTs int64) CustomerHealthCollectionStatus {
	if m.cfg.LocalSnapshotOnly {
		return m.customerHealthSnapshotStatus(ctx, targetTs)
	}
	status := m.customerHealthLiveCollectionStatus(ctx, dayStart, targetTs)
	if m.cfg.CustomerHealthSourceShortWindow {
		status.Mode = "short_window_trial"
		if sampled := m.customerHealthTrialSample.Load(); sampled != nil && sampled.FromTs >= dayStart {
			status.SampleFromTs, status.SampleThroughTs = sampled.FromTs, sampled.ThroughTs
		}
		if status.State == "initial_backfill" {
			status.State = "coverage_gap"
		}
		status.Note = "短窗试验仅采样最近已定稿分钟；报表按常规采集已证明的连续覆盖统计。"
		if status.LastFailureAt > status.LastSuccessAt {
			status.Note += "最近一次试验采样失败。"
		}
	}
	return status
}

func (m *Monitor) customerHealthSnapshotStatus(ctx context.Context, targetTs int64) CustomerHealthCollectionStatus {
	status := CustomerHealthCollectionStatus{Mode: "local_snapshot"}
	status.State, status.Note = "source_unavailable", "本地事实库不可用，无法验证快照覆盖"
	if m.storeDB == nil {
		return status
	}
	qctx, cancel := context.WithTimeout(ctx, customerHealthQueryTimeout)
	defer cancel()
	proof, err := customerHealthSnapshotDayCoverage(m.storeDB.WithContext(qctx), 0, customerHealthDayStart(targetTs-1))
	if err != nil {
		status.Note = "本地覆盖证明读取失败，快照指标暂不可用"
		return status
	}
	if proof.DayTs == 0 {
		status.State, status.Note = "coverage_gap", "快照没有从自然日零点开始的连续覆盖证明，指标和金额暂不可用"
		return status
	}
	status.FromTs = proof.DayTs
	status.TargetTs = min(targetTs, proof.DayTs+86400)
	status.ThroughTs = min(proof.ThroughTs, status.TargetTs)
	status.LastSuccessAt = proof.UpdatedAt
	status.MetricsAvailable, status.CoverageComplete = true, true
	status.Ready = status.ThroughTs == status.TargetTs
	status.State, status.Note = "snapshot", "仅展示快照已连续覆盖的数据"
	return status
}

func (m *Monitor) customerHealthLiveCollectionStatus(ctx context.Context, dayStart, targetTs int64) CustomerHealthCollectionStatus {
	status := CustomerHealthCollectionStatus{TargetTs: targetTs}
	if m.cfg.CustomerHealthSourceEnabled {
		status.Mode, status.Enabled = "logchain_only", true
		status.Running = m.customerHealthSourceRunning.Load()
		status.LastSuccessAt = m.customerHealthSourceLastSuccess.Load()
		status.LastFailureAt = m.customerHealthSourceLastFailure.Load()
	} else if m.cfg.sourceWorkerIsEnabled() && m.cfg.CapacityEnabled {
		status.Mode, status.Enabled = "source_worker", true
		status.Running = m.sourceWorkerRunning.Load()
		status.LastSuccessAt = m.LastSampleRun()
		status.LastFailureAt = m.sourceLastFailureAt.Load()
	} else {
		status.Mode, status.State = "disabled", "source_unavailable"
		status.Note = "客户维护本地采集未开启，指标暂不可用"
		return status
	}
	// Both lanes use the durable certificate. In-memory watermarks can be
	// empty just after restart, or be reset by an independent FRT replay. A
	// recent heartbeat and sparse fact rows cannot replace this proof.
	status.FromTs = dayStart
	var cursor CustomerHealthSourceCursor
	if m.storeDB == nil {
		status.State, status.Note = "source_unavailable", "本地事实库不可用，无法验证指标覆盖"
		return status
	}
	qctx, cancel := context.WithTimeout(ctx, customerHealthQueryTimeout)
	defer cancel()
	tx := m.storeDB.WithContext(qctx).Where("id = ?", 1).Limit(1).Find(&cursor)
	switch {
	case tx.Error != nil:
		status.State, status.Note = "source_unavailable", "本地覆盖证明读取失败，指标暂不可用"
		return status
	case tx.RowsAffected == 0 || cursor.DayTs < dayStart:
		status.State, status.Note = "initial_backfill", "今日首次回算中，尚未建立从 00:00 起的连续覆盖"
		if status.LastFailureAt > status.LastSuccessAt {
			status.State, status.Note = "source_unavailable", "来源采集失败，尚无今日连续数据可展示"
		}
		return status
	case cursor.SemanticsVersion != customerHealthStabilityPolicyVersion:
		status.State, status.Note = "policy_backfill", "统计口径正在更新，旧口径覆盖证明不能用于当前指标"
		return status
	case cursor.DayTs != dayStart || cursor.ThroughTs < dayStart || cursor.ThroughTs > dayStart+24*3600:
		status.State, status.Note = "coverage_gap", "今日连续覆盖存在缺口，指标暂不可用"
		return status
	}
	status.ThroughTs = min(cursor.ThroughTs, targetTs)
	status.LastSuccessAt = max(status.LastSuccessAt, cursor.UpdatedAt)
	if status.ThroughTs <= dayStart {
		// Midnight is an empty interval, not an observed collection watermark.
		status.ThroughTs = 0
		status.State, status.Note = "initial_backfill", "今日首次回算中，尚无已确认的完整分钟"
		if status.LastFailureAt > status.LastSuccessAt {
			status.State, status.Note = "source_unavailable", "来源采集失败，尚无今日连续数据可展示"
		}
		return status
	}
	status.MetricsAvailable, status.CoverageComplete = true, true
	status.Ready = status.ThroughTs >= targetTs
	status.State = "syncing"
	status.Note = "截至 " + time.Unix(status.ThroughTs, 0).In(cstLocation).Format("15:04") +
		"（CST），尾部同步中；仅统计今日 00:00 起已连续覆盖的数据"
	if status.Ready {
		status.State = "ready"
		status.Note += "（已追平定稿目标）"
	}
	if status.LastFailureAt > status.LastSuccessAt {
		status.State = "source_failed"
		status.Note = "采集失败；截至 " + time.Unix(status.ThroughTs, 0).In(cstLocation).Format("15:04") +
			"（CST），仅展示今日 00:00 起已确认的连续数据，不代表实时完整数据"
	} else if !status.Running {
		status.State = "source_paused"
		status.Note = "采集器已暂停；截至 " + time.Unix(status.ThroughTs, 0).In(cstLocation).Format("15:04") +
			"（CST），仅展示今日 00:00 起已确认的连续数据，不代表实时完整数据"
	}
	return status
}

// backfillCustomerHealthPolicyToday 是普通完整来源 worker 的低优先级连续
// 客户维护 lane。普通 worker 的实时采样只覆盖短尾窗；如果这里只在 epoch
// 启动时回算一次，启动后新封口的分钟不会推进 CustomerHealthSourceCursor，
// 客户维护会永远停在启动时的 through_ts。每轮完成当天连续回算后等待一个
// 采样周期，再从持久化水位回放最近窗口并继续推进；source epoch 取消时随之
// 退出，下一次 lease/epoch 会从 durable cursor 无缝续跑。
func (m *Monitor) backfillCustomerHealthPolicyToday(ctx context.Context) {
	for {
		// 午夜时 durable cursor 仍指向上一个 CST 自然日。先等待两分钟延迟
		// 封口，再让下一轮切换到今天；否则 00:00 附近重启或慢轮询可能让
		// 上一个自然日最后几分钟永久没有覆盖证明。
		currentDay, _ := customerHealthSourceRange(time.Now())
		if err := m.finishPreviousCustomerHealthDay(ctx, currentDay); err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return
			}
			slog.Warn("客户维护上一自然日封口未完成，将在当前来源周期重试",
				"retry_in", customerHealthPolicyBackfillRetryDelay, "err", err)
			timer := time.NewTimer(customerHealthPolicyBackfillRetryDelay)
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				return
			case <-timer.C:
			}
			continue
		}
		started := time.Now()
		err := m.backfillCustomerHealthPolicyTodayWith(ctx, started, m.sampleCustomerHealthRangeLow)
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return
		}
		wait := sourceCadenceDelay(started, time.Now(), m.customerHealthSourcePollEvery())
		if err != nil {
			// 查询失败时保留现有连续水位，并使用较慢的重试节奏；成功
			// 追平后只需按正常采样周期重读最近窗口接住迟到日志。
			slog.Warn("客户维护新责任方口径回算未完成，将在当前来源周期重试",
				"retry_in", customerHealthPolicyBackfillRetryDelay, "err", err)
			wait = customerHealthPolicyBackfillRetryDelay
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		case <-timer.C:
		}
	}
}

func (m *Monitor) backfillCustomerHealthPolicyTodayWith(ctx context.Context, now time.Time,
	sample metricRangeSampler) error {
	dayStart, target := customerHealthSourceRange(now)
	m.customerHealthSourceTarget.Store(target)
	cursor, coveredThrough, err := m.loadCustomerHealthSourceCursor(dayStart, target)
	if err != nil {
		return err
	}
	m.resetCustomerHealthSourceWatermark(dayStart, coveredThrough)
	for cursor < target {
		_, to, err := m.sampleCustomerHealthSourcePrefix(ctx, cursor, target, sample)
		if err != nil {
			return err
		}
		if err := m.saveCustomerHealthSourceReadCursor(dayStart, to, target); err != nil {
			return err
		}
		if to > coveredThrough {
			coveredThrough = to
			m.publishCustomerHealthSourceThrough(dayStart, coveredThrough)
		}
		cursor = to
	}
	return nil
}

// startCustomerHealthSource 只会由 logchain-only source epoch 启动。
//
// 水位只在连续区间成功后向右推进。查询失败保留原水位重试；页面因此可以明确
// 区分“已证明覆盖到几点”和“采集仍在追赶”，不会把缺口悄悄补成零。
func (m *Monitor) startCustomerHealthSource(ctx context.Context) {
	if !m.cfg.CustomerHealthSourceEnabled || m.prodDB == nil {
		return
	}
	if m.cfg.CustomerHealthSourceShortWindow {
		m.runCustomerHealthRecentSource(ctx, time.Now, m.sampleCustomerHealthRangeLow, waitSourceLifecycle)
		return
	}
	m.runCustomerHealthSource(ctx, time.Now, m.sampleCustomerHealthRangeLow, waitSourceLifecycle)
}

// A short local sampling trial only observes recent closed minutes. A cold or
// stale snapshot can still collect observations without certifying the gap
// between the saved day prefix and those observations.
func (m *Monitor) runCustomerHealthRecentSource(ctx context.Context, now func() time.Time,
	sample metricRangeSampler, wait func(context.Context, time.Duration) bool) {
	m.customerHealthSourceRunning.Store(true)
	defer m.customerHealthSourceRunning.Store(false)
	for ctx.Err() == nil {
		started := now()
		err := m.sampleRecentCustomerHealthSource(ctx, started, sample)
		if ctx.Err() != nil {
			return
		}
		interval := m.customerHealthSourcePollEvery()
		if err != nil {
			m.customerHealthSourceLastFailure.Store(now().Unix())
			slog.Warn("客户维护近期只读采集失败", "err", err)
			interval = max(interval, customerHealthPolicyBackfillRetryDelay)
		}
		if !wait(ctx, sourceCadenceDelay(started, now(), interval)) {
			return
		}
	}
}

func (m *Monitor) sampleRecentCustomerHealthSource(ctx context.Context, now time.Time, sample metricRangeSampler) error {
	day, target := customerHealthSourceRange(now)
	m.customerHealthSourceTarget.Store(target)
	from := max(day, target-sourceAggregateSliceSec)
	if from >= target {
		return nil
	}
	if _, err := sample(ctx, from, target); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// This read skips part of the regular late-arrival replay. Record the exact
	// observed window and leave the durable day proof and retry checkpoint alone.
	m.customerHealthTrialSample.Store(&customerHealthSampleWindow{FromTs: from, ThroughTs: target})
	m.customerHealthSourceLastSuccess.Store(now.Unix())
	return nil
}

func (m *Monitor) runCustomerHealthSource(ctx context.Context, now func() time.Time,
	sample func(context.Context, int64, int64) (int, error), wait func(context.Context, time.Duration) bool) {
	m.customerHealthSourceRunning.Store(true)
	defer m.customerHealthSourceRunning.Store(false)

	var dayStart, target, cursor, coveredThrough int64
	for {
		if ctx.Err() != nil {
			return
		}
		dayStart, target = customerHealthSourceRange(now())
		var err error
		cursor, coveredThrough, err = m.loadCustomerHealthSourceCursor(dayStart, target)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		m.customerHealthSourceLastFailure.Store(now().Unix())
		slog.Warn("客户维护采集初始化未完成(保留跨日水位重试)", "day_start", dayStart, "err", err)
		if !wait(ctx, 15*time.Second) {
			return
		}
	}
	m.resetCustomerHealthSourceWatermark(dayStart, coveredThrough)
	m.customerHealthSourceTarget.Store(target)
	cycleStarted := now()
	foregroundTurns := 0

	for {
		if err := ctx.Err(); err != nil {
			return
		}
		iterationNow := now()
		currentDay, currentTarget := customerHealthSourceRange(iterationNow)
		if currentDay > dayStart {
			if err := m.saveCustomerHealthSourceCursor(currentDay, currentDay); err != nil {
				m.customerHealthSourceLastFailure.Store(now().Unix())
				slog.Warn("切换客户维护独立采集自然日失败", "day_start", currentDay, "err", err)
				if !wait(ctx, 15*time.Second) {
					return
				}
				continue
			}
			dayStart, target = currentDay, currentTarget
			cursor, coveredThrough = dayStart, dayStart
			m.resetCustomerHealthSourceWatermark(dayStart, dayStart)
			m.customerHealthSourceTarget.Store(target)
			foregroundTurns = 0
		} else if currentDay != dayStart {
			// A clock rollback cannot replace the durable cursor with an older day.
			if !wait(ctx, m.customerHealthSourcePollEvery()) {
				return
			}
			continue
		} else {
			target = currentTarget
		}
		m.customerHealthSourceTarget.Store(target)
		if cursor >= target && iterationNow.Sub(cycleStarted) >= m.customerHealthSourcePollEvery() {
			// A long historical backlog must not suppress the current-day late
			// arrival replay for days. Resume an in-flight prefix before starting
			// another replay, so a slow source still makes forward progress.
			cycleStarted = iterationNow
			cursor = max(dayStart, coveredThrough-customerHealthSourceReplaySeconds)
			if cursor < target {
				continue
			}
		}

		// Historical gaps retain independent durable proofs. Reserve one turn
		// in four while today's prefix catches up, so neither day can starve
		// the other during an outage, a restart, or a large previous-day gap.
		if foregroundTurns >= 3 && cursor < target {
			foregroundTurns = 0
			if _, err := m.runCustomerHealthHistoryTurnWith(ctx, iterationNow, sample); err != nil && ctx.Err() == nil {
				slog.Warn("客户维护历史日回放失败(保留水位重试)", "err", err)
			}
			continue
		}

		if cursor >= target {
			m.customerHealthSourceLastSuccess.Store(now().Unix())
			// Today's closed minutes always have priority.  Once caught up,
			// process at most one historical hour, then recheck the moving today
			// target before taking another historical slice.
			worked, historyErr := m.runCustomerHealthHistoryTurnWith(ctx, now(), sample)
			if historyErr != nil {
				if ctx.Err() != nil {
					return
				}
				slog.Warn("客户维护历史日回放失败(保留水位重试)", "err", historyErr)
				if !wait(ctx, 15*time.Second) {
					return
				}
				continue
			}
			if worked {
				if !wait(ctx, 2*time.Second) {
					return
				}
				continue
			}
			if !wait(ctx, sourceCadenceDelay(cycleStarted, now(), m.customerHealthSourcePollEvery())) {
				return
			}
			cycleStarted = now()
			// 重放最近窗口以接住迟到日志；覆盖水位不会因此倒退。
			cursor = coveredThrough - customerHealthSourceReplaySeconds
			if cursor < dayStart {
				cursor = dayStart
			}
			continue
		}

		sliceFrom := cursor
		foregroundTurns++
		rows, to, err := m.sampleCustomerHealthSourcePrefix(ctx, sliceFrom, target, sample)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			m.customerHealthSourceLastFailure.Store(now().Unix())
			slog.Warn("客户维护独立只读采集失败(保留水位重试)",
				"from", sliceFrom, "to", to, "err", err)
			if !wait(ctx, 15*time.Second) {
				return
			}
			continue
		}

		// Commit read progress even inside the already covered replay tail.
		// Both proofs and the retry checkpoint share one local transaction.
		if err := m.saveCustomerHealthSourceReadCursor(dayStart, to, target); err != nil {
			m.customerHealthSourceLastFailure.Store(now().Unix())
			slog.Warn("客户维护独立采集水位持久化失败(保留旧水位重试)",
				"from", sliceFrom, "to", to, "err", err)
			if !wait(ctx, 15*time.Second) {
				return
			}
			continue
		}
		if to > coveredThrough {
			coveredThrough = to
			m.publishCustomerHealthSourceThrough(dayStart, coveredThrough)
		}
		cursor = to
		m.customerHealthSourceLastSuccess.Store(now().Unix())
		slog.Info("客户维护独立只读采集完成分片", "from", sliceFrom, "to", to, "rows", rows)
	}
}
