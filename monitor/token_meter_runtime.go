package monitor

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"gorm.io/gorm"
)

type tokenMeterLifecycle struct {
	mu          sync.Mutex
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	scanRound   atomic.Uint64
	backupPhase atomic.Int32
	pressureDue atomic.Bool
	timings     map[string]tokenMeterTaskTiming
	nextPages   map[string]int
	pauseUntil  map[string]time.Time
	expiry      [2]tokenExpiryKey
	flow        tokenMeterFlow
}

func (m *Monitor) startTokenMeterLocal(parent context.Context) {
	if m.tokenMeterStore() == nil || m.cfg.LocalSnapshotOnly || m.cfg.LogChainOnDemandOnly {
		return
	}
	l := &m.tokenMeterLifecycle
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cancel != nil || m.shuttingDown.Load() {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	l.cancel = cancel
	task := func(name string, pace tokenMeterPace, run func(context.Context, time.Time) (int, error)) {
		l.wg.Add(1)
		m.goGuarded(name, func() {
			defer l.wg.Done()
			delay := pace.base
			for ctx.Err() == nil {
				if m.tokenMeterMigrating.Load() {
					// Tables are being copied into the metering store.
					if !waitSourceLifecycle(ctx, pace.base) {
						return
					}
					continue
				}
				now := time.Now()
				work, stop := context.WithTimeout(ctx, min(pace.base, 25*time.Second))
				var err error
				var rows int
				m.runGuarded(name, func() {
					defer stop()
					rows, err = run(work, now)
				})
				if err != nil && ctx.Err() == nil {
					slog.Warn("Token metering local worker yielded", "worker", name, "class", localWriteFailureType(err), "interval_seconds", int(pace.base.Seconds()))
				}
				delay = pace.next(delay, rows, err)
				wait := delay
				if err == nil && (name == "token_meter_assessment" && rows > 0 || name == "token_meter_cleanup") {
					wait = max(250*time.Millisecond, delay-time.Since(now))
				}
				if !waitSourceLifecycle(ctx, wait) {
					return
				}
			}
		})
	}
	if m.tokenMeterMigrating.Load() || m.tokenMeterLegacyCleanupPending() {
		l.wg.Add(1)
		m.goGuarded("token_meter_store_migration", func() {
			defer l.wg.Done()
			if m.tokenMeterMigrating.Load() {
				m.runTokenMeterStoreMigration(ctx)
				return
			}
			m.runTokenMeterLegacyCleanup(ctx)
		})
	}
	task("token_meter_cleanup", fixedTokenMeterPace(15*time.Minute), withoutTokenMeterRows(m.cleanupTokenMeter))
	if !m.cfg.TokenMeterEnabled {
		task("token_meter_delivery", fixedTokenMeterPace(15*time.Minute), withoutTokenMeterRows(m.runTokenMeterDelivery))
		return
	}
	task("token_meter_assessment", tokenMeterAssessmentPace, m.tokenMeterAssessmentRound)
	task("token_meter_delivery", fixedTokenMeterPace(15*time.Second), withoutTokenMeterRows(m.runTokenMeterDelivery))
}

// tokenMeterPace spaces local metering rounds. A round with due rows keeps
// the base interval. An empty round or a failed one waits longer, doubling up
// to its limit, so an idle or contended store is not polled with writes
// every few seconds. The first productive round restores the base interval.
type tokenMeterPace struct {
	base, idle, failure time.Duration
}

var tokenMeterAssessmentPace = tokenMeterPace{base: 5 * time.Second, idle: 30 * time.Second, failure: time.Minute}

func fixedTokenMeterPace(d time.Duration) tokenMeterPace {
	return tokenMeterPace{base: d, idle: d, failure: d}
}

func (p tokenMeterPace) next(prev time.Duration, rows int, err error) time.Duration {
	limit := p.idle
	switch {
	case err != nil:
		limit = p.failure
	case rows > 0:
		return p.base
	}
	return min(limit, max(p.base, 2*prev))
}

func withoutTokenMeterRows(run func(context.Context, time.Time) error) func(context.Context, time.Time) (int, error) {
	return func(ctx context.Context, now time.Time) (int, error) { return 0, run(ctx, now) }
}

// Target a short writer turn, including checkpoint cost. Never grow faster
// than four rows per successful full transaction. Keep all FIFO shares.
func (m *Monitor) tokenAssessmentLimit() int {
	top := 32
	if m.tokenMeterLifecycle.backupPhase.Load() != 0 {
		top = 8
	}
	last := m.tokenMeterLastTiming("assess")
	if last == nil || last.PageLimit == 0 {
		return top
	}
	work := last.BodyUS + last.FinishUS
	switch {
	case last.Failure != "" || work > 250000 || last.QueueUS > 200000:
		return min(top, max(4, last.PageLimit/2))
	case last.PageLimit == 4 && work <= 160000 && last.QueueUS < 25000:
		// The cost of compiling the two guarded updates and syncing the
		// journal is largely fixed. Do not stick to four rows after a single
		// transient storage stall. The usual backoff still applies at eight.
		return min(top, 8)
	case work > 100000 || last.QueueUS > 50000:
		return min(top, last.PageLimit)
	default:
		return min(top, last.PageLimit+4)
	}
}

func (m *Monitor) runTokenMeterAssessmentRound(ctx context.Context, now time.Time) error {
	_, err := m.tokenMeterAssessmentRound(ctx, now)
	return err
}

// Keep the production deadline and reduce the batch after contention. Reuse
// the same clock and due timestamp for all independent commits in a round.
func (m *Monitor) tokenMeterAssessmentRound(ctx context.Context, now time.Time) (int, error) {
	end := time.Now().Add(4250 * time.Millisecond)
	next := func(i int) int {
		if i > 0 {
			last := m.tokenMeterLastTiming("assess")
			if last == nil || i >= 8 && last.QueueUS > 100000 || i >= 16 && (m.tokenMeterLifecycle.backupPhase.Load() != 0 || last.QueueUS > 50000 || last.BodyUS+last.FinishUS > 200000) {
				return 0
			}
			cost := max(last.AssessBatchUS, last.WriteUS+last.ComputeUS+last.DueReadUS)
			if time.Until(end) < max(150*time.Millisecond, 2*time.Duration(cost)*time.Microsecond) {
				return 0
			}
		}
		return m.tokenAssessmentLimit()
	}
	return runMeterAssessmentBatches(ctx, now, 32, next, m.assessTokenMeterLimit)
}

func runMeterAssessmentBatches(c context.Context, now time.Time, rounds int, next func(int) int, assess func(context.Context, time.Time, int) (int, error)) (int, error) {
	total := 0
	deadline, bounded := c.Deadline()
	for i := 0; i < rounds; i++ {
		if err := c.Err(); err != nil {
			return total, err
		}
		take := next(i)
		if take <= 0 {
			break
		}
		started := time.Now()
		n, err := assess(c, now, take)
		if err != nil {
			return total, err
		}
		total += n
		if n < take {
			break
		}
		if bounded {
			spent := time.Since(started)
			if time.Until(deadline) < spent+spent/4 {
				break
			}
		}
	}
	return total, nil
}

func (m *Monitor) cancelTokenMeterLocal() {
	l := &m.tokenMeterLifecycle
	l.mu.Lock()
	if l.cancel != nil {
		l.cancel()
	}
	l.mu.Unlock()
}

func (m *Monitor) stopTokenMeterLocal() {
	m.cancelTokenMeterLocal()
	m.tokenMeterLifecycle.wg.Wait()
}

func (m *Monitor) runTokenMeterSource(ctx context.Context) {
	for ctx.Err() == nil {
		start := time.Now()
		m.runTokenMeterSourceRound(ctx, start)
		interval := m.tokenSourceInterval(start)
		if !waitSourceLifecycle(ctx, max(0, interval-time.Since(start))) {
			return
		}
	}
}

func (m *Monitor) runTokenMeterSourceRound(ctx context.Context, now time.Time) {
	if !m.cfg.TokenMeterEnabled || m.cfg.LocalSnapshotOnly || m.cfg.LogChainOnDemandOnly || m.tokenMeterMigrating.Load() {
		return
	}
	work, stop := context.WithTimeout(ctx, backgroundSourceLowWaitTimeout+5*time.Second)
	defer stop()
	limit := m.cfg.TokenMeterPageSize
	if limit <= 0 || limit > tokenMeterPageLimit {
		limit = tokenMeterPageLimit
	}
	m.tokenSourceSlots(work, now, limit)
}

func (m *Monitor) tokenSourceSlots(work context.Context, now time.Time, limit int) {
	// A delayed live cursor must still finish every page. While it is
	// catching up, spend the spare read on a provisional tail, and rotate
	// the other slots so a long gate wait never starves the same cursor.
	start := m.tokenMeterLifecycle.scanRound.Add(1) - 1
	order, err := m.tokenSourceOrder(work, now, start)
	if err != nil {
		slog.Warn("Token metering cursor lookup", "class", localWriteFailureType(err))
		return
	}
	catchup, reclaimedTask := "", ""
	lastLane := order[len(order)-1]
	var maxLag int64
	// A smaller replay can succeed before the rest of an interrupted
	// pressure pass is reclaimed. Resume once per source turn, under the
	// same budget, without needing another rejected page to make progress.
	cleaned, err := m.resumeTokenPressure(work, now)
	if err != nil {
		slog.Warn("Token capacity check failed", "class", localWriteFailureType(err))
		return
	}
	for i := range 4 {
		task := catchup
		// Only after all independent cursors have had their first turn.
		// Re-read a blocked page from the unchanged committed key if we
		// reclaimed space. No extra query or transaction budget.
		if reclaimedTask != "" {
			task = reclaimedTask
		}
		if i < len(order) {
			task = order[i]
		}
		if reclaimedTask == "" && m.tokenGapTurn(len(order), start, i, task) && m.runTokenGapSlot(work, now, limit) {
			continue
		}
		if task == "" || work.Err() != nil {
			return
		}
		pageSize, err := m.tokenAdmitPage(work, task, limit, now)
		if err != nil {
			m.recordTokenMeterTiming(task, tokenMeterTaskTiming{Failure: "local_capacity_read", FailureType: localWriteFailureType(err)})
			return
		}
		if pageSize == 0 {
			continue
		}
		progress, err := m.scanTokenSourceStep(work, task, now, pageSize)
		measured := m.tokenMeterLastTiming(task)
		if err != nil {
			if work.Err() == nil {
				slog.Warn("Token metering scan yielded", "task", task, "timing", measured)
			}
			if errors.Is(err, errTokenMeterCapacity) && measured != nil && measured.FailureType == "capacity" {
				// Only the normal retention operation can reclaim space. A
				// failed page stays fenced at its previous committed key.
				m.tokenPauseLane(task, now)
				if i == 3 {
					m.tokenMeterLifecycle.pressureDue.Store(true)
					return
				}
				if cleaned {
					continue
				}
				cleaned = true
				freed, expireErr := m.expireTokenMeterBatch(work, now.Unix()-tokenMeterObservationRetention, true)
				if expireErr != nil {
					return
				}
				if freed >= 50 && task != "repair" && reclaimedTask == "" {
					reclaimedTask = task
				}
				continue
			}
			if measured != nil && tokenTransientRead(measured.Failure) {
				m.tokenPauseLane(task, now)
				// Do not repeatedly open sockets against a saturated pool.
				// A connection released by another reader can be reused.
				if measured.Failure == "source_connection_timeout" && m.prodDB.Stats().Idle == 0 {
					return
				}
				continue
			}
			return
		}
		more := progress.more()
		if task == "recent" && i < 3 && !progress.pendingPage && progress.behind {
			// A saved page just closed. Do not pin another old range
			// before reconsidering the latest minute under the same fence.
			more, err = m.tokenRecentNeeded(work, now)
			if err != nil {
				slog.Warn("Token metering tail lookup", "class", localWriteFailureType(err))
				return
			}
		}
		if task == "recent" && !more && i == 2 && len(order) == 4 {
			// A third supplemental page may be unnecessary. Return its
			// admission to the original lane instead of reclaiming a closed tail.
			order[3] = lastLane
		}
		if task == "recent" && more && i == 0 && len(order) == 4 {
			// Always give an older cursor the second slot. Borrow at
			// most two additional slots for a tail that is still behind.
			order[3] = "recent"
			if measured != nil && measured.LagSeconds >= 60 {
				order[2] = "recent"
			}
		}
		if i < len(order) && more && task != "repair" && measured != nil && (catchup == "" || measured.LagSeconds > maxLag) {
			catchup, maxLag = task, measured.LagSeconds
		}
	}
}

var errTokenMeterCapacity = errors.New("token observation capacity reached")

// Historical default only. Size changes require explicit deployment approval.
// The main-store reserve has precedence over this row budget.
const tokenMeterDefaultObservationLimit = 1600000

// The reserve protects the main store and, when separate, the metering file.
func (m *Monitor) tokenMeterDiskRoom() error {
	dirs := []string{filepath.Dir(m.cfg.StorePath)}
	if m.tokenMeterDB != nil && strings.TrimSpace(m.cfg.TokenMeterStorePath) != "" {
		if dir := filepath.Dir(m.cfg.TokenMeterStorePath); dir != dirs[0] {
			dirs = append(dirs, dir)
		}
	}
	for _, dir := range dirs {
		var fs syscall.Statfs_t
		if err := syscall.Statfs(dir, &fs); err != nil {
			return err
		}
		if fs.Bavail*uint64(fs.Bsize) < (8<<30)+(256<<20) {
			return errTokenMeterCapacity
		}
	}
	return nil
}

func tokenMeterAmount(key string, fallback float64) float64 {
	value := envFloat(key, fallback)
	if value > 0 && value <= 1000000 {
		return value
	}
	return fallback
}

func (m *Monitor) tokenHeadroom(tx *gorm.DB) (int64, error) {
	capacity := m.cfg.TokenMeterMaxObservations
	if capacity <= 0 {
		capacity = tokenMeterDefaultObservationLimit
	}
	var count int64
	if err := tx.Raw("SELECT COALESCE(SUM(n),0) FROM token_meter_health_counts").Scan(&count).Error; err != nil {
		return 0, err
	}
	return int64(capacity) - count, nil
}

func (m *Monitor) tokenMeterCapacity(tx *gorm.DB, epoch string, facts []TokenMeterObservation, known ...int) error {
	if len(known) > 0 && known[0] == len(facts) {
		return nil
	}
	free, err := m.tokenHeadroom(tx)
	if err != nil || free >= int64(len(facts)) {
		return err
	}
	// Standalone admission probes may not have the matched page yet.
	var existing int64
	if len(known) > 0 {
		existing = int64(known[0])
	} else {
		ids := make([]int64, 0, len(facts))
		for _, f := range facts {
			ids = append(ids, f.LogID)
		}
		if err := tx.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id IN ?", epoch, ids).Count(&existing).Error; err != nil {
			return err
		}
	}
	if int64(len(facts))-existing > max(0, free) {
		return errTokenMeterCapacity
	}
	return nil
}

const tokenMeterObservationRetention = int64(7 * 86400)

func (m *Monitor) cleanupTokenMeter(ctx context.Context, now time.Time) error {
	// Any retained finding contains its own usage, price, entry and reference
	// projection. Expiration of normal observations never erases that proof.
	t := now.Unix()
	tables := []struct {
		sql string
		cut int64
	}{
		{"DELETE FROM token_meter_findings WHERE rowid IN (SELECT rowid FROM token_meter_findings WHERE occurred_at<? ORDER BY occurred_at LIMIT 500)", t - 90*86400},
		{"DELETE FROM token_meter_references WHERE rowid IN (SELECT rowid FROM token_meter_references WHERE expires_at<? ORDER BY expires_at LIMIT 500)", t},
		{"DELETE FROM token_meter_states WHERE rowid IN (SELECT rowid FROM token_meter_states WHERE task GLOB 'peer/*' AND window_to<? LIMIT 500)", t - 7*86400},
		{"DELETE FROM token_meter_notices WHERE rowid IN (SELECT rowid FROM token_meter_notices WHERE expires_at<? AND status<>'sending' ORDER BY expires_at LIMIT 500)", t - 7*86400},
		{"DELETE FROM token_meter_events WHERE rowid IN (SELECT rowid FROM token_meter_events WHERE last_seen_at<? ORDER BY last_seen_at LIMIT 500)", t - 90*86400},
		{"DELETE FROM token_meter_exports WHERE rowid IN (SELECT rowid FROM token_meter_exports WHERE expires_at<? ORDER BY expires_at LIMIT 16)", t},
		{"DELETE FROM token_meter_audits WHERE rowid IN (SELECT rowid FROM token_meter_audits WHERE created_at<? ORDER BY created_at LIMIT 500)", t - 90*86400},
	}
	moreObservations := true
	for batch := 0; batch < 8 && (moreObservations || len(tables) > 0); batch++ {
		if moreObservations {
			n, err := m.expireTokenMeterObservations(ctx, t-tokenMeterObservationRetention)
			if err != nil {
				return err
			}
			moreObservations = n == 1000
		}
		remaining := tables[:0]
		for _, stmt := range tables {
			var affected int64
			if _, err := m.tokenMeterWrite(ctx, localWriteBackground, func(tx *gorm.DB) error {
				res := tx.Exec(stmt.sql, stmt.cut)
				affected = res.RowsAffected
				return res.Error
			}); err != nil {
				return err
			}
			if affected > 0 {
				remaining = append(remaining, stmt)
			}
		}
		tables = remaining
	}
	return nil
}
