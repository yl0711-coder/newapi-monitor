package monitor

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"gorm.io/gorm"
)

type tokenMeterLifecycle struct {
	mu        sync.Mutex
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	scanRound atomic.Uint64
	timings   map[string]tokenMeterTaskTiming
}

func (m *Monitor) startTokenMeterLocal(parent context.Context) {
	if m.storeDB == nil || m.cfg.LocalSnapshotOnly || m.cfg.LogChainOnDemandOnly {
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
	task := func(name string, interval time.Duration, run func(context.Context, time.Time) error) {
		l.wg.Add(1)
		m.goGuarded(name, func() {
			defer l.wg.Done()
			for ctx.Err() == nil {
				now := time.Now()
				work, stop := context.WithTimeout(ctx, min(interval, 25*time.Second))
				var err error
				m.runGuarded(name, func() {
					defer stop()
					err = run(work, now)
				})
				if err != nil && ctx.Err() == nil {
					slog.Warn("Token metering local worker yielded", "interval_seconds", int(interval.Seconds()))
				}
				if !waitSourceLifecycle(ctx, interval) {
					return
				}
			}
		})
	}
	task("token_meter_cleanup", 15*time.Minute, m.cleanupTokenMeter)
	if !m.cfg.TokenMeterEnabled {
		task("token_meter_delivery", 15*time.Minute, m.runTokenMeterDelivery)
		return
	}
	task("token_meter_assessment", 5*time.Second, m.runTokenMeterAssessmentRound)
	task("token_meter_delivery", 15*time.Second, m.runTokenMeterDelivery)
}

func (m *Monitor) runTokenMeterAssessmentRound(c context.Context, now time.Time) error {
	// Commit independent short batches within the local worker's time budget.
	for i := 0; i < 8; i++ {
		n, err := m.assessTokenMeter(c, now)
		if err != nil || n < 32 {
			return err
		}
	}
	return nil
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
		if !waitSourceLifecycle(ctx, max(0, 30*time.Second-time.Since(start))) {
			return
		}
	}
}

func (m *Monitor) runTokenMeterSourceRound(ctx context.Context, now time.Time) {
	if !m.cfg.TokenMeterEnabled || m.cfg.LocalSnapshotOnly || m.cfg.LogChainOnDemandOnly {
		return
	}
	work, stop := context.WithTimeout(ctx, backgroundSourceLowWaitTimeout+5*time.Second)
	defer stop()
	limit := m.cfg.TokenMeterPageSize
	if limit <= 0 || limit > tokenMeterPageLimit {
		limit = tokenMeterPageLimit
	}
	// Each independent cursor gets a turn before any gets a second page.
	// The fourth existing slot goes to the most delayed outstanding live or
	// verification read. A failed transfer cannot consume the other cursors'
	// entire round. Connection, admission and local failures still stop it.
	order := [...]string{"live", "ingest", "repair"}
	start := m.tokenMeterLifecycle.scanRound.Add(1) - 1
	catchup := ""
	var maxLag int64
	for i := range 4 {
		task := catchup
		if i < len(order) {
			task = order[(start+uint64(i))%uint64(len(order))]
		}
		if task == "" || work.Err() != nil {
			return
		}
		pageSize := limit
		if prior := m.tokenMeterLastTiming(task); prior != nil {
			pageSize = tokenMeterNextPageSize(limit, prior)
		}
		more, err := m.scanTokenMeterPage(work, task, now, pageSize)
		measured := m.tokenMeterLastTiming(task)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("Token metering scan yielded", "task", task)
			}
			if measured != nil && (measured.Failure == "source_receive_timeout" || measured.Failure == "source_execute_timeout") {
				continue
			}
			return
		}
		if i < len(order) && more && task != "repair" && measured != nil && (catchup == "" || measured.LagSeconds > maxLag) {
			catchup, maxLag = task, measured.LagSeconds
		}
	}
}

// A query deadline affects this cursor only. Keep the stable key unchanged;
// reduce bytes/rows on its next turn and recover gradually on fast transfers.
func tokenMeterNextPageSize(limit int, last *tokenMeterTaskTiming) int {
	if last.PageLimit <= 0 {
		return limit
	}
	n := min(limit, last.PageLimit)
	if last.Failure == "source_execute_timeout" || last.Failure == "source_receive_timeout" {
		return max(min(16, limit), n/2)
	}
	if last.Status == "success" && last.SourceSQLUS < 750000 {
		return min(limit, n+max(1, n/4))
	}
	return n
}

var errTokenMeterCapacity = errors.New("token observation capacity reached")

// Seven days of the measured 212k/day historical workload, rounded up.
// The main-store reserve has precedence over this row budget.
const tokenMeterDefaultObservationLimit = 1600000

func (m *Monitor) tokenMeterDiskRoom() error {
	var fs syscall.Statfs_t
	if err := syscall.Statfs(filepath.Dir(m.cfg.StorePath), &fs); err != nil {
		return err
	}
	if fs.Bavail*uint64(fs.Bsize) < (8<<30)+(256<<20) {
		return errTokenMeterCapacity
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

func (m *Monitor) tokenMeterCapacity(tx *gorm.DB, epoch string, facts []TokenMeterObservation) error {
	capacity := m.cfg.TokenMeterMaxObservations
	if capacity <= 0 {
		capacity = tokenMeterDefaultObservationLimit
	}
	var count int64
	if err := tx.Model(&TokenMeterObservation{}).Count(&count).Error; err != nil {
		return err
	}
	if count+int64(len(facts)) <= int64(capacity) {
		return nil
	}
	ids := make([]int64, 0, len(facts))
	for _, f := range facts {
		ids = append(ids, f.LogID)
	}
	var existing int64
	if err := tx.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id IN ?", epoch, ids).Count(&existing).Error; err != nil {
		return err
	}
	if count+int64(len(facts))-existing > int64(capacity) {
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
			res := m.storeDB.WithContext(ctx).Exec(stmt.sql, stmt.cut)
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected > 0 {
				remaining = append(remaining, stmt)
			}
		}
		tables = remaining
	}
	return nil
}
