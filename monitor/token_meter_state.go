package monitor

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var errTokenMeterLease = errors.New("token metering lease no longer held")

const (
	tokenMeterRepairLookback = int64(3600)
	tokenMeterSealDelay      = int64(600)
	// One marker per source, from an interrupted sweep's first resumed
	// commit until the transaction that opens its successor.
	tokenMeterRepairIdleTask = "repair/resumed-after-idle"
)

type tokenMeterRepairGap struct {
	From int64 `gorm:"column:window_from" json:"from"`
	To   int64 `gorm:"column:window_to" json:"to"`
}

func tokenMeterRepairGapKey(from int64) string {
	return fmt.Sprintf("repair-gap/%020d", from)
}

const tokenMeterGapSelect = "SELECT window_from,window_to FROM token_meter_states WHERE source_epoch=? AND task>=? AND task<? AND COALESCE(through,0)<window_to"

// Gaps are disjoint half-open ranges ordered by their start in the existing
// (source_epoch, task) primary key. Only one preceding gap can intersect.
func tokenMeterReportRepairGaps(tx *gorm.DB, epoch string, from, to int64) ([]tokenMeterRepairGap, error) {
	var gaps []tokenMeterRepairGap
	err := tx.Raw("SELECT window_from,window_to FROM ("+tokenMeterGapSelect+" ORDER BY task DESC LIMIT 1) WHERE window_to>? UNION ALL "+
		tokenMeterGapSelect+" ORDER BY window_from", epoch, tokenMeterRepairGapKey(0), tokenMeterRepairGapKey(from), from,
		epoch, tokenMeterRepairGapKey(from), tokenMeterRepairGapKey(to)).Scan(&gaps).Error
	return gaps, err
}

// Each retry opens a new transaction on the metering store. Source rows, edge
// evidence and SMTP delivery must stay outside this callback.
func (m *Monitor) tokenMeterLocalWrite(ctx context.Context, write func(*gorm.DB) error) error {
	_, err := m.tokenMeterLocalWriteWithStats(ctx, write)
	return err
}

func (m *Monitor) tokenMeterLocalWriteWithStats(ctx context.Context, write func(*gorm.DB) error) (localWriteRetryStats, error) {
	return m.tokenMeterWrite(ctx, localWriteTokenCoverage, write)
}

// A separate SQLite file owns a separate writer. Never queue metering
// transactions behind the main store. Legacy and offline modes keep the queue.
func (m *Monitor) tokenMeterWrite(ctx context.Context, priority localWritePriority, write func(*gorm.DB) error) (localWriteRetryStats, error) {
	if m.tokenMeterDB == nil || m.tokenMeterDB == m.storeDB {
		return m.runLocalWriteWithStats(ctx, priority, write)
	}
	var stats localWriteRetryStats
	req := &localWriteRequest{ctx: ctx, priority: priority, write: write}
	err := retryUpstreamLocalStoreWithStats(ctx, func() error {
		return executeStoreWrite(m.tokenMeterDB, req, &stats)
	}, &stats)
	return stats, err
}

// All cursors are local to the stable source epoch. An expired reader must
// reacquire and restart from the committed cursor before publishing another page.
func (m *Monitor) claimTokenMeter(ctx context.Context, initial TokenMeterState) (TokenMeterState, bool, error) {
	var claimed TokenMeterState
	now := time.Now().Unix()
	owner := rand.Text()
	until := now + 30
	if tokenSourceTask(initial.Task) || strings.HasPrefix(initial.Task, "repair-gap/") {
		// The low-priority reader can wait through the shared cooldown before
		// starting its one-second query. A valid waiter must retain its fence.
		until += int64(backgroundSourceLowWaitTimeout / time.Second)
	}
	err := m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
		claimed = TokenMeterState{}
		lease := tx.Model(&TokenMeterState{}).Where("source_epoch=? AND task=? AND lease_until<=?", initial.SourceEpoch, initial.Task, now)
		if strings.HasPrefix(initial.Task, "repair-gap/") {
			// A selector never creates a gap or reopens a reconciled range.
			lease = lease.Where("window_from=? AND window_to=? AND COALESCE(through,0)<window_to", initial.WindowFrom, initial.WindowTo)
		} else if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&initial).Error; err != nil {
			return err
		}
		q := lease.Updates(map[string]any{"lease_owner": owner, "lease_until": until, "lease_generation": gorm.Expr("lease_generation+1")})
		if q.Error != nil || q.RowsAffected == 0 {
			return q.Error
		}
		return tx.Where("source_epoch=? AND task=?", initial.SourceEpoch, initial.Task).Take(&claimed).Error
	})
	return claimed, claimed.LeaseOwner == owner, err
}

func tokenMeterOwned(tx *gorm.DB, state TokenMeterState) *gorm.DB {
	return tx.Model(&TokenMeterState{}).Where("source_epoch=? AND task=? AND lease_owner=? AND lease_generation=? AND lease_until>?",
		state.SourceEpoch, state.Task, state.LeaseOwner, state.LeaseGeneration, time.Now().Unix())
}

// Pin the repair bounds before issuing the source query. Even a failed
// first page must resume at the same (minute, log ID) after a restart.
// CursorAt follows the active sweep; Through keeps the furthest finished
// window, so an overlapping revisit cannot advance the seal or lose its place.
func (m *Monitor) prepareTokenMeterRepairWindow(ctx context.Context, s *TokenMeterState, minuteEnd, now int64) (bool, error) {
	sealed := minuteEnd - tokenMeterSealDelay
	pinned := s.WindowTo > s.WindowFrom
	if pinned && s.RepairSweepTo > 0 {
		return s.WindowTo <= sealed, nil
	}
	if !pinned && s.LastSuccess <= now && s.LastSuccess > now-60 {
		return false, nil
	}
	var next TokenMeterState
	err := m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
		next = *s
		if pinned {
			// Upgrade a legacy window without dropping its saved page key.
			if next.Through == next.CoverageFrom && next.Through > next.WindowFrom {
				next.Through = next.WindowFrom
			}
			next.CoverageFrom, next.RepairSweepTo = next.WindowFrom, next.WindowTo
		} else {
			if next.RepairSweepTo == 0 || next.CursorAt >= next.RepairSweepTo {
				if err := startTokenMeterRepairSweep(tx, &next, minuteEnd, now); err != nil {
					return err
				}
			}
			next.WindowFrom, next.WindowTo = next.CursorAt, min(next.CursorAt+300, next.RepairSweepTo)
			next.CursorID = 0
		}
		q := tokenMeterOwned(tx, next).Updates(map[string]any{
			"coverage_from": next.CoverageFrom, "repair_sweep_to": next.RepairSweepTo, "through": next.Through,
			"window_from": next.WindowFrom, "window_to": next.WindowTo, "cursor_at": next.CursorAt, "cursor_id": next.CursorID,
		})
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return errTokenMeterLease
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	*s = next
	return s.WindowTo <= sealed, nil
}

func startTokenMeterRepairSweep(tx *gorm.DB, s *TokenMeterState, minuteEnd, now int64) error {
	resumed := tx.Where("source_epoch=? AND task=?", s.SourceEpoch, tokenMeterRepairIdleTask).Delete(&TokenMeterState{})
	if resumed.Error != nil {
		return resumed.Error
	}
	from := minuteEnd - tokenMeterRepairLookback
	if s.LastSuccess > 0 && s.CursorAt > 0 {
		if resumed.RowsAffected == 0 && now-s.LastSuccess <= tokenMeterRepairLookback && s.CursorAt >= now-tokenMeterObservationRetention {
			from = min(from, s.CursorAt)
		} else if scanned := max(s.Through, s.CursorAt); scanned < from {
			gap := TokenMeterState{SourceEpoch: s.SourceEpoch, Task: tokenMeterRepairGapKey(scanned), WindowFrom: scanned, WindowTo: from}
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&gap).Error; err != nil {
				return err
			}
		}
	}
	s.CoverageFrom, s.RepairSweepTo, s.CursorAt = from, minuteEnd-tokenMeterSealDelay, from
	if s.LastSuccess == 0 {
		s.Through = from
	}
	return nil
}

func tokenMeterCommit(tx *gorm.DB, state TokenMeterState, fields map[string]any) error {
	fields["lease_owner"] = ""
	fields["lease_until"] = 0
	q := tokenMeterOwned(tx, state).Updates(fields)
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected != 1 {
		return errTokenMeterLease
	}
	return nil
}

func (m *Monitor) releaseTokenMeter(ctx context.Context, state TokenMeterState, code string) {
	short, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	fields := map[string]any{}
	if code != "" {
		fields["last_failure"] = time.Now().Unix()
		fields["last_failure_reason"] = code
		fields["error"] = code
	}
	_ = m.tokenMeterLocalWrite(short, func(tx *gorm.DB) error { return tokenMeterCommit(tx, state, fields) })
}

func tokenMeterProjectionJSON(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		panic(err)
	} // Callers pass only concrete, finite wire projections.
	return string(data)
}

func tokenMeterProjectionHash(value any) string {
	sum := sha256.Sum256([]byte(tokenMeterProjectionJSON(value)))
	return hex.EncodeToString(sum[:])
}
