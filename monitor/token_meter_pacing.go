package monitor

import (
	"context"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

func tokenSourceTask(task string) bool {
	switch task {
	case "recent", "live", "ingest", "repair", "gap":
		return true
	}
	return false
}

// Only the original ingest cursor certifies coverage. The tail is an extra
// observation of the same identities, not a shortcut for either old reader.
// Its page key survives a restart and must also finish after a failure.
func (m *Monitor) tokenSourceOrder(ctx context.Context, now time.Time, round uint64) ([]string, error) {
	lanes := []string{"live", "ingest", "repair"}
	if m.tokenMeterStore() == nil {
		return lanes, nil
	}
	start := int(round % 3)
	order := []string{lanes[start], lanes[(start+1)%3], lanes[(start+2)%3]}
	needed, err := m.tokenRecentNeeded(ctx, now)
	if err != nil {
		return nil, err
	}
	if needed {
		order = append([]string{"recent"}, order...)
	}
	return order, nil
}

// Apply the same handoff and ownership checks at the start of a round
// and at the boundary between a resumed page and a supplemental window.
func (m *Monitor) tokenRecentNeeded(ctx context.Context, now time.Time) (bool, error) {
	var cursors []TokenMeterState
	epoch := strings.TrimSpace(m.cfg.UsageFactsHistorySourceEpoch)
	err := m.tokenMeterStore().WithContext(ctx).Where("source_epoch=? AND task IN ('live','recent')", epoch).Find(&cursors).Error
	if err != nil {
		return false, err
	}
	var live, tail TokenMeterState
	for _, s := range cursors {
		if s.Task == "live" {
			live = s
		} else {
			tail = s
		}
	}
	end := now.Unix() / 60 * 60
	behind := live.Through > 0 && end-live.Through > 2*tokenMeterSealDelay
	// A second outage can happen before live catches the previous tail.
	// Retire only a committed end-of-window key. Recheck ownership and the
	// generation inside the writer, including a takeover since the read.
	if tail.Task != "" && tail.LastSuccess > 0 && tail.CursorID == 0 && tail.CursorAt == tail.Through &&
		tail.WindowTo == 0 && tail.WindowFrom == 0 && tail.Error == "" && tail.LeaseUntil == 0 && tail.LeaseOwner == "" &&
		(tail.Through <= live.Through || behind && end-tail.Through > 2*tokenMeterSealDelay) {
		var retired bool
		err = m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
			q := tx.Where("source_epoch=? AND task='recent' AND through=? AND last_success=? AND lease_generation=?", epoch, tail.Through, tail.LastSuccess, tail.LeaseGeneration).
				Where("window_to=0 AND window_from=0 AND cursor_id=0 AND cursor_at=through AND lease_until=0 AND lease_owner='' AND error=''").Delete(&TokenMeterState{})
			retired = q.RowsAffected == 1
			return q.Error
		})
		if err != nil || !retired {
			// A concurrent owner changed the key. Leave the next read to it.
			return false, err
		}
		tail = TokenMeterState{}
	}
	// Crossing back under the outage threshold is not a handoff. Continue
	// serving the tail until live has actually read through it.
	follow := behind || tail.Task != "" && live.Through < tail.Through
	return tail.WindowTo > tail.WindowFrom || tail.Error != "" || follow && tail.Through < end, nil
}

// A successful reader with a backlog can use the intervening turn. Keep
// the same four serial slots, low-priority admission and failure backoff.
func (m *Monitor) tokenSourceInterval(start time.Time) time.Duration {
	delay := 30 * time.Second
	for _, task := range []string{"recent", "live", "ingest"} {
		t := m.tokenMeterLastTiming(task)
		if t == nil || t.ObservedAt < start.Unix() {
			continue
		}
		if t.Status != "success" {
			continue
		}
		// At 64 rows per page a sealed minute requires eight reads.
		// A full last second may have more log IDs at the same timestamp.
		if t.PageLimit > 0 && t.PageLimit <= 96 && t.Rows == t.PageLimit || task == "recent" && t.LagSeconds > 0 {
			delay = 10 * time.Second
		} else if t.LagSeconds >= 60 {
			delay = min(delay, 15*time.Second)
		}
	}
	return delay
}

func (m *Monitor) tokenSourceLimit(task string, limit int) int {
	l := &m.tokenMeterLifecycle
	l.mu.Lock()
	defer l.mu.Unlock()
	if n := l.nextPages[task]; n > 0 {
		if m.prodDB != nil && m.prodDB.Stats().Idle == 0 {
			if _, remote := m.prodDB.Driver().(*mysql.MySQLDriver); remote {
				return min(n, limit, 96)
			}
		}
		return min(n, limit)
	}
	// Start a remote cursor conservatively. The first result header costs
	// part of the same second as the payload. Local replays need no warmup.
	if m.prodDB != nil {
		if _, remote := m.prodDB.Driver().(*mysql.MySQLDriver); remote {
			return min(limit, 96)
		}
	}
	return limit
}

// Keep the SQL plus receive deadline at one second. Use measured bytes and
// rows, never the shared-slot wait or a partial/empty window, to size reads.
func tokenMeterNextPageSize(limit int, last *tokenMeterTaskTiming) int {
	if last.PageLimit <= 0 {
		return limit
	}
	n := min(limit, last.PageLimit)
	switch {
	case last.Failure == "capacity" && last.FailureType == "capacity",
		last.Failure == "source_execute_timeout",
		last.FailureType == "context_deadline" && last.Failure == "local_commit",
		last.WriteUS >= 1500000:
		return max(1, n/2)
	case last.Failure == "source_receive_timeout":
		next := max(1, n/2)
		if last.Rows > 0 && last.Rows < n*3/5 {
			next = min(next, max(1, last.Rows*2/3))
		}
		return next
	case last.Status != "success" || last.Rows == 0:
		return n
	}
	// Leave room for packet jitter and for a wide lookahead row. Reduce
	// even a successful page if it consumed almost all of the deadline.
	capRows := limit
	if last.SourceBytes > 0 {
		capRows = max(1, min(limit, (tokenMeterPageBytes-65536)*last.Rows/last.SourceBytes))
	}
	if last.SourceSQLUS >= 820000 {
		return min(capRows, max(1, n*4/5))
	}
	if last.Rows >= last.PageLimit && last.SourceSQLUS < 620000 {
		return min(capRows, n+max(1, n/5))
	}
	return min(n, capRows)
}

func tokenTransientRead(code string) bool {
	switch code {
	case "source_receive_timeout", "source_execute_timeout", "source_connection_timeout", "source_connection", "source_receive", "source_execute":
		return true
	}
	return false
}

// Admission is a hint, never permission to write. A pressure retry first
// checks for released slots. Probe even a full store after one cooldown:
// another lane may already have inserted these identities, or corrected them.
func (m *Monitor) tokenAdmitPage(ctx context.Context, task string, limit int, now time.Time) (int, error) {
	l := &m.tokenMeterLifecycle
	l.mu.Lock()
	until := l.pauseUntil[task]
	last := l.timings[task]
	l.mu.Unlock()
	limit = m.tokenSourceLimit(task, limit)
	if last.FailureType == "capacity" {
		free, err := m.tokenHeadroom(m.tokenMeterStore().WithContext(ctx))
		if err != nil {
			return 0, err
		}
		if free > 0 {
			return min(limit, int(free)), nil
		}
		if now.Before(until) {
			return 0, nil
		}
		// A full store still permits idempotent replays and corrections.
		// Test the first identity only before attempting another large page.
		return 1, nil
	}
	if last.Status == "failed" && now.Before(until) {
		// Receive feedback has already reduced this page. The next
		// scheduled turn can replay it within the original one-second
		// deadline. Use the cooldown when shrinking offers no benefit.
		if last.Failure == "source_receive_timeout" && limit < last.PageLimit {
			return limit, nil
		}
		if last.Failure != "source_connection_timeout" || m.prodDB == nil || m.prodDB.Stats().Idle == 0 {
			return 0, nil
		}
	}
	return limit, nil
}

func (m *Monitor) tokenPauseLane(task string, now time.Time) {
	l := &m.tokenMeterLifecycle
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pauseUntil == nil {
		l.pauseUntil = make(map[string]time.Time)
	}
	// Leave the next normal turn to a different cursor on a cold pool.
	// As soon as an idle connection exists it may be reused immediately.
	delay := 30 * time.Second
	switch l.timings[task].Failure {
	case "source_connection_timeout":
		delay = 45 * time.Second
	case "capacity":
		delay = time.Minute
	}
	l.pauseUntil[task] = now.Add(delay)
}
