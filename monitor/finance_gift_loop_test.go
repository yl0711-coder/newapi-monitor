package monitor

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	glebarezsqlite "github.com/glebarez/go-sqlite"
)

// financeRecordedQueries records every source query text of one fake source.
type financeRecordedQueries struct {
	mu      sync.Mutex
	queries []string
}

func (r *financeRecordedQueries) add(query string) {
	r.mu.Lock()
	r.queries = append(r.queries, query)
	r.mu.Unlock()
}

func (r *financeRecordedQueries) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.queries...)
}

type financeRecordingDriver struct {
	inner driver.Driver
	rec   *financeRecordedQueries
}

func (d *financeRecordingDriver) Open(name string) (driver.Conn, error) {
	conn, err := d.inner.Open(name)
	if err != nil {
		return nil, err
	}
	return &financeRecordingConn{Conn: conn, rec: d.rec}, nil
}

type financeRecordingConn struct {
	driver.Conn
	rec *financeRecordedQueries
}

func (c *financeRecordingConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.rec.add(query)
	queryer, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	return queryer.QueryContext(ctx, query, args)
}

func (c *financeRecordingConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	execer, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	return execer.ExecContext(ctx, query, args)
}

func (c *financeRecordingConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if b, ok := c.Conn.(driver.ConnBeginTx); ok {
		return b.BeginTx(ctx, opts)
	}
	return c.Conn.Begin() //nolint:staticcheck // fallback for drivers without BeginTx
}

var financeRecordingDriverID atomic.Int64

func financeLaneRecordingSource(t *testing.T) (*sql.DB, *financeRecordedQueries) {
	t.Helper()
	rec := &financeRecordedQueries{}
	name := fmt.Sprintf("finance-recording-sqlite-%d", financeRecordingDriverID.Add(1))
	sql.Register(name, &financeRecordingDriver{inner: &glebarezsqlite.Driver{}, rec: rec})
	db, err := sql.Open(name, t.TempDir()+"/finance-lane-source.db")
	if err != nil {
		t.Fatal(err)
	}
	return financeLaneSchema(t, db), rec
}

// financeInternalLaneQuery reports the internal-account lane's only source
// query shape; anything else on the source came from another lane.
func financeInternalLaneQuery(query string) bool {
	return strings.Contains(query, "type IN (2,6)") && strings.Contains(query, "MAX_EXECUTION_TIME(12000)")
}

// drainFinanceFactsSyncPasses runs passes while they report progress and
// requires the run to end idle, then stay idle on the next pass.
func drainFinanceFactsSyncPasses(t *testing.T, m *Monitor, progressDelay, idleDelay time.Duration) {
	t.Helper()
	for pass := 0; pass < 64; pass++ {
		delay := m.runFinanceFactsSyncPass(context.Background())
		if delay == idleDelay {
			if again := m.runFinanceFactsSyncPass(context.Background()); again != idleDelay {
				t.Fatalf("idle pass followed by delay=%v", again)
			}
			return
		}
		if delay != progressDelay {
			t.Fatalf("pass delay=%v want progress %v or idle %v", delay, progressDelay, idleDelay)
		}
	}
	t.Fatal("finance passes never became idle")
}

func loadFinanceGiftState(t *testing.T, m *Monitor) FinanceFactSyncState {
	t.Helper()
	var state FinanceFactSyncState
	if err := m.usageFactsStore().First(&state, financeFactSyncStateID).Error; err != nil {
		t.Fatal(err)
	}
	return state
}

func TestFinanceFactsSyncPassRunsInternalLaneAfterGiftFailure(t *testing.T) {
	source, rec := financeLaneRecordingSource(t)
	m, start := newFinanceLaneMonitorFrom(t, true, source)
	m.cfg.UsageFactsBackfillDelayMS = 7000
	m.cfg.UsageFactsSyncMinutes = 3
	ctx := context.Background()

	// Pass 1 prefers the gift lane. Its hour fails (fixture user 404 does not
	// exist), the internal lane still publishes in the same pass, and the
	// progress delay is chosen, not the one-minute internal-error delay.
	if delay := m.runFinanceFactsSyncPass(ctx); delay != 7*time.Second {
		t.Fatalf("pass 1 delay=%v want 7s", delay)
	}
	if state := loadFinanceGiftState(t, m); state.FailureStreak != 1 || state.NextHourTs != start {
		t.Fatalf("gift state after pass 1=%+v", state)
	}
	var facts int64
	if err := m.usageFactsStore().Model(&FinanceInternalAccountHourFact{}).Where("user_id=?", 41).Count(&facts).Error; err != nil || facts != 1 {
		t.Fatalf("internal lane skipped after gift failure: facts=%d err=%v", facts, err)
	}
	giftQueries := 0
	for _, q := range rec.snapshot() {
		if !financeInternalLaneQuery(q) {
			giftQueries++
		}
	}
	if giftQueries == 0 {
		t.Fatal("gift lane did not reach the source in pass 1")
	}

	// Later passes drain the internal lane (progress delay) until it is idle.
	// The gift lane is inside its lane-local retry delay throughout, so it must
	// not hit the source again; the idle delay is the configured sync minutes.
	before := len(rec.snapshot())
	drainFinanceFactsSyncPasses(t, m, 7*time.Second, 3*time.Minute)
	for _, q := range rec.snapshot()[before:] {
		if !financeInternalLaneQuery(q) {
			t.Fatalf("delayed gift lane queried the source: %s", q)
		}
	}
	if state := loadFinanceGiftState(t, m); state.FailureStreak != 1 {
		t.Fatalf("delayed gift lane changed its streak: %+v", state)
	}
}

func TestFinanceFactsSyncPassWithGiftDisabledNeverQueriesGiftSource(t *testing.T) {
	source, rec := financeLaneRecordingSource(t)
	m, _ := newFinanceLaneMonitorFrom(t, false, source)
	m.cfg.UsageFactsBackfillDelayMS = 7000
	m.cfg.UsageFactsSyncMinutes = 3
	if delay := m.runFinanceFactsSyncPass(context.Background()); delay != 7*time.Second {
		t.Fatalf("pass 1 delay=%v want 7s", delay)
	}
	drainFinanceFactsSyncPasses(t, m, 7*time.Second, 3*time.Minute)
	queries := rec.snapshot()
	if len(queries) == 0 {
		t.Fatal("internal lane did not query the source")
	}
	for _, q := range queries {
		if !financeInternalLaneQuery(q) {
			t.Fatalf("gift lane disabled but source saw: %s", q)
		}
	}
	if n := financeGiftStateRows(t, m); n != 0 {
		t.Fatalf("disabled gift lane wrote its cursor: rows=%d", n)
	}
}

// Gate busy, gate-wait timeouts and cancellations are not gift-lane failures:
// they must not grow the lane streak or arm the lane-local retry delay.
func TestFinanceGiftLaneTransientErrorsDoNotGrowStreak(t *testing.T) {
	m, start := newFinanceLaneMonitor(t, true)
	// An active shared backoff makes the gift source query return
	// errUsageFactSourceBusy before any SQL.
	m.usageFactsSourceBackoffUntil.Store(time.Now().Add(time.Hour).UnixNano())
	if progressed, err := m.syncNextFinanceFactHour(context.Background()); !errors.Is(err, errUsageFactSourceBusy) || progressed {
		t.Fatalf("busy gift hour: progressed=%v err=%v", progressed, err)
	}
	if state := loadFinanceGiftState(t, m); state.FailureStreak != 0 || state.LastAttemptAt != 0 || state.NextHourTs != start {
		t.Fatalf("busy counted as a lane failure: %+v", state)
	}
	m.usageFactsSourceBackoffUntil.Store(0)
	// A gate-wait timeout surfaces as errUsageFactSourceBusy joined with
	// context.DeadlineExceeded; a cancellation as context.Canceled.
	for _, transient := range []error{errors.Join(errUsageFactSourceBusy, context.DeadlineExceeded), context.Canceled} {
		m.recordFinanceFactFailure(context.Background(), loadFinanceGiftState(t, m), transient, time.Now().Unix())
		if state := loadFinanceGiftState(t, m); state.FailureStreak != 0 || state.LastAttemptAt != 0 {
			t.Fatalf("%v counted as a lane failure: %+v", transient, state)
		}
	}
	// With no lane delay armed the real failure is attempted at once and is
	// the first counted failure.
	if progressed, err := m.syncNextFinanceFactHour(context.Background()); err == nil || progressed {
		t.Fatalf("broken gift hour: progressed=%v err=%v", progressed, err)
	}
	if state := loadFinanceGiftState(t, m); state.FailureStreak != 1 || state.Status != "error" {
		t.Fatalf("real failure not counted once: %+v", state)
	}
}
