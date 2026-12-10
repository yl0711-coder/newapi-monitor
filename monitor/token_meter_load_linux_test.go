package monitor

import (
	"context"
	"database/sql"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// Opt-in fixture with no TCP listeners. Only the Unix socket, schema and
// SELECT account of the fixed synthetic day are accepted.
func TestTokenMeterMySQLSourceLoad(t *testing.T) {
	if os.Getenv("TOKEN_METER_LOAD") != "mysql-socket" {
		t.Skip("requires isolated MySQL fixture")
	}
	cfg := mysql.NewConfig()
	cfg.Net = "unix"
	cfg.Addr = "/var/run/mysqld/mysqld.sock"
	cfg.DBName = "newapi_local_acceptance"
	cfg.User = "tm_read"
	cfg.ReadTimeout = 2 * time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version string
	var ro, count, begin int64
	if err := db.QueryRow("SELECT VERSION(),@@read_only,COUNT(*),MIN(created_at)+1 FROM logs").Scan(&version, &ro, &count, &begin); err != nil || ro != 1 || count != 139441 || begin != 1788796800 {
		t.Fatal("unexpected source fixture", err)
	}
	m := newTestMonitor(t)
	m.prodDB = db
	m.cfg.UsageFactsHistorySourceEpoch = "mysql-isolated"
	m.cfg.BackgroundSourceMinStartIntervalMS = 1
	plan, err := db.Query("EXPLAIN ANALYZE "+tokenMeterSourceSQL, begin, begin+1800, begin, begin, 0, 501)
	if err != nil {
		t.Fatal(err)
	}
	for plan.Next() {
		var s string
		if err := plan.Scan(&s); err != nil {
			t.Fatal(err)
		}
		t.Logf("mysql_plan=%s", s)
	}
	if err := plan.Err(); err != nil {
		t.Fatal(err)
	}
	if err := plan.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	var timings, waits, assessMS, completion []int64
	for i := range 24 {
		s := TokenMeterState{WindowFrom: begin + int64(i*900), WindowTo: begin + int64(i*900+900), CursorAt: begin + int64(i*900)}
		rows, more, timing, err := m.tokenMeterPage(ctx, s, 500)
		if err != nil || len(rows) != 500 || !more {
			t.Fatal("incomplete source sample", err, len(rows))
		}
		timings = append(timings, timing.Query.Microseconds())
		waits = append(waits, timing.Wait.Microseconds())
	}
	// Hold the normal-priority lane and ensure cancelled Token work never
	// starts a source query or consumes capacity after cancellation.
	release, err := m.acquireBackgroundSource(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cancelCtx, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
	_, _, wait, err := m.tokenMeterPage(cancelCtx, TokenMeterState{}, 10)
	cancel()
	release()
	if err == nil || wait.Query != 0 || db.Stats().InUse != 0 {
		t.Fatal("low reader did not yield")
	}
	cpu := func() int64 {
		var r syscall.Rusage
		if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
			t.Fatal(err)
		}
		return r.Utime.Nano()/1e6 + r.Stime.Nano()/1e6
	}
	dbFile := func(suffix string) int64 {
		st, err := os.Stat(m.cfg.StorePath + suffix)
		if os.IsNotExist(err) {
			return 0
		}
		if err != nil {
			t.Fatal(err)
		}
		return st.Size()
	}
	firstCPU := cpu()
	start := time.Now()
	firstBytes := dbFile("")
	peakWAL := dbFile("-wal")
	var queue, unique, maxQueue int64
	for i := range 3 {
		now := time.Unix(begin+int64(300*(1+i)), 0)
		if _, err := m.scanTokenMeterPage(ctx, "live", now, 500); err != nil {
			t.Fatal(err)
		}
		if err := m.storeDB.Model(&TokenMeterObservation{}).Where("checked_at=0").Count(&queue).Error; err != nil {
			t.Fatal(err)
		}
		maxQueue = max(maxQueue, queue)
		batchStart := time.Now()
		for j := 0; j < 48; j++ {
			a := time.Now()
			n, err := m.assessTokenMeter(ctx, now)
			if err != nil {
				t.Fatal(err)
			}
			if n > 0 {
				assessMS = append(assessMS, time.Since(a).Milliseconds())
				completion = append(completion, time.Since(batchStart).Milliseconds())
			}
			peakWAL = max(peakWAL, dbFile("-wal"))
			if n < 32 {
				break
			}
		}
	}
	if err := m.storeDB.Model(&TokenMeterObservation{}).Count(&unique).Error; err != nil {
		t.Fatal(err)
	}
	var expected int64
	if err := db.QueryRow("SELECT COUNT(*) FROM logs WHERE type=2 AND created_at>=? AND created_at<?", begin, begin+900).Scan(&expected); err != nil || expected != unique {
		t.Fatalf("independent source count=%d main=%d err=%v", expected, unique, err)
	}
	if err := m.storeDB.Model(&TokenMeterObservation{}).Where("checked_at=0").Count(&queue).Error; err != nil || queue != 0 {
		t.Fatal("assessment backlog", queue, err)
	}
	var dbPages int64
	if err := m.storeDB.Raw("SELECT page_count*page_size FROM pragma_page_count(),pragma_page_size()").Scan(&dbPages).Error; err != nil {
		t.Fatal(err)
	}
	pct := func(xs []int64, p int) int64 { slices.Sort(xs); return xs[(len(xs)*p+99)/100-1] }
	rss := int64(0)
	if proc, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(proc), "\n") {
			if strings.HasPrefix(line, "VmHWM:") {
				rss, _ = strconv.ParseInt(strings.Fields(line)[1], 10, 64)
			}
		}
	}
	if rss <= 0 || db.Stats().InUse != 0 {
		t.Fatal("resource measurement failed")
	}
	t.Logf("fixture_mysql=%s rows=%d source_read_only=true sample_pages=%d page_size=500 sql_us_p50=%d sql_us_p95=%d sql_us_max=%d wait_us_p50=%d wait_us_p95=%d held_lane_cancel_ms=%d source_slots_after=%d", version, count, len(timings), pct(timings, 50), pct(timings, 95), pct(timings, 100), pct(waits, 50), pct(waits, 95), wait.Wait.Milliseconds(), db.Stats().InUse)
	t.Logf("source_window_seconds=900 source_and_main_rows=%d queue_high=%d queue_end=%d batches=%d assess_batch_ms_p50=%d assess_batch_ms_p95=%d page_commit_to_assess_ms_p50=%d page_commit_to_assess_ms_p95=%d cpu_ms=%d wall_ms=%d monitor_peak_rss_kib=%d main_before_bytes=%d main_after_bytes=%d observed_wal_peak_bytes=%d", unique, maxQueue, queue, len(assessMS), pct(assessMS, 50), pct(assessMS, 95), pct(completion, 50), pct(completion, 95), cpu()-firstCPU, time.Since(start).Milliseconds(), rss, firstBytes, dbPages, peakWAL)
}
