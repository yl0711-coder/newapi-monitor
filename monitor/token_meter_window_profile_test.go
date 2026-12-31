package monitor

import (
	"context"
	"database/sql/driver"
	"fmt"
	sqlite "github.com/glebarez/go-sqlite"
	"os"
	"testing"
	"time"
)

func init() {
	// This function exists only in isolated test binaries. Inject per-row
	// transport latency into one cursor while the other two remain readable.
	sqlite.MustRegisterScalarFunction("tm_test_delayed_model", 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		time.Sleep(2300 * time.Microsecond)
		return args[0], nil
	})
}

func TestTokenMeterSlowCursorRound(t *testing.T) {
	t.Run("TransferFeedback", checkTokenMeterTransferFeedback)
	m := tokenMeterTestMonitor(t)
	m.cfg.TokenMeterPageSize = 500
	const base = int64(1796631900)
	now := time.Unix(base+900, 0)
	tx, err := m.prodDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	for i := range 502 {
		at := base + 601
		if i == 500 {
			at = base + 1
		}
		if i == 501 {
			at = base - 2699
		}
		if _, err := tx.Exec("INSERT INTO logs VALUES(?,?,2,42,7,'text-model','g',100,10,120,0,'',NULL)", i+1, at); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(fmt.Sprintf("ALTER TABLE logs RENAME TO profile_source; CREATE VIEW logs AS SELECT id,created_at,type,user_id,channel_id, CASE WHEN created_at >= %d THEN tm_test_delayed_model(model_name) ELSE model_name END model_name,`group`,prompt_tokens,completion_tokens,quota,is_stream,request_id,other FROM profile_source", base+600)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	state := func(task string) TokenMeterState {
		var s TokenMeterState
		if err := m.storeDB.Where("source_epoch='source-test' AND task=?", task).Take(&s).Error; err != nil {
			t.Fatal(err)
		}
		return s
	}
	m.runTokenMeterSourceRound(t.Context(), now)
	first := m.tokenMeterLastTiming("live")
	if first == nil || first.Failure != "source_receive_timeout" || first.ReceiveUS < 900000 || first.PageLimit != 500 || first.WriteUS != 0 || state("live").CursorAt != base+600 {
		t.Fatal("late source rows advanced the failing cursor", first)
	}
	if state("ingest").Through != base+300 || state("repair").Through != base-2400 {
		t.Fatal("verified or repair task lost its remaining turn")
	}
	m.runTokenMeterSourceRound(t.Context(), now)
	var count int64
	if err := m.storeDB.Model(&TokenMeterObservation{}).Where("created_at=?", base+601).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	if count < 250 || count > 500 || state("live").LastSuccess == 0 || state("live").LastFailureReason != first.Failure || m.prodDB.Stats().InUse != 0 {
		t.Fatal("bounded retry did not recover", count, state("live").LastFailureReason)
	}
	t.Logf("isolated injected slow receive, 1s limit unchanged, first page 500 => timeout (%d us); ingest and repair independently closed; next live page 250; rows persisted through following round=%d; in_use=0", first.ReceiveUS, count)
}

// Use the measured 8204 window volumes for the opt-in run. The records are
// synthetic and use the same local-only evidence configuration as the shadow.
func tokenMeterWindowFixture(t *testing.T, m *Monitor) (int64, []int) {
	t.Helper()
	m.cfg.NginxEvidenceMode = "off"
	const base = int64(1796631900)
	sizes := []int{120, 100, 110}
	if os.Getenv("TOKEN_METER_WINDOW_PROFILE") == "full" {
		sizes = []int{3638, 3363, 3500}
	}
	tx, err := m.prodDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare("INSERT INTO logs VALUES(?,?,2,42,7,'text-model','g',100,10,120,0,?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	const other = `{"usage_semantic":"anthropic","billing_source":"wallet","request_path":"/v1/messages"}`
	id := 0
	for window, size := range sizes {
		for i := range size {
			id++
			at := base + int64(window*300+i*300/size)
			if _, err := stmt.Exec(id, at, fmt.Sprint("synthetic-profile-", id), other); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return base, sizes
}

func TestTokenMeterClosedWindowProfile(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	base, sizes := tokenMeterWindowFixture(t, m)
	for window, size := range sizes {
		from := base + int64(window*300)
		through := from + 300
		now := time.Unix(through+600, 0)
		var wait, query, project, write, first, assessWrite int64
		pages, batches, initial, repeat := 0, 0, 0, 0
		var firstDone time.Duration
		start := time.Now()
		for {
			more, err := m.scanTokenMeterPage(t.Context(), "ingest", now, 500)
			if err != nil {
				t.Fatal(err)
			}
			pages++
			p := m.tokenMeterLastTiming("ingest")
			wait += p.WaitUS
			query += p.SourceSQLUS
			project += p.ProjectUS
			write += p.WriteUS
			if !more {
				break
			}
		}
		for {
			n, err := m.assessTokenMeter(t.Context(), now)
			if err != nil {
				t.Fatal(err)
			}
			if n == 0 {
				break
			}
			batches++
			p := m.tokenMeterLastTiming("assess")
			first += p.FirstAssessUS
			assessWrite += p.WriteUS
			initial += p.FirstAssessRows
			if firstDone == 0 && initial >= size {
				firstDone = time.Since(start)
			}
			repeat += n - p.FirstAssessRows
		}
		var stats struct{ N, Checked int }
		if err := m.storeDB.Raw("SELECT count(*) n,count(CASE WHEN first_checked_at>0 THEN 1 END) checked FROM token_meter_observations WHERE created_at>=? AND created_at<?", from, through).Scan(&stats).Error; err != nil {
			t.Fatal(err)
		}
		var tasks []TokenMeterState
		if err := m.storeDB.Where("source_epoch='source-test' AND task IN ('ingest','assess')").Find(&tasks).Error; err != nil {
			t.Fatal(err)
		}
		if stats.N != size || stats.Checked != size || initial != size || len(tasks) != 2 {
			t.Fatal("closed window disagreement", stats, initial, size)
		}
		for _, s := range tasks {
			if s.Through != through {
				t.Fatal("incomplete closed window", s.Task, s.Through, through)
			}
		}
		t.Logf("synthetic source_off window=%d source_rows=%d closed=%d first_checked=%d pages=%d assessment_batches=%d automatic_rechecks=%d slot_us=%d source_sql_us=%d project_us=%d source_write_us=%d first_assess_us=%d assess_write_us=%d first_complete_ms=%d all_due_drained_ms=%d", window, size, through, stats.Checked, pages, batches, repeat, wait, query, project, write, first, assessWrite, firstDone.Milliseconds(), time.Since(start).Milliseconds())
	}
}

func TestTokenMeterContinuousRoundRecovery(t *testing.T) {
	t.Run("TailAfterSecondInterruption", checkTailAfterSecondInterruption)
	t.Run("MultipleTailHandoffs", checkMultipleTailHandoffs)
	t.Run("TailFirstPageFences", checkTailFirstPageFences)
	t.Run("RecentRecheckShare", checkRecentRecheckShare)
	t.Run("SourceCadence", checkSourceCadence)
	t.Run("RecentRestart", checkTokenMeterRecentRestart)
	t.Run("BacklogShares", checkTokenMeterBacklogShares)
	t.Run("DelayedTail", checkTokenMeterDelayedTail)
	m := tokenMeterTestMonitor(t)
	const begin = int64(1796631900)
	// Establish the true empty prefix before the late source rows arrive.
	m.runTokenMeterSourceRound(t.Context(), time.Unix(begin+600, 0))
	base, sizes := tokenMeterWindowFixture(t, m)
	covered := 0
	caughtUp := false
	for tick := 0; tick < 45 && !caughtUp; tick++ {
		now := time.Unix(base+1500+int64(30*tick), 0)
		m.runTokenMeterSourceRound(t.Context(), now)
		for local := range 6 {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			_, err := m.tokenMeterAssessmentRound(ctx, now.Add(time.Duration(5*local)*time.Second))
			cancel()
			if err != nil {
				t.Fatal(err)
			}
		}
		var scan, assess TokenMeterState
		if err := m.storeDB.Where("source_epoch='source-test' AND task='ingest'").Take(&scan).Error; err != nil {
			t.Fatal(err)
		}
		if err := m.storeDB.Where("source_epoch='source-test' AND task='assess'").Take(&assess).Error; err != nil {
			t.Fatal(err)
		}
		for covered < len(sizes) && min(scan.Through, assess.Through) >= base+int64(300*(covered+1)) {
			from := base + int64(300*covered)
			var check struct{ N, First int }
			if err := m.storeDB.Raw("SELECT count(*) n,count(CASE WHEN first_checked_at>0 THEN 1 END) first FROM token_meter_observations WHERE created_at>=? AND created_at<?", from, from+300).Scan(&check).Error; err != nil {
				t.Fatal(err)
			}
			if check.N != sizes[covered] || check.First != check.N {
				t.Fatalf("window %d partial at published frontier: %+v", covered, check)
			}
			t.Logf("real worker rounds, simulated clock: window=%d source=%d unique=%d first=%d source_round=%d fixed_target_gap_sec=%d moving_ingest_lag_sec=%d moving_assess_lag_sec=%d", covered, sizes[covered], check.N, check.First, tick+1, max(int64(0), base+900-min(scan.Through, assess.Through)), now.Unix()/60*60-600-scan.Through, now.Unix()/60*60-600-assess.Through)
			covered++
		}
		target := now.Unix()/60*60 - tokenMeterSealDelay
		caughtUp = covered == len(sizes) && scan.Through == target && assess.Through == target
		if caughtUp {
			t.Logf("simulated clock after final arrivals: round=%d ingest=assess=target=%d", tick+1, target)
		}
	}
	if !caughtUp {
		t.Fatalf("only %d of 3 continuously closed windows caught up", covered)
	}
}

func TestTokenMeterRepairBeforeCoveredPrefix(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	const base = int64(1796631900)
	now := time.Unix(base+900, 0)
	tokenMeterAddTestLog(t, m, 1, base+5, 7, 10, 10, "current-prefix")
	if _, err := m.scanTokenMeterPage(t.Context(), "ingest", now, 500); err != nil {
		t.Fatal(err)
	}
	tokenMeterDrain(t, m, now)
	check := func(want int64) {
		t.Helper()
		var s TokenMeterState
		if err := m.storeDB.Where("source_epoch='source-test' AND task='assess'").Take(&s).Error; err != nil || s.Through != want {
			t.Fatalf("assess through %d, want %d, err=%v", s.Through, want, err)
		}
	}
	check(base + 300)
	// A genuine earlier repair arrives after the continuous prefix has
	// closed. It remains pending but cannot reopen a disjoint interval.
	tokenMeterAddTestLog(t, m, 2, base-2690, 7, 10, 10, "outside-prefix")
	if _, err := m.scanTokenMeterPage(t.Context(), "repair", now, 500); err != nil {
		t.Fatal(err)
	}
	var pending int64
	if err := m.storeDB.Model(&TokenMeterObservation{}).Where("log_id=2 AND checked_at=0").Count(&pending).Error; err != nil || pending != 1 {
		t.Fatal("outside repair", pending, err)
	}
	check(base + 300)
	// A later overlap sweep revisits the covered consumption on its normal
	// stable key. The correction must reopen exactly that timestamp.
	if _, err := m.prodDB.Exec("UPDATE logs SET quota=20 WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	// Complete the pinned sweep and let subsequent overlapping sweeps
	// reach the corrected row on the normal one-window-per-minute schedule.
	later := now
	for tick := 1; tick <= 21; tick++ {
		later = now.Add(time.Duration(tick) * time.Minute)
		if _, err := m.scanTokenMeterPage(t.Context(), "repair", later, 500); err != nil {
			t.Fatal(err)
		}
	}
	check(base + 5)
	tokenMeterDrain(t, m, later)
	check(base + 300)
}
