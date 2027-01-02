package monitor

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func readTokenMeterRepairPage(t *testing.T, m *Monitor, tick int64) TokenMeterState {
	t.Helper()
	if _, err := m.scanTokenMeterPage(t.Context(), "repair", time.Unix(tick, 0), 1); err != nil {
		t.Fatal(err)
	}
	var s TokenMeterState
	if err := m.storeDB.Where("source_epoch='source-test' AND task='repair'").Take(&s).Error; err != nil {
		t.Fatal(err)
	}
	return s
}

func TestTokenMeterRepairAfterLongIdle(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	const base = int64(1796631900)
	var last TokenMeterState
	for i := range int64(10) {
		last = readTokenMeterRepairPage(t, m, base+i*60)
	}
	if last.WindowTo != 0 || last.CursorAt != last.RepairSweepTo {
		t.Fatal("expected a completed sweep", last)
	}
	const stop = 8 * 86400
	resume := last.LastSuccess + stop
	start := resume/60*60 - tokenMeterRepairLookback
	tokenMeterAddTestLog(t, m, 501, last.CursorAt+30, 7, 100, 600000, "outside-repair")
	for _, id := range []int64{502, 503} {
		tokenMeterAddTestLog(t, m, id, start+30, 7, 100, 600000, fmt.Sprint("retained-page-", id))
	}
	page := readTokenMeterRepairPage(t, m, resume)
	if page.CoverageFrom != start || page.WindowFrom != start || page.CursorAt != start+30 || page.CursorID != 502 || page.Through != last.Through {
		t.Fatal("long stop did not pin the recent window and its exact page key", page)
	}
	source := m.prodDB
	m.cfg.SessionSecret = strings.Repeat("fixture-", 6)
	f := &tokenMeterWebFixture{m: m, root: m.signSession("local", roleRoot, time.Now().Unix())}
	reopenTokenMeterHTTPFixture(t, f)
	m = f.m
	m.prodDB = source
	checkTokenMeterReportedGap(t, f, last.CursorAt, start)
	// Even a second long outage cannot change an in-flight page's bounds.
	tail := readTokenMeterRepairPage(t, m, resume+stop)
	if tail.Through != start+300 || tail.CursorAt != start+300 || tail.WindowTo != 0 || tail.RepairSweepTo != page.RepairSweepTo {
		t.Fatal("second source page did not resume after restart", tail)
	}
	var totals struct{ N, Old, Quota int64 }
	if err := m.storeDB.Raw("SELECT count(*) n,sum(log_id=501) old,sum(quota) quota FROM token_meter_observations WHERE source_epoch='source-test'").Scan(&totals).Error; err != nil || totals.N != 2 || totals.Old != 0 || totals.Quota != 1200000 {
		t.Fatal("old consumption re-read or resumed page lost", totals, err)
	}
	t.Logf("8-day idle after completed sweep: skipped repair [%d,%d), health and selected reports match after SQLite reopen; 8-day idle during page: resumed after ID %d, rows=%d quota=%d", last.CursorAt, start, page.CursorID, totals.N, totals.Quota)
}

func checkTokenMeterReportedGap(t *testing.T, f *tokenMeterWebFixture, from, to int64) {
	t.Helper()
	h := tokenWebJSON(t, f.request(t, "health", f.root, "", nil, 200))
	checkGap := func(v any) {
		t.Helper()
		g := tokenObj(v)
		if g["from"] != float64(from) || g["to"] != float64(to) {
			t.Fatalf("wrong persisted repair gap %+v", v)
		}
	}
	checkGap(h["last_repair_gap"])
	for _, bounds := range [][2]int64{{from - 60, from}, {from, from + 60}, {to - 60, to + 60}, {to, to + 60}} {
		q := gin.H{"source_epoch": "source-test", "from": bounds[0], "to": bounds[1]}
		r := tokenWebJSON(t, f.request(t, "detection/query", f.root, "", q, 200))
		gaps, _ := tokenObj(r["summary"])["repair_gaps"].([]any)
		if bounds[0] < to && from < bounds[1] {
			if len(gaps) != 1 {
				t.Fatal("expected matching historical gap", bounds, gaps)
			}
			checkGap(gaps[0])
		} else if len(gaps) != 0 {
			t.Fatal("other time range marked incomplete", bounds, gaps)
		}
	}
}

func TestTokenMeterRepairHandoffAfterIdleLastPage(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	const origin = int64(1796631900)
	const oldEnd = origin - 600
	const resume = origin + 600 + 2*86400
	const next = resume + 60
	const start, end = next - 3600, next - 600
	for _, id := range []int64{501, 502} {
		tokenMeterAddTestLog(t, m, id, oldEnd-10, 7, 100, 600000, fmt.Sprint("page-", id))
	}
	var page TokenMeterState
	for i := range int64(10) {
		page = readTokenMeterRepairPage(t, m, origin+60*i)
	}
	if page.WindowTo != oldEnd || page.RepairSweepTo != oldEnd || page.CursorAt != oldEnd-10 || page.CursorID != 501 {
		t.Fatal("expected a partial final window", page)
	}
	// Replaying the first page would overwrite its previously collected amount.
	if _, err := m.prodDB.Exec("UPDATE logs SET quota=1 WHERE id=501"); err != nil {
		t.Fatal(err)
	}
	tokenMeterAddTestLog(t, m, 503, oldEnd+30, 7, 100, 600000, "outside-repair")
	tokenMeterAddTestLog(t, m, 504, end-1, 7, 100, 600000, "inside-repair")
	source := m.prodDB
	m.cfg.SessionSecret = strings.Repeat("fixture-", 6)
	f := &tokenMeterWebFixture{m: m, root: m.signSession("local", roleRoot, time.Now().Unix())}
	reopen := func() {
		t.Helper()
		reopenTokenMeterHTTPFixture(t, f)
		m = f.m
		m.prodDB = source
	}
	reopen()
	closed := readTokenMeterRepairPage(t, m, resume)
	if closed.LastSuccess != resume || closed.CursorAt != oldEnd || closed.Through != oldEnd || closed.WindowTo != 0 || closed.RepairSweepTo != oldEnd {
		t.Fatal("resumed last page did not commit its success and original endpoint", closed)
	}
	reopen() // Crash after the old page commit, before selecting the next sweep.
	for i := range int64(10) {
		page = readTokenMeterRepairPage(t, m, next+i*60)
		if page.CoverageFrom != start || page.RepairSweepTo != end || page.Through != start+(i+1)*300 {
			t.Fatal("wrong new sweep bounds or committed progress", i, page)
		}
	}
	reopen()
	checkTokenMeterReportedGap(t, f, oldEnd, start)
	tokenMeterDrain(t, m, time.Unix(next+600, 0))
	fs := tokenMeterTestFacts(t, m)
	if len(fs) != 3 {
		t.Fatalf("got %d current debits, want two old pages and one recent debit", len(fs))
	}
	for i, id := range []int64{501, 502, 504} {
		if fs[i].LogID != id || fs[i].ActualQuota == nil || *fs[i].ActualQuota != 600000 {
			t.Fatalf("incorrect published debit for expected ID %d", id)
		}
	}
	var old int64
	if err := m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch='source-test' AND log_id=503").Count(&old).Error; err != nil || old != 0 {
		t.Fatal("outside-window debit was read", old, err)
	}
	t.Logf("SQLite reopened after old page commit: last_success=%d, old IDs=[501 502] quota=[600000 600000], outside-window ID 503=%d, new scan=[%d,%d) span=%ds, report gap=[%d,%d)", closed.LastSuccess, old, start, end, end-start, oldEnd, start)
}

func TestTokenMeterRepairGapRestart(t *testing.T) {
	t.Run("ExactRescan", checkSpecificTokenGap)
	t.Run("Fences", checkGapFences)
	t.Run("Mismatch", checkGapMismatch)
	t.Run("VerifiedPrefixCorrection", checkTokenGapPrefixCorrection)
	t.Run("ExpiryAcrossEpochs", checkTokenGapExpiryAcrossEpochs)
	t.Run("RollingExpiry", checkTokenGapRollingExpiry)
	t.Run("CompletedBlockCorrection", checkTokenGapCompletedBlockCorrection)
	t.Run("LateSourceAcrossBlocks", checkTokenGapLateSourceAcrossBlocks)
	t.Run("FourBusyLanes", checkTokenGapBusyLanes)
	t.Run("Reconciliation", checkGapBoundaries)
	m := tokenMeterTestMonitor(t)
	const base = int64(1796631900)
	const from = base - 600 // 16:15 Beijing
	const to = from + 300
	const at = from + 30
	scan := func(task string, tick int64) {
		t.Helper()
		if _, err := m.scanTokenMeterPage(t.Context(), task, time.Unix(tick, 0), 250); err != nil {
			t.Fatal(task, err)
		}
	}
	// Complete the first 50-minute repair sweep. Its end precedes
	// the next sweep's one-hour lookback by a whole five-minute bucket.
	for i := range int64(10) {
		scan("repair", base+i*60)
	}
	if _, err := m.prodDB.Exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<250)
INSERT INTO logs SELECT i,?,2,42,7,'model-a','group-a',100,10,120,0,'',NULL FROM n`, at); err != nil {
		t.Fatal(err)
	}
	scan("live", to)
	scan("ingest", to+600)
	tokenMeterAddTestLog(t, m, 251, at, 7, 100, 600000, "late-sweep-gap")
	const nextRound = to + 3600
	scan("repair", nextRound)

	source := m.prodDB
	f := &tokenMeterWebFixture{m: m}
	reopenTokenMeterHTTPFixture(t, f)
	m = f.m
	m.prodDB = source
	state := func() TokenMeterState {
		t.Helper()
		var s TokenMeterState
		if err := m.storeDB.Where("source_epoch='source-test' AND task='repair'").Take(&s).Error; err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := state()
	if first.CoverageFrom != from || first.Through != from || first.WindowFrom != from || first.WindowTo != to ||
		first.RepairSweepTo != nextRound-600 || first.CursorAt != at || first.CursorID != 250 {
		t.Fatalf("partial gap or stable page key lost: %+v", first)
	}
	scan("repair", nextRound+30)
	done := state()
	if done.Through != to || done.CursorAt != to || done.WindowTo != 0 || done.RepairSweepTo != first.RepairSweepTo {
		t.Fatalf("gap did not complete on the next page: %+v", done)
	}
	var totals struct{ N, Late, Quota int64 }
	if err := m.storeDB.Raw(`SELECT count(*) n,sum(log_id=251) late,sum(quota) quota FROM token_meter_observations
WHERE source_epoch='source-test' AND created_at>=? AND created_at<?`, from, to).Scan(&totals).Error; err != nil {
		t.Fatal(err)
	}
	if totals.N != 251 || totals.Late != 1 || totals.Quota != 250*120+600000 {
		t.Fatalf("gap replays changed counts or debits: %+v", totals)
	}
	tokenMeterDrain(t, m, time.Unix(nextRound+30, 0))
	var published struct{ N, Quota int64 }
	if err := m.storeDB.Raw(`SELECT count(*) n,sum(actual_quota) quota FROM token_meter_findings
WHERE source_epoch='source-test' AND log_id=251 AND current=1 AND risk=1`).Scan(&published).Error; err != nil {
		t.Fatal(err)
	}
	if published.N != 1 || published.Quota != 600000 {
		t.Fatalf("late consumption did not publish exactly one monetary contribution: %+v", published)
	}
	t.Logf("page_limit=250 gap=[%d,%d) restart_cursor=(%d,%d) through_before=%d through_after=%d late=%d/1 distinct_debits=%d quota=%d current_late_debits=%d late_quota=%d",
		from, to, first.CursorAt, first.CursorID, first.Through, done.Through, totals.Late, totals.N, totals.Quota, published.N, published.Quota)
}

func TestTokenMeterRepairLegacyPageAfterClockRollback(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute)
	start := now.Unix() - 3600
	for _, id := range []int64{1, 2} {
		tokenMeterAddTestLog(t, m, id, start+30, 7, 100, 600000, fmt.Sprint("legacy-", id))
	}
	if more, err := m.scanTokenMeterPage(t.Context(), "repair", now, 1); err != nil || !more {
		t.Fatal("seed partial source page", more, err)
	}
	// Recreate the legacy layout, including its initial five-minute
	// high-water placeholder, with a genuine page and its facts on disk.
	if err := m.storeDB.Exec("ALTER TABLE token_meter_states DROP COLUMN repair_sweep_to").Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Exec("UPDATE token_meter_states SET through=?,coverage_from=? WHERE task='repair'", now.Unix()-300, now.Unix()-300).Error; err != nil {
		t.Fatal(err)
	}
	source := m.prodDB
	f := &tokenMeterWebFixture{m: m}
	reopenTokenMeterHTTPFixture(t, f)
	m = f.m
	m.prodDB = source
	if err := migrateTokenMeterMain(m.storeDB); err != nil {
		t.Fatal(err)
	}
	check := func(at int64) TokenMeterState {
		t.Helper()
		if _, err := m.scanTokenMeterPage(t.Context(), "repair", time.Unix(at, 0), 1); err != nil {
			t.Fatal(err)
		}
		var s TokenMeterState
		if err := m.storeDB.Where("source_epoch='source-test' AND task='repair'").Take(&s).Error; err != nil {
			t.Fatal(err)
		}
		return s
	}
	held := check(start + 899) // Its end is one second short of the ten-minute seal.
	if held.WindowFrom != start || held.WindowTo != start+300 || held.RepairSweepTo != held.WindowTo ||
		held.Through != start || held.CursorAt != start+30 || held.CursorID != 1 || held.LastSuccess != now.Unix() || m.tokenMeterLastTiming("repair") != nil {
		t.Fatalf("legacy page changed or queried ahead of seal: %+v", held)
	}
	if _, err := source.Exec("UPDATE logs SET quota=1 WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	done := check(start + 900)
	if done.CursorAt != start+300 || done.WindowTo != 0 || done.Through != start+300 {
		t.Fatalf("migrated page did not finish: %+v", done)
	}
	var quota int64
	if err := m.storeDB.Raw("SELECT sum(quota) FROM token_meter_observations WHERE source_epoch='source-test'").Scan(&quota).Error; err != nil || quota != 1200000 {
		t.Fatalf("previous page was repeated or second row missed: quota=%d err=%v", quota, err)
	}
	next := check(start + 840) // The clock moved back across the last success again.
	cool := check(start + 870)
	if next.LastSuccess != start+840 || next.WindowTo != 0 || cool.CursorAt != next.CursorAt || cool.LastSuccess != next.LastSuccess {
		t.Fatalf("new sweep did not resume its normal spacing after rollback: next=%+v cool=%+v", next, cool)
	}
	t.Log("old-schema partial page retained both debits through migration, backward wall clock waited for seal, next overlapping sweep resumed with the regular cooldown")
}

func TestTokenMeterRepairCursorRestartAndRepeatedDebit(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute)
	start := now.Unix() - 3600
	for i, at := range []int64{start + 30, start + 30, now.Unix() - 1200, now.Unix() - 120} {
		tokenMeterAddTestLog(t, m, int64(i+1), at, 7, 100, 600000, fmt.Sprint("repair-sample-", i+1))
	}
	state := func(task string) TokenMeterState {
		t.Helper()
		var s TokenMeterState
		if err := m.storeDB.Where("source_epoch='source-test' AND task=?", task).Take(&s).Error; err != nil {
			t.Fatal(err)
		}
		return s
	}
	reopen := func() {
		t.Helper()
		source := m.prodDB
		f := &tokenMeterWebFixture{m: m}
		reopenTokenMeterHTTPFixture(t, f)
		m = f.m
		m.prodDB = source
	}
	if _, err := m.prodDB.Exec("ALTER TABLE logs RENAME TO repair_source"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.scanTokenMeterPage(t.Context(), "repair", now, 1); err == nil {
		t.Fatal("repair reported success with unavailable source")
	}
	reopen()
	first := state("repair")
	if first.CoverageFrom != start || first.RepairSweepTo != now.Unix()-600 || first.WindowFrom != start ||
		first.WindowTo != start+300 || first.CursorAt != start || first.CursorID != 0 || first.LastSuccess != 0 || first.Error == "" {
		t.Fatalf("failed first window not retained after restart: %+v", first)
	}
	if _, err := m.prodDB.Exec("ALTER TABLE repair_source RENAME TO logs"); err != nil {
		t.Fatal(err)
	}
	if more, err := m.scanTokenMeterPage(t.Context(), "repair", now.Add(time.Minute), 1); err != nil || !more {
		t.Fatal("first page after restart", more, err)
	}
	reopen()
	next := state("repair")
	if next.WindowFrom != start || next.RepairSweepTo != first.RepairSweepTo || next.CursorAt != start+30 || next.CursorID != 1 {
		t.Fatalf("partial page lost its stable key: %+v", next)
	}
	for tick := 3; tick <= 60; tick++ {
		at := now.Add(time.Duration(tick) * 30 * time.Second)
		m.runTokenMeterSourceRound(t.Context(), at)
		if tick == 28 {
			tokenMeterDrain(t, m, at)
			if got := tokenMeterTestFacts(t, m); len(got) != 4 {
				t.Fatalf("first sweep and independent readers recorded %d/4 findings", len(got))
			}
			// This previously read request predates the ingest and live cursors.
			if _, err := m.prodDB.Exec("UPDATE logs SET quota=800000 WHERE id=3"); err != nil {
				t.Fatal(err)
			}
		}
	}
	end := now.Add(30 * time.Minute)
	tokenMeterDrain(t, m, end)
	var count struct{ N, Quota int64 }
	if err := m.storeDB.Raw("SELECT count(*) n,sum(quota) quota FROM token_meter_observations WHERE source_epoch='source-test'").Scan(&count).Error; err != nil {
		t.Fatal(err)
	}
	var current struct{ N, Quota int64 }
	if err := m.storeDB.Raw("SELECT count(*) n,sum(actual_quota) quota FROM token_meter_findings WHERE source_epoch='source-test' AND current=1").Scan(&current).Error; err != nil {
		t.Fatal(err)
	}
	if count.N != 4 || count.Quota != 2600000 || current != count {
		t.Fatalf("replayed observations %+v, current billable findings %+v", count, current)
	}
	live, sealed := state("live"), state("ingest")
	if live.Through != end.Unix() || sealed.Through != end.Unix()-600 || live.Error != "" || sealed.Error != "" {
		t.Fatalf("independent lane ends live=%d ingest=%d at %d", live.Through, sealed.Through, end.Unix())
	}
	t.Logf("first-page and partial-page SQLite restarts, stable key preserved; %d current debits, %d quota after correction, live=%d, ingest=%d", current.N, current.Quota, live.Through, sealed.Through)
}
