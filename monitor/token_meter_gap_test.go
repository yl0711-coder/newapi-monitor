package monitor

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func gapFixture(t *testing.T, m *Monitor, now time.Time, start, end int64) string {
	t.Helper()
	epoch := m.cfg.UsageFactsHistorySourceEpoch
	if start <= 0 || end > now.Unix()-600 {
		t.Fatal("unsealed fixture")
	}
	rvCheck(t, m.tokenMeterStore().Create(&TokenMeterState{SourceEpoch: epoch, Task: tokenMeterRepairGapKey(start), WindowFrom: start, WindowTo: end}).Error)
	return fmt.Sprintf("%s:%d:%d", epoch, start, end)
}

func gapProgress(t *testing.T, m *Monitor, at int64) (TokenMeterState, tokenGapProof) {
	t.Helper()
	var s TokenMeterState
	rvCheck(t, m.tokenMeterStore().Where("source_epoch=? AND task=?", m.cfg.UsageFactsHistorySourceEpoch, tokenMeterRepairGapKey(at)).Take(&s).Error)
	p, _, err := loadTokenGapProof(m.tokenMeterStore(), s)
	rvCheck(t, err)
	return s, p
}

func checkSpecificTokenGap(t *testing.T) {
	ctx := t.Context()
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute)
	from := now.Unix() - 7200
	to := from + 600
	// Four identities already exist before this outage, including one
	// subsequently corrected. Two pages will end at the same timestamp.
	for i := int64(1); i <= 4; i++ {
		tokenMeterAddTestLog(t, m, i, from+1, 7, 100, 120, "")
	}
	_, err := m.scanTokenMeterPage(ctx, "live", time.Unix(from+300, 0), 4)
	rvCheck(t, err)
	selector := gapFixture(t, m, now, from, to)
	for _, bad := range []string{"", "wrong:" + selector, selector + "0", strings.Replace(selector, "source-test", "another", 1)} {
		m.cfg.TokenMeterRepairGap = bad
		if m.runTokenGapSlot(ctx, now, 2) {
			t.Fatal("unauthorized range")
		}
	}
	m.cfg.TokenMeterRepairGap = selector
	for _, id := range []int64{5, 6, 7} {
		tokenMeterAddTestLog(t, m, id, from+1, 7, 100, 120, "")
	}
	tokenMeterAddTestLog(t, m, 9, to, 7, 100, 120, "outside")
	_, err = m.prodDB.Exec("UPDATE logs SET quota=180 WHERE id=2")
	rvCheck(t, err)
	step := func() {
		t.Helper()
		if !m.runTokenGapSlot(ctx, now, 2) {
			t.Fatalf("lost slot %+v", m.tokenMeterLastTiming("gap"))
		}
		now = now.Add(31 * time.Second)
	}
	step()
	s, p := gapProgress(t, m, from)
	if s.CursorID != 2 || s.CursorAt != from+1 || s.Through != 0 || p.Corrected != 1 {
		t.Fatalf("cursor %+v %+v %+v", s, p, m.tokenMeterLastTiming("gap"))
	}
	m = restartTailMonitor(t, m)
	if next, _ := gapProgress(t, m, from); next != s {
		t.Fatal("lost checkpoint")
	}
	for i := 0; i < 12 && !p.Verify; i++ {
		step()
		s, p = gapProgress(t, m, from)
	}
	if !p.Verify || p.Scan.Rows != 7 || p.Scan.Quota != "900" || p.Added != 3 || s.Through != 0 {
		t.Fatalf("scan %+v %+v", s, p)
	}
	// Late insertion before the old first key plus a same-total revision.
	tokenMeterAddTestLog(t, m, 8, from, 7, 100, 100, "late")
	_, err = m.prodDB.Exec("UPDATE logs SET quota=CASE id WHEN 1 THEN 180 WHEN 2 THEN 120 END WHERE id IN (1,2)")
	rvCheck(t, err)
	step()
	s, p = gapProgress(t, m, from)
	if s.Error == "" || p.Restarts != 1 || s.Through != 0 || p.Verify {
		t.Fatal("late source not detected", s, p)
	}
	m = restartTailMonitor(t, m)
	for i := 0; i < 20 && s.Through == 0; i++ {
		step()
		s, p = gapProgress(t, m, from)
	}
	if s.Through != to || p.Scan.Rows != 8 || p.Scan.Quota != "1000" || p.Check != p.Scan || p.Added != 4 || p.Corrected != 3 || s.Error != "" {
		t.Fatalf("proof %+v %+v", s, p)
	}
	if gaps, err := tokenMeterReportRepairGaps(m.storeDB, s.SourceEpoch, from, to); err != nil || len(gaps) > 0 {
		t.Fatal(gaps, err)
	}
	states, err := tokenMeterStates(m.storeDB, s.SourceEpoch)
	rvCheck(t, err)
	if states["live"].Through != from+300 || states["ingest"].Through != 0 || states["assess"].Through != 0 || states["repair"].Through != 0 {
		t.Fatal("unrelated watermark advanced")
	}
	h := gin.H{}
	rvCheck(t, m.tokenMeterIngestHealth(m.storeDB, h, states, s.SourceEpoch, now.Unix()))
	if h["last_repair_gap"] != nil || h["facts"] != int64(8) || h["repair_reconciliation"].(map[string]any)["status"] != "reconciled" {
		t.Fatal("inventory", h)
	}
	m = restartTailMonitor(t, m)
	if m.runTokenGapSlot(ctx, now, 2) {
		t.Fatal("reprocessed a closed proof")
	}
	var audits int64
	rvCheck(t, m.storeDB.Model(&TokenMeterAudit{}).Where("action='repair_reconcile'").Count(&audits).Error)
	if audits != 2 {
		t.Fatal(audits)
	}
	t.Logf("reconciled rows=%d quota=%s inserted=%d corrected=%d restarts=%d verified=%d", p.Check.Rows, p.Check.Quota, p.Added, p.Corrected, p.Restarts, s.Through)
}

func checkGapFences(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute)
	ctx := t.Context()
	from := now.Unix() - 14400
	to := from + 300
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, to)
	gapFixture(t, m, now, to+600, to+900)
	for i := int64(1); i <= 3; i++ {
		tokenMeterAddTestLog(t, m, i, from+2, 7, 100, 120, "")
	}
	target, ok := m.tokenGapTarget(now)
	if !ok {
		t.Fatal("selector")
	}
	s, owned, err := m.claimTokenMeter(ctx, target)
	rvCheck(t, err)
	if !owned || m.runTokenGapSlot(ctx, now, 3) {
		t.Fatal("lease takeover")
	}
	m.releaseTokenMeter(ctx, s, "")
	cancelled, stop := context.WithCancel(ctx)
	stop()
	if m.runTokenGapSlot(cancelled, now, 3) {
		t.Fatal("cancelled read")
	}
	m.cfg.TokenMeterMaxObservations = 2
	if !m.runTokenGapSlot(ctx, now, 3) {
		t.Fatal("missing capacity probe")
	}
	s, p := gapProgress(t, m, from)
	if s.Error != "capacity" || s.CursorID != 0 || p.Added != 0 || m.tokenFlow().Added != 0 {
		t.Fatal("partial repair commit", s, p)
	}
	m.cfg.TokenMeterMaxObservations = 10
	_, err = m.prodDB.Exec("ALTER TABLE logs RENAME TO blocked_logs")
	rvCheck(t, err)
	if !m.runTokenGapSlot(ctx, now.Add(time.Minute), 2) {
		t.Fatal("missing retry")
	}
	s, p = gapProgress(t, m, from)
	if !strings.HasPrefix(s.Error, "source_") || s.CursorID != 0 || p.Added != 0 {
		t.Fatal("source failure", s, p)
	}
	_, err = m.prodDB.Exec("ALTER TABLE blocked_logs RENAME TO logs")
	rvCheck(t, err)
	for i := 2; i < 14 && s.Through == 0; i++ {
		m.runTokenMeterSourceRound(ctx, now.Add(time.Duration(i)*time.Minute))
		s, p = gapProgress(t, m, from)
	}
	if s.Through != to || p.Check.Rows != 3 || p.Scan != p.Check || m.tokenFlow().Added != 3 {
		t.Fatal("no scheduler progress", s, p)
	}
	gaps, err := tokenMeterReportRepairGaps(m.storeDB, "source-test", from, to+901)
	rvCheck(t, err)
	if len(gaps) != 1 || gaps[0].From != to+600 {
		t.Fatal("closed unrelated gap", gaps)
	}
}

func checkGapMismatch(t *testing.T) {
	for _, tc := range []string{"missing-quota", "extra-local", "equal-total-substitution", "empty"} {
		t.Run(tc, func(t *testing.T) {
			m := tokenMeterTestMonitor(t)
			now := time.Now().Truncate(time.Minute)
			from := now.Unix() - 7200
			m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, from+60)
			if tc != "empty" {
				tokenMeterAddTestLog(t, m, 1, from+1, 7, 100, 100, "")
			}
			if tc == "missing-quota" {
				_, err := m.prodDB.Exec("UPDATE logs SET quota=NULL")
				rvCheck(t, err)
			}
			if !m.runTokenGapSlot(t.Context(), now, 10) {
				t.Fatal("no scan")
			}
			switch tc {
			case "extra-local":
				rvCheck(t, m.storeDB.Create(&TokenMeterObservation{SourceEpoch: "source-test", LogID: 2, CreatedAt: from + 2}).Error)
			case "equal-total-substitution":
				_, err := m.prodDB.Exec("UPDATE logs SET id=2")
				rvCheck(t, err)
			}
			if !m.runTokenGapSlot(t.Context(), now.Add(time.Minute), 10) {
				t.Fatal("no comparison")
			}
			s, p := gapProgress(t, m, from)
			if tc == "empty" {
				if s.Through != from+60 || p.Check.Rows != 0 || s.Error != "" {
					t.Fatal("empty rescan", s, p)
				}
			} else if s.Through != 0 || s.Error == "" || p.Restarts != 1 {
				t.Fatal("false clearance", s, p)
			}
		})
	}
}

func checkTokenGapPrefixCorrection(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute)
	from := now.Unix() - 14400
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, from+60)
	for id := int64(1); id <= 3; id++ {
		tokenMeterAddTestLog(t, m, id, from+2, 7, 100, 100, "")
	}
	step := func() {
		t.Helper()
		if !m.runTokenGapSlot(t.Context(), now, 2) {
			t.Fatal("no gap slot")
		}
		now = now.Add(time.Minute)
	}
	step()
	step()
	step()
	s, p := gapProgress(t, m, from)
	if s.CursorID != 2 || !p.Verify || p.Check.Rows != 2 {
		t.Fatal("not in verification", s, p)
	}
	// Correct the first two identities with no change to their sum.
	_, err := m.prodDB.Exec("UPDATE logs SET quota=CASE id WHEN 1 THEN 101 ELSE 99 END WHERE id<=2")
	rvCheck(t, err)
	_, err = m.scanTokenMeterPage(t.Context(), "live", time.Unix(from+60, 0), 5)
	rvCheck(t, err)
	m = restartTailMonitor(t, m)
	step()
	s, p = gapProgress(t, m, from)
	if s.Through != 0 || s.Error != "repair_prefix_changed" || p.Restarts != 1 {
		t.Fatal("stale proof", s, p)
	}
	for i := 0; i < 4; i++ {
		step()
	}
	s, p = gapProgress(t, m, from)
	if s.Through != from+60 || p.Check.Rows != 3 || p.Check.Quota != "300" || p.Scan != p.Check || p.Added != 3 {
		t.Fatal("not reverified", s, p)
	}
}

func checkTokenGapExpiryAcrossEpochs(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute)
	from := now.Unix() - 8*86400
	epoch := m.cfg.UsageFactsHistorySourceEpoch
	selector := gapFixture(t, m, now, from, from+60)
	m.cfg.TokenMeterRepairGap = selector
	for id := int64(1); id <= 3; id++ {
		tokenMeterAddTestLog(t, m, id, from+2, 7, 100, 100, "")
	}
	for range 3 {
		if !m.runTokenGapSlot(t.Context(), now, 2) {
			t.Fatal("unavailable gap slot")
		}
		now = now.Add(time.Minute)
	}
	s, p := gapProgress(t, m, from)
	if s.RepairSweepTo != from+60 || !p.Verify || p.Check.Rows != 2 {
		t.Fatal("comparison did not start", s, p)
	}
	// Only the first observation has completed its scheduled checks.
	rvCheck(t, m.storeDB.Exec("UPDATE token_meter_observations SET checked_at=?,first_checked_at=?,next_phase=4,next_check_at=9223372036854775807,wake_reasons=0 WHERE source_epoch=? AND log_id=1", from+3602, from+2, epoch).Error)
	m.cfg.UsageFactsHistorySourceEpoch = "replacement-source"
	m.cfg.TokenMeterRepairGap = ""
	n, err := m.runTokenExpiry(t.Context(), now.Unix()-tokenMeterObservationRetention, false)
	rvCheck(t, err)
	if n.Deleted != 1 || n.Deferred != 0 {
		t.Fatal("wrong expiry batch", n)
	}
	m.cfg.UsageFactsHistorySourceEpoch = epoch
	m.cfg.TokenMeterRepairGap = selector
	m = restartTailMonitor(t, m)
	if !m.runTokenGapSlot(t.Context(), now, 2) {
		t.Fatal("no verification attempt")
	}
	s, p = gapProgress(t, m, from)
	if s.Through != 0 || s.Error != "repair_prefix_changed" || p.Restarts != 1 {
		t.Fatal("old epoch accepted a deleted identity", s, p)
	}
}

func checkTokenGapRollingExpiry(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute)
	from := now.Unix() - 8*86400
	to := from + 3*tokenGapBlockSeconds
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, to)
	m.cfg.TokenMeterMaxObservations = 4
	for i := int64(0); i < 9; i++ {
		tokenMeterAddTestLog(t, m, i+1, from+i/3*tokenGapBlockSeconds+2, 7, 100, 120, "")
	}
	var expired, previous int64
	for turn := 0; turn < 20; turn++ {
		if !m.runTokenGapSlot(t.Context(), now, 2) {
			t.Fatal("no scheduled page", turn)
		}
		tokenMeterDrain(t, m, now)
		n, err := m.runTokenExpiry(t.Context(), now.Unix()-tokenMeterObservationRetention, false)
		rvCheck(t, err)
		expired += n.Deleted
		s, p := gapProgress(t, m, from)
		if s.Error != "" || p.Restarts != 0 || expired > p.Verified.Rows || p.Verified.Rows < previous || s.Through != 0 && p.Verified.Rows != 9 {
			t.Fatal("unverified or premature expiry", turn, n, s, p)
		}
		if previous == 0 && p.Verified.Rows == 3 {
			m = restartTailMonitor(t, m)
			check, after := gapProgress(t, m, from)
			if check != s || after != p || expired != 3 || s.CoverageFrom != from+tokenGapBlockSeconds {
				t.Fatal("first block checkpoint", s, p, expired)
			}
		}
		if s.Through == to {
			if expired != 9 || p.Scan != p.Check || p.Check.Quota != "1080" || p.Added != 9 {
				t.Fatal("wrong signed-off proof or unreleased facts", expired, p)
			}
			t.Logf("3 blocks verified across restart under 4-row cap: rows=%d quota=%s expired=%d", p.Check.Rows, p.Check.Quota, expired)
			return
		}
		previous = p.Verified.Rows
		now = now.Add(30 * time.Second)
	}
	t.Fatal("old gap did not close under rolling retention")
}

func checkTokenGapCompletedBlockCorrection(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute)
	from := now.Unix() - 14400
	to := from + 600
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, to)
	tokenMeterAddTestLog(t, m, 1, from+2, 7, 100, 100, "")
	tokenMeterAddTestLog(t, m, 2, from+302, 7, 100, 120, "")
	step := func() {
		t.Helper()
		if !m.runTokenGapSlot(t.Context(), now, 4) {
			t.Fatal("no gap slot")
		}
		now = now.Add(time.Minute)
	}
	step()
	step()
	s, p := gapProgress(t, m, from)
	if s.CoverageFrom != from+300 || p.Verified.Rows != 1 || s.Through != 0 {
		t.Fatal(s, p)
	}
	_, err := m.prodDB.Exec("UPDATE logs SET quota=130 WHERE id=1")
	rvCheck(t, err)
	_, err = m.scanTokenMeterPage(t.Context(), "live", time.Unix(from+60, 0), 4)
	rvCheck(t, err)
	m = restartTailMonitor(t, m)
	step()
	s, p = gapProgress(t, m, from)
	if s.Through != 0 || s.CursorAt != from || p.Verified.Rows != 0 || s.Error != "repair_prefix_changed" || p.Restarts != 1 {
		t.Fatal("accepted stale signed-off block", s, p)
	}
	for range 6 {
		step()
	}
	s, p = gapProgress(t, m, from)
	if s.Through != to || p.Scan != p.Check || p.Verified.Quota != "250" || p.Check.Rows != 2 {
		t.Fatal("incomplete second proof", s, p)
	}
}

func checkTokenGapLateSourceAcrossBlocks(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute)
	from := now.Unix() - 14400
	to := from + 600
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, to)
	tokenMeterAddTestLog(t, m, 2, from+10, 7, 100, 100, "")
	step := func() {
		t.Helper()
		if !m.runTokenGapSlot(t.Context(), now, 4) {
			t.Fatal("no gap slot")
		}
		now = now.Add(time.Minute)
	}
	step()
	step()
	tokenMeterAddTestLog(t, m, 1, from+10, 7, 100, 120, "")
	step()
	step()
	s, p := gapProgress(t, m, from)
	if s.Through != 0 || !p.Final || p.Verified.Rows != 1 {
		t.Fatal("early clearance", s, p)
	}
	m = restartTailMonitor(t, m)
	step()
	step()
	s, p = gapProgress(t, m, from)
	if s.Through != 0 || s.Error != "repair_source_changed" || p.Restarts != 1 || s.CursorAt != from {
		t.Fatal("missed late row during source confirmation", s, p)
	}
	for range 6 {
		step()
	}
	s, p = gapProgress(t, m, from)
	if s.Through != to || p.Check.Rows != 2 || p.Check.Quota != "220" || p.Seal != p.Check {
		t.Fatal("incomplete proof", s, p)
	}
}

// Keep recent active every round, as on a store with several days of
// unsealed history. The selected gap must progress alongside all four lanes.
func checkTokenGapBusyLanes(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute)
	from := now.Add(-12 * time.Hour).Unix()
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, from+60)
	m.cfg.TokenMeterPageSize = 4
	tokenMeterAddTestLog(t, m, 1, from+2, 7, 100, 120, "")
	baseline := now.Add(-48 * time.Hour)
	for _, task := range []string{"live", "ingest"} {
		_, err := m.scanTokenMeterPage(t.Context(), task, baseline, 4)
		rvCheck(t, err)
	}
	for i := range 24 {
		now = now.Add(time.Minute)
		tokenMeterAddTestLog(t, m, int64(100+i), now.Unix()-1, 7, 100, 120, "")
		m.runTokenMeterSourceRound(t.Context(), now)
	}
	s, p := gapProgress(t, m, from)
	states, err := tokenMeterStates(m.storeDB, s.SourceEpoch)
	rvCheck(t, err)
	if s.Through != from+60 || p.Verified.Rows != 1 || p.Verified.Quota != "120" || states["recent"].Through != now.Unix() ||
		states["live"].Through <= baseline.Unix() || states["ingest"].Through <= baseline.Unix() || states["repair"].LastSuccess == 0 {
		t.Fatal("a collector lost its turns", s, p, states)
	}
}
