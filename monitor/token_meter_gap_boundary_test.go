package monitor

import (
	"fmt"
	"testing"
	"time"
)

func gapSourceCounts(t *testing.T, m *Monitor, from, to int64) (int64, int64, int64, int64) {
	t.Helper()
	var a, b, q, r int64
	rvCheck(t, m.prodDB.QueryRow("SELECT COUNT(*),COALESCE(SUM(quota),0) FROM logs WHERE type=2 AND created_at>=? AND created_at<?", from, to).Scan(&a, &q))
	rvCheck(t, m.tokenMeterStore().Raw("SELECT COUNT(*),COALESCE(SUM(quota),0) FROM token_meter_observations WHERE source_epoch=? AND created_at>=? AND created_at<?", m.cfg.UsageFactsHistorySourceEpoch, from, to).Row().Scan(&b, &r))
	return a, b, q, r
}
func checkGapVerifyWhileSourceChanges(t *testing.T, split bool) {
	for _, width := range []int64{60, 600} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			m := gapBoundaryMonitor(t, split)
			now := time.Now().Truncate(time.Minute)
			from := now.Unix() - 14400
			to := from + width
			m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, to)
			for i := int64(1); i <= 3; i++ {
				tokenMeterAddTestLog(t, m, i, from+2, 7, 100, 100, "")
			}
			step := func() {
				t.Helper()
				if !m.runTokenGapSlot(t.Context(), now, 2) {
					t.Fatal("no gap slot")
				}
				now = now.Add(time.Minute)
			}
			for i := 0; i < 12; i++ {
				step()
				s, p := gapProgress(t, m, from)
				if s.Through != 0 || s.Error != "" {
					t.Fatal("premature", s.Error, s.Through)
				}
				if (width == 60 && p.Verify && p.Check.Rows == 2) || (width == 600 && p.Final && p.Seal.Rows == 2) {
					break
				}
				if i == 11 {
					t.Fatal("no cursor")
				}
			}
			// A newly committed row with a higher ID and an older created_at,
			// while the verification pass still has at least one page to read.
			tokenMeterAddTestLog(t, m, 4, from+1, 7, 100, 120, "late")
			for i := 0; i < 10; i++ {
				step()
				s, p := gapProgress(t, m, from)
				if s.Through == to || s.Error != "" {
					a, b, q, r := gapSourceCounts(t, m, from, to)
					gaps, err := tokenMeterReportRepairGaps(m.tokenMeterStore(), s.SourceEpoch, from, to)
					rvCheck(t, err)
					t.Logf("span=%ds source=%d quota=%d local=%d quota=%d proof_rows=%d closed=%v open_gaps=%d error=%s", width, a, q, b, r, p.Check.Rows, s.Through == to, len(gaps), s.Error)
					if a != 4 || b != 3 || q != 420 || r != 300 || s.Through != 0 || len(gaps) != 1 || s.Error != "repair_source_changed" {
						t.Fatal("closed a still-different range during final verification")
					}
					m = restartTailMonitor(t, m)
					for turn := 0; turn < 18 && s.Through == 0; turn++ {
						step()
						s, p = gapProgress(t, m, from)
					}
					a, b, q, r = gapSourceCounts(t, m, from, to)
					if s.Through != to || p.Verified.Rows != 4 || p.Verified.Quota != "420" || p.Added != 4 || a != b || q != r {
						t.Fatal("did not reconcile late identity", s, p)
					}
					t.Logf("verified=%d quota=%s restarts=%d", p.Verified.Rows, p.Verified.Quota, p.Restarts)
					return
				}
			}
			t.Fatal("no decision")
		})
	}
}

func checkGapHotTail(t *testing.T, split bool) {
	for _, n := range []int64{4, 5} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			m := gapBoundaryMonitor(t, split)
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
			var slots int
			for i := int64(0); i < 48; i++ {
				now = now.Add(time.Minute)
				for k := int64(0); k < n; k++ {
					tokenMeterAddTestLog(t, m, 100+i*10+k, now.Unix()-1, 7, 100, 120, "")
				}
				m.runTokenMeterSourceRound(t.Context(), now)
				if last := m.tokenMeterLastTiming("gap"); last != nil && last.ObservedAt > 0 {
					slots++
				}
			}
			s, p := gapProgress(t, m, from)
			states, err := tokenMeterStates(m.tokenMeterStore(), s.SourceEpoch)
			rvCheck(t, err)
			t.Logf("perRound=%d rows 4/page rounds=48 latestLag=%d liveAdvance=%d ingestAdvance=%d repair=%v gapClaims=%d verified=%d closed=%v hadGapSample=%v", n, now.Unix()-states["recent"].Through, states["live"].Through-baseline.Unix(), states["ingest"].Through-baseline.Unix(), states["repair"].LastSuccess > 0, s.LeaseGeneration, p.Verified.Rows, s.Through == from+60, slots > 0)
			if s.LeaseGeneration == 0 || s.Through != from+60 || p.Verified.Rows != 1 || p.Verified.Quota != "120" || states["live"].Through <= baseline.Unix() || states["ingest"].Through <= baseline.Unix() || states["repair"].LastSuccess == 0 {
				t.Fatal("no gap service even once in four rotations of the claimed 12-round entitlement")
			}
		})
	}
}
func checkGapSingleDenseOldBlock(t *testing.T, split bool) {
	for _, n := range []int64{4, 5} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			m := gapBoundaryMonitor(t, split)
			now := time.Now().Truncate(time.Minute)
			from := now.Unix() - 8*86400
			to := from + 300
			m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, to)
			m.cfg.TokenMeterMaxObservations = 4
			for i := int64(1); i <= n; i++ {
				tokenMeterAddTestLog(t, m, i, from+2, 7, 100, 120, "")
			}
			var expired, blocks int64
			for turn := 1; turn <= 60; turn++ {
				m.runTokenGapSlot(t.Context(), now, 2)
				drainGapQueue(t, m, now)
				e, err := m.runTokenExpiry(t.Context(), now.Unix()-tokenMeterObservationRetention, false)
				rvCheck(t, err)
				expired += e.Deleted
				s, p := gapProgress(t, m, from)
				if s.Error == "capacity" {
					blocks++
				}
				if s.Through == to || turn%15 == 0 {
					t.Logf("rows=%d cap=4 turn=%d added=%d retired=%d capacity=%d scanned=%d matched=%d retry=%d error=%s closed=%v", n, turn, p.Added, expired, blocks, p.Scan.Rows, p.Check.Rows, p.Restarts, s.Error, s.Through == to)
				}
				if s.Through == to {
					if p.Added != n || expired != n || p.Verified.Rows != n || blocks != 0 || p.Restarts != 0 {
						t.Fatal("duplicate repair", p, expired, blocks)
					}
					return
				}
				now = now.Add(time.Minute)
			}
			t.Fatal("no progress under rolling retention")
		})
	}
}

func checkGapRealCadence(t *testing.T, split bool) {
	for _, minuteRows := range []int64{400, 480} {
		t.Run(fmt.Sprint(minuteRows), func(t *testing.T) {
			m := gapBoundaryMonitor(t, split)
			now := time.Now().Truncate(time.Minute)
			from := now.Add(-12 * time.Hour).Unix()
			m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, from+60)
			m.cfg.TokenMeterPageSize = 40
			tokenMeterAddTestLog(t, m, 1, from+2, 7, 100, 120, "")
			baseline := now.Add(-48 * time.Hour)
			for _, task := range []string{"live", "ingest"} {
				_, err := m.scanTokenMeterPage(t.Context(), task, baseline, 40)
				rvCheck(t, err)
			}
			var last, inserted int64
			var ticks, success int
			series := map[time.Duration]int{}
			for i := int64(0); i < 48; i++ {
				if end := now.Unix() / 60 * 60; end != last {
					_, err := m.prodDB.Exec("WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i+1<?) INSERT INTO logs SELECT 1000000+i+?,?+i*60/?,2,42,7,'model-a','group-a',100,10,120,0,'rr-'||i,? FROM n", minuteRows, inserted, end-60, minuteRows, tokenMeterPriceFixture)
					rvCheck(t, err)
					last = end
					inserted += minuteRows
					ticks++
				}
				begin := time.Now()
				m.runTokenMeterSourceRound(t.Context(), now)
				interval := m.tokenSourceInterval(begin)
				series[interval]++
				if lastSample := m.tokenMeterLastTiming("recent"); lastSample != nil && lastSample.Status == "success" {
					success++
				}
				now = now.Add(interval)
			}
			s, p := gapProgress(t, m, from)
			states, err := tokenMeterStates(m.tokenMeterStore(), s.SourceEpoch)
			rvCheck(t, err)
			t.Logf("rowsPerMin=%d maxPage=40 ticks=%d intervals=%v success=%d latestLag=%d liveAdvance=%d ingestAdvance=%d repair=%v gapClaims=%d verified=%d closed=%v", minuteRows, ticks, series, success, last-states["recent"].Through, states["live"].Through-baseline.Unix(), states["ingest"].Through-baseline.Unix(), states["repair"].LastSuccess > 0, s.LeaseGeneration, p.Verified.Rows, s.Through == from+60)
			if s.LeaseGeneration == 0 || s.Through != from+60 || p.Verified.Rows != 1 || p.Verified.Quota != "120" || states["live"].Through <= baseline.Unix() || states["ingest"].Through <= baseline.Unix() || states["repair"].LastSuccess == 0 {
				t.Fatal("reconciliation or ordinary repair starved")
			}
			if success != 48 || last != states["recent"].Through || s.LeaseGeneration != 2 || ticks != 8 {
				t.Fatal("tail or repair entitlement lost", success, last, states["recent"].Through, s.LeaseGeneration, ticks)
			}
		})
	}
}

func checkGapHeadroom(t *testing.T, split bool) {
	m := gapBoundaryMonitor(t, split)
	now := time.Now().Truncate(time.Minute)
	from := now.Unix() - 8*86400
	to := from + 300
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, to)
	m.cfg.TokenMeterMaxObservations = 1000
	_, seedErr := m.prodDB.Exec("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<996) INSERT INTO logs SELECT 1000+i,?,2,42,7,'model-a','group-a',100,10,120,0,'seed-'||i,? FROM n", now.Unix()-59, tokenMeterPriceFixture)
	rvCheck(t, seedErr)
	for i := 0; i < 2; i++ {
		_, seedErr = m.scanTokenMeterPage(t.Context(), "recent", now, 500)
		rvCheck(t, seedErr)
	}
	drainGapQueue(t, m, now)
	free, err := m.tokenHeadroom(m.tokenMeterStore())
	rvCheck(t, err)
	if free != 4 {
		t.Fatal("fixture free", free)
	}
	for i := int64(1); i <= 5; i++ {
		tokenMeterAddTestLog(t, m, i, from+2, 7, 100, 120, "")
	}
	var expired, blocks int64
	for turn := 1; turn <= 60; turn++ {
		m.runTokenGapSlot(t.Context(), now, 2)
		drainGapQueue(t, m, now)
		e, err := m.runTokenExpiry(t.Context(), now.Unix()-tokenMeterObservationRetention, false)
		rvCheck(t, err)
		expired += e.Deleted
		s, p := gapProgress(t, m, from)
		if s.Error == "capacity" {
			blocks++
		}
		if s.Through == to || turn%15 == 0 {
			t.Logf("free_initial=4 of 1000 gapRows=5 turn=%d added=%d expired=%d capacity=%d restarts=%d closed=%v", turn, p.Added, expired, blocks, p.Restarts, s.Through == to)
		}
		if s.Through == to {
			if p.Added != 5 || expired != 5 || p.Verified.Rows != 5 || blocks != 0 || p.Restarts != 0 {
				t.Fatal("retried a verified debit", p, expired, blocks)
			}
			return
		}
		now = now.Add(time.Minute)
	}
	t.Fatal("repeats even though total limit is 200 times the gap")
}

func checkGapMissingQuota(t *testing.T, split bool) {
	m := gapBoundaryMonitor(t, split)
	now := time.Now().Truncate(time.Minute)
	from := now.Unix() - 14400
	to := from + 60
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, to)
	tokenMeterAddTestLog(t, m, 1, from+2, 7, 100, 120, "")
	_, err := m.prodDB.Exec("UPDATE logs SET quota=NULL WHERE id=1")
	rvCheck(t, err)
	for range 2 {
		if !m.runTokenGapSlot(t.Context(), now, 10) {
			t.Fatal("no slot")
		}
		now = now.Add(time.Minute)
	}
	h := map[string]any{}
	rvCheck(t, m.tokenGapHealth(m.tokenMeterStore(), h, now))
	a := h["repair_reconciliation"].(map[string]any)
	t.Logf("status=%v last_error=%v missing_quota=%v inserted=%v scanned=%v matched=%v", a["status"], a["last_error"], a["missing_quota"], a["inserted"], a["scanned"], a["matched"])
	if a["last_error"] != "repair_missing_quota" || a["missing_quota"] != int64(1) || a["status"] != "unverified" {
		t.Fatal("missing quota not counted after failure", a)
	}
	m = restartTailMonitor(t, m)
	rvCheck(t, m.tokenGapHealth(m.tokenMeterStore(), h, now))
	a = h["repair_reconciliation"].(map[string]any)
	if a["missing_quota"] != int64(1) || a["last_error"] != "repair_missing_quota" {
		t.Fatal("lost failure on restart", a)
	}
	_, err = m.prodDB.Exec("UPDATE logs SET quota=0 WHERE id=1")
	rvCheck(t, err)
	for range 2 {
		if !m.runTokenGapSlot(t.Context(), now, 10) {
			t.Fatal("no resumed read")
		}
		now = now.Add(time.Minute)
	}
	rvCheck(t, m.tokenGapHealth(m.tokenMeterStore(), h, now))
	a = h["repair_reconciliation"].(map[string]any)
	s, p := gapProgress(t, m, from)
	if a["status"] != "reconciled" || a["missing_quota"] != int64(0) || s.Through != to || p.Verified.Quota != "0" || p.Corrected != 1 {
		t.Fatal("zero is not missing", s, p, a)
	}
}

func drainGapQueue(t *testing.T, m *Monitor, now time.Time) {
	t.Helper()
	for run := 0; run < 256; run++ {
		n, err := m.assessTokenMeter(t.Context(), now)
		rvCheck(t, err)
		if n == 0 {
			return
		}
	}
	t.Fatal("assessment not drained")
}

func gapBoundaryMonitor(t *testing.T, split bool) *Monitor {
	t.Helper()
	m := tokenMeterTestMonitor(t)
	if split {
		separateTokenMeterTestStore(t, m)
		if m.tokenMeterDB == nil || m.tokenMeterDB == m.storeDB || tokenMeterSchemaCount(t, m.storeDB) != 0 {
			t.Fatal("no independent metering store")
		}
	} else if m.tokenMeterStore() != m.storeDB {
		t.Fatal("legacy fixture has separate store")
	}
	return m
}

func checkGapBoundaries(t *testing.T) {
	for _, split := range []bool{false, true} {
		name := "Legacy"
		if split {
			name = "Split"
		}
		t.Run(name, func(t *testing.T) {
			t.Run("VerifyWhileSourceChanges", func(t *testing.T) { checkGapVerifyWhileSourceChanges(t, split) })
			t.Run("HotTail", func(t *testing.T) { checkGapHotTail(t, split) })
			t.Run("SingleDenseOldBlock", func(t *testing.T) { checkGapSingleDenseOldBlock(t, split) })
			t.Run("RealCadence", func(t *testing.T) { checkGapRealCadence(t, split) })
			t.Run("Headroom", func(t *testing.T) { checkGapHeadroom(t, split) })
			t.Run("MissingQuota", func(t *testing.T) { checkGapMissingQuota(t, split) })
			t.Run("Revisions", func(t *testing.T) { checkGapRevisions(t, split) })
			t.Run("InterruptedCut", func(t *testing.T) { checkGapInterruptedCut(t, split) })
			t.Run("SnapshotLimit", func(t *testing.T) { checkGapSnapshotLimit(t, split) })
		})
	}
}

// Chase corrections that preserve the count and the sum. Deleting a
// debit at the source never authorizes deleting its local evidence.
func checkGapRevisions(t *testing.T, split bool) {
	for _, width := range []int64{60, 600} {
		for _, kind := range []string{"amounts", "identity", "payload", "delete"} {
			t.Run(fmt.Sprintf("%d/%s", width, kind), func(t *testing.T) {
				m := gapBoundaryMonitor(t, split)
				now := time.Now().Truncate(time.Minute)
				from := now.Unix() - 14400
				to := from + width
				m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, to)
				for id := int64(1); id <= 3; id++ {
					tokenMeterAddTestLog(t, m, id, from+2, 7, 100, 100, "")
				}
				step := func() (TokenMeterState, tokenGapProof) {
					t.Helper()
					if !m.runTokenGapSlot(t.Context(), now, 2) {
						t.Fatal("missed slot")
					}
					now = now.Add(time.Minute)
					return gapProgress(t, m, from)
				}
				var s TokenMeterState
				var p tokenGapProof
				for i := 0; i < 12; i++ {
					s, p = step()
					if s.Through != 0 || s.Error != "" {
						t.Fatal("unexpected first pass", s)
					}
					if width == 60 && p.Verify && p.Check.Rows == 2 || width == 600 && p.Final && p.Seal.Rows == 2 {
						break
					}
				}
				if s.CursorID != 2 {
					t.Fatal("fixture not paged", s)
				}
				change := map[string]string{
					"amounts":  "UPDATE logs SET quota=CASE id WHEN 1 THEN 110 ELSE 90 END WHERE id<3",
					"identity": "UPDATE logs SET id=4,created_at=created_at-1 WHERE id=1",
					"payload":  "UPDATE logs SET prompt_tokens=101 WHERE id=1",
					"delete":   "DELETE FROM logs WHERE id=1",
				}
				_, err := m.prodDB.Exec(change[kind])
				rvCheck(t, err)
				for range 5 {
					s, p = step()
					if s.Error != "" || s.Through != 0 {
						break
					}
				}
				if s.Error == "" || s.Through != 0 || p.Restarts != 1 {
					t.Fatal("uncertified close", s, p)
				}
				for i := 0; i < 16 && s.Through == 0; i++ {
					s, p = step()
					if s.Error != "" {
						break
					}
				}
				switch kind {
				case "identity", "delete":
					if s.Through != 0 || s.Error != "repair_identity_mismatch" {
						t.Fatal("extra local debit not protected", s)
					}
					var n int64
					rvCheck(t, m.tokenMeterStore().Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id=1", s.SourceEpoch).Count(&n).Error)
					if n != 1 {
						t.Fatal("lost local debit")
					}
				default:
					if s.Through != to || p.Corrected == 0 || p.Verified.Rows != 3 || p.Verified.Quota != "300" {
						t.Fatal("correction not verified", s, p)
					}
				}
			})
		}
	}
}

func checkGapInterruptedCut(t *testing.T, split bool) {
	m := gapBoundaryMonitor(t, split)
	now := time.Now().Truncate(time.Minute)
	from := now.Unix() - 8*86400
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, from+60)
	m.cfg.TokenMeterMaxObservations = 3
	for id := int64(1); id <= 7; id++ {
		tokenMeterAddTestLog(t, m, id, from+1, 7, 100, 120, "")
	}
	step := func() (TokenMeterState, tokenGapProof) {
		t.Helper()
		if !m.runTokenGapSlot(t.Context(), now, 2) {
			s, p := gapProgress(t, m, from)
			t.Fatal("slot", s, p, m.tokenMeterLastTiming("gap"))
		}
		now = now.Add(time.Minute)
		return gapProgress(t, m, from)
	}
	step()
	s, p := step()
	if s.Through != 0 || p.CutID != 3 || !p.Verify || p.Scan.Rows != 3 {
		t.Fatal("headroom cut", s, p)
	}
	m = restartTailMonitor(t, m)
	step()
	s, p = step()
	if p.VerifiedID != 3 || s.CursorID != 3 || s.Through != 0 {
		t.Fatal("did not sign off prefix", s, p)
	}
	// Before their first assessment the three historical facts cannot expire.
	e, err := m.runTokenExpiry(t.Context(), now.Unix()-tokenMeterObservationRetention, true)
	rvCheck(t, err)
	if e.Deleted != 0 {
		t.Fatal("released pending work", e)
	}
	for range 2 {
		m.runTokenGapSlot(t.Context(), now, 2)
		now = now.Add(time.Minute)
		s, p = gapProgress(t, m, from)
		if s.CursorID != 3 || p.VerifiedID != 3 || p.Added != 3 || p.Restarts != 0 || s.Error != "capacity" {
			t.Fatal("lost full-store checkpoint", s, p)
		}
	}
	m = restartTailMonitor(t, m)
	var expired int64
	for i := 0; i < 24; i++ {
		drainGapQueue(t, m, now)
		e, err = m.runTokenExpiry(t.Context(), now.Unix()-tokenMeterObservationRetention, i%2 == 0)
		rvCheck(t, err)
		expired += e.Deleted
		headroom, err := m.tokenHeadroom(m.tokenMeterStore())
		rvCheck(t, err)
		t.Logf("turn=%d through=%d cursor=%d verified=%d expired=%d free=%d failure=%s", i, s.Through, s.CursorID, p.VerifiedID, expired, headroom, s.Error)
		if expired > p.Verified.Rows {
			t.Fatal("expired unverified suffix", expired, p)
		}
		if s.Through != 0 {
			break
		}
		if headroom == 0 && s.Error == "capacity" {
			// A late first check schedules its final comparison for at
			// least now+1. No capacity is available until that work commits.
			if m.runTokenGapSlot(t.Context(), now, 2) {
				t.Fatal("reclaimed the same blocked page")
			}
			next, held := gapProgress(t, m, from)
			if held != p || next.LeaseGeneration != s.LeaseGeneration || next.CursorID != s.CursorID {
				t.Fatal("blocked page moved", next, held)
			}
			now = now.Add(time.Minute)
			continue
		}
		s, p = step()
	}
	if s.Through != from+60 || p.Verified.Rows != 7 || p.Verified.Quota != "840" || p.Added != 7 || p.Restarts != 0 || expired != 7 {
		t.Fatal("retry across verified prefix", s, p, expired)
	}
}

func checkGapSnapshotLimit(t *testing.T, split bool) {
	m := gapBoundaryMonitor(t, split)
	now := time.Now().Truncate(time.Minute)
	from := now.Unix() - 14400
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, from+60)
	m.cfg.TokenMeterPageSize = 2
	for id := int64(1); id <= 3; id++ {
		tokenMeterAddTestLog(t, m, id, from+1, 7, 100, 120, "")
	}
	for range 4 {
		m.runTokenGapSlot(t.Context(), now, 2)
		now = now.Add(time.Minute)
	}
	s, p := gapProgress(t, m, from)
	if s.Error != "repair_snapshot_limit" || s.Through != 0 || p.Check.Rows != 2 || p.Scan.Rows != 3 || p.Restarts != 0 {
		t.Fatal("unproven range certified", s, p)
	}
	m = restartTailMonitor(t, m)
	for range 5 {
		m.runTokenGapSlot(t.Context(), now, 2)
		now = now.Add(time.Minute)
	}
	s2, p2 := gapProgress(t, m, from)
	if p != p2 || s2.CursorID != s.CursorID || s2.Through != 0 || s2.LeaseGeneration != s.LeaseGeneration ||
		m.runTokenGapSlot(t.Context(), now.Add(15*time.Minute), 2) {
		t.Fatal("repeated an unprovable source read", s2, p2)
	}
	// Restore the normal test budget. No change to progress or source.
	m.cfg.TokenMeterPageSize = 500
	if !m.runTokenGapSlot(t.Context(), now.Add(10*time.Minute), 2) {
		t.Fatal("snapshot retry lost")
	}
	s, p = gapProgress(t, m, from)
	if s.Through != from+60 || p.Added != 3 || p.Verified.Rows != 3 {
		t.Fatal("proof did not resume", s, p)
	}
}
