package monitor

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"
	"time"

	sqlite "github.com/glebarez/go-sqlite"
)

// The isolated SQLite source has HEX and window functions, but no SHA2.
// Only this scalar is substituted. Hash construction and ordered grouping
// are exercised by the source SQL, independently of the Go row encoder.
func init() {
	sqlite.MustRegisterDeterministicScalarFunction("token_gap_sha", 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		s, ok := args[0].(string)
		if !ok {
			return nil, errTokenGapUnproven
		}
		return tokenMeterHash([]byte(s)), nil
	})
}

func seedGapManifest(t *testing.T, m *Monitor, now time.Time, n, width, padding int) int64 {
	t.Helper()
	from := now.Unix() - 14400
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, from+int64(width))
	m.cfg.TokenMeterPageSize = 500
	_, err := m.prodDB.Exec(`WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?)
        INSERT INTO logs SELECT i,?+((i-1)*?/?),2,42,7,'model-a','group-a',100,10,120,0,'seed-'||i,? FROM n`, n, from, width, n, tokenMeterPriceFixture+strings.Repeat(" ", padding))
	rvCheck(t, err)
	return from
}

func TestTokenMeterRepairLargeRange(t *testing.T) {
	t.Run("OrderedTree", checkGapTreeSizes)
	for _, split := range []bool{false, true} {
		for _, tt := range []struct{ size, width, padding int }{{500, 60, 0}, {501, 60, 0}, {501, 600, 0}, {96, 60, 14000}, {2388, 300, 0}} {
			t.Run(fmt.Sprintf("split%t/n%d-w%d-b%d", split, tt.size, tt.width, tt.padding), func(t *testing.T) {
				m := gapBoundaryMonitor(t, split)
				now := time.Now().Truncate(time.Minute)
				from := seedGapManifest(t, m, now, tt.size, tt.width, tt.padding)
				to := from + int64(tt.width)
				resumed := false
				for turn := 0; turn < 60; turn++ {
					if !m.runTokenGapSlot(t.Context(), now, 500) {
						t.Fatal("no admission", turn)
					}
					now = now.Add(time.Minute)
					s, p := gapProgress(t, m, from)
					if s.Error != "" || p.Restarts != 0 {
						t.Fatal("lost progress", s.Error, p.Restarts, m.tokenMeterLastTiming("gap"))
					}
					if s.Through != 0 {
						break
					}
					if !resumed && p.Final && p.Wire.Rows > 0 && !p.Manifest {
						m = restartTailMonitor(t, m)
						if next, proof := gapProgress(t, m, from); next != s || proof != p {
							t.Fatal("lost partial source seal")
						}
						resumed = true
					}
				}
				s, p := gapProgress(t, m, from)
				a, b, c, d := gapSourceCounts(t, m, from, to)
				gaps, err := tokenMeterReportRepairGaps(m.tokenMeterStore(), s.SourceEpoch, from, to)
				rvCheck(t, err)
				t.Logf("source=%d local=%d amount=%d/%d scanned=%d matched=%d claims=%d resumed=%v through=%d error=%s", a, b, c, d, p.Scan.Rows, p.Check.Rows, s.LeaseGeneration, resumed, s.Through, s.Error)
				if a != int64(tt.size) || a != b || c != d || c != 120*a || p.Added != a || p.Check != p.Scan || p.Verified.Rows != a || s.Through != to || len(gaps) != 0 {
					t.Fatal("incomplete proof", s, p)
				}
				if tt.size != 500 && (!resumed || p.Wire.Rows != a || p.Seal != p.Verified) {
					t.Fatal("missing ordered source seal", p)
				}
				if m.runTokenGapSlot(t.Context(), now.Add(time.Hour), 500) {
					t.Fatal("closed gap replay")
				}
			})
		}
	}
}

func TestTokenMeterRepairSourceFence(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprintf("split%t/treeChanges", split), func(t *testing.T) { checkGapTreeChanges(t, split) })
		for kind, stmt := range map[string]string{
			"late":          "UPDATE logs SET type=2 WHERE id=90",
			"payload":       "UPDATE logs SET prompt_tokens=105 WHERE id=1",
			"equalAmount":   "UPDATE logs SET quota=CASE id WHEN 1 THEN 0 ELSE 240 END WHERE id IN (1,2)",
			"delete":        "DELETE FROM logs WHERE id=1",
			"identity":      "UPDATE logs SET id=99 WHERE id=1",
			"null":          "UPDATE logs SET quota=NULL WHERE id=1",
			"local":         "UPDATE logs SET quota=10 WHERE id=1",
			"weakIsolation": "PRAGMA read_uncommitted=1",
		} {
			t.Run(fmt.Sprintf("split%t/%s", split, kind), func(t *testing.T) {
				m := gapBoundaryMonitor(t, split)
				now := time.Now().Truncate(time.Minute)
				from := seedGapManifest(t, m, now, 33, 600, 0)
				m.cfg.TokenMeterPageSize = 12
				tokenMeterAddTestLog(t, m, 90, from, 7, 100, 120, "late")
				_, err := m.prodDB.Exec("UPDATE logs SET type=1 WHERE id=90")
				rvCheck(t, err)
				step := func() (TokenMeterState, tokenGapProof) {
					t.Helper()
					if !m.runTokenGapSlot(t.Context(), now, 12) {
						t.Fatal("no admission")
					}
					now = now.Add(time.Minute)
					return gapProgress(t, m, from)
				}
				var s TokenMeterState
				var p tokenGapProof
				for range 30 {
					s, p = step()
					if s.Error != "" || s.Through != 0 {
						t.Fatal("early close", s, p)
					}
					if p.Manifest {
						break
					}
				}
				if !p.Manifest || p.Seal.Rows != 33 || p.Wire.Rows != 33 || s.Through != 0 {
					t.Fatal("no durable manifest", s, p)
				}
				m = restartTailMonitor(t, m)
				m.prodDB.SetMaxOpenConns(1)
				_, err = m.prodDB.Exec(stmt)
				rvCheck(t, err)
				if kind == "weakIsolation" {
					checkGapWeakRead(t, m, now, from, p)
					return
				}
				expected := "repair_source_changed"
				if kind == "local" {
					_, err = m.scanTokenMeterPage(t.Context(), "live", time.Unix(from+60, 0), 12)
					rvCheck(t, err)
					expected = "repair_prefix_changed"
				}
				s, p = step()
				if s.Through != 0 || s.Error != expected || p.Restarts != 1 || p.Verified.Rows != 0 || p.Wire.Rows != 0 {
					t.Fatal("mutated prefix accepted", s, p)
				}
				if kind == "late" || kind == "payload" || kind == "equalAmount" {
					for range 35 {
						s, p = step()
						if s.Through != 0 || s.Error != "" {
							break
						}
					}
					a, b, c, d := gapSourceCounts(t, m, from, from+600)
					if s.Through != from+600 || a != b || c != d || a != p.Verified.Rows {
						t.Fatal("reconciliation after change", s, p, a, b, c, d)
					}
				}
			})
		}
	}
}

func TestTokenMeterRepairFullReplay(t *testing.T) {
	for _, split := range []bool{false, true} {
		for _, kind := range []string{"kept", "deleted", "moved", "nonDebit", "noLocalSignal"} {
			t.Run(fmt.Sprintf("split%t/%s", split, kind), func(t *testing.T) { checkGapRetiredWait(t, split, kind) })
		}
		for _, kind := range []string{"live", "corrected", "partial"} {
			t.Run(fmt.Sprintf("split%t/%s", split, kind), func(t *testing.T) {
				m := gapBoundaryMonitor(t, split)
				now := time.Now().Truncate(time.Minute)
				old := now.Add(-8 * 24 * time.Hour)
				from := now.Unix() - 7200
				to := from + 60
				m.cfg.TokenMeterMaxObservations = 2
				tokenMeterAddTestLog(t, m, 1, old.Unix()-15, 7, 100, 120, "")
				_, err := m.scanTokenMeterPage(t.Context(), "recent", old, 10)
				rvCheck(t, err)
				drainGapQueue(t, m, now.Add(-10*time.Minute))
				drainGapQueue(t, m, now)
				m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, to)
				for id := int64(2); id <= 3; id++ {
					tokenMeterAddTestLog(t, m, id, from+1, 7, 100, 120, "")
				}
				m.runTokenGapSlot(t.Context(), now, 500)
				s, p := gapProgress(t, m, from)
				if s.Error != "capacity" || p.WaitID != 2 || s.CursorID != 0 {
					t.Fatal("no blocked identity", s, p)
				}
				expire := func() {
					t.Helper()
					e, err := m.runTokenExpiry(t.Context(), now.Unix()-tokenMeterObservationRetention, true)
					rvCheck(t, err)
					if e.Deleted != 1 {
						t.Fatal("retired pending or missing eligible row", e)
					}
				}
				take := 500
				if kind == "partial" {
					take = 1
				} else {
					expire()
				}
				_, err = m.scanTokenMeterPage(t.Context(), "live", time.Unix(to, 0), take)
				rvCheck(t, err)
				free, err := m.tokenHeadroom(m.tokenMeterStore())
				rvCheck(t, err)
				if free != 0 {
					t.Fatal("not full", free)
				}
				if kind == "corrected" {
					_, err = m.prodDB.Exec("UPDATE logs SET quota=121 WHERE id=2")
					rvCheck(t, err)
				}
				m = restartTailMonitor(t, m)
				step := func() bool {
					now = now.Add(15 * time.Minute)
					return m.runTokenGapSlot(t.Context(), now, 500)
				}
				if kind == "partial" {
					for range 6 {
						if !step() {
							t.Fatal("missed live prefix")
						}
						s, p = gapProgress(t, m, from)
						if p.WaitID == 3 {
							break
						}
					}
					if s.Error != "capacity" || s.Through != 0 || p.WaitID != 3 || p.VerifiedID != 2 || p.Added != 0 {
						t.Fatal("partial progress", s, p)
					}
					m = restartTailMonitor(t, m)
					for range 8 {
						if step() {
							t.Fatal("repeated rejection")
						}
					}
					if next, proof := gapProgress(t, m, from); next != s || proof != p {
						t.Fatal("moved blocked checkpoint")
					}
					expire()
				}
				calls := 0
				for range 16 {
					if step() {
						calls++
					}
				}
				s, p = gapProgress(t, m, from)
				a, b, c, d := gapSourceCounts(t, m, from, to)
				t.Logf("full recovery source=%d local=%d amount=%d/%d claims=%d inserted=%d corrected=%d", a, b, c, d, calls, p.Added, p.Corrected)
				if s.Through != to || a != 2 || b != 2 || c != d || p.Verified.Rows != 2 || p.Restarts != 0 || calls == 0 || calls > 6 ||
					(kind == "partial") != (p.Added == 1) || (kind == "corrected") != (p.Corrected == 1) {
					t.Fatal("no recovery", s, p)
				}
			})
		}
	}
}

func checkGapWeakRead(t *testing.T, m *Monitor, now time.Time, from int64, before tokenGapProof) {
	t.Helper()
	if !m.runTokenGapSlot(t.Context(), now, 12) {
		t.Fatal("no witness attempt")
	}
	s, p := gapProgress(t, m, from)
	if s.Through != 0 || s.Error != "repair_snapshot_unavailable" || p != before {
		t.Fatal("weak read moved the proof", s, p)
	}
	h := map[string]any{}
	rvCheck(t, m.tokenGapHealth(m.tokenMeterStore(), h, now))
	info := h["repair_reconciliation"].(map[string]any)
	if info["status"] != "unverified" || info["resume_when"] != "consistent_read_and_ordered_hash_available" {
		t.Fatal("missing recovery advice", info)
	}
	m = restartTailMonitor(t, m)
	if m.runTokenGapSlot(t.Context(), now.Add(time.Minute), 12) {
		t.Fatal("unbounded proof retry")
	}
	_, err := m.prodDB.Exec("PRAGMA read_uncommitted=0")
	rvCheck(t, err)
	if !m.runTokenGapSlot(t.Context(), now.Add(10*time.Minute), 12) {
		t.Fatal("lost compact retry")
	}
	s, p = gapProgress(t, m, from)
	if s.Through != from+600 || p.Wire != before.Wire || p.Restarts != 0 {
		t.Fatal("did not resume proof only", s, p)
	}
}
