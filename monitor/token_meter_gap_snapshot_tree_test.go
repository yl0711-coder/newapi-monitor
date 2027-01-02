package monitor

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Check the complete reduction independently of the rolling implementation.
// A fixed leaf count is not a version: order, every identity and all wire
// fields participate. Test SQL directly as well as the scheduled cases below
// so that a race-instrumented SQLite can exercise every reduction level.
func checkGapTreeSizes(t *testing.T) {
	for _, tc := range []struct{ n, width, page int }{
		{15, 60, 3}, {16, 60, 3}, {17, 60, 3}, {255, 60, 3}, {256, 60, 3}, {257, 60, 3},
		{610, 300, 40}, {611, 300, 40}, {2388, 300, 40},
		{7970, 1020, 500}, {7971, 1020, 500}, {41073, 5160, 500},
	} {
		t.Run(fmt.Sprintf("n%d-page%d", tc.n, tc.page), func(t *testing.T) {
			m := tokenMeterTestMonitor(t)
			from := seedGapManifest(t, m, time.Now().Truncate(time.Minute), tc.n, tc.width, 0)
			m.cfg.TokenMeterPageSize = tc.page
			var wire tokenGapWire
			var expected []string
			quota, stream := int64(120), false
			for i := 0; i < tc.n; i++ {
				row := tokenMeterSourceRow{id: int64(i + 1), at: from + int64(i*tc.width/tc.n),
					user: sql.NullInt64{Int64: 42, Valid: true}, channel: sql.NullInt64{Int64: 7, Valid: true},
					model: sql.NullString{String: "model-a", Valid: true}, group: sql.NullString{String: "group-a", Valid: true},
					prompt: sql.NullString{String: "100", Valid: true}, output: sql.NullString{String: "10", Valid: true},
					quota: &quota, stream: &stream, other: []byte(tokenMeterPriceFixture)}
				if len(m.cfg.NginxEvidenceHMACKey) >= 32 || len(m.cfg.NginxEvidencePreviousHMACKey) >= 32 {
					row.request = sql.NullString{String: "seed-" + strconv.Itoa(i+1), Valid: true}
				}
				expected = append(expected, tokenGapRowDigest(row))
				wire.append([]tokenMeterSourceRow{row})
				if (i+1)%tc.page == 0 {
					var resumed tokenGapWire
					rvCheck(t, json.Unmarshal([]byte(tokenMeterProjectionJSON(wire)), &resumed))
					if !resumed.valid() || wire != resumed {
						t.Fatal("lost rolling digest", i)
					}
					wire = resumed
				}
			}
			for n := tc.n; n >= 16; n /= 16 {
				var parents []string
				for len(expected) > 0 {
					take := min(16, len(expected))
					parents = append(parents, tokenMeterHash([]byte(strings.Join(expected[:take], ""))))
					expected = expected[take:]
				}
				expected = parents
			}
			n := int64(tc.n)
			if !tokenGapFitsManifest(tc.page, n) || wire.top() != strings.Join(expected, "") {
				t.Fatal("tree shape", n)
			}
			start := time.Now()
			rs, err := m.prodDB.QueryContext(t.Context(), m.tokenGapManifestSQL(n), from, from+int64(tc.width), n+1, n, n, tc.page)
			rvCheck(t, err)
			defer rs.Close()
			var phase backgroundSourceReadTiming
			var read tokenGapWire
			groups, err := tokenGapDecodeManifest(rs, tc.page, &phase, &read)
			rvCheck(t, err)
			if read.Rows != n || read.Digest != wire.top() || groups > 3 || phase.PayloadBytes > tokenMeterPageBytes {
				t.Fatal("invalid proof", groups, read.Rows)
			}
			t.Logf("rows=%d page=%d groups=%d bytes=%d direct=%s", n, tc.page, groups, phase.PayloadBytes, time.Since(start))
		})
	}
}

func checkGapTreeChanges(t *testing.T, split bool) {
	m := gapBoundaryMonitor(t, split)
	now := time.Now().Truncate(time.Minute)
	from := seedGapManifest(t, m, now, 611, 300, 0)
	m.cfg.TokenMeterPageSize = 40
	step := func() (TokenMeterState, tokenGapProof) {
		t.Helper()
		if !m.runTokenGapSlot(t.Context(), now, 40) {
			t.Fatal("lost admission")
		}
		now = now.Add(time.Minute)
		return gapProgress(t, m, from)
	}
	var resumed bool
	var s TokenMeterState
	var p tokenGapProof
	for range 60 {
		s, p = step()
		if s.Error != "" || s.Through != 0 {
			t.Fatal("early decision", s)
		}
		if p.Manifest {
			break
		}
		if p.Final && p.Wire.Rows > 256 && !resumed {
			m = restartTailMonitor(t, m)
			if st, proof := gapProgress(t, m, from); st != s || proof != p {
				t.Fatal("lost interior frontier")
			}
			resumed = true
		}
	}
	if !resumed || !p.Manifest || p.Seal.Rows != 611 {
		t.Fatal("missing terminal fence")
	}
	// Change a sealed segment while keeping the row count, sum and
	// endpoints unchanged. Read the same stored proof for each mutation.
	for _, change := range []struct{ update, undo string }{
		{"UPDATE logs SET quota=CASE id WHEN 33 THEN 80 ELSE 160 END WHERE id IN (33,566)", "UPDATE logs SET quota=120 WHERE id IN (33,566)"},
		{"UPDATE logs SET id=900 WHERE id=33", "UPDATE logs SET id=33 WHERE id=900"},
		{"UPDATE logs SET type=1 WHERE id=33", "UPDATE logs SET type=2 WHERE id=33"},
		{"UPDATE logs SET prompt_tokens=110 WHERE id=257", "UPDATE logs SET prompt_tokens=100 WHERE id=257"},
	} {
		_, err := m.prodDB.Exec(change.update)
		rvCheck(t, err)
		r, err := m.tokenGapReadPage(t.Context(), s, p, 40, now.Unix(), &tokenMeterTaskTiming{})
		rvCheck(t, err)
		if !r.complete || r.wire.Rows == p.Wire.Rows && r.wire.Digest == p.Wire.top() {
			t.Fatal("changed segment accepted", change.update, r.failure)
		}
		_, err = m.prodDB.Exec(change.undo)
		rvCheck(t, err)
	}
	tokenMeterAddTestLog(t, m, 901, from+1, 7, 100, 120, "late")
	s, p = step()
	if s.Through != 0 || s.Error != "repair_source_changed" || p.Restarts != 1 {
		t.Fatal("late entry not detected", s)
	}
	m = restartTailMonitor(t, m)
	for range 60 {
		s, p = step()
		if s.Through != 0 || s.Error != "" {
			break
		}
	}
	a, b, c, d := gapSourceCounts(t, m, from, from+300)
	if s.Through != from+300 || p.Verified.Rows != 612 || p.Added != 612 || a != 612 || b != a || c != d || d != 612*120 || p.Restarts != 1 {
		t.Fatal("wrong recovery", s, a, b, c, d)
	}
	t.Logf("resumed=%t rows=%d/%d quota=%d/%d restarts=%d", resumed, a, b, c, d, p.Restarts)
}

func checkGapRetiredWait(t *testing.T, split bool, kind string) {
	m := gapBoundaryMonitor(t, split)
	now := time.Now().Truncate(time.Minute)
	from := now.Unix() - 7200
	to := from + 60
	m.cfg.TokenMeterMaxObservations = 2
	tokenMeterAddTestLog(t, m, 1, now.Unix()-5, 7, 100, 120, "other")
	_, err := m.scanTokenMeterPage(t.Context(), "recent", now, 10)
	rvCheck(t, err)
	m.cfg.TokenMeterRepairGap = gapFixture(t, m, now, from, to)
	for id := int64(2); id <= 3; id++ {
		tokenMeterAddTestLog(t, m, id, from+id, 7, 100, 120, "")
	}
	if !m.runTokenGapSlot(t.Context(), now, 500) {
		t.Fatal("no first attempt")
	}
	s, p := gapProgress(t, m, from)
	if s.Error != "capacity" || p.WaitID != 2 || s.CursorID != 0 {
		t.Fatal("no wait", s, p)
	}
	switch kind {
	case "kept":
		_, err = m.prodDB.Exec("DELETE FROM logs WHERE id=3")
	case "deleted":
		_, err = m.prodDB.Exec("DELETE FROM logs WHERE id=2")
	case "moved":
		_, err = m.prodDB.Exec("UPDATE logs SET created_at=? WHERE id=2", to+300)
	case "nonDebit":
		_, err = m.prodDB.Exec("UPDATE logs SET type=5 WHERE id=2")
	case "noLocalSignal":
		tokenMeterAddTestLog(t, m, 4, now.Unix()+30, 7, 100, 120, "other")
		_, err = m.scanTokenMeterPage(t.Context(), "recent", now.Add(time.Minute), 10)
	}
	rvCheck(t, err)
	if kind != "noLocalSignal" {
		_, err = m.scanTokenMeterPage(t.Context(), "live", time.Unix(to, 0), 500)
		rvCheck(t, err)
	}
	free, err := m.tokenHeadroom(m.tokenMeterStore())
	rvCheck(t, err)
	if free != 0 {
		t.Fatal("fixture has space", free)
	}
	m = restartTailMonitor(t, m)
	want := int64(1)
	if kind == "noLocalSignal" {
		if m.runTokenGapSlot(t.Context(), now.Add(2*time.Hour), 500) {
			t.Fatal("unrelated write woke up repair")
		}
		_, err = m.prodDB.Exec("DELETE FROM logs WHERE id=2")
		rvCheck(t, err)
		now = now.Add(time.Duration(tokenGapProbeInterval) * time.Second)
		if !m.runTokenGapSlot(t.Context(), now, 500) {
			t.Fatal("no fallback probe")
		}
		next, proof := gapProgress(t, m, from)
		if next.LastFailure != s.LastFailure || proof.WaitAfter <= now.Unix() || next.CursorID != s.CursorID || next.Through != 0 || proof.WaitID != 3 || proof.Added != 0 || m.tokenMeterLifecycle.pressureDue.Load() {
			t.Fatal("missing debit lost or cleanup requested", next, proof)
		}
		var audits int64
		rvCheck(t, m.tokenMeterStore().Model(&TokenMeterAudit{}).Where("action='repair_reconcile'").Count(&audits).Error)
		if audits != 1 {
			t.Fatal("duplicate capacity failure", audits)
		}
		m = restartTailMonitor(t, m)
		for i := 1; i <= 8; i++ {
			if m.runTokenGapSlot(t.Context(), now.Add(time.Duration(i)*15*time.Minute), 500) {
				t.Fatal("repeated full probe")
			}
		}
		_, err = m.prodDB.Exec("DELETE FROM logs WHERE id=3")
		rvCheck(t, err)
		want = 0
	}
	calls := 0
	for i := 1; i <= 16; i++ {
		if m.runTokenGapSlot(t.Context(), now.Add(time.Duration(i)*15*time.Minute), 500) {
			calls++
		}
	}
	s, p = gapProgress(t, m, from)
	a, b, c, d := gapSourceCounts(t, m, from, to)
	if calls != 2 || s.Through != to || p.WaitID != 0 || p.Verified.Rows != want || a != want || b != a || c != 120*a || d != c || p.Added != 0 || p.Restarts != 0 {
		t.Fatal("full-store recovery", calls, s, p, a, b, c, d)
	}
	t.Logf("full-store recheck claims=%d source=%d local=%d quota=%d/%d", calls, a, b, c, d)
}
