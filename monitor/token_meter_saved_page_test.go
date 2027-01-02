package monitor

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"
)

func addTailWindows(t *testing.T, m *Monitor, at int64, id, perWindow, windows int) {
	t.Helper()
	_, err := m.prodDB.Exec(`WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i+1<?)
 INSERT INTO logs SELECT ?+i,?+i*300/?,2,42,7,'model-a','group-a',100,10,120,0,'debit-'||(?+i),? FROM n`,
		perWindow*windows, id, at, perWindow, id, tokenMeterPriceFixture)
	rvCheck(t, err)
}

func saveTailPage(t *testing.T, m *Monitor, prior time.Time, size, n int) {
	t.Helper()
	_, err := m.prodDB.Exec(`WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?)
 INSERT INTO logs SELECT i,?,2,42,7,'model-a','group-a',100,10,120,0,'previous-'||i,? FROM n`, n, prior.Unix()-1, tokenMeterPriceFixture)
	rvCheck(t, err)
	more, err := m.scanTokenMeterPage(t.Context(), "recent", prior, size)
	rvCheck(t, err)
	prev := tailState(t, m, "recent")
	if more != (n > size) || more && (prev.CursorID != int64(size) || prev.WindowTo != prior.Unix()) {
		t.Fatal("fixture", prev)
	}
}

func checkTokenResumeAfterPage(t *testing.T) {
	for _, tc := range []struct{ size, rows, perWindow int }{{96, 96, 2280}, {96, 97, 2280}, {500, 501, 1350}, {96, 193, 2280}, {500, 1001, 1350}} {
		t.Run(fmt.Sprintf("page_%d_saved_%d", tc.size, tc.rows), func(t *testing.T) {
			m := tokenMeterTestMonitor(t)
			m.cfg.TokenMeterPageSize = tc.size
			now := time.Now().Truncate(time.Minute)
			prior := now.Add(-24 * time.Hour)
			for _, lane := range []string{"live", "ingest"} {
				_, err := m.scanTokenMeterPage(t.Context(), lane, now.Add(-48*time.Hour), tc.size)
				rvCheck(t, err)
			}
			saveTailPage(t, m, prior, tc.size, tc.rows)
			m = restartTailMonitor(t, m)
			addTailWindows(t, m, prior.Unix(), 10000, tc.perWindow, 14)
			tokenMeterAddTestLog(t, m, 900000, now.Unix()-1, 7, 100, 120, "")
			m.runTokenMeterSourceRound(t.Context(), now)
			recent, live, ingest := tailState(t, m, "recent"), tailState(t, m, "live"), tailState(t, m, "ingest")
			var kept, fresh int64
			rvCheck(t, m.storeDB.Raw("SELECT count(*) FILTER(WHERE log_id<=?),count(*) FILTER(WHERE log_id=900000) FROM token_meter_observations", tc.rows).Row().Scan(&kept, &fresh))
			timing := m.tokenMeterLastTiming("recent")
			t.Logf("saved=%d fresh=%d recent=%d live=%d ingest=%d", kept, fresh, recent.Through, live.Through, ingest.Through)
			if kept != int64(tc.rows) || fresh != 1 || timing == nil || timing.Failure != "" || recent.Through != now.Unix() || recent.WindowTo != 0 || ingest.Through >= prior.Unix() || live.Through <= now.Unix()-48*3600 {
				t.Fatal("saved page, new minute or fair history", recent, timing)
			}
		})
	}
}

func checkTokenSavedPageCapacityAndSeal(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	ctx := t.Context()
	m.cfg.TokenMeterPageSize = 96
	base := time.Now().Truncate(time.Minute)
	earlier := base.Add(-time.Hour)
	prior := base.Add(-30 * time.Minute)
	for _, lane := range []string{"live", "ingest"} {
		_, err := m.scanTokenMeterPage(ctx, lane, earlier, 96)
		rvCheck(t, err)
	}
	saveTailPage(t, m, prior, 96, 97)
	addTailWindows(t, m, prior.Unix(), 10000, 251, 4)
	tokenMeterAddTestLog(t, m, 900000, base.Unix()-1, 7, 100, 120, "")
	m.cfg.TokenMeterMaxObservations = 96
	m.runTokenMeterSourceRound(ctx, base)
	pinned := tailState(t, m, "recent")
	if pinned.Error != "capacity" || pinned.CursorID != 96 || pinned.WindowTo != prior.Unix() {
		t.Fatal("failed page moved", pinned)
	}
	m = restartTailMonitor(t, m)
	m.cfg.TokenMeterMaxObservations = tokenMeterDefaultObservationLimit
	m.runTokenMeterSourceRound(ctx, base)
	if tailState(t, m, "recent").Through != base.Unix() || tailState(t, m, "ingest").Through >= prior.Unix() {
		t.Fatal("did not recover after relief")
	}
	// Another outage leaves a different page open while older work continues.
	next := base.Add(time.Minute)
	// The first minute contains 200 debits. Two 96-row admissions leave eight.
	addTailWindows(t, m, base.Unix(), 20000, 1000, 1)
	m.runTokenMeterSourceRound(ctx, next)
	second := tailState(t, m, "recent")
	if second.CursorID != 20191 || second.WindowTo != next.Unix() {
		t.Fatal("second page not pinned", second)
	}
	m = restartTailMonitor(t, m)
	now := base.Add(time.Hour)
	tokenMeterAddTestLog(t, m, 900001, now.Unix()-1, 7, 100, 120, "")
	m.runTokenMeterSourceRound(ctx, now)
	if tailState(t, m, "recent").Through != now.Unix() || tailState(t, m, "ingest").Through >= base.Unix() {
		t.Fatal("second outage")
	}
	end := now.Add(10 * time.Minute)
	for range 90 {
		m.runTokenMeterSourceRound(ctx, end)
		if tailState(t, m, "ingest").Through == now.Unix() && tailState(t, m, "recent").Task == "" {
			break
		}
	}
	for range 10 {
		rvCheck(t, m.runTokenMeterAssessmentRound(ctx, end))
	}
	var src, local, checked int64
	rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs WHERE type=2 AND created_at<?", now.Unix()).Scan(&src))
	rvCheck(t, m.storeDB.Raw("SELECT count(*),count(*) FILTER(WHERE first_checked_at>0) FROM token_meter_observations").Row().Scan(&local, &checked))
	t.Logf("source=%d local=%d assessed=%d ingest=%d", src, local, checked, tailState(t, m, "ingest").Through)
	if src != 2103 || local != src || checked != src || tailState(t, m, "ingest").Through != now.Unix() || tailState(t, m, "assess").Through != now.Unix() || tailState(t, m, "recent").Task != "" {
		t.Fatal("history or seal")
	}
}

// A delayed first decision on an old debit can create a comparison due
// within the recent 90-second interval. Only new debits own the timer slice.
func checkTokenRecentRecheckWithoutFirsts(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Truncate(time.Minute).Unix()
	rvCheck(t, m.storeDB.Exec(`WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM x WHERE i<21000)
 INSERT INTO token_meter_observations(source_epoch,log_id,created_at,checked_at,first_checked_at,check_hash,next_phase,next_check_at)
 SELECT 'source-test',i,?,?,?,'old',1,? FROM x`, now-86400, now-81, now-81, now-80).Error)
	var recent []TokenMeterObservation
	for i, seconds := range []int64{300, 600, 3600} {
		recent = append(recent, TokenMeterObservation{SourceEpoch: "source-test", LogID: 23000 + int64(i), CreatedAt: now - seconds - 1, FirstCheckedAt: now - seconds + 59, CheckedAt: now - 120, NextCheckAt: now - 1, NextPhase: i + 1, CheckHash: "fresh"})
	}
	rvCheck(t, m.storeDB.Create(&recent).Error)
	for _, size := range []int{4, 8, 16, 32} {
		quota := (size*3 + 7) / 8
		for _, n := range []int{0, 1, quota - 1, quota, quota + 1} {
			t.Run(fmt.Sprintf("budget_%d_first_%d", size, n), func(t *testing.T) {
				tx := m.storeDB.Begin()
				rvCheck(t, tx.Error)
				defer func() { rvCheck(t, tx.Rollback().Error) }()
				local := &Monitor{storeDB: tx}
				for i := range n {
					rvCheck(t, tx.Create(&TokenMeterObservation{SourceEpoch: "source-test", LogID: 22000 + int64(i), CreatedAt: now - 5, NextCheckAt: now - 5}).Error)
				}
				checkDueShare(t, local, now, size, min(quota, n), 3)
				// More eligible timers than slots must not borrow the unfilled
				// first-check allocation ahead of older FIFO work.
				for j := range 3 {
					row := recent[j]
					row.LogID += 100
					rvCheck(t, tx.Create(&row).Error)
				}
				checkDueShare(t, local, now, size, min(quota, n), 6)
			})
		}
	}
}

func checkDueShare(t *testing.T, m *Monitor, now int64, size, expectFirst, available int) {
	t.Helper()
	due, err := m.tokenMeterDueObservations(t.Context(), "source-test", now, size)
	rvCheck(t, err)
	seen := map[int64]bool{}
	old, fresh, first := 0, 0, 0
	for _, o := range due {
		if seen[o.LogID] {
			t.Fatal("duplicate slot", o.LogID)
		}
		seen[o.LogID] = true
		switch {
		case o.FirstCheckedAt == 0:
			first++
		case o.LogID >= 23000:
			fresh++
		default:
			old++
			if o.LogID != int64(old) {
				t.Fatal("oldest due order", o.LogID, old)
			}
		}
	}
	t.Logf("limit=%d selected=%d first=%d previous=%d recent=%d", size, len(due), first, old, fresh)
	if first != expectFirst || old < 1 || len(due) != size || fresh != min(available, max(1, size/8)) {
		t.Fatal("unexpected share")
	}
}

func checkTokenRecentWorkerAfterFirstDrain(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	ctx := t.Context()
	now := time.Now().Truncate(time.Minute)
	t0 := now.Unix()
	rvCheck(t, m.runTokenMeterAssessmentRound(ctx, now.Add(-5*time.Minute)))
	str := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	q := int64(120)
	fact := func(id, created, judged int64) TokenMeterObservation {
		raw := tokenMeterSourceRow{id: id, at: created, prompt: str("100"), output: str("10"), quota: &q, model: str("text-model"), group: str("default"), other: []byte(tokenMeterPriceFixture)}
		o := m.tokenMeterObservation("source-test", raw, judged)
		d, e := m.decideTokenMeter(ctx, o, tokenMeterEntry{Status: "missing"}, judged)
		rvCheck(t, e)
		return d.o
	}
	old := fact(1, t0-86400, t0-81)
	if old.NextCheckAt != t0-80 {
		t.Fatal("old due", old.NextCheckAt-t0)
	}
	for i := 0; i < 21000; i += 500 {
		rows := make([]TokenMeterObservation, 500)
		for j := range rows {
			rows[j] = old
			rows[j].LogID = int64(i + j + 1)
		}
		rvCheck(t, m.storeDB.CreateInBatches(rows, 50).Error)
	}
	// Three real timers (first due at start), then one fresh debit in
	// alternating rounds. Each worker must consume recent and old entries.
	var before int64
	for i := range 18 {
		at := now.Add(time.Duration(i) * 5 * time.Second)
		delta := []int64{300, 600, 3600}[i%3]
		id := 23001 + int64(i)
		newer := fact(id, at.Unix()-delta-1, at.Unix()-delta+59)
		for phase := 1; phase < i%3+1; phase++ {
			decision, err := m.decideTokenMeter(ctx, newer, tokenMeterEntry{Status: "missing"}, newer.NextCheckAt)
			rvCheck(t, err)
			newer = decision.o
		}
		if newer.NextCheckAt != at.Unix()-1 || newer.NextPhase != i%3+1 {
			t.Fatal("recent due", newer.NextCheckAt-at.Unix(), newer.NextPhase)
		}
		rvCheck(t, m.storeDB.Create(&newer).Error)
		if i%2 == 1 {
			first := m.tokenMeterObservation("source-test", tokenMeterSourceRow{id: 30000 + int64(i), at: at.Unix() - 1, prompt: str("100"), output: str("10"), quota: &q, model: str("text-model"), group: str("default"), other: []byte(tokenMeterPriceFixture)}, at.Unix())
			rvCheck(t, m.storeDB.Create(&first).Error)
		}
		work, stop := context.WithTimeout(ctx, 5*time.Second)
		err := m.runTokenMeterAssessmentRound(work, at)
		stop()
		rvCheck(t, err)
		var live TokenMeterObservation
		rvCheck(t, m.storeDB.Where("source_epoch=? AND log_id=?", "source-test", id).Take(&live).Error)
		flow := m.tokenFlow()
		t.Logf("turn=%d due_age=%d first=%d rechecked=%d phase=%d", i+1, at.Unix()-newer.NextCheckAt, flow.First, flow.Rechecked, live.NextPhase)
		if live.CheckedAt != at.Unix() || live.NextPhase != newer.NextPhase+1 || flow.Rechecked <= before+1 || flow.First != int64((i+1)/2) {
			t.Fatal("starved timer, first or old FIFO", flow)
		}
		before = flow.Rechecked
	}
}
