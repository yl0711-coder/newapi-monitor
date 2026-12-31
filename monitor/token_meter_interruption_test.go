package monitor

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func checkTailAfterSecondInterruption(t *testing.T) {
	for _, prev := range []bool{false, true} {
		name := "first_incident"
		if prev {
			name = "repeated_incident"
		}
		t.Run(name, func(t *testing.T) {
			m := tokenMeterTestMonitor(t)
			ctx := t.Context()
			base := time.Now().Truncate(time.Minute)
			old := base.Add(-48 * time.Hour)
			prior := base.Add(-24 * time.Hour)
			m.cfg.TokenMeterPageSize = 96
			for _, task := range []string{"live", "ingest"} {
				_, err := m.scanTokenMeterPage(ctx, task, old, 96)
				rvCheck(t, err)
			}
			take := func() map[string]TokenMeterState {
				s, e := tokenMeterStates(m.storeDB, "source-test")
				rvCheck(t, e)
				return s
			}
			if prev {
				tokenMeterAddTestLog(t, m, 11, prior.Unix()-1, 7, 100, 120, "")
				m.runTokenMeterSourceRound(ctx, prior)
				s := take()
				if s["recent"].Through != prior.Unix() || s["recent"].WindowTo > s["recent"].WindowFrom || s["recent"].Error != "" {
					t.Fatalf("no finished provisional: %+v", s["recent"])
				}
			}
			source := m.prodDB
			m.prodDB = nil
			m = verify17Restart(t, m)
			m.prodDB = source
			tokenMeterAddTestLog(t, m, 12, base.Unix()-1, 7, 100, 120, "")
			before := take()
			t.Logf("before restart replay, now=%d recent=%d live=%d ingest=%d", base.Unix(), before["recent"].Through, before["live"].Through, before["ingest"].Through)
			var seen int64
			for i := 0; i < 12; i++ {
				at := base.Add(time.Duration(i) * 10 * time.Second)
				m.runTokenMeterSourceRound(ctx, at)
				s := take()
				rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Where("log_id=12").Count(&seen).Error)
				if s["ingest"].Through >= prior.Unix() || s["assess"].Through > s["ingest"].Through {
					t.Fatal("false coverage")
				}
				if seen == 1 || i == 0 || i == 11 {
					t.Logf("turn=%d latest_seen=%d recent_lag=%ds live_lag=%ds ingest_lag=%ds recent_err=%q", i+1, seen, at.Unix()-s["recent"].Through, at.Unix()-s["live"].Through, at.Unix()-s["ingest"].Through, s["recent"].Error)
				}
				if seen == 1 {
					break
				}
			}
			if seen != 1 {
				t.Error("newest completed minute still absent after 12 source rounds, one new log, empty intervening day, ample capacity")
			}
		})
	}
}

func checkStillDueAfterOutage(t *testing.T) {
	for _, delay := range []int64{3600, 3599, 120} {
		t.Run(fmt.Sprintf("first_after_%ds", delay), func(t *testing.T) {
			m := tokenMeterTestMonitor(t)
			ctx := t.Context()
			now := time.Now().Truncate(time.Minute)
			scan := now.Add(-8 * 24 * time.Hour)
			at := scan.Unix() - 1
			tokenMeterAddTestLog(t, m, 44, at, 7, 100, 120, "")
			_, err := m.scanTokenMeterPage(ctx, "live", scan, 96)
			rvCheck(t, err)
			tokenMeterDrain(t, m, time.Unix(at+delay, 0))
			var row TokenMeterObservation
			rvCheck(t, m.storeDB.Where("log_id=44").Take(&row).Error)
			if row.FirstCheckedAt != at+delay || row.NextCheckAt >= now.Unix() || row.NextPhase != 1 {
				t.Fatalf("invalid pending fixture first=%d due=%d phase=%d", row.FirstCheckedAt-at, row.NextCheckAt-at, row.NextPhase)
			}
			src := m.prodDB
			m.prodDB = nil
			m = verify17Restart(t, m)
			m.prodDB = src
			before, err := m.tokenMeterDueObservations(ctx, "source-test", now.Unix(), 32)
			rvCheck(t, err)
			if len(before) != 1 {
				t.Fatal("not actually due before cleanup")
			}
			cut := now.Unix() - tokenMeterObservationRetention
			n, e := m.expireTokenMeterBatch(ctx, cut, true)
			rvCheck(t, e)
			if n != 0 {
				t.Fatal("pressure cleanup already deleted pending work")
			}
			rvCheck(t, m.cleanupTokenMeter(ctx, now))
			after, err := m.tokenMeterDueObservations(ctx, "source-test", now.Unix(), 32)
			rvCheck(t, err)
			var kept int64
			rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Where("log_id=44").Count(&kept).Error)
			tokenMeterDrain(t, m, now.Add(time.Minute))
			freed, err := m.expireTokenMeterBatch(ctx, cut, true)
			rvCheck(t, err)
			t.Logf("first=%ds due=%ds phase=%d pre=%d after_regular=%d kept=%d rechecked=%d deleted_after_settlement=%d", row.FirstCheckedAt-at, row.NextCheckAt-at, row.NextPhase, len(before), len(after), kept, m.tokenFlow().Rechecked, freed)
			if kept != 1 || len(after) != 1 || m.tokenFlow().Rechecked < 1 || freed != 1 {
				t.Fatal("scheduled cleanup erased the due lookahead before the first recheck")
			}
		})
	}
}

func restartTailMonitor(t *testing.T, m *Monitor) *Monitor {
	t.Helper()
	db := m.prodDB
	m.prodDB = nil
	next := verify17Restart(t, m)
	next.prodDB = db
	return next
}

func tailState(t *testing.T, m *Monitor, task string) TokenMeterState {
	t.Helper()
	states, err := tokenMeterStates(m.storeDB, "source-test")
	rvCheck(t, err)
	return states[task]
}

func checkMultipleTailHandoffs(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	start := time.Now().Truncate(time.Minute).Add(-4 * time.Hour)
	for _, task := range []string{"live", "ingest"} {
		_, err := m.scanTokenMeterPage(t.Context(), task, start, 4)
		rvCheck(t, err)
	}
	now := start
	var kept int64
	for i := range 3 {
		tokenMeterAddTestLog(t, m, 100+int64(i), now.Unix()+120, 7, 100, 120, "")
		now = now.Add(time.Hour)
		tokenMeterAddTestLog(t, m, 200+int64(i), now.Unix()-1, 7, 100, 120, "")
		rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Count(&kept).Error)
		m = restartTailMonitor(t, m)
		m.runTokenMeterSourceRound(t.Context(), now)
		if tailState(t, m, "recent").Through != now.Unix() || tailState(t, m, "ingest").Through >= now.Unix()-600 {
			t.Fatal("tail did not resume independently", i)
		}
	}
	// Continue the entire provisional lane even as live crosses the 20 min threshold.
	for turn := 0; turn < 48 && tailState(t, m, "live").Through < now.Unix()-1200; turn++ {
		_, err := m.scanTokenMeterPage(t.Context(), "live", now, 4)
		rvCheck(t, err)
	}
	tokenMeterAddTestLog(t, m, 300, now.Unix()+1, 7, 100, 120, "")
	now = now.Add(time.Minute)
	m.runTokenMeterSourceRound(t.Context(), now)
	// At 16 minutes behind, a fresh tail must not lose the next minute.
	now = now.Add(time.Minute)
	tokenMeterAddTestLog(t, m, 301, now.Unix()-1, 7, 100, 120, "")
	m.runTokenMeterSourceRound(t.Context(), now)
	if tailState(t, m, "recent").Through != now.Unix() {
		t.Fatal("early handoff")
	}
	end := now.Add(10 * time.Minute)
	for range 60 {
		m.runTokenMeterSourceRound(t.Context(), end)
		if tailState(t, m, "ingest").Through == now.Unix() && tailState(t, m, "recent").Task == "" {
			break
		}
	}
	tokenMeterDrain(t, m, end)
	var n int64
	rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Count(&n).Error)
	if n != 8 || m.tokenFlow().Added != 8-kept || tailState(t, m, "ingest").Through != now.Unix() || tailState(t, m, "assess").Through != now.Unix() || tailState(t, m, "recent").Task != "" {
		t.Fatal("history, duplicate or early seal", n, m.tokenFlow(), tailState(t, m, "ingest"))
	}
}

func checkTailFirstPageFences(t *testing.T) {
	for _, mode := range []string{"lease", "read", "page", "capacity"} {
		t.Run(mode, func(t *testing.T) {
			m := tokenMeterTestMonitor(t)
			now := time.Now().Truncate(time.Minute)
			old := now.Add(-2 * time.Hour)
			_, e := m.scanTokenMeterPage(t.Context(), "live", old.Add(-time.Hour), 2)
			rvCheck(t, e)
			m.runTokenMeterSourceRound(t.Context(), old)
			closed := tailState(t, m, "recent")
			next := old.Add(time.Minute)
			for i := range 3 {
				tokenMeterAddTestLog(t, m, int64(i+1), next.Unix()-1, 7, 100, 120, "")
			}
			if mode == "lease" {
				held, ok, err := m.claimTokenMeter(t.Context(), closed)
				rvCheck(t, err)
				if !ok {
					t.Fatal("lease unavailable")
				}
				m.runTokenMeterSourceRound(t.Context(), now)
				if tailState(t, m, "recent") != held {
					t.Fatal("active lease stolen")
				}
				m.releaseTokenMeter(t.Context(), held, "")
				return
			}
			if mode == "read" {
				_, err := m.prodDB.Exec("ALTER TABLE logs RENAME TO offline")
				rvCheck(t, err)
			}
			if mode == "capacity" {
				m.cfg.TokenMeterMaxObservations = 1
			}
			more, err := m.scanTokenMeterPage(t.Context(), "recent", next, 2)
			pinned := tailState(t, m, "recent")
			if pinned.WindowFrom != old.Unix() || pinned.WindowTo != next.Unix() {
				t.Fatal("first page not pinned", pinned)
			}
			switch mode {
			case "page":
				if err != nil || !more || pinned.CursorID != 2 {
					t.Fatal(err, pinned)
				}
			case "read":
				if err == nil || pinned.Error == "" {
					t.Fatal("no read failure")
				}
				_, err = m.prodDB.Exec("ALTER TABLE offline RENAME TO logs")
				rvCheck(t, err)
			case "capacity":
				if !errors.Is(err, errTokenMeterCapacity) || pinned.Error == "" {
					t.Fatal("no capacity refusal")
				}
				m.cfg.TokenMeterMaxObservations = tokenMeterDefaultObservationLimit
			}
			m = restartTailMonitor(t, m)
			order, err := m.tokenSourceOrder(t.Context(), now, 0)
			rvCheck(t, err)
			if order[0] != "recent" || tailState(t, m, "recent") != pinned {
				t.Fatal("saved page replaced", order)
			}
			_, err = m.scanTokenMeterPage(t.Context(), "recent", now, 4)
			rvCheck(t, err)
			if tailState(t, m, "recent").Through != next.Unix() {
				t.Fatal("abandoned interrupted window")
			}
			tokenMeterAddTestLog(t, m, 4, now.Unix()-1, 7, 100, 120, "")
			m.runTokenMeterSourceRound(t.Context(), now)
			var n int64
			rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Count(&n).Error)
			if n != 4 || tailState(t, m, "recent").Through != now.Unix() {
				t.Fatal("recent replay", n)
			}
		})
	}
}

func checkRecentRecheckShare(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now().Unix()
	var rows []TokenMeterObservation
	for i := range 64 {
		o := TokenMeterObservation{SourceEpoch: "source-test", LogID: int64(i + 1), CreatedAt: now - 86400, NextCheckAt: now - 80}
		if i >= 32 {
			o.FirstCheckedAt = now - 120
			o.CheckedAt = now - 120
			o.CheckHash = "old"
			o.NextPhase = 1
		}
		if i >= 62 {
			o.CreatedAt = now - 600
			o.NextCheckAt = now - 1
			o.NextPhase = i - 61
		}
		rows = append(rows, o)
	}
	rvCheck(t, m.storeDB.Create(&rows).Error)
	due, err := m.tokenMeterDueObservations(t.Context(), "source-test", now, 32)
	rvCheck(t, err)
	var old, first, newer int
	for _, row := range due {
		switch {
		case row.FirstCheckedAt == 0:
			first++
		case row.CreatedAt >= now-600:
			newer++
		default:
			old++
		}
	}
	if first < 12 || old < 12 || newer != 2 || len(due) != 32 {
		t.Fatal("starvation", first, old, newer, len(due))
	}
}

func checkExpiryStageOrder(t *testing.T) {
	for phase := 1; phase <= 4; phase++ {
		for _, cleanupFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("phase%d_cleanFirst%v", phase, cleanupFirst), func(t *testing.T) {
				m := tokenMeterTestMonitor(t)
				now := time.Now().Truncate(time.Minute)
				scan := now.Add(-8 * 24 * time.Hour)
				at := scan.Unix() - 1
				tokenMeterAddTestLog(t, m, 1, at, 7, 100, 120, "")
				_, err := m.scanTokenMeterPage(t.Context(), "live", scan, 32)
				rvCheck(t, err)
				for _, offset := range []int64{120, 300, 600, 3600}[:phase] {
					tokenMeterDrain(t, m, time.Unix(at+offset, 0))
				}
				var row TokenMeterObservation
				rvCheck(t, m.storeDB.Take(&row).Error)
				if row.NextPhase != phase {
					t.Fatal("phase", row.NextPhase)
				}
				m = restartTailMonitor(t, m)
				count := func() int64 {
					var n int64
					rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Count(&n).Error)
					return n
				}
				if cleanupFirst {
					rvCheck(t, m.cleanupTokenMeter(t.Context(), now))
					if (count() == 1) != (phase < 4) {
						t.Fatal("pending work or completed fact misclassified", phase)
					}
				}
				tokenMeterDrain(t, m, now)
				if phase < 4 {
					rvCheck(t, m.storeDB.Take(&row).Error)
					if row.NextPhase != 4 || row.NextCheckAt != 1<<63-1 || row.CheckedAt != now.Unix() || m.tokenFlow().Rechecked != 1 {
						t.Fatal("final comparison", row.NextPhase, row.NextCheckAt, m.tokenFlow())
					}
				} else if m.tokenFlow().Rechecked != 0 {
					t.Fatal("replayed final comparison")
				}
				rvCheck(t, m.cleanupTokenMeter(t.Context(), now.Add(time.Minute)))
				if count() != 0 || m.tokenFlow().Retired != 1 {
					t.Fatal("settled observation retained", m.tokenFlow())
				}
			})
		}
	}
}

func checkSourceCadence(t *testing.T) {
	for _, tc := range []struct {
		name, task, failure  string
		lag                  int64
		rows, limit, seconds int
	}{
		{"initial lag", "ingest", "", 1800, 500, 500, 15},
		{"backed up", "live", "", 35, 64, 64, 10},
		{"full last second", "ingest", "", 0, 64, 64, 10},
		{"recent", "recent", "", 12, 400, 400, 10},
		{"closed", "live", "", 0, 55, 64, 30},
		{"timeout", "recent", "source_receive_timeout", 60, 64, 64, 30},
		{"capacity", "ingest", "capacity", 300, 64, 64, 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &Monitor{}
			start := time.Now()
			m.recordTokenMeterTiming(tc.task, tokenMeterTaskTiming{PageLimit: tc.limit, Rows: tc.rows, Failure: tc.failure, LagSeconds: tc.lag})
			if got := m.tokenSourceInterval(start); got != time.Duration(tc.seconds)*time.Second {
				t.Fatal("interval", got)
			}
			if m.tokenSourceInterval(start.Add(time.Minute)) != 30*time.Second {
				t.Fatal("stale timing")
			}
		})
	}
}
