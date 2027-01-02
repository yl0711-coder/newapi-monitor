package monitor

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A Token page that started just before an alert read keeps the source for two
// more seconds. Waiting for that turn must not consume the query's own budget,
// and other low-priority readers must not go first.
func TestAlertSourceWaitKeepsQueryBudget(t *testing.T) {
	m := newTestMonitor(t)
	db, _ := newCountingFakeProdDB(t)
	m.prodDB = db
	revZoneSetup(t, m)
	m.cfg.BackgroundSourceMinStartIntervalMS = 2000

	release, err := m.acquireBackgroundSourceLow(t.Context())
	rvCheck(t, err)
	release()
	started := time.Now()
	lowDone := make(chan time.Time, 1)
	lowCtx, stopLow := context.WithTimeout(t.Context(), 10*time.Second)
	defer stopLow()
	go func() {
		if done, err := m.acquireBackgroundSourceLow(lowCtx); err == nil {
			lowDone <- time.Now()
			done()
		}
	}()
	time.Sleep(50 * time.Millisecond)

	var ran time.Time
	rvCheck(t, m.acProblemRead(t.Context(), func(ctx context.Context) error {
		ran = time.Now()
		end, ok := ctx.Deadline()
		if left := time.Until(end); !ok || left < 1500*time.Millisecond || left > acSourceQuery {
			t.Errorf("query budget after waiting %v: %v", ran.Sub(started), left)
		}
		return nil
	}))
	if ran.Sub(started) < 1500*time.Millisecond {
		t.Fatal("source spacing ignored", ran.Sub(started))
	}
	select {
	case low := <-lowDone:
		if low.Before(ran) {
			t.Fatal("older low-priority reader went first")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("low-priority reader starved")
	}
}

func TestAlertSourceReadStaysBounded(t *testing.T) {
	m := newTestMonitor(t)
	db, _ := newCountingFakeProdDB(t)
	m.prodDB = db
	revZoneSetup(t, m)
	started := time.Now()
	err := m.acProblemRead(t.Context(), func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) > acSourceQuery+time.Second {
		t.Fatal("slow query not stopped", err, time.Since(started))
	}
}

// The ranking rule reads the source itself. In production a Token page almost
// always holds the turn, so its rule budget must cover the wait and the query.
func TestAlertRankRuleSurvivesSourceWait(t *testing.T) {
	ts := time.Date(2026, 12, 20, 0, 1, 0, 0, cstLocation).Unix()
	m := newLogChainExecMonitor(t, zoneRows(ts))
	m.cfg.AlertCenter = AlertCenterSettings{Enabled: true, Evaluate: true, Environment: "test"}
	m.cfg.UsageFactsHistorySourceEpoch = "fixture"
	z := acZoneDefault("troubleshoot")
	z.Enabled, z.Triggers.Page.Enabled = true, true
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/rank"]
	m.cfg.BackgroundSourceMinStartIntervalMS = 2500
	release, err := m.acquireBackgroundSourceLow(t.Context())
	rvCheck(t, err)
	release()
	m.acEvaluateWindows(t.Context(), r, acCursor{}, time.Unix(ts, 0), &acInputs{})
	c, err := acCursorFor(m.storeDB, r)
	rvCheck(t, err)
	if c.Status != "ok" || rvActive(t, m, r) == 0 {
		t.Fatalf("ranking rule did not evaluate: %+v", c)
	}
}
