package monitor

import (
	"fmt"
	"testing"
	"time"
)

// Background events belong to a different channel. They share only the read budget.
func zoneWindowOther(t *testing.T, m *Monitor, first, at int64, n int) {
	t.Helper()
	if n <= 0 {
		return
	}
	v := zoneRows(at)[0]
	_, e := m.prodDB.Exec("WITH RECURSIVE seq(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM seq WHERE i+1<?) INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username,request_id) SELECT ?+i,8,22,?,5,?,?,'other','f-'||(?+i) FROM seq", n, first, at, v.ModelName, v.Content, first)
	rvCheck(t, e)
}
func zoneWindowObserve(t *testing.T, m *Monitor, r acRule, at int64) (int, int, int, int) {
	t.Helper()
	var actual, opens, recoveries int
	rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs WHERE type=5 AND channel_id=11 AND created_at>=? AND created_at<?", at-int64(r.Window)*60, at).Scan(&actual))
	rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_delivery d JOIN ac_event e ON e.id=d.event WHERE e.rule=? AND e.subject LIKE '渠道 11 /%' AND d.kind='open' AND d.state='accepted'", r.ID).Scan(&opens).Error)
	rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_delivery d JOIN ac_event e ON e.id=d.event WHERE e.rule=? AND e.subject LIKE '渠道 11 /%' AND d.kind='recovery' AND d.state='accepted'", r.ID).Scan(&recoveries).Error)
	rows, err := m.acReadProblems(m.storeDB, at, r.Window)
	rvCheck(t, err)
	total := 0
	for _, row := range rows {
		if row.Channel == 11 {
			total += row.Count
		}
	}
	return actual, total, opens, recoveries
}

// A single delayed, lower-id error at the last eligible minute.
// A separate 2-min customer rule must not silently take away the 10-min rule's last verification.
func checkZoneWindowSharedBudget(t *testing.T) {
	for _, tc := range []struct {
		short bool
		n     int
	}{{false, 201}, {true, 200}, {true, 201}} {
		t.Run(fmt.Sprintf("short%v-other%d", tc.short, tc.n), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			v := zoneRows(ts)[0]
			m := newTestMonitor(t)
			db, reads := newCountingFakeProdDB(t)
			m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
			revZoneSetup(t, m)
			z := revZone("troubleshoot")
			z.Mail.Aggregate = 1
			z.Triggers.Channel = acCountSettings{true, 10, 5}
			z.Triggers.Customer = acCountSettings{tc.short, 2, 1000}
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
			for i := range 4 {
				zoneEdgeAdd(t, m, v, int64(10+i), ts-540)
			}
			zoneWindowOther(t, m, 1000, ts-30, tc.n)
			zoneEdgeTick(t, m, ts)
			a, b, o, _ := zoneWindowObserve(t, m, r, ts)
			if a != 4 || b != 4 || o != 0 {
				t.Fatal("initial conditions", a, b, o)
			}
			zoneEdgeAdd(t, m, v, 1, ts-540)
			for i := 1; i <= 5; i++ {
				at := ts + int64(i)*60
				if i <= 2 {
					zoneWindowOther(t, m, int64(i+1)*1000, at-30, tc.n)
				}
				reads.reset()
				zoneEdgeTick(t, m, at)
				pages := reads.logs.Load()
				c, e := acCursorFor(m.storeDB, r)
				rvCheck(t, e)
				a, b, o, _ = zoneWindowObserve(t, m, r, ts+60)
				t.Logf("short=%v other=%d tick=%d pages=%d through=T%+ds status=%s T+60s source11=%d projected11=%d accepted11=%d", tc.short, tc.n, i, pages, c.Through-ts, c.Status, a, b, o)
				if pages > 4 || a != 5 {
					t.Fatal("unexpected inputs or exceeded budget")
				}
			}
			if o != 1 || b != 5 {
				t.Error("last eligible minute was lost after a page-limited evaluation")
			}
		})
	}
}

// The affected channel genuinely meets the threshold in every tested window.
// One log expires and a different log arrives late in an interior minute.
// The other channel is unrelated, 400 rows over two minutes with no ongoing pressure.
func checkZoneWindowNoFalseRecovery(t *testing.T) {
	for _, n := range []int{0, 200} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			v := zoneRows(ts)[0]
			m := newTestMonitor(t)
			db, reads := newCountingFakeProdDB(t)
			m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
			revZoneSetup(t, m)
			z := revZone("troubleshoot")
			z.Mail.Aggregate = 1
			z.Mail.Recovery = true
			z.Triggers.Channel = acCountSettings{true, 15, 5}
			z.Triggers.Customer.Enabled = false
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
			zoneEdgeAdd(t, m, v, 1, ts-870)
			for i := range 4 {
				zoneEdgeAdd(t, m, v, int64(2+i), ts-450)
			}
			zoneWindowOther(t, m, 1000, ts-800, n)
			zoneWindowOther(t, m, 2000, ts-70, n)
			zoneEdgeTick(t, m, ts)
			a, b, o, h := zoneWindowObserve(t, m, r, ts)
			if a != 5 || b != 5 || o != 1 || h != 0 {
				t.Fatal("initial conditions", a, b, o, h)
			}
			zoneEdgeAdd(t, m, v, 3000, ts-450)
			for i := 1; i <= 4; i++ {
				at := ts + 60*int64(i)
				reads.reset()
				zoneEdgeTick(t, m, at)
				pages := reads.logs.Load()
				c, e := acCursorFor(m.storeDB, r)
				rvCheck(t, e)
				a, b, o, h = zoneWindowObserve(t, m, r, at)
				t.Logf("other=%d tick=%d pages=%d status=%s source11=%d projected11=%d acceptedOpen11=%d acceptedRecovery11=%d", 2*n, i, pages, c.Status, a, b, o, h)
				if a != 5 || pages > 4 {
					t.Fatal("source is no longer continuous, or exceeded budget")
				}
			}
			if o != 1 || h != 0 {
				t.Error("a continuously firing channel must not receive a recovery or a second opening")
			}
		})
	}
}

// Swap the two dimensions. The overdue minute has no first page when
// the server stops. The younger, complete counter must not be held back.
func checkZoneWindowRestart(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	paths := newTokenMeterStorePaths(t)
	db, reads := newCountingFakeProdDB(t)
	open := func() *Monitor {
		m := openTokenMeterTestStore(t, paths, paths.meter)
		m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
		revZoneSetup(t, m)
		return m
	}
	m := open()
	defer func() { closeTokenMeterTestStore(t, m) }()
	z := revZone("troubleshoot")
	z.Mail.Aggregate = 1
	z.Triggers.Channel = acCountSettings{true, 2, 1000}
	z.Triggers.Customer = acCountSettings{true, 10, 5}
	rs := zoneTestRule(t, m, z, "troubleshoot", ts)
	short, long := rs["errors/channel"], rs["errors/customer"]
	v := zoneRows(ts)[0]
	for i := range 4 {
		zoneEdgeAdd(t, m, v, int64(i+10), ts-540)
	}
	zoneWindowOther(t, m, 1000, ts-30, 201)
	zoneEdgeTick(t, m, ts)
	zoneEdgeAdd(t, m, v, 1, ts-540)
	for i := 1; i <= 9; i++ {
		at := ts + int64(i)*60
		if i <= 2 {
			zoneWindowOther(t, m, int64(i+1)*1000, at-30, 201)
		}
		reads.reset()
		zoneEdgeTick(t, m, at)
		if reads.logs.Load() > 4 {
			t.Fatal("exceeded page budget")
		}
		c, err := acCursorFor(m.storeDB, long)
		rvCheck(t, err)
		b, err := acCursorFor(m.storeDB, short)
		rvCheck(t, err)
		t.Logf("tick=%d pages=%d long=%d/%s short=%d/%s", i, reads.logs.Load(), c.Through-ts, c.Status, b.Through-ts, b.Status)
		if i == 1 {
			s, err := acLoadProblemScan(m.storeDB, "test", "verify/"+acProblemEpoch(m), at)
			rvCheck(t, err)
			if s.From != ts-540 || s.From >= s.To || s.Target != at || s.BeforeID != 0 || !s.Live || c.Status == "ok" || c.Through != ts || b.Through != at || b.Status != "ok" {
				t.Fatal("missing zero-page checkpoint", s, c, b)
			}
			closeTokenMeterTestStore(t, m)
			m = open()
		}
		if i == 9 && (b.Through != at || c.Through != at || c.Status != "ok") {
			t.Fatal("never caught up", b, c)
		}
	}
	if got := zoneWindowAccepted(t, m, long, "open"); got != 1 {
		t.Fatal("customer opening", got)
	}
}

func zoneWindowAccepted(t *testing.T, m *Monitor, r acRule, kind string) int {
	t.Helper()
	var count int
	pattern := "客户 7 /%"
	if r.Group == "channel" {
		pattern = "渠道 11 /%"
	}
	rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_delivery d JOIN ac_event e ON e.id=d.event WHERE e.rule=? AND e.subject LIKE ? AND d.kind=? AND d.state='accepted'", r.ID, pattern, kind).Scan(&count).Error)
	return count
}

func checkZoneWindowRecovery(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprint(late), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			paths := newTokenMeterStorePaths(t)
			db, reads := newCountingFakeProdDB(t)
			open := func() *Monitor {
				m := openTokenMeterTestStore(t, paths, paths.meter)
				m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
				revZoneSetup(t, m)
				return m
			}
			m := open()
			defer func() { closeTokenMeterTestStore(t, m) }()
			z := revZone("troubleshoot")
			z.Mail.Aggregate = 1
			z.Mail.Recovery = true
			z.Triggers.Channel.Enabled = false
			z.Triggers.Customer = acCountSettings{true, 15, 5}
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/customer"]
			v := zoneRows(ts)[0]
			zoneEdgeAdd(t, m, v, 1, ts-870)
			for i := range 4 {
				zoneEdgeAdd(t, m, v, int64(10+i), ts-450)
			}
			zoneWindowOther(t, m, 1000, ts-800, 200)
			zoneWindowOther(t, m, 2000, ts-70, 200)
			zoneWindowOther(t, m, 3000, ts-175, 201)
			zoneEdgeTick(t, m, ts)
			get := func() acEvent {
				var ev acEvent
				rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND subject LIKE ? AND status='active'", r.ID, "客户 7 /%").Take(&ev).Error)
				return ev
			}
			original := get()
			if late {
				zoneEdgeAdd(t, m, v, 2, ts-450)
			}
			for i := 1; i <= 6; i++ {
				at := ts + 60*int64(i)
				reads.reset()
				zoneEdgeTick(t, m, at)
				c, err := acCursorFor(m.storeDB, r)
				rvCheck(t, err)
				n := zoneWindowAccepted(t, m, r, "recovery")
				t.Logf("late=%v tick=%d pages=%d status=%s through=%d recoveries=%d", late, i, reads.logs.Load(), c.Status, c.Through-ts, n)
				if reads.logs.Load() > 4 || n > 1 || late && n != 0 || zoneWindowAccepted(t, m, r, "open") != 1 {
					t.Fatal("invalid transition", i, n)
				}
				if i == 1 {
					s, err := acLoadProblemScan(m.storeDB, "test", "verify/recovery/15/"+acProblemEpoch(m), at)
					rvCheck(t, err)
					if s.Target != at || s.BeforeID == 0 || c.Status == "ok" || c.Through != ts || get() != original || n != 0 {
						t.Fatal("lost pending evidence", s.Target, s.BeforeID, c)
					}
					closeTokenMeterTestStore(t, m)
					m = open()
				}
				if i == 6 && (c.Through != at || c.Status != "ok" || !late && n != 1) {
					t.Fatal("failed to resolve", c, n)
				}
			}
			if late {
				if get().ID != original.ID {
					t.Fatal("cycle changed")
				}
				return
			}
			for j := range 5 {
				zoneEdgeAdd(t, m, v, int64(j+4000), ts+370)
			}
			zoneEdgeTick(t, m, ts+420)
			if get().ID == original.ID || zoneWindowAccepted(t, m, r, "open") != 2 || zoneWindowAccepted(t, m, r, "recovery") != 1 {
				t.Fatal("genuine retrigger lost")
			}
		})
	}
}
