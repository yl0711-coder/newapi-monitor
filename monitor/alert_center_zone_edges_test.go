package monitor

import (
	"fmt"
	"testing"
	"time"

	"gorm.io/gorm"
)

func zoneEdgeTotal(t *testing.T, m *Monitor, at int64, w int) (int, int) {
	t.Helper()
	var n int
	rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs WHERE type=5 AND created_at>=? AND created_at<?", at-int64(w)*60, at).Scan(&n))
	items, e := m.acReadProblems(m.storeDB, at, w)
	rvCheck(t, e)
	got := 0
	for _, item := range items {
		got += item.Count
	}
	return n, got
}
func zoneEdgeAdd(t *testing.T, m *Monitor, v logChainSeedRow, id, at int64) {
	t.Helper()
	_, e := m.prodDB.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username,request_id) VALUES(?,?,?,?,5,?,?,?,?)", id, v.UserID, v.ChannelID, at, v.ModelName, v.Content, v.Username, fmt.Sprint("late-", id))
	rvCheck(t, e)
}
func zoneEdgeTick(t *testing.T, m *Monitor, at int64) {
	t.Helper()
	m.acEvaluate(t.Context(), time.Unix(at, 0))
	for j := range 6 {
		m.sendDelivery(t.Context(), at+1+int64(10*j))
	}
}

// The same four rows plus one delayed row, all within the last valid 15m window.
// Both channel and customer have a threshold of five. No need for more than a single source page.
func checkRound3LateAtWindowEdge(t *testing.T) {
	for _, age := range []int64{570, 810} {
		t.Run(fmt.Sprint(age), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			v := zoneRows(ts)[0]
			m := newLogChainExecMonitor(t, nil)
			sent := revZoneSetup(t, m)
			for i := range 4 {
				zoneEdgeAdd(t, m, v, int64(i+1), ts-age)
			}
			z := revZone("troubleshoot")
			z.Mail.Aggregate = 1
			z.Triggers.Channel = acCountSettings{true, 15, 5}
			z.Triggers.Customer = acCountSettings{true, 15, 5}
			rs := zoneTestRule(t, m, z, "troubleshoot", ts)
			ch, cu := rs["errors/channel"], rs["errors/customer"]
			zoneEdgeTick(t, m, ts)
			n, got := zoneEdgeTotal(t, m, ts, 15)
			if n != 4 || got != 4 || len(*sent) != 0 {
				t.Fatalf("wrong setup %d %d", n, got)
			}
			zoneEdgeAdd(t, m, v, 5, ts-age)
			zoneEdgeTick(t, m, ts+60)
			n, got = zoneEdgeTotal(t, m, ts+60, 15)
			c, e := acCursorFor(m.storeDB, ch)
			rvCheck(t, e)
			t.Logf("ageAtFirstScan=%ds source=%d local=%d through=T%+ds status=%s active channel/customer=%d/%d sent=%d", age, n, got, c.Through-ts, c.Status, rvActive(t, m, ch), rvActive(t, m, cu), len(*sent))
			if n != 5 {
				t.Fatal("expected 5 in source")
			}
			if got != n && c.Status == "ok" {
				t.Error("incomplete count published as covered")
			}
			for i := 2; i <= 5; i++ {
				zoneEdgeTick(t, m, ts+int64(i)*60)
			}
			t.Logf("after 5 minutes total events channel/customer=%d/%d sent=%d", revSeen(t, m, ch, "%"), revSeen(t, m, cu, "%"), len(*sent))
			if revSeen(t, m, ch, "%") != 1 || revSeen(t, m, cu, "%") != 1 || len(*sent) != 1 {
				t.Error("delayed fifth record never triggered before leaving the window")
			}
		})
	}
}

// A second, independently configurable rule must not change the result for the short rule.
func checkRound3WindowIndependence(t *testing.T) {
	for _, short := range []string{"channel", "customer"} {
		for _, other := range []int{10, 15} {
			t.Run(fmt.Sprint(short, "-", other), func(t *testing.T) {
				ts := acMinute(time.Now().Unix())
				v := zoneRows(ts)[0]
				m := newLogChainExecMonitor(t, nil)
				sent := revZoneSetup(t, m)
				z := revZone("troubleshoot")
				a, b := acCountSettings{true, 2, 5}, acCountSettings{true, other, 100}
				if short == "customer" {
					a, b = b, a
				}
				z.Triggers.Channel = a
				z.Triggers.Customer = b
				r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/"+short]
				zoneEdgeTick(t, m, ts)
				for i := range 4 {
					zoneEdgeAdd(t, m, v, int64(i+1), ts+30)
				}
				zoneEdgeTick(t, m, ts+60)
				n, got := zoneEdgeTotal(t, m, ts+60, 2)
				if n != 4 || got != 4 || len(*sent) != 0 {
					t.Fatalf("invalid setup %d %d", n, got)
				}
				zoneEdgeAdd(t, m, v, 5, ts+30)
				zoneEdgeTick(t, m, ts+120)
				n, got = zoneEdgeTotal(t, m, ts+120, 2)
				c, e := acCursorFor(m.storeDB, r)
				rvCheck(t, e)
				t.Logf("short=%s 2m other=%dm source=%d local=%d through=T%+ds status=%s active=%d sent=%d", short, other, n, got, c.Through-ts, c.Status, rvActive(t, m, r), len(*sent))
				if n != 5 {
					t.Fatal("wrong input")
				}
				if n != got && c.Status == "ok" {
					t.Error("recheck for the long rule displaced a necessary recent minute")
				}
				for i := 3; i <= 5; i++ {
					zoneEdgeTick(t, m, ts+int64(i)*60)
				}
				t.Logf("after 5 minutes short events=%d sent=%d", revSeen(t, m, r, "%"), len(*sent))
				if revSeen(t, m, r, "%") != 1 || len(*sent) != 1 {
					t.Error("valid 2-minute opening lost")
				}
			})
		}
	}
}

// Allow six 10-second dispatches during the valid minute. Only the Token budget is exhausted.
// With 26 different threshold hits there is time to send two envelopes of at most 25 items.
func checkRound3SpareDispatchCapacity(t *testing.T) {
	for _, tc := range []struct{ hold, hits int }{{0, 26}, {500, 25}, {500, 26}, {500, 50}, {500, 51}} {
		t.Run(fmt.Sprintf("token%d-channels%d", tc.hold, tc.hits), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			z := revZone("token")
			z.Mail.Aggregate = 1
			m, _, sent := revToken(t, true, ts, z)
			m.prodDB, _ = newCountingFakeProdDB(t)
			m.usageDayExpr = usageDayExprSQLite
			for i := range tokenMeterDailyAttempts {
				why, _, e := reserveTokenAttempt(m.storeDB, ts-int64(tokenMeterDailyAttempts-i)*60, "alert_center", fmt.Sprint("prior-", i))
				rvCheck(t, e)
				if why != "" {
					t.Fatal("reservation denied", why)
				}
			}
			if tc.hold > 0 {
				zoneDeferredRows(t, m, ts, tc.hold)
			}
			for minute := range 5 {
				at := ts + int64(minute)*60
				revTick(t, m, at)
				for j := range 6 {
					m.sendDelivery(t.Context(), at+1+int64(j)*10)
				}
			}
			count := func(q string) int64 {
				var n int64
				rvCheck(t, m.storeDB.Table("ac_delivery").Where(q).Count(&n).Error)
				return n
			}
			if len(*sent) != 0 || count("state='pending' AND result='token_daily'") != int64(tc.hold) {
				t.Fatal("budget not ready")
			}
			launch := ts + 300
			v := zoneRows(launch)[0]
			for i := range tc.hits * 5 {
				_, e := m.prodDB.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username) VALUES(?,?,?,?,5,?,?,?)", i+1, v.UserID, 100+i/5, v.CreatedAt, v.ModelName, v.Content, v.Username)
				rvCheck(t, e)
			}
			x := revZone("troubleshoot")
			x.Mail.Aggregate = 1
			x.Triggers.Customer.Enabled = false
			x.Triggers.Channel = acCountSettings{true, 1, 5}
			rule := zoneTestRule(t, m, x, "troubleshoot", launch)["errors/channel"]
			accepted := func() int64 { return count("receiver='zone:troubleshoot' AND kind='open' AND state='accepted'") }
			full := func() int64 { return count("receiver='zone:troubleshoot' AND kind='open' AND result='queue_full'") }
			revTick(t, m, launch)
			if rvActive(t, m, rule) != int64(tc.hits) {
				t.Fatalf("wrong initial active events %d", rvActive(t, m, rule))
			}
			for j := range 6 {
				m.sendDelivery(t.Context(), launch+1+int64(j)*10)
				if j == 0 || j == 5 {
					room, e := acClaimRoom(m.storeDB, "test")
					rvCheck(t, e)
					t.Logf("held=%d dispatch=%d active=%d accepted=%d queueFull=%d liveSlotsFree=%d", tc.hold, j+1, rvActive(t, m, rule), accepted(), full(), room)
				}
			}
			if accepted() != int64(tc.hits) || full() != 0 || len(*sent) != (tc.hits+24)/25 {
				t.Fatal("incomplete before expiry", accepted(), full(), len(*sent))
			}
			for i := range 3 {
				at := launch + 60*int64(i+1)
				revTick(t, m, at)
				for j := range 6 {
					m.sendDelivery(t.Context(), at+1+10*int64(j))
				}
			}
			var distinct int64
			rvCheck(t, m.storeDB.Raw("SELECT COUNT(DISTINCT event) FROM ac_delivery WHERE receiver='zone:troubleshoot' AND kind='open' AND state='accepted'").Scan(&distinct).Error)
			t.Logf("after recovery: held=%d triggered=%d accepted=%d distinct=%d envelopes=%d remainingActive=%d", tc.hold, tc.hits, accepted(), distinct, len(*sent), rvActive(t, m, rule))
			if accepted() != int64(tc.hits) || distinct != int64(tc.hits) {
				t.Error("throttle in another zone permanently lost a valid first notification despite idle dispatches")
			}
			if count("state='pending' AND result='token_daily'") != int64(tc.hold) {
				t.Fatal("token waiters changed unexpectedly")
			}
		})
	}
}

// Reopen the same files between evaluations. The delayed fifth row has a
// lower ID than the four already seen, at the exact inclusive left edge.
func checkZoneMidnightRevision(t *testing.T) {
	for _, width := range []int{2, 5, 15, 60} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			ts := time.Date(2026, 12, 30, 0, 0, 0, 0, cstLocation).Unix()
			at := ts + 60 - int64(width)*60
			p := newTokenMeterStorePaths(t)
			db, reads := newCountingFakeProdDB(t)
			open := func() *Monitor {
				m := openTokenMeterTestStore(t, p, p.meter)
				m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
				return m
			}
			m := open()
			defer func() { closeTokenMeterTestStore(t, m) }()
			sent := revZoneSetup(t, m)
			z := revZone("troubleshoot")
			z.Mail.Aggregate = 1
			z.Triggers.Customer = acCountSettings{true, width, 5}
			z.Triggers.Channel = acCountSettings{true, 1, 50}
			customer := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/customer"]
			v := zoneRows(ts)[0]
			for i := range 4 {
				zoneEdgeAdd(t, m, v, int64(100+i), at)
			}
			zoneEdgeAdd(t, m, v, 6, at-1)
			// Outside the rule's dimension, keep the extra preceding row from
			// manufacturing a fifth hit in the first evaluation.
			_, err := db.Exec("UPDATE logs SET user_id=8 WHERE id=6")
			rvCheck(t, err)
			zoneEdgeTick(t, m, ts)
			if len(*sent) != 0 {
				t.Fatal("early trigger")
			}
			closeTokenMeterTestStore(t, m)
			m = open()
			sent = revZoneSetup(t, m)
			zoneEdgeAdd(t, m, v, 1, at)
			reads.reset()
			zoneEdgeTick(t, m, ts+60)
			if n := reads.logs.Load(); n > 4 || n == 0 {
				t.Fatal("page count", n)
			}
			checkZoneSourceTotal(t, m, customer, ts+60, 5)
			if len(*sent) != 1 {
				t.Fatal("late opening lost", len(*sent))
			}
			_, err = db.Exec("UPDATE logs SET content='status_code=429 other' WHERE id=1")
			rvCheck(t, err)
			zoneEdgeTick(t, m, ts+61)
			if rvActive(t, m, customer) != 0 || len(*sent) != 1 {
				t.Fatal("same identity correction")
			}
			zoneEdgeTick(t, m, ts+120)
			n, got := zoneEdgeTotal(t, m, ts+120, width)
			if n != 0 || got != 0 || len(*sent) != 1 {
				t.Fatal("expired edge", n, got)
			}
		})
	}
}

// A hot older band is still paging when the short counter gets its
// last chance to count a delayed fifth error. Keep both cursors honest.
func checkZonePagedEdge(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	sent := revZoneSetup(t, m)
	z := revZone("troubleshoot")
	z.Mail.Aggregate = 1
	z.Triggers.Channel = acCountSettings{true, 2, 5}
	z.Triggers.Customer = acCountSettings{true, 15, 1000}
	rs := zoneTestRule(t, m, z, "troubleshoot", ts)
	short, long := rs["errors/channel"], rs["errors/customer"]
	v := zoneRows(ts)[0]
	for i := range 4 {
		zoneEdgeAdd(t, m, v, int64(i+2), ts)
	}
	zoneEdgeTick(t, m, ts)
	_, err := db.Exec("WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<1000) INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username) SELECT 10+i,7,22,?,5,?,?,? FROM seq", ts-540, v.ModelName, v.Content, v.Username)
	rvCheck(t, err)
	for i := 1; i <= 4; i++ {
		if i == 2 {
			zoneEdgeAdd(t, m, v, 1, ts)
		}
		at := ts + int64(i)*60
		reads.reset()
		zoneEdgeTick(t, m, at)
		if n := reads.logs.Load(); n > 4 || n == 0 {
			t.Fatal("page count", n)
		}
		c, err := acCursorFor(m.storeDB, short)
		rvCheck(t, err)
		b, err := acCursorFor(m.storeDB, long)
		rvCheck(t, err)
		t.Logf("tick=%d short=%d/%s long=%d/%s pages=%d", i, c.Through-ts, c.Status, b.Through-ts, b.Status, reads.logs.Load())
		if c.Status != "ok" || c.Through != at {
			t.Fatal("short rule behind", c)
		}
		if i == 1 && (b.Status == "ok" || b.Through != ts) {
			t.Fatal("truncated long window", b)
		}
		if i == 4 && (b.Status != "ok" || b.Through != at) {
			t.Fatal("long rule failed to catch up", b)
		}
		if i == 2 {
			checkZoneSourceTotal(t, m, short, at, 5)
			if len(*sent) == 0 {
				t.Fatal("starved short rule")
			}
		}
	}
	if revSeen(t, m, short, "%") != 1 || revSeen(t, m, long, "%") != 1 {
		t.Fatal("missed or duplicate openings")
	}
}

// Exercise the real minute evaluator and sender. Only the unrelated,
// already deferred Token rows are fixtures here (the budget path runs above).
func checkZoneRefillFences(t *testing.T) {
	for _, mode := range []string{"restart", "receiver", "revoke", "silent", "stale", "fair"} {
		t.Run(mode, func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			p := newTokenMeterStorePaths(t)
			db := newFakeProdDB(t)
			open := func() *Monitor {
				m := openTokenMeterTestStore(t, p, p.meter)
				m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
				m.cfg.GroupGovernanceEnabled = true
				return m
			}
			m := open()
			defer func() { closeTokenMeterTestStore(t, m) }()
			sent := revZoneSetup(t, m)
			rvCheck(t, m.storeDB.Exec(`WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<500)
 INSERT INTO ac_delivery SELECT 'hold-'||i,'test','token-'||i,'token','open',i,'zone:token',1,'pending',0,?,'','token_daily',? FROM seq`, ts+86400, ts).Error)
			v := zoneRows(ts)[0]
			_, err := db.Exec("WITH RECURSIVE seq(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM seq WHERE i<129) INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username) SELECT i+1,7,100+i/5,?,5,?,?,? FROM seq", ts-59, v.ModelName, v.Content, v.Username)
			rvCheck(t, err)
			z := revZone("troubleshoot")
			z.Mail.Aggregate = 1
			z.Triggers.Customer.Enabled = false
			z.Triggers.Channel = acCountSettings{true, 1, 5}
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
			m.acEvaluate(t.Context(), time.Unix(ts, 0))
			var held acDelivery
			rvCheck(t, m.storeDB.Table("ac_delivery").Where(acWaitingOpen).Take(&held).Error)
			m.sendDelivery(t.Context(), ts+1)
			if len(*sent) != 1 || held.Rule != r.ID || held.NotBefore != ts+1 {
				t.Fatal("opening identity")
			}
			switch mode {
			case "restart":
				closeTokenMeterTestStore(t, m)
				m = open()
				sent = revZoneSetup(t, m)
			case "receiver", "silent":
				z.Version = 1
				if mode == "receiver" {
					z.Mail.Recipients = []string{"other@example.invalid"}
				} else {
					z.Mail.From, z.Mail.To = ts+2, ts+120
				}
				rvCheck(t, m.wbWrite(t.Context(), func(tx *gorm.DB) error { return m.acStoreZone(tx, "troubleshoot", "tester", z, ts+2) }))
			case "revoke":
				_, err = db.Exec("DELETE FROM logs")
				rvCheck(t, err)
				m.acEvaluate(t.Context(), time.Unix(ts+2, 0))
			case "fair":
				zonePause(t, m, ts+2)
				governance := zoneTestRule(t, m, revZone("governance"), "governance", ts+2)["pause/"]
				m.acEvaluateWindows(t.Context(), governance, acCursor{}, time.Unix(ts+2, 0), &acInputs{})
			}
			delay := int64(11)
			if mode == "stale" {
				delay = 61
			}
			m.sendDelivery(t.Context(), ts+delay)
			if mode == "fair" {
				var n int64
				rvCheck(t, m.storeDB.Table("ac_delivery").Where("receiver='zone:governance' AND state='accepted'").Count(&n).Error)
				if n != 1 {
					t.Fatal("waiting receiver starved")
				}
			}
			m.sendDelivery(t.Context(), ts+delay+10)
			var after acDelivery
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("id=?", held.ID).Take(&after).Error)
			if mode == "restart" || mode == "fair" {
				if after.State != "accepted" || after.Event != held.Event || after.Sequence != held.Sequence || after.Attempts != 1 || after.Revision != held.Revision {
					t.Fatal("not original opening", after)
				}
			} else if len(*sent) != 1 || after.Attempts != 0 || after.State == "accepted" {
				t.Fatal("invalid refill", after)
			}
		})
	}
}
