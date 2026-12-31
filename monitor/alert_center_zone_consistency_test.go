package monitor

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestAlertCenterRecoveryConsistency(t *testing.T) {
	t.Run("CurrentRecovery", checkZoneCurrentRecovery)
	t.Run("PageRevision", checkZoneRecoveryRevision)
	t.Run("BlockedRead", checkZoneRecoveryBlocked)
	t.Run("DropBelowThreshold", checkZoneRecoveryRemoval)
	t.Run("StillActive", checkZoneBlockedActive)
	t.Run("AggregateRestart", checkZoneRecoveryAggregate)
	t.Run("RetryBeforeEvaluation", checkZoneRecoveryRetry)
	t.Run("ManySubjects", checkZoneRecoveryManySubjects)
	t.Run("LateDuringAggregation", checkZoneLateDuringAggregation)
	t.Run("OutageTail", checkZoneOutageTail)
}

// A change in an interior minute need not be in the new or oldest page.
// The sender must wait for this channel's current proof, even when its
// former recovery has already reached the aggregation deadline.
func checkZoneLateDuringAggregation(t *testing.T) {
	x := newZoneRevisionCase(t)
	m, ts, r := x.m, x.ts, x.r
	var first acDelivery
	for i := int64(1); i <= 6; i++ {
		at := ts + i*60
		x.reads.reset()
		m.acEvaluate(t.Context(), time.Unix(at, 0))
		if x.reads.logs.Load() > 4 {
			t.Fatal("budget exceeded")
		}
		if first.ID == "" {
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("event=? AND kind='recovery'", x.original).Limit(1).Find(&first).Error)
			if first.ID != "" {
				zoneEdgeAdd(t, m, zoneRows(ts)[0], 60001, ts-450)
			}
			continue
		}
		for j := range 6 {
			m.sendDelivery(t.Context(), at+1+int64(j*10))
		}
		if x.reads.logs.Load() > 4 || zoneFlowReceipts(t, m, r, 11, "recovery") != 0 {
			t.Fatal("late fifth row must stop recovery")
		}
	}
	var final acDelivery
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("id=?", first.ID).Take(&final).Error)
	if final.State != "suppressed" || final.Attempts != 0 || zoneFlowReceipts(t, m, r, 11, "open") != 2 {
		t.Fatal("old recovery was attempted or renewed incident lost", final)
	}
}

// At readmission the last historical minute is within the old freshness
// tolerance but outside the current one-minute rule.
func checkZoneOutageTail(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	sent := revZoneSetup(t, m)
	z := revZone("troubleshoot")
	z.Mail.Aggregate, z.Mail.Recovery = 1, true
	z.Triggers.Channel = acCountSettings{true, 1, 5}
	z.Triggers.Customer.Enabled = false
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	zoneEdgeTick(t, m, ts)
	for i := int64(1); i <= 13; i++ {
		if i == 4 {
			for j := range 5 {
				zoneEdgeAdd(t, m, zoneRows(ts)[0], int64(j+1), ts+210)
			}
		}
		if i <= 5 {
			m.usageInteractiveWaiters.Store(1)
		} else {
			m.usageInteractiveWaiters.Store(0)
		}
		reads.reset()
		zoneEdgeTick(t, m, ts+60*i)
		if reads.logs.Load() > 4 || len(*sent) != 0 {
			t.Fatal("expired incident replayed", i)
		}
	}
	var n int
	rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_event WHERE rule=? AND status='recovered'", r.ID).Scan(&n).Error)
	if n != 1 {
		t.Fatal("must keep the real historical incident", n)
	}
}

// 11's old five errors have expired. A set of five replaces them either
// in the same channel or in another channel before the pending recovery
// can be dispatched. No manual state changes, only source inserts.
func checkZoneCurrentRecovery(t *testing.T) {
	slots := make(chan struct{}, 2)
	for _, tc := range []struct {
		rate, channel, when int
		late                bool
	}{{200, 11, 2, false}, {201, 33, 2, false}, {201, 11, 2, false}, {201, 11, 3, true}, {201, 11, 4, true}} {
		t.Run(fmt.Sprintf("n%d-channel%d-t%d-late%v", tc.rate, tc.channel, tc.when, tc.late), func(t *testing.T) {
			t.Parallel()
			slots <- struct{}{}
			defer func() { <-slots }()
			ts := acMinute(time.Now().Unix())
			m := newTestMonitor(t)
			db, reads := newCountingFakeProdDB(t)
			m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
			sent := revZoneSetup(t, m)
			z := revZone("troubleshoot")
			z.Mail.Aggregate = 1
			z.Mail.Recovery = true
			z.Triggers.Channel = acCountSettings{true, 10, 5}
			z.Triggers.Customer = acCountSettings{true, 2, 1000}
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
			v := zoneRows(ts)[0]
			for i := range 5 {
				zoneEdgeAdd(t, m, v, int64(i+1), ts-570)
			}
			zoneFlowInsert(t, m, ts, 0, tc.rate, 0)
			zoneEdgeTick(t, m, ts)
			if zoneFlowReceipts(t, m, r, 11, "open") != 1 {
				t.Fatal("initial opening missing")
			}
			var original string
			rvCheck(t, m.storeDB.Raw("SELECT id FROM ac_event WHERE rule=? AND subject LIKE '渠道 11 /%' AND status='active'", r.ID).Scan(&original).Error)
			if original == "" {
				t.Fatal("original ID")
			}
			var stale bool
			lastRec := 0
			for i := 1; i <= 10; i++ {
				at := ts + int64(i)*60
				if i == tc.when && tc.late {
					for j := range 5 {
						zoneEdgeAdd(t, m, v, int64(50000+j), ts+30)
					}
					zoneFlowInsert(t, m, ts, i, tc.rate-5, 0)
				} else if i == tc.when {
					zoneFlowInsert(t, m, ts, i, tc.rate, int64(tc.channel))
				} else {
					zoneFlowInsert(t, m, ts, i, tc.rate, 0)
				}
				reads.reset()
				pos := len(*sent)
				zoneEdgeTick(t, m, at)
				pages := reads.logs.Load()
				c, e := acCursorFor(m.storeDB, r)
				rvCheck(t, e)
				src, projected, opening, rec := zoneWindowObserve(t, m, r, at)
				orig := zoneFlowSource(t, m, ts+60, 11)
				env := 0
				for _, body := range (*sent)[pos:] {
					if strings.HasSuffix(strings.SplitN(body, "\n", 2)[0], " · 解除") && strings.Contains(body, " · 事件 "+original+"\n") {
						env++
					}
				}
				t.Logf("tick=%d pages=%d through=%dm status=%s source11_at_first_minute=%d source11_now=%d projected11_now=%d open11=%d recovery11=%d newRecoveryEnvelopes11=%d", i, pages, (c.Through-ts)/60, c.Status, orig, src, projected, opening, rec, env)
				if pages > 4 {
					t.Fatal("budget exceeded")
				}
				if env != rec-lastRec {
					t.Fatal("recovery envelope and receipt disagree")
				}
				if rec > lastRec && src >= 5 {
					stale = true
				}
				lastRec = rec
			}
			if stale {
				t.Error("recovery was dispatched while the same channel and reason again met the threshold")
			}
			if tc.channel == 33 && (lastRec != 1 || zoneFlowReceipts(t, m, r, 33, "open") != 1) {
				t.Error("different channel wrongly suppressed")
			}
			if tc.rate == 200 && lastRec != 1 {
				t.Error("on-time real recovery lost")
			}
		})
	}
}

type zoneRevisionCase struct {
	ts       int64
	m        *Monitor
	reads    *usageQueryCounts
	sent     *[]string
	r        acRule
	original string
}

func newZoneRevisionCase(t *testing.T) zoneRevisionCase {
	t.Helper()
	ts := acMinute(time.Now().Unix())
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	sent := revZoneSetup(t, m)
	z := revZone("troubleshoot")
	z.Mail.Aggregate = 1
	z.Mail.Recovery = true
	z.Triggers.Channel = acCountSettings{true, 15, 5}
	z.Triggers.Customer.Enabled = false
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	v := zoneRows(ts)[0]
	zoneEdgeAdd(t, m, v, 1, ts-870)
	for i := range 4 {
		zoneEdgeAdd(t, m, v, int64(10+i), ts-450)
	}
	zoneWindowOther(t, m, 1000, ts-800, 200)
	zoneWindowOther(t, m, 2000, ts-70, 200)
	zoneWindowOther(t, m, 3000, ts-175, 201)
	zoneEdgeTick(t, m, ts)
	var original string
	rvCheck(t, m.storeDB.Raw("SELECT id FROM ac_event WHERE rule=? AND subject LIKE '渠道 11 /%' AND status='active'", r.ID).Scan(&original).Error)
	if original == "" {
		t.Fatal("original ID")
	}
	return zoneRevisionCase{ts, m, reads, sent, r, original}
}

// Five errors remain five when the source corrects an event timestamp across the page cursor.
func checkZoneRecoveryRevision(t *testing.T) {
	slots := make(chan struct{}, 2)
	for _, mode := range []string{"unchanged", "corrected", "late", "absent"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			slots <- struct{}{}
			defer func() { <-slots }()
			x := newZoneRevisionCase(t)
			m, r, ts, reads, sent, original := x.m, x.r, x.ts, x.reads, x.sent, x.original
			db, v := m.prodDB, zoneRows(ts)[0]
			if mode == "unchanged" || mode == "corrected" {
				zoneEdgeAdd(t, m, v, 2, ts-450)
			}
			for i := 1; i <= 6; i++ {
				if i == 2 {
					if mode == "corrected" {
						_, err := db.Exec("UPDATE logs SET created_at=? WHERE id=2", ts-70)
						rvCheck(t, err)
					}
					if mode == "late" {
						zoneEdgeAdd(t, m, v, 2, ts-70)
					}
				}
				at := ts + int64(i)*60
				reads.reset()
				zoneEdgeTick(t, m, at)
				pages := reads.logs.Load()
				c, e := acCursorFor(m.storeDB, r)
				rvCheck(t, e)
				s, e := acLoadProblemScan(m.storeDB, "test", "verify/recovery/15/"+acProblemEpoch(m), at)
				rvCheck(t, e)
				a, b, o, h := zoneWindowObserve(t, m, r, at)
				env := 0
				for _, body := range *sent {
					if strings.HasSuffix(strings.SplitN(body, "\n", 2)[0], " · 解除") && strings.Contains(body, " · 事件 "+original+"\n") {
						env++
					}
				}
				t.Logf("mode=%s tick=%d pages=%d through=%dm status=%s page=%d source11=%d projected11=%d open11=%d recovery11=%d recoveryEnvelopes11=%d", mode, i, pages, (c.Through-ts)/60, c.Status, s.BeforeID, a, b, o, h, env)
				if pages > 4 {
					t.Fatal("budget exceeded")
				}
				if env != h {
					t.Fatal("recovery envelope and receipt disagree")
				}
				if i >= 2 && mode != "absent" && (a != 5 || o != 1 || h != 0) {
					t.Error("same threshold reached, wrong recovery/opening")
				}
				if i == 6 && mode == "absent" && (a != 4 || h != 1 || o != 1) {
					t.Error("true recovery lost")
				}
			}
		})
	}
}

// The business source cannot be admitted while the interactive queue is busy.
// Compare with a short delay and the same 15-minute interruption without ticks.
func checkZoneRecoveryBlocked(t *testing.T) {
	for _, tc := range []struct {
		busy     bool
		duration int
	}{{false, 15}, {true, 1}, {true, 15}} {
		t.Run(fmt.Sprintf("busy%v-%d", tc.busy, tc.duration), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			m := newTestMonitor(t)
			db, reads := newCountingFakeProdDB(t)
			m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
			sent := revZoneSetup(t, m)
			z := revZone("troubleshoot")
			z.Mail.Aggregate = 1
			z.Mail.Recovery = true
			z.Triggers.Channel = acCountSettings{true, 2, 5}
			z.Triggers.Customer.Enabled = false
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
			zoneEdgeTick(t, m, ts)
			for i := range 5 {
				zoneEdgeAdd(t, m, zoneRows(ts)[0], int64(i+1), ts+30)
			}
			for i := 1; i <= tc.duration+8; i++ {
				if i <= tc.duration && !tc.busy {
					continue
				}
				if i <= tc.duration {
					m.usageInteractiveWaiters.Store(1)
				} else {
					m.usageInteractiveWaiters.Store(0)
				}
				at := ts + int64(i)*60
				reads.reset()
				zoneEdgeTick(t, m, at)
				pages := reads.logs.Load()
				c, e := acCursorFor(m.storeDB, r)
				rvCheck(t, e)
				s, e := acLoadProblemScan(m.storeDB, "test", acProblemEpoch(m), at)
				rvCheck(t, e)
				var actual int
				rvCheck(t, db.QueryRow("SELECT count(*) FROM logs WHERE type=5 AND channel_id=11 AND created_at>=? AND created_at<?", at-120, at).Scan(&actual))
				open := zoneFlowReceipts(t, m, r, 11, "open")
				rec := zoneFlowReceipts(t, m, r, 11, "recovery")
				if i == 1 || i >= tc.duration {
					t.Logf("busy=%v blocked=%d tick=%d pages=%d through=%dm status=%s savedLive=%v actual=%d open=%d rec=%d envelopes=%d", tc.busy, tc.duration, i, pages, (c.Through-ts)/60, c.Status, s.Live, actual, open, rec, len(*sent))
				}
				if pages > 4 || i <= tc.duration && pages != 0 {
					t.Fatal("unexpected read count")
				}
				if i == tc.duration+8 {
					if tc.duration > 2 && len(*sent) > 0 {
						t.Error("old incident notified after long interruption")
					}
					if tc.duration == 1 && open != 1 {
						t.Error("short interruption lost opening")
					}
				}
			}
		})
	}
}

// The fifth row is in the already-read suffix. A correction can remove it
// from the original subject, even if the total count in the window is unchanged.
func checkZoneRecoveryRemoval(t *testing.T) {
	for _, tc := range []struct {
		name, mutation string
	}{
		{"moved-out", "UPDATE logs SET created_at=0 WHERE id=50000"},
		{"deleted", "DELETE FROM logs WHERE id=50000"},
		{"channel", "UPDATE logs SET channel_id=33 WHERE id=50000"},
		{"reason", "UPDATE logs SET content='status_code=503 unavailable' WHERE id=50000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newZoneRevisionCase(t)
			m, r, ts := x.m, x.r, x.ts
			v := zoneRows(ts)[0]
			zoneEdgeAdd(t, m, v, 50000, ts-70)
			var subject string
			rvCheck(t, m.storeDB.Raw("SELECT subject FROM ac_event WHERE id=?", x.original).Scan(&subject).Error)
			for i := 1; i <= 6; i++ {
				at := ts + int64(i)*60
				if i == 2 {
					result, err := m.prodDB.Exec(tc.mutation)
					rvCheck(t, err)
					n, err := result.RowsAffected()
					rvCheck(t, err)
					if n != 1 {
						t.Fatal("mutation did not affect exactly one row")
					}
				}
				x.reads.reset()
				zoneEdgeTick(t, m, at)
				if x.reads.logs.Load() > 4 {
					t.Fatal("budget exceeded")
				}
				if i == 1 {
					s, err := acLoadProblemScan(m.storeDB, "test", "verify/recovery/15/"+acProblemEpoch(m), at)
					rvCheck(t, err)
					if s.BeforeID == 0 || s.BeforeTs >= ts-70 || zoneFlowReceipts(t, m, r, 11, "recovery") != 0 {
						t.Fatal("expected pending recovery with fifth row in scanned suffix", s.BeforeTs, s.BeforeID)
					}
				}
			}
			end := ts + 360
			var actual, projected int
			rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs WHERE type=5 AND channel_id=11 AND content=? AND created_at>=? AND created_at<?", v.Content, end-900, end).Scan(&actual))
			rows, err := m.acReadProblems(m.storeDB, end, 15)
			rvCheck(t, err)
			for _, row := range rows {
				if row.Channel == 11 && "渠道 11 / "+row.Reason == subject {
					projected += row.Count
				}
			}
			var event acEvent
			rvCheck(t, m.storeDB.Table("ac_event").Where("id=?", x.original).Take(&event).Error)
			open, rec := zoneFlowReceipts(t, m, r, 11, "open"), zoneFlowReceipts(t, m, r, 11, "recovery")
			mails := 0
			for _, body := range *x.sent {
				title, _, _ := strings.Cut(body, "\n")
				if strings.HasSuffix(title, " · 解除") && strings.Contains(body, " · 事件 "+x.original+"\n") {
					mails++
				}
			}
			t.Logf("source=%d projected=%d status=%s open=%d recovery=%d envelopes=%d", actual, projected, event.Status, open, rec, mails)
			if actual != 4 || projected != actual || event.Status != "recovered" || event.Delivery != "accepted" || open != 1 || rec != 1 || mails != 1 {
				t.Fatal("confirmed recovery missing or incorrectly replayed")
			}
		})
	}
}

func checkZoneBlockedActive(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	sent := revZoneSetup(t, m)
	z := revZone("troubleshoot")
	z.Mail.Aggregate, z.Mail.Recovery = 1, true
	z.Triggers.Channel = acCountSettings{true, 2, 5}
	z.Triggers.Customer.Enabled = false
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	zoneEdgeTick(t, m, ts)
	for i := 1; i <= 23; i++ {
		at := ts + int64(i)*60
		for j := range 5 {
			zoneEdgeAdd(t, m, zoneRows(ts)[0], int64(10*i+j), at-30)
		}
		if i <= 15 {
			m.usageInteractiveWaiters.Store(1)
		} else {
			m.usageInteractiveWaiters.Store(0)
		}
		reads.reset()
		zoneEdgeTick(t, m, at)
		if reads.logs.Load() > 4 || i <= 15 && (reads.logs.Load() != 0 || len(*sent) != 0) {
			t.Fatal("unexpected read or delivery while blocked")
		}
	}
	a, b, o, h := zoneWindowObserve(t, m, r, ts+23*60)
	var accepted []acDelivery
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("rule=? AND state='accepted'", r.ID).Find(&accepted).Error)
	t.Logf("actual=%d local=%d openings=%d recoveries=%d accepted=%+v", a, b, o, h, accepted)
	if len(accepted) != 1 || accepted[0].Sequence < ts+14*60 || a != 10 || b != a || o != 1 || h != 0 || len(*sent) != 1 || rvActive(t, m, r) != 1 {
		t.Fatal("continuous current incident missed, replayed or notified from stale evidence")
	}
}

// A real recovery is waiting for aggregation. Restart with the same store,
// evaluate the next complete window, then let the sender claim the old mail.
func checkZoneRecoveryAggregate(t *testing.T) {
	for _, hit := range []bool{false, true} {
		t.Run(fmt.Sprintf("hit%v", hit), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			paths := newTokenMeterStorePaths(t)
			db, reads := newCountingFakeProdDB(t)
			open := func() (*Monitor, *[]string) {
				m := openTokenMeterTestStore(t, paths, paths.meter)
				m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
				return m, revZoneSetup(t, m)
			}
			m, sent := open()
			defer func() { closeTokenMeterTestStore(t, m) }()
			z := revZone("troubleshoot")
			z.Mail.Aggregate, z.Mail.Recovery = 60, true
			z.Triggers.Channel = acCountSettings{true, 3, 5}
			z.Triggers.Customer.Enabled = false
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
			v := zoneRows(ts)[0]
			for j := range 5 {
				zoneEdgeAdd(t, m, v, int64(j+1), ts-150)
			}
			reads.reset()
			zoneEdgeTick(t, m, ts)
			m.sendDelivery(t.Context(), ts+60)
			if reads.logs.Load() > 4 || len(*sent) != 1 || zoneFlowReceipts(t, m, r, 11, "open") != 1 {
				t.Fatal("expected one initial opening")
			}
			reads.reset()
			zoneEdgeTick(t, m, ts+60)
			var pending acDelivery
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("rule=? AND kind='recovery' AND state='pending'", r.ID).Take(&pending).Error)
			if reads.logs.Load() > 4 || len(*sent) != 1 || pending.Attempts != 0 {
				t.Fatal("expected recovery to wait for aggregation")
			}
			closeTokenMeterTestStore(t, m)
			m, sent = open()
			if hit {
				for j := range 5 {
					zoneEdgeAdd(t, m, v, int64(j+11), ts+90)
				}
			}
			for i := 2; i <= 4; i++ {
				reads.reset()
				zoneEdgeTick(t, m, ts+int64(i)*60)
				if reads.logs.Load() > 4 {
					t.Fatal("budget exceeded")
				}
			}
			var d acDelivery
			rvCheck(t, m.storeDB.Table("ac_delivery").Where("id=?", pending.ID).Take(&d).Error)
			recoveries := zoneFlowReceipts(t, m, r, 11, "recovery")
			t.Logf("retriggered=%v recovery=%+v sent=%d", hit, d, len(*sent))
			if hit {
				for _, body := range *sent {
					if strings.Contains(body, " · 事件 "+pending.Event+"\n") {
						t.Error("expired recovery sent after renewed hit")
					}
				}
				if recoveries != 0 || d.Attempts != 0 || rvActive(t, m, r) != 1 {
					t.Error("old recovery delivered or new active event lost")
				}
			} else if recoveries != 1 || d.State != "accepted" || d.Attempts != 1 || len(*sent) != 1 {
				t.Error("valid recovery was not delivered once after restart")
			}
		})
	}
}

// The retry deadline and the evaluator tick are independent. Exercise the
// sender first, including after reopening the same outbox, with no source
// read on the send path and no manual changes to the event or delivery.
func checkZoneRecoveryRetry(t *testing.T) {
	for _, hit := range []bool{false, true} {
		t.Run(fmt.Sprintf("hit%v", hit), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			paths := newTokenMeterStorePaths(t)
			db, reads := newCountingFakeProdDB(t)
			open := func() (*Monitor, *[]string) {
				m := openTokenMeterTestStore(t, paths, paths.meter)
				m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
				return m, revZoneSetup(t, m)
			}
			m, sent := open()
			defer func() { closeTokenMeterTestStore(t, m) }()
			z := revZone("troubleshoot")
			z.Mail.Aggregate, z.Mail.Recovery = 1, true
			z.Triggers.Channel = acCountSettings{true, 3, 5}
			z.Triggers.Customer.Enabled = false
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
			v := zoneRows(ts)[0]
			for j := range 5 {
				zoneEdgeAdd(t, m, v, int64(j+1), ts-150)
			}
			reads.reset()
			zoneEdgeTick(t, m, ts)
			if reads.logs.Load() > 4 || len(*sent) != 1 || zoneFlowReceipts(t, m, r, 11, "open") != 1 {
				t.Fatal("expected one opening")
			}
			var rejected []string
			m.acSender = func(_ context.Context, _ AlertConfig, _, body, _ string) error {
				rejected = append(rejected, body)
				return errACRetryRejected
			}
			reads.reset()
			zoneEdgeTick(t, m, ts+60)
			recovery := func() acDelivery {
				var d acDelivery
				rvCheck(t, m.storeDB.Table("ac_delivery").Where("rule=? AND kind='recovery'", r.ID).Take(&d).Error)
				return d
			}
			first := recovery()
			event := " · 事件 " + first.Event + "\n"
			if reads.logs.Load() > 4 || len(rejected) != 1 || !strings.Contains(rejected[0], event) ||
				first.State != "pending" || first.Result != "temporary_rejection" || first.Attempts != 1 || first.NextAt != ts+121 {
				t.Fatal("missing temporary rejection or retry deadline", first)
			}
			closeTokenMeterTestStore(t, m)
			m, sent = open()
			if recovery() != first {
				t.Fatal("durable retry changed on restart")
			}
			if hit {
				for j := range 5 {
					zoneEdgeAdd(t, m, v, int64(j+11), ts+90)
				}
			}
			reads.reset()
			m.sendDelivery(t.Context(), first.NextAt-1)
			if recovery() != first {
				t.Fatal("claimed before retry deadline")
			}
			m.sendDelivery(t.Context(), first.NextAt)
			wait := recovery()
			if reads.logs.Load() != 0 || len(*sent) != 0 || wait.State != "pending" || wait.Attempts != 1 || wait.NextAt <= first.NextAt {
				t.Fatal("retry must wait for this minute's evaluation", wait)
			}
			for i := int64(2); i <= 4; i++ {
				at := ts + i*60 + 2
				reads.reset()
				zoneEdgeTick(t, m, at)
				if reads.logs.Load() > 4 {
					t.Fatal("budget exceeded")
				}
			}
			final := recovery()
			o := zoneFlowReceipts(t, m, r, 11, "open")
			h := zoneFlowReceipts(t, m, r, 11, "recovery")
			t.Logf("hit=%v first=%+v wait=%+v final=%+v accepted=%d open=%d recovery=%d", hit, first, wait, final, len(*sent), o, h)
			if final.ID != first.ID || final.Event != first.Event || len(*sent) != 1 {
				t.Fatal("retry identity or envelope count changed")
			}
			if hit {
				if final.Attempts != 1 || final.State != "suppressed" || final.Result != "changed" || o != 2 || h != 0 ||
					rvActive(t, m, r) != 1 || strings.Contains((*sent)[0], event) || !strings.Contains((*sent)[0], " · 首次报警\n") {
					t.Fatal("stale recovery retried or new opening lost")
				}
			} else if final.Attempts != 2 || final.State != "accepted" || final.Result != "accepted" || o != 1 || h != 1 ||
				rvActive(t, m, r) != 0 || !strings.Contains((*sent)[0], event) || !strings.Contains((*sent)[0], " · 解除\n") {
				t.Fatal("valid retry was not delivered exactly once")
			}
		})
	}
}

// Six separate subjects lose one of five errors in the same minute.
// A scan spanning multiple ticks must not restart at the first subject on
// every pass, nor prevent the unrelated channel 77 from opening.
func checkZoneRecoveryManySubjects(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	sent := revZoneSetup(t, m)
	z := revZone("troubleshoot")
	z.Mail.Aggregate, z.Mail.Recovery = 1, true
	z.Triggers.Channel = acCountSettings{true, 15, 5}
	z.Triggers.Customer.Enabled = false
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	v := zoneRows(ts)[0]
	for channel := 11; channel <= 16; channel++ {
		v.ChannelID = int64(channel)
		first := int64(10 * channel)
		zoneEdgeAdd(t, m, v, first, ts-870)
		for j := range 4 {
			zoneEdgeAdd(t, m, v, first+1+int64(j), ts-360)
		}
	}
	zoneWindowOther(t, m, 1000, ts-800, 200)
	zoneWindowOther(t, m, 2000, ts-70, 200)
	zoneWindowOther(t, m, 3000, ts-175, 201)
	reads.reset()
	zoneEdgeTick(t, m, ts)
	if reads.logs.Load() > 4 || rvActive(t, m, r) != 7 {
		t.Fatal("expected six recovering channels and one background channel")
	}
	for i := 1; i <= 9; i++ {
		at := ts + int64(i)*60
		if i == 2 {
			v.ChannelID = 77
			for j := range 5 {
				zoneEdgeAdd(t, m, v, int64(40000+j), at-30)
			}
		}
		reads.reset()
		zoneEdgeTick(t, m, at)
		pages := reads.logs.Load()
		c, err := acCursorFor(m.storeDB, r)
		rvCheck(t, err)
		n := zoneFlowReceipts(t, m, r, 77, "open")
		t.Logf("tick=%d through=%dm pages=%d active=%d status=%s open77=%d", i, (c.Through-ts)/60, pages, rvActive(t, m, r), c.Status, n)
		if pages > 4 || i == 1 && (c.Status == "ok" || c.Through != ts) {
			t.Fatal("budget or incomplete coverage", c)
		}
		if i == 9 && (c.Status != "ok" || c.Through != at || n != 1 || rvActive(t, m, r) != 2) {
			t.Fatal("recovery backlog stuck or unrelated opening lost")
		}
	}
	for channel := 11; channel <= 16; channel++ {
		var e acEvent
		rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND subject LIKE ?", r.ID, fmt.Sprintf("渠道 %d /%%", channel)).Take(&e).Error)
		if e.Status != "recovered" || e.Delivery != "accepted" || zoneFlowReceipts(t, m, r, channel, "open") != 1 ||
			zoneFlowReceipts(t, m, r, channel, "recovery") != 1 || strings.Count(strings.Join(*sent, ""), " · 事件 "+e.ID+"\n") != 2 {
			t.Fatal("missing or duplicate opening/recovery", channel, e)
		}
	}
}
