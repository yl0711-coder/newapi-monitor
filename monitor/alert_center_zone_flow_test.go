package monitor

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// Five rows of the same minute move to the new channel. The total rate
// stays fixed, including on the minute after the store is reopened.
func zoneFlowInsert(t *testing.T, m *Monitor, ts int64, i, n int, channel int64) {
	t.Helper()
	at := ts + int64(i)*60 - 30
	if channel != 0 {
		v := zoneRows(ts)[0]
		v.ChannelID = channel
		first := int64(50000)
		if channel == 44 {
			first = 60000
		}
		for j := range 5 {
			zoneEdgeAdd(t, m, v, first+int64(j), at)
		}
		n -= 5
	}
	zoneWindowOther(t, m, 1000*int64(i+1), at, n)
}

func zoneFlowReceipts(t *testing.T, m *Monitor, r acRule, channel int, kind string) int {
	t.Helper()
	var n int
	rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_delivery d JOIN ac_event e ON e.id=d.event WHERE e.rule=? AND e.subject LIKE ? AND d.kind=? AND d.state='accepted'", r.ID, fmt.Sprintf("渠道 %d /%%", channel), kind).Scan(&n).Error)
	return n
}

func zoneFlowSource(t *testing.T, m *Monitor, end int64, channel int) int {
	t.Helper()
	var n int
	rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs WHERE type=5 AND channel_id=? AND created_at>=? AND created_at<?", channel, end-600, end).Scan(&n))
	return n
}

func TestAlertCenterRecoveryFlow(t *testing.T) {
	// The two independent 201-row audit cases share the same tick loop
	// as SustainedRecovery. Keep all their checks without replaying the
	// same input twice. Only fixtures in separate directories run together.
	slots := make(chan struct{}, 2)
	run := func(name string, fn func(*testing.T)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			slots <- struct{}{}
			defer func() { <-slots }()
			fn(t)
		})
	}
	for _, tc := range []zoneFlowCase{
		{rate: 200, short: true, seed: true},
		{rate: 201, seed: true},
		{rate: 201, short: true, seed: true},
		{rate: 201, short: true},
		{rate: 200, seed: true, restart: true},
	} {
		run(fmt.Sprintf("short%v-%d-existing%v", tc.short, tc.rate, tc.seed), tc.check)
	}
	for _, n := range []int{200, 201} {
		run(fmt.Sprintf("ContinuousLate-%d", n), func(t *testing.T) { zoneFlowLate(t, n) })
	}
	run("OverlappingEdges", zoneFlowCase{rate: 201, short: true, seed: true, overlap: true}.check)
	run("Downtime", zoneFlowDowntime)
	run("Staggered", zoneFlowStaggered)
}

func zoneFlowStaggered(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	sent := revZoneSetup(t, m)
	z := revZone("troubleshoot")
	z.Mail.Aggregate, z.Mail.Recovery = 60, true
	z.Triggers.Channel = acCountSettings{true, 10, 5}
	z.Triggers.Customer = acCountSettings{true, 5, 5000}
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	for i, id := range []int64{11, 44} {
		v := zoneRows(ts)[0]
		v.ChannelID = id
		for j := range 5 {
			zoneEdgeAdd(t, m, v, int64(10*i+j+1), ts-570+int64(i)*60)
		}
	}
	for i := 0; i <= 34; i++ {
		at := ts + int64(i)*60
		if i <= 16 {
			var channel int64
			if i == 1 {
				channel = 33
			}
			zoneFlowInsert(t, m, ts, i, 201, channel)
		}
		reads.reset()
		zoneEdgeTick(t, m, at)
		if i == 0 {
			m.sendDelivery(t.Context(), at+60)
		}
		c, err := acCursorFor(m.storeDB, r)
		rvCheck(t, err)
		n := zoneFlowReceipts(t, m, r, 33, "open")
		t.Logf("tick=%d through=%d status=%s open33=%d rec11=%d rec44=%d", i, (c.Through-ts)/60, c.Status, n,
			zoneFlowReceipts(t, m, r, 11, "recovery"), zoneFlowReceipts(t, m, r, 44, "recovery"))
		if reads.logs.Load() > 4 || i == 1 && n != 0 || i == 2 && n != 1 {
			t.Fatal("aggregation or independent delivery lost")
		}
	}
	zoneFlowCase{seed: true, restart: true}.audit(t, m, r, *sent)
}

type zoneFlowCase struct {
	rate                 int
	short, seed, restart bool
	overlap              bool
}

func (tc zoneFlowCase) check(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	db, reads := newCountingFakeProdDB(t)
	_, err := db.Exec("CREATE INDEX zone_logs_time ON logs(created_at,id)")
	rvCheck(t, err)
	paths := newTokenMeterStorePaths(t)
	open := func() (*Monitor, *[]string) {
		m := openTokenMeterTestStore(t, paths, paths.meter)
		m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
		return m, revZoneSetup(t, m)
	}
	m, sent := open()
	defer func() { closeTokenMeterTestStore(t, m) }()
	z := revZone("troubleshoot")
	z.Mail.Aggregate = 1
	z.Mail.Recovery = true
	z.Triggers.Channel = acCountSettings{true, 10, 5}
	z.Triggers.Customer = acCountSettings{tc.short, 2, 1000}
	if tc.overlap {
		z.Triggers.Customer = acCountSettings{true, 5, 5000}
	}
	rules := zoneTestRule(t, m, z, "troubleshoot", ts)
	long, short := rules["errors/channel"], rules["errors/customer"]
	if tc.seed {
		v := zoneRows(ts)[0]
		for i := range 5 {
			zoneEdgeAdd(t, m, v, int64(i+1), ts-570)
		}
	}
	zoneFlowInsert(t, m, ts, 0, tc.rate, 0)
	reads.reset()
	zoneEdgeTick(t, m, ts)
	want := 0
	if tc.seed {
		want = 1
	}
	if reads.logs.Load() > 4 || zoneFlowSource(t, m, ts, 11) != 5*want || zoneFlowReceipts(t, m, long, 11, "open") != want {
		t.Fatal("bad setup")
	}
	stop := 12
	if tc.restart {
		stop = 18
	} else if tc.overlap {
		stop = 25
	}
	key := "verify/recovery/10/" + acProblemEpoch(m)
	var checkpoint acProblemScan
	var prior []string
	var advanced bool
	reached := false
	for i := 1; i <= stop+28; i++ {
		at := ts + int64(i)*60
		if i <= stop {
			var channel int64
			if i == 2 {
				channel = 33
			}
			if tc.restart && i == 13 {
				channel = 44
			}
			zoneFlowInsert(t, m, ts, i, tc.rate, channel)
		}
		reads.reset()
		in := &acInputs{}
		m.acEvaluateInputs(t.Context(), time.Unix(at, 0), in)
		for j := range 6 {
			m.sendDelivery(t.Context(), at+1+int64(10*j))
		}
		pages := reads.logs.Load()
		c, err := acCursorFor(m.storeDB, long)
		rvCheck(t, err)
		var b acCursor
		if tc.short {
			b, err = acCursorFor(m.storeDB, short)
			rvCheck(t, err)
		}
		s, err := acLoadProblemScan(m.storeDB, "test", key, at)
		rvCheck(t, err)
		tc.checkTick(t, m, in, long, ts, i, pages, c, b, s)
		if tc.restart && i >= 12 && i <= stop {
			if checkpoint.BeforeID == 0 && s.Target == ts+720 && s.BeforeID > 0 {
				checkpoint = s
				prior = *sent
				closeTokenMeterTestStore(t, m)
				m, sent = open()
				saved, err := acLoadProblemScan(m.storeDB, "test", key, at)
				rvCheck(t, err)
				if wbJSON(saved) != wbJSON(s) {
					t.Fatal("recovery checkpoint changed on restart")
				}
			} else if checkpoint.BeforeID != 0 {
				completed := zoneFlowReceipts(t, m, long, 33, "recovery") == 1
				moved := s.Target == checkpoint.Target && s.BeforeID != 0 &&
					(s.BeforeTs < checkpoint.BeforeTs || s.BeforeTs == checkpoint.BeforeTs && s.BeforeID < checkpoint.BeforeID)
				advanced = advanced || moved || completed
			}
			if i >= 13 {
				onTime := zoneFlowReceipts(t, m, long, 44, "open")
				resolved := zoneFlowReceipts(t, m, long, 33, "recovery")
				t.Logf("tick=%d advanced=%v open44=%d rec33=%d", i, advanced, onTime, resolved)
				if resolved != 0 && onTime == 0 {
					t.Fatal("independent opening waited for another channel's recovery")
				}
			}
			if i == stop && (!advanced || zoneFlowReceipts(t, m, long, 44, "open") != 1) {
				t.Error("recovery did not advance after restart or independent opening was blocked")
			}
		}
		if i >= stop+12 && c.Through == at && c.Status == "ok" && (!tc.short || b.Through == at && b.Status == "ok") {
			reached = true
			break
		}
	}
	if !reached {
		t.Error("did not drain")
	}
	if tc.seed && zoneFlowReceipts(t, m, long, 11, "recovery") != 1 {
		t.Error("recovery of 11 missing")
	}
	if zoneFlowReceipts(t, m, long, 33, "open") != 1 {
		t.Error("new channel 33 opening missing")
	}
	tc.audit(t, m, long, append(prior, *sent...))
}

func (tc zoneFlowCase) checkTick(t *testing.T, m *Monitor, in *acInputs, long acRule, ts int64, i int, pages int64, c, b acCursor, s acProblemScan) {
	t.Helper()
	at := ts + int64(i)*60
	actual11, actual33 := zoneFlowSource(t, m, at, 11), zoneFlowSource(t, m, at, 33)
	rec, opened := zoneFlowReceipts(t, m, long, 11, "recovery"), zoneFlowReceipts(t, m, long, 33, "open")
	w, p := in.Problems[10], in.checked
	if pages > 4 || p == nil || w == nil || actual11 != 0 || (actual33 == 5) != (i >= 2 && i <= 11) {
		t.Fatal("unexpected inputs or exceeded budget")
	}
	short := int64(-1)
	if tc.short {
		short = (b.Through - ts) / 60
	}
	t.Logf("rate=%d short=%v existing=%v tick=%d pages=%d through10=%dm through2=%dm status=%s checkedTail=%v checkedCount=%d wait=%v pending=%v beforeID=%d src11=%d rec11=%d src33=%d open33=%d", tc.rate, tc.short, tc.seed, i, pages, (c.Through-ts)/60, short, c.Status, p.covers(at-120, at), len(p.checked), w.Wait != 0, s.From < s.To, s.BeforeID, actual11, rec, actual33, opened)
	if tc.seed && tc.rate == 201 && tc.short && !tc.overlap {
		if i == 2 && (opened != 1 || rec != 0 || c.Through != ts || c.Status != acRecoveryPending || b.Through != at) {
			t.Fatal("independent live opening, pinned recovery or short window lost")
		}
		if i == 5 && rec != 1 {
			t.Fatal("recovery starved")
		}
	}
	if tc.seed && i == 12 && (rec != 1 || opened != 1) {
		t.Error("actual recovery or separate new incident missed across a full 10m window")
	}
	if tc.seed && i == 18 && (rec != 1 || opened != 1) {
		t.Error("notifications still missing after traffic stopped")
	}
}

// The same interrupted recovery may resume its pagination after downtime,
// but must never inherit the prior run's live notification permission.
func zoneFlowDowntime(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	revZoneSetup(t, m)
	z := revZone("troubleshoot")
	z.Mail.Aggregate, z.Mail.Recovery = 1, true
	z.Triggers.Channel = acCountSettings{true, 10, 5}
	z.Triggers.Customer = acCountSettings{true, 2, 1000}
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	for j := range 5 {
		zoneEdgeAdd(t, m, zoneRows(ts)[0], int64(j+1), ts-570)
	}
	for i := 0; i <= 3; i++ {
		zoneFlowInsert(t, m, ts, i, 201, 0)
		zoneEdgeTick(t, m, ts+int64(i)*60)
	}
	s, err := acLoadProblemScan(m.storeDB, "test", "verify/recovery/10/"+acProblemEpoch(m), ts+180)
	rvCheck(t, err)
	if !s.Live || s.Target != ts+60 || s.BeforeID == 0 || zoneFlowReceipts(t, m, r, 11, "open") != 1 {
		t.Fatal("expected paged live recovery before downtime")
	}
	for i := 18; i <= 32; i++ {
		reads.reset()
		zoneEdgeTick(t, m, ts+int64(i)*60)
		if reads.logs.Load() > 4 {
			t.Fatal("source budget exceeded")
		}
	}
	var n int
	rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_delivery d JOIN ac_event e ON d.event=e.id WHERE e.rule=? AND e.subject LIKE '渠道 11 /%' AND e.status='recovered' AND d.kind='recovery' AND d.state='suppressed' AND d.result='history' AND d.attempts=0", r.ID).Scan(&n).Error)
	if n != 1 || zoneFlowReceipts(t, m, r, 11, "recovery") != 0 {
		t.Fatal("old recovery was not explicitly suppressed")
	}
}

// Check each event against both the durable attempts and what the sender
// actually received. A single envelope can carry several distinct subjects.
func (tc zoneFlowCase) audit(t *testing.T, m *Monitor, r acRule, sent []string) {
	t.Helper()
	want := map[string]bool{"渠道 22": true, "渠道 33": true}
	if tc.seed {
		want["渠道 11"] = true
	}
	if tc.restart {
		want["渠道 44"] = true
	}
	var events []acEvent
	rvCheck(t, m.storeDB.Table("ac_event").Find(&events).Error)
	var ledger []acDelivery
	rvCheck(t, m.storeDB.Table("ac_delivery").Order("sequence,kind").Find(&ledger).Error)
	t.Logf("caught up events=%d envelopes=%d ledger=%+v", len(events), len(sent), ledger)
	if len(events) != len(want) || len(ledger) != 2*len(events) || rvActive(t, m, r) != 0 {
		t.Fatal("unexpected cycles, pending recoveries or extra deliveries")
	}
	envelopes := map[string]bool{}
	for _, e := range events {
		who, _, _ := strings.Cut(e.Subject, " / ")
		if !want[who] || e.Rule != r.ID || e.Status != "recovered" || e.Cycle != 1 || e.Delivery != "accepted" {
			t.Fatal("unexpected final event", e)
		}
		delete(want, who)
		for kind, title := range map[string]string{"open": "首次报警", "recovery": "解除"} {
			rows, receipts := 0, 0
			for _, d := range ledger {
				if d.Kind != kind || d.Event != e.ID {
					continue
				}
				if d.State != "accepted" || d.Result != "accepted" || d.Attempts != 1 || d.Lease == "" || d.Rule != r.ID {
					t.Fatal("incorrect delivery", who, d)
				}
				envelopes[d.Lease] = true
				rows++
			}
			for _, body := range sent {
				head, _, _ := strings.Cut(body, "\n")
				if strings.HasSuffix(head, " · "+title) {
					receipts += strings.Count(body, " · 事件 "+e.ID+"\n")
				}
			}
			if rows != 1 || receipts != 1 {
				t.Fatal("wrong ledger or sent count", who, kind, rows, receipts)
			}
		}
	}
	if len(sent) != len(envelopes) {
		t.Fatal("wrong aggregate mail count", len(sent), len(envelopes))
	}
}

func zoneFlowLate(t *testing.T, n int) {
	ts := acMinute(time.Now().Unix())
	v := zoneRows(ts)[0]
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	revZoneSetup(t, m)
	z := revZone("troubleshoot")
	z.Mail.Aggregate = 1
	z.Mail.Recovery = true
	z.Triggers.Channel = acCountSettings{true, 10, 5}
	z.Triggers.Customer = acCountSettings{true, 2, 1000}
	rules := zoneTestRule(t, m, z, "troubleshoot", ts)
	r := rules["errors/channel"]
	for i := range 4 {
		zoneEdgeAdd(t, m, v, int64(i+10), ts-540)
	}
	zoneFlowInsert(t, m, ts, 0, n, 0)
	zoneEdgeTick(t, m, ts)
	if zoneFlowSource(t, m, ts, 11) != 4 || zoneFlowReceipts(t, m, r, 11, "open") != 0 {
		t.Fatal("initial conditions")
	}
	zoneEdgeAdd(t, m, v, 1, ts-540)
	for i := 1; i <= 12; i++ {
		at := ts + int64(i)*60
		zoneFlowInsert(t, m, ts, i, n, 0)
		reads.reset()
		zoneEdgeTick(t, m, at)
		pages := reads.logs.Load()
		c, e := acCursorFor(m.storeDB, r)
		rvCheck(t, e)
		a, b, o, h := zoneWindowObserve(t, m, r, ts+60)
		t.Logf("rate=%d tick=%d pages=%d through10=%dm status=%s src11=%d projected11=%d open11=%d rec11=%d", n, i, pages, (c.Through-ts)/60, c.Status, a, b, o, h)
		if pages > 4 || a != 5 {
			t.Fatal("unexpected source or budget")
		}
		if i == 12 && (b != 5 || o != 1) {
			t.Error("the delayed fifth record must still trigger once under continued load")
		}
	}
}
