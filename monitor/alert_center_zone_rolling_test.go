package monitor

import (
	"database/sql/driver"
	"encoding/json"
	"strings"
	"testing"
	"time"

	sqlite "github.com/glebarez/go-sqlite"
	"gorm.io/gorm"
)

// The isolated SQLite source has no native SHA2. Fold its ordered leaves
// level by level, independently of the incremental tokenGapWire encoder.
// Include the final short group at each level, just like the MySQL query.
func init() {
	sqlite.MustRegisterDeterministicScalarFunction("ac_minute_manifest", 2, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		nodes, hashes := args[0].(string)
		largest, size := args[1].(int64)
		if !hashes || !size || len(nodes)%tokenGapHashWidth != 0 || len(nodes) > acPackedLeafLimit*tokenGapHashWidth || largest < 0 || largest >= acPackedLeafLimit {
			return nil, errWBInvalid
		}
		for ; largest >= tokenGapGroupSize; largest /= tokenGapGroupSize {
			var level strings.Builder
			for len(nodes) > 0 {
				end := min(len(nodes), tokenGapHashWidth*tokenGapGroupSize)
				level.WriteString(tokenMeterHash([]byte(nodes[:end])))
				nodes = nodes[end:]
			}
			nodes = level.String()
		}
		return nodes, nil
	})
}

// Same-channel traffic uses another primary reason. The cross-channel and
// dual-counter controls share the four page allowance. Reopen mid-pass
// on every 201-row input and check the actual envelope for each cycle.
func TestAlertCenterRollingSingle(t *testing.T) {
	t.Run("single-81", func(t *testing.T) { checkZoneRolling(t, "single-81", 81, false, false) })
	t.Run("single-200", func(t *testing.T) { checkZoneRolling(t, "single-200", 200, false, false) })
}
func TestAlertCenterRollingBoundary(t *testing.T) {
	t.Run("single-201", func(t *testing.T) { checkZoneRolling(t, "single-201", 201, false, false) })
	t.Run("other-201", func(t *testing.T) { checkZoneRolling(t, "other-201", 201, false, true) })
}
func TestAlertCenterRollingDual(t *testing.T) {
	t.Run("dual-200", func(t *testing.T) { checkZoneRolling(t, "dual-200", 200, true, true) })
	t.Run("dual-201", func(t *testing.T) { checkZoneRolling(t, "dual-201", 201, true, true) })
}

func TestAlertCenterRollingTogether(t *testing.T) {
	checkZoneRolling(t, "dual-same-201", 201, true, false)
}

// The projector runs on time while the rule is behind. This is different
// from finishing the next page of an uninterrupted foreground-minute read.
func TestAlertCenterCatchupOpening(t *testing.T) {
	for _, mode := range []string{"expired", "different-reason", "different-owner", "new-cycle", "continuous", "incomplete", "after-claim"} {
		t.Run(mode, func(t *testing.T) { checkCatchupOpening(t, mode) })
	}
}

func checkCatchupOpening(t *testing.T, mode string) {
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
	prior, err := acCursorFor(m.storeDB, r)
	rvCheck(t, err)
	end := ts + 240
	var in *acInputs
	for i := 1; i <= 4; i++ {
		at := ts + int64(i)*60
		v := zoneRows(ts)[0]
		if i != 1 {
			switch mode {
			case "expired":
				continue
			case "different-owner":
				v.ChannelID = 22
			case "different-reason":
				v.Content = "status_code=503 unavailable"
			case "new-cycle":
				if i != 4 {
					continue
				}
			}
		}
		for j := range 5 {
			zoneEdgeAdd(t, m, v, int64(10*i+j), at-30)
		}
	}
	for at := ts + 60; at <= end; at += 60 {
		in = &acInputs{}
		reads.reset()
		m.acPrepareSources(t.Context(), time.Unix(at, 0), []acRule{r}, in)
		if reads.logs.Load() > 4 || in.ProjectionError {
			t.Fatal("projection", at-ts)
		}
	}
	if !in.Problems[2].liveAt(r.ID, ts+60) {
		t.Fatal("expected journaled deadline")
	}
	if mode == "incomplete" {
		in.Unchecked = []acProblemScan{{From: end - 60, To: end}}
	}
	m.acEvaluateWindows(t.Context(), r, prior, time.Unix(end, 0), in)
	var ev acEvent
	rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND subject LIKE '渠道 11 /%' AND cycle=1", r.ID).Take(&ev).Error)
	var d acDelivery
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("event=? AND kind='open'", ev.ID).Take(&d).Error)
	if mode == "after-claim" {
		d, err = m.claimDelivery(t.Context(), end+1)
		rvCheck(t, err)
		if d.Lease == "" || d.Event != ev.ID {
			t.Fatal("lease missing")
		}
		// A corrected current window invalidates a queued opening even
		// when the rule cursor and event cycle have not moved yet.
		_, err = db.Exec("DELETE FROM logs WHERE created_at>=?", end-120)
		rvCheck(t, err)
		p := &acProblemChecks{pages: 4}
		rvCheck(t, m.acScanProblemPages(t.Context(), end, acProblemEpoch(m), acProblemScan{From: end - 120, To: end}, &p.pages, p))
	}
	_, _, why, err := m.acPreSend(m.storeDB, d, end+1)
	rvCheck(t, err)
	if mode == "after-claim" {
		rvCheck(t, m.wbWrite(t.Context(), func(tx *gorm.DB) error {
			batch, e := m.acPrepareBatch(tx, d, end+1)
			if len(batch.rows) != 0 {
				t.Error("stale lease reached sender")
			}
			return e
		}))
	} else {
		m.sendDelivery(t.Context(), end+1)
	}
	var final acDelivery
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("id=?", d.ID).Take(&final).Error)
	t.Logf("event=%s cycle=%d sequence=%d state=%s reason=%s presend=%s attempts=%d", ev.Status, ev.Cycle, d.Sequence-ts, final.State, final.Result, why, final.Attempts)
	switch mode {
	case "continuous":
		if why != "sending" || final.State != "accepted" || final.Attempts != 1 || len(*sent) != 1 {
			t.Fatal("valid catch-up lost")
		}
	case "incomplete", "after-claim":
		if why != "waiting" || final.State != "pending" || final.Attempts != 0 || len(*sent) != 0 || ev.Status != "active" {
			t.Fatal("unproven send", final)
		}
	default:
		want := 1
		if mode == "expired" {
			want = 0
		}
		if final.State != "suppressed" || final.Result != "history" || final.Attempts != 0 || len(*sent) != want {
			t.Fatal("expired opening", final)
		}
		if want == 1 {
			var valid acEvent
			rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND id<>? AND delivery='accepted' AND status='active'", r.ID, ev.ID).Take(&valid).Error)
			if strings.Contains((*sent)[0], ev.ID) || !strings.Contains((*sent)[0], valid.ID) || mode == "new-cycle" && (valid.Subject != ev.Subject || valid.Cycle != 2) || mode != "new-cycle" && valid.Subject == ev.Subject {
				t.Fatal("incorrect opening identity", ev.ID, valid.ID)
			}
		}
	}
}

func checkZoneRolling(t *testing.T, name string, rate int, dual, other bool) {
	ts := acMinute(time.Now().Unix())
	db, reads := newCountingFakeProdDB(t)
	_, err := db.Exec("CREATE INDEX rolling_logs_time ON logs(created_at,id)")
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
	z.Triggers.Channel = acCountSettings{true, 15, 5}
	z.Triggers.Customer.Enabled = false
	if dual {
		z.Triggers.Customer = acCountSettings{true, 2, 1000}
	}
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	v := zoneRows(ts)[0]
	for j := range 5 {
		zoneEdgeAdd(t, m, v, int64(j+1), ts-330)
	}
	zoneEdgeTick(t, m, ts)
	var orig acEvent
	rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND status='active'", r.ID).Take(&orig).Error)
	count := func(kind string) int {
		var n int
		rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_delivery d JOIN ac_event e ON e.id=d.event WHERE e.rule=? AND e.subject=? AND d.kind=? AND d.state='accepted'", r.ID, orig.Subject, kind).Scan(&n).Error)
		return n
	}
	if count("open") != 1 {
		t.Fatal("initial incident missing")
	}
	gotRecovery, gotRepeat, preRec, peaklag := 0, 0, 0, 0
	for i := 1; i <= 86; i++ {
		at := ts + int64(i)*60
		if i == 15 && rate == 201 {
			var body string
			rvCheck(t, m.storeDB.Raw("SELECT body FROM ac_problem_scan WHERE epoch LIKE 'objects/verify/recovery/15/%'").Scan(&body).Error)
			var checkpoint acObjectWork
			rvCheck(t, json.Unmarshal([]byte(body), &checkpoint))
			if checkpoint.Scan.To >= at-60 || len(checkpoint.Tail) == 0 || !checkpoint.Paged {
				t.Fatal("missing stable prefix or live suffix", checkpoint.Scan.To, len(checkpoint.Tail))
			}
			prior := *sent
			closeTokenMeterTestStore(t, m)
			m, sent = open()
			*sent = prior
		}
		if i <= 43 {
			rate, ch := rate, 11
			if i <= 10 {
				rate = 81
			} else if other {
				ch = 22
			}
			if i == 28 {
				rate -= 5
				for j := range 5 {
					zoneEdgeAdd(t, m, v, int64(90000+j), at-40)
				}
			}
			_, e := db.Exec("WITH RECURSIVE seq(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM seq WHERE i+1<?) INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username,request_id) SELECT ?+i,7,?,?,5,'model','status_code=503 unavailable','alice','f-'||(?+i) FROM seq", rate, 1000*i, ch, at-30, 1000*i)
			rvCheck(t, e)
		}
		pos := len(*sent)
		reads.reset()
		zoneEdgeTick(t, m, at)
		pages := reads.logs.Load()
		if pages > 4 {
			t.Fatal("budget", pages)
		}
		c, e := acCursorFor(m.storeDB, r)
		rvCheck(t, e)
		peaklag = max(peaklag, i-int((c.Through-ts)/60))
		rec, op := count("recovery"), count("open")
		if gotRecovery == 0 && rec > 0 {
			gotRecovery = i
		}
		if gotRepeat == 0 && op > 1 {
			gotRepeat = i
		}
		if i == 27 {
			preRec = rec
		}
		if i == 86 && (c.Through != at || c.Status != "ok") {
			t.Fatal("unfinished rule", c)
		}
		if i == 1 || i == 86 || i == gotRepeat || i >= 9 && i <= 17 || i%5 == 0 || i == 27 || i == 28 || i == 42 || i == 43 || i == gotRecovery {
			var ev acEvent
			rvCheck(t, m.storeDB.Table("ac_event").Where("id=?", orig.ID).Take(&ev).Error)
			var actual int
			rvCheck(t, db.QueryRow("SELECT count(distinct id) FROM logs WHERE type=5 AND channel_id=11 AND content=? AND created_at>=? AND created_at<?", v.Content, at-900, at).Scan(&actual))
			if (i < 10 || i >= 28 && i < 43) != (actual == 5) {
				t.Fatal("fixture", i, actual)
			}
			if (i == gotRecovery || rec == 2) && actual != 0 {
				t.Fatal("recovery during a current incident", i, actual)
			}
			var hc struct{ Body string }
			rvCheck(t, m.storeDB.Table("ac_problem_scan").Where("env=? AND epoch LIKE 'objects/verify/recovery/15/%'", "test").Order("updated DESC").Limit(1).Find(&hc).Error)
			var w acObjectWork
			if hc.Body != "" {
				rvCheck(t, json.Unmarshal([]byte(hc.Body), &w))
			}
			if op > 1 && i == gotRepeat {
				var second acEvent
				rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND subject=? AND cycle>?", r.ID, orig.Subject, orig.Cycle).Order("cycle").Take(&second).Error)
				var projected int
				current, e := m.acReadProblems(m.storeDB, at, 15)
				if e != nil {
					projected = -1
				} else {
					for _, row := range current {
						if row.subject("channel") == orig.Subject {
							projected += row.Count
						}
					}
				}
				n := 0
				for _, body := range (*sent)[pos:] {
					if strings.Contains(body, " · 事件 "+second.ID+"\n") && !strings.HasSuffix(strings.SplitN(body, "\n", 2)[0], " · 解除") {
						n++
					}
				}
				t.Logf("NEW-MAIL %s now=%d secondCycle=%d source429=%d local429=%d ruleThrough=%dm eventThrough=%dm newEnvelopes=%d", name, i, second.Cycle, actual, projected, (c.Through-ts)/60, (second.Through-ts)/60, n)
				if n != 1 || actual != 5 || projected != actual {
					t.Error("new incident opening mailed without current hit")
				}
			}
			t.Logf("%s t=%d pages=%d through=%dm status=%s source429=%d original=%s opened=%d recovered=%d objectEnd=%dm complete=%d beforeID=%d paged=%v", name, i, pages, (c.Through-ts)/60, c.Status, actual, ev.Status, op, rec, (w.Scan.To-ts)/60, len(w.Complete), w.Scan.BeforeID, w.Paged)
		}
	}
	var events []acEvent
	rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND subject=?", r.ID, orig.Subject).Find(&events).Error)
	var actualOpen, actualRec int
	if len(events) != 2 || events[0].Cycle == events[1].Cycle {
		t.Fatal("incorrect incident cycles", len(events))
	}
	for _, ev := range events {
		checkRollingCycle(t, m, ev, *sent)
		t.Logf("CYCLE %s cycle=%d status=%s delivery=%s through=%d", name, ev.Cycle, ev.Status, ev.Delivery, (ev.Through-ts)/60)
	}
	for _, msg := range *sent {
		for _, e := range events {
			if strings.Contains(msg, " · 事件 "+e.ID+"\n") {
				if strings.HasSuffix(strings.SplitN(msg, "\n", 2)[0], " · 解除") {
					actualRec++
				} else {
					actualOpen++
				}
			}
		}
	}
	t.Logf("final %s peakLag=%dm firstRecoveryAt=%d reopenedAt=%d events=%d acceptedOpen=%d acceptedRecovery=%d deliveredOpen=%d deliveredRecovery=%d", name, peaklag, gotRecovery, gotRepeat, len(events), count("open"), count("recovery"), actualOpen, actualRec)
	if preRec != 1 || actualOpen != 2 || actualRec != 2 || count("open") != 2 || count("recovery") != 2 || gotRepeat < 28 || gotRepeat >= 43 {
		t.Error("two separate incidents, or the intervening recovery, were not mailed during their valid windows")
	}
}

func checkRollingCycle(t *testing.T, m *Monitor, e acEvent, sent []string) {
	t.Helper()
	var rows []acDelivery
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("event=?", e.ID).Order("sequence").Find(&rows).Error)
	if e.Status != "recovered" || len(rows) != 2 || rows[0].Kind != "open" || rows[1].Kind != "recovery" || rows[1].Sequence <= rows[0].Sequence {
		t.Fatal("wrong delivery sequence", e.Cycle, rows)
	}
	for i, title := range []string{"首次报警", "解除"} {
		n := 0
		for _, body := range sent {
			header, _, _ := strings.Cut(body, "\n")
			if strings.HasSuffix(header, " · "+title) {
				n += strings.Count(body, " · 事件 "+e.ID+"\n")
			}
		}
		d := rows[i]
		if n != 1 || d.State != "accepted" || d.Result != "accepted" || d.Attempts != 1 || d.Lease == "" {
			t.Fatal("receipt mismatch", e.Cycle, title, n, d)
		}
	}
}

func TestAlertCenterRollingSnapshot(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	revZoneSetup(t, m)
	for i, n := range []int{1, 15, 16, 17, 199, 200, 201, 255, 256, 257} {
		_, e := db.Exec("WITH RECURSIVE seq(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM seq WHERE i+1<?) INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username,request_id) SELECT ?+i,7,11,?,5,'model','status_code=503 unavailable','alice','s-'||(?+i) FROM seq", n, 1000*(i+1), ts-int64(i)*60-20, 1000*(i+1))
		rvCheck(t, e)
	}
	from := ts - 900
	for _, id := range []acProblemObject{{Customer: 7}, {Channel: 11}} {
		work := acObjectWork{Scan: acProblemScan{From: from, To: ts, Objects: []acProblemObject{id}}, Version: make(acObjectVersion)}
		reads.reset()
		p := &acProblemChecks{pages: 4}
		for tick := 0; tick < 12; tick++ {
			ok, e := m.acObjectPass(t.Context(), ts+int64(tick), &work, p)
			rvCheck(t, e)
			if reads.logs.Load() != int64(4-p.pages) {
				t.Fatal("incorrect page count", tick, reads.logs.Load(), p.pages)
			}
			if ok {
				break
			}
			if tick == 11 {
				t.Fatal("incomplete")
			}
			p.pages = 4
			reads.reset()
		}
		if len(work.Version) != 10 || len(work.Complete) != 15 {
			t.Fatal("bad input")
		}
		channels, user, e := acObjectFilter([]acProblemObject{id})
		rvCheck(t, e)
		sc := logChainScope{FromTs: from, ToTs: ts, UserID: user}
		check := func(want bool) {
			t.Helper()
			reads.reset()
			same, e := m.acVerifyVersion(t.Context(), sc, channels, work.Version)
			rvCheck(t, e)
			if same != want || reads.logs.Load() != 1 {
				t.Fatal("want", want, "got", same, "queries", reads.logs.Load())
			}
		}
		check(true)
		_, e = db.Exec("UPDATE logs SET content='status_code=429 new' WHERE id=10001")
		rvCheck(t, e)
		check(false)
		_, e = db.Exec("UPDATE logs SET content='status_code=503 unavailable' WHERE id=10001")
		rvCheck(t, e)
		check(true)
		t.Logf("checked channel=%d customer=%d; single statement, early row corrected, restored; buckets=%d", id.Channel, id.Customer, len(work.Version))
	}
}
