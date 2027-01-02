package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func checkZoneOneRowOneCustomer(t *testing.T) {
	for _, mode := range []string{"unchanged", "move-in", "real-six", "move-and-six"} {
		t.Run(mode, func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			m := newTestMonitor(t)
			db, reads := newCountingFakeProdDB(t)
			m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
			sent := revZoneSetup(t, m)
			z := revZone("troubleshoot")
			z.Mail.Aggregate = 1
			z.Mail.Recovery = true
			z.Triggers.Channel = acCountSettings{true, 15, 5}
			z.Triggers.Customer = acCountSettings{true, 15, 6}
			rules := zoneTestRule(t, m, z, "troubleshoot", ts)
			cR, uR := rules["errors/channel"], rules["errors/customer"]
			if cR.ID == "" || uR.ID == "" {
				t.Fatal("fixture rules", rules)
			}
			v := zoneRows(ts)[0]
			zoneEdgeAdd(t, m, v, 1, ts-870)
			for i := range 4 {
				zoneEdgeAdd(t, m, v, int64(10+i), ts-450)
			}
			zoneWindowOther(t, m, 1000, ts-800, 200)
			zoneWindowOther(t, m, 2000, ts-70, 200)
			zoneWindowOther(t, m, 3000, ts-175, 201)
			zoneEdgeTick(t, m, ts)
			if zoneFlowReceipts(t, m, cR, 11, "open") != 1 {
				t.Fatal("initial opening missing")
			}
			v.ChannelID = 33
			zoneEdgeAdd(t, m, v, 50000, ts-70)
			var bad bool
			var seen int
			for i := 1; i <= 7; i++ {
				if i == 2 && strings.HasPrefix(mode, "move") {
					res, e := db.Exec("UPDATE logs SET channel_id=11 WHERE id=50000 AND channel_id=33")
					rvCheck(t, e)
					n, e := res.RowsAffected()
					rvCheck(t, e)
					if n != 1 {
						t.Fatal(n)
					}
				}
				if i == 2 && strings.HasSuffix(mode, "six") {
					zoneEdgeAdd(t, m, v, 50001, ts+90)
				}
				at := ts + int64(i)*60
				reads.reset()
				zoneEdgeTick(t, m, at)
				pages := reads.logs.Load()
				if pages > 4 {
					t.Fatal(pages)
				}
				var n, projected, old, newer, opens, events int
				rvCheck(t, db.QueryRow("SELECT count(distinct id) FROM logs WHERE type=5 AND user_id=7 AND content=? AND created_at>=? AND created_at<?", v.Content, at-900, at).Scan(&n))
				rows, e := m.acReadProblems(m.storeDB, at, 15)
				rvCheck(t, e)
				for _, row := range rows {
					if row.Customer == 7 {
						projected += row.Count
						if row.Channel == 11 {
							newer += row.Count
						}
						if row.Channel == 33 {
							old += row.Count
						}
					}
				}
				rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_delivery d JOIN ac_event e ON d.event=e.id WHERE e.rule=? AND e.subject LIKE '客户 7 /%' AND d.kind='open' AND d.state='accepted'", uR.ID).Scan(&opens).Error)
				rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_event WHERE rule=? AND subject LIKE '客户 7 /%'", uR.ID).Scan(&events).Error)
				envelopes := 0
				var ids []string
				rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND subject LIKE '客户 7 /%'", uR.ID).Pluck("id", &ids).Error)
				for _, body := range *sent {
					for _, id := range ids {
						if strings.Contains(body, " · 事件 "+id+"\n") && !strings.HasSuffix(strings.SplitN(body, "\n", 2)[0], " · 解除") {
							envelopes++
						}
					}
				}
				c, e := acCursorFor(m.storeDB, uR)
				rvCheck(t, e)
				t.Logf("mode=%s tick=%d pages=%d through=%dm source7=%d local7=%d ch11=%d ch33=%d customerEvents=%d acceptedOpens=%d openingEnvelopes=%d", mode, i, pages, (c.Through-ts)/60, n, projected, newer, old, events, opens, envelopes)
				if i >= 2 && projected != n {
					t.Fatalf("customer count after verification %d != %d", projected, n)
				}
				if projected > n && opens > 0 {
					t.Errorf("claimed customer alarm with inflated count: got=%d actual=%d", projected, n)
				}
				if n < 6 && (events > 0 || opens > 0 || envelopes > 0) {
					bad = true
				}
				seen = opens
			}
			if bad {
				t.Error("customer 7 never reached six unique errors, yet a customer alarm was created or delivered")
			}
			if strings.HasSuffix(mode, "six") && seen != 1 {
				t.Error("missing genuine sixth error or duplicate")
			}
		})
	}
}

func checkZoneManySmallChannels(t *testing.T) {
	for _, size := range []int{90, 400, 600, 601, 800, 801, 810, 811} {
		k := 9
		if size == 90 {
			k = 1
		}
		t.Run(fmt.Sprintf("channels%d-rows%d", k, size), func(t *testing.T) {
			checkZoneManyBatch(t, k, size)
		})
	}
}

func checkZoneManyBatch(t *testing.T, k, size int) {
	ts := acMinute(time.Now().Unix())
	paths := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, paths, paths.meter)
	defer func() { closeTokenMeterTestStore(t, m) }()
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	sent := revZoneSetup(t, m)
	z := revZone("troubleshoot")
	z.Mail.Aggregate = 1
	z.Mail.Recovery = true
	retried := false
	if size == 811 {
		z.Mail.Aggregate = 60
	}
	z.Triggers.Channel = acCountSettings{true, 15, 5}
	z.Triggers.Customer.Enabled = false
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	v := zoneRows(ts)[0]
	for j := range k {
		v.ChannelID = int64(11 + j)
		for h := range 5 {
			zoneEdgeAdd(t, m, v, int64(10*j+h+1), ts-330)
		}
	}
	zoneEdgeTick(t, m, ts)
	if size == 811 {
		m.sendDelivery(t.Context(), ts+60)
		original := m.acSender
		m.acSender = func(ctx context.Context, cfg AlertConfig, title, body, id string) error {
			if !retried && strings.HasSuffix(strings.SplitN(body, "\n", 2)[0], " · 解除") {
				retried = true
				return errACRetryRejected
			}
			return original(ctx, cfg, title, body, id)
		}
	}
	var ids []string
	rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND status='active'", r.ID).Pluck("id", &ids).Error)
	if len(ids) != k {
		t.Fatal("initial incidents", len(ids))
	}
	count := func(kind string) int {
		var n int64
		rvCheck(t, m.storeDB.Table("ac_delivery").Where("event IN ? AND kind=? AND state='accepted'", ids, kind).Count(&n).Error)
		return int(n)
	}
	if count("open") != k {
		t.Fatal("initial notifications", count("open"))
	}
	for i := 1; i <= 40; i++ {
		at := ts + 60*int64(i)
		if i <= 10 {
			rate := size / 10
			if i <= size%10 {
				rate++
			}
			_, e := db.Exec("WITH RECURSIVE seq(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM seq WHERE i+1<?) INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username,request_id) SELECT ?+i,7,11+i%?, ?,5,'model','status_code=503 unavailable','alice','f-'||(?+i) FROM seq", rate, 1000*i, k, at-30, 1000*i)
			rvCheck(t, e)
		}
		if size == 810 && i == 12 {
			closeTokenMeterTestStore(t, m)
			m = openTokenMeterTestStore(t, paths, paths.meter)
			m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
			buf := *sent
			sent = revZoneSetup(t, m)
			*sent = buf
		}
		reads.reset()
		zoneEdgeTick(t, m, at)
		pages := reads.logs.Load()
		if pages > 4 {
			t.Fatal(pages)
		}
		if i == 1 || i >= 9 && i < 19 || i%5 == 0 {
			c, e := acCursorFor(m.storeDB, r)
			rvCheck(t, e)
			s, e := acLoadProblemScan(m.storeDB, "test", "verify/recovery/15/"+acProblemEpoch(m), at)
			rvCheck(t, e)
			var active, total, n int64
			rvCheck(t, db.QueryRow("SELECT count(*),count(CASE WHEN content=? THEN 1 END) FROM logs WHERE type=5 AND created_at>=? AND created_at<?", v.Content, at-900, at).Scan(&total, &n))
			rvCheck(t, m.storeDB.Table("ac_event").Where("id IN ? AND status='active'", ids).Count(&active).Error)
			if i == 10 && (total != int64(size) || n != 0) {
				t.Fatal("unexpected source", total, n)
			}
			if i == 40 && (c.Through != at || active != 0 || total != 0) {
				t.Fatal("did not catch up", c.Through, at, active, total)
			}
			t.Logf("rows=%d k=%d minute=%d pages=%d sourceAll=%d source429=%d completeThrough=%dm final=%v targets=%d originalActive=%d originalAcceptedRecoveries=%d", size, k, i, pages, total, n, (c.Through-ts)/60, s.Final, len(s.Objects), active, count("recovery"))
		}
	}
	if size == 811 && !retried {
		t.Fatal("recovery retry was not exercised")
	}
	perEvent := map[string]int{}
	n := 0
	for _, body := range *sent {
		if strings.HasSuffix(strings.SplitN(body, "\n", 2)[0], " · 解除") {
			for _, id := range ids {
				if strings.Contains(body, " · 事件 "+id+"\n") {
					n++
					perEvent[id]++
				}
			}
		}
	}
	for _, id := range ids {
		var accepted int64
		rvCheck(t, m.storeDB.Table("ac_delivery").Where("event=? AND state='accepted' AND kind='recovery'", id).Count(&accepted).Error)
		if perEvent[id] != 1 || accepted != 1 {
			t.Errorf("unexpected recovery identity %s: received=%d accepted=%d", id, perEvent[id], accepted)
		}
	}
	t.Logf("rows=%d k=%d recoveryEnvelopeIdentities=%d accepted=%d", size, k, n, count("recovery"))
	if count("recovery") != k || n != k {
		t.Error("30 idle minutes later real recoveries still missing for individually small channels")
	}
}

func TestAlertCenterProblemIdentity(t *testing.T) {
	t.Run("OneRowOneCustomer", checkZoneOneRowOneCustomer)
	t.Run("ManySmallChannels", checkZoneManySmallChannels)
	t.Run("OwnerRevision", checkZoneOwnerRevision)
	t.Run("DenseRestart", checkZoneDenseRestart)
	t.Run("AcrossWindows", checkZoneAcrossWindows)
}

func checkZoneOwnerRevision(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	revZoneSetup(t, m)
	v := zoneRows(ts)[0]
	zoneEdgeAdd(t, m, v, 501, ts-450)
	ctx := t.Context()
	s := acProblemScan{From: ts - 900, To: ts}
	p := &acProblemChecks{pages: 4, checked: map[int64]bool{}, resumed: map[int64]bool{}}
	rvCheck(t, m.acScanProblemPages(ctx, ts, acProblemEpoch(m), s, &p.pages, p))
	for i, tc := range []struct {
		channel, user, minute int64
		object                acProblemObject
	}{
		{33, 9, 7, acProblemObject{Channel: 11}},
		{31, 8, 5, acProblemObject{Customer: 9}},
		{22, 8, 4, acProblemObject{Channel: 22}},
		{11, 7, 3, acProblemObject{Customer: 7}},
	} {
		_, err := db.Exec("UPDATE logs SET channel_id=?,user_id=?,created_at=?,content=? WHERE id=501", tc.channel, tc.user, ts-tc.minute*60, fmt.Sprintf("status_code=50%d revised", i))
		rvCheck(t, err)
		reads.reset()
		done := map[acProblemObject]bool{}
		p.pages = 4
		left := m.acConfirmObjects(ctx, ts, s.From, ts, "test/owner", []acProblemObject{tc.object}, p, done)
		if len(left) != 0 || !done[tc.object] || reads.logs.Load() > 4 {
			t.Fatal("object pending", i, left)
		}
		rows, err := m.acReadProblems(m.storeDB, ts, 15)
		rvCheck(t, err)
		if len(rows) != 1 || rows[0].Count != 1 || rows[0].IDs[0] != 501 || rows[0].Customer != tc.user || rows[0].Channel != tc.channel {
			t.Fatal("old attribution survived", i, rows)
		}
		want, err := m.acReadProblems(m.storeDB, ts-(tc.minute-1)*60, 1)
		rvCheck(t, err)
		if len(want) != 1 || want[0].Reason != rows[0].Reason {
			t.Fatal("wrong minute", want)
		}
	}
}

// One channel alone exceeds a full tick. Change an already read row, stop
// the process mid-page and require identical complete passes after resume.
func checkZoneDenseRestart(t *testing.T) {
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
	ctx := t.Context()
	s := acProblemScan{From: ts - 900, To: ts}
	p := &acProblemChecks{pages: 4}
	rvCheck(t, m.acScanProblemPages(ctx, ts, acProblemEpoch(m), s, &p.pages, p))
	_, err := db.Exec("WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<810) INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username,request_id) SELECT i,7,11,?,5,'model','status_code=503 unavailable','alice','dense-'||i FROM seq", ts-450)
	rvCheck(t, err)
	obj := acProblemObject{Channel: 11}
	const key = "test/dense"
	var progress int64
	for tick := range 20 {
		if tick == 1 {
			closeTokenMeterTestStore(t, m)
			m = open()
			_, err = db.Exec("UPDATE logs SET user_id=17,created_at=? WHERE id=810", ts-390)
			rvCheck(t, err)
		}
		reads.reset()
		p.pages = 1
		done := map[acProblemObject]bool{}
		left := m.acConfirmObjects(ctx, ts+int64(tick), s.From, ts, key, []acProblemObject{obj}, p, done)
		if reads.logs.Load() != 1 || p.pages != 0 {
			t.Fatal("budget", tick, p.pages)
		}
		if tick < 2 {
			var body string
			rvCheck(t, m.storeDB.Raw("SELECT body FROM ac_problem_scan WHERE epoch=?", key).Scan(&body).Error)
			var work acObjectWork
			rvCheck(t, json.Unmarshal([]byte(body), &work))
			if work.Scan.BeforeID == 0 || tick == 1 && work.Scan.BeforeID >= progress {
				t.Fatal("lost checkpoint", tick)
			}
			progress = work.Scan.BeforeID
		}
		rows, err := m.acReadProblems(m.storeDB, ts, 15)
		rvCheck(t, err)
		if len(left) != 0 {
			if done[obj] || len(rows) != 0 {
				t.Fatal("published partial result")
			}
			continue
		}
		if !done[obj] || tick < 14 || len(rows) != 2 || rows[0].Count != 809 || rows[1].Customer != 17 || rows[1].Count != 1 || rows[1].IDs[0] != 810 {
			t.Fatal("stale or incomplete proof", tick)
		}
		return
	}
	t.Fatal("no progress after restart")
}

func checkZoneAcrossWindows(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	revZoneSetup(t, m)
	zoneEdgeAdd(t, m, zoneRows(ts)[0], 501, ts-75)
	ctx := t.Context()
	p := &acProblemChecks{pages: 4}
	rvCheck(t, m.acScanProblemPages(ctx, ts, acProblemEpoch(m), acProblemScan{From: ts - 900, To: ts}, &p.pages, p))
	for i, age := range []int64{450, 90, 620, 110, 0} {
		if age == 0 {
			_, err := db.Exec("DELETE FROM logs WHERE id=501")
			rvCheck(t, err)
		} else {
			_, err := db.Exec("UPDATE logs SET created_at=? WHERE id=501", ts-age)
			rvCheck(t, err)
		}
		reads.reset()
		p.pages = 4
		if i == 3 {
			rvCheck(t, m.acScanProblemPages(ctx, ts, acProblemEpoch(m), acProblemScan{From: ts - 120, To: ts}, &p.pages, p))
		} else {
			obj := acProblemObject{Channel: 11}
			done := map[acProblemObject]bool{}
			m.acConfirmObjects(ctx, ts, ts-120, ts, "test/windows", []acProblemObject{obj}, p, done)
			if !done[obj] {
				t.Fatal("no verification", age)
			}
		}
		if reads.logs.Load() > 4 {
			t.Fatal("read budget")
		}
		for _, width := range []int{2, 15} {
			n, got := zoneEdgeTotal(t, m, ts, width)
			if n != got {
				t.Fatal("window", width, "age", age, "want", n, "got", got)
			}
		}
	}
}
