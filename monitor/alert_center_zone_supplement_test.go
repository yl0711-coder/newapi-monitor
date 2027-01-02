package monitor

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"
)

func checkZoneWindowThroughput(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	base := zoneRows(ts)[0]
	// Reuse only immutable source fixtures. Rules, cursors, events and
	// dispatches still start with a fresh local store for every scenario.
	sources := map[int]*sql.DB{}
	for _, rate := range []int{40, 160, 161} {
		source := newFakeProdDB(t)
		sources[rate] = source
		_, err := source.Exec("CREATE INDEX zone_logs_time ON logs(created_at,id)")
		rvCheck(t, err)
		_, err = source.Exec("WITH RECURSIVE seq(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM seq WHERE i+1<?) "+
			"INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,quota,prompt_tokens,completion_tokens,`group`,token_name,username,use_time,is_stream,content,other,request_id) "+
			"SELECT i+1,?,?,?+(i/?-15)*60+i%?%60,?,?,?,?,?,?,?,?,?,?,?,?,'fixture-'||(i+1) FROM seq",
			29*rate, base.UserID, base.ChannelID, ts, rate, rate, base.Type, base.ModelName, base.Quota, base.PromptTokens, base.CompletionTokens, base.Group, base.TokenName, base.Username, base.UseTime, base.IsStream, base.Content, base.Other)
		rvCheck(t, err)
	}
	// Cap concurrent readers even on larger CI workers. Only the fixtures above are shared.
	slots := make(chan struct{}, 2)
	for _, tc := range []struct {
		group       string
		width, rate int
	}{
		{"channel", 15, 40}, {"channel", 15, 160}, {"channel", 15, 161}, {"customer", 15, 161}, {"customer", 5, 161}, {"channel", 10, 161},
	} {
		rate := tc.rate
		t.Run(fmt.Sprintf("%s-%dm-%d", tc.group, tc.width, rate), func(t *testing.T) {
			t.Parallel()
			slots <- struct{}{}
			defer func() { <-slots }()
			m := newTestMonitor(t)
			m.prodDB = sources[rate]
			sent := revZoneSetup(t, m)
			z := revZone("troubleshoot")
			z.Triggers.Customer = acCountSettings{tc.group == "customer", tc.width, 5}
			z.Triggers.Channel = acCountSettings{tc.group == "channel", tc.width, 5}
			r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/"+tc.group]
			ready := (rate*tc.width - 1) / (4 * logChainMaxLimit)
			for i := range 14 {
				at := ts + int64(i)*60
				m.acEvaluate(t.Context(), time.Unix(at, 0))
				m.sendDelivery(t.Context(), at+1)
				c, e := acCursorFor(m.storeDB, r)
				rvCheck(t, e)
				lag := int64(-1)
				if c.Through != 0 {
					lag = (at - c.Through) / 60
				}
				t.Logf("rate=%d rows_in_window=%d minute=%d lagMinutes=%d status=%s active=%d deliveries=%d", rate, tc.width*rate, i, lag, c.Status, rvActive(t, m, r), len(*sent))
				if i < ready {
					if c.Through != 0 || c.Status == "ok" || len(*sent) > 0 {
						t.Fatal("partial projection published", c)
					}
					continue
				}
				if i > ready && lag != 0 || c.Through == 0 || c.Status != "ok" || len(*sent) != 1 || rvActive(t, m, r) != 1 {
					t.Fatal("late or repeated opening", c)
				}
				checkZoneSourceTotal(t, m, r, c.Through, tc.width*rate)
			}
			if len(*sent) != 1 {
				t.Errorf("continuous threshold hit in every live window but opening count=%d", len(*sent))
			}
		})
	}
}

func checkZoneBudgetAndCapacity(t *testing.T) {
	for _, n := range []int{499, 500} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ts := acMinute(time.Now().Unix())
			z := revZone("token")
			z.Mail.Aggregate = 1
			m, _, sent := revToken(t, true, ts, z)
			for i := range tokenMeterDailyAttempts {
				code, _, err := reserveTokenAttempt(m.storeDB, ts-int64(tokenMeterDailyAttempts-i)*60, "alert_center", fmt.Sprint("used-", i))
				rvCheck(t, err)
				if code != "" {
					t.Fatal("reservation denied", i, code)
				}
			}
			zoneDeferredRows(t, m, ts, n)
			// Drive the actual minute evaluator and 10-second sender until the whole token queue is waiting on the day limit.
			for minute := 0; minute < 5; minute++ {
				at := ts + int64(minute)*60
				revTick(t, m, at)
				for j := range 6 {
					m.sendDelivery(t.Context(), at+int64(j)*10+1)
				}
			}
			count := func(q string) int64 {
				var a int64
				rvCheck(t, m.storeDB.Table("ac_delivery").Where(q).Count(&a).Error)
				return a
			}
			t.Logf("token pending=%d held by daily cap=%d", count("state='pending'"), count("result='token_daily' AND state='pending'"))
			if count("result='token_daily' AND state='pending'") != int64(n) || len(*sent) > 0 {
				t.Fatal("budget fixture not ready")
			}
			m.cfg.GroupGovernanceEnabled = true
			zonePause(t, m, ts+300)
			r := zoneTestRule(t, m, revZone("governance"), "governance", ts+300)["pause/"]
			for i := range 4 {
				at := ts + 300 + int64(i)*60
				revTick(t, m, at)
				for j := range 6 {
					m.sendDelivery(t.Context(), at+int64(j)*10+1)
				}
				c, e := acCursorFor(m.storeDB, r)
				rvCheck(t, e)
				var ev acEvent
				rvCheck(t, m.storeDB.Table("ac_event").Where("rule=?", r.ID).Take(&ev).Error)
				t.Logf("tokenHold=%d round=%d status=%s display=%s valid=%d governanceAccepted=%d", n, i, c.Status, ev.Delivery, rvActive(t, m, r), count("receiver='zone:governance' AND state='accepted'"))
			}
			if count("receiver='zone:governance' AND state='accepted'") != 1 || len(*sent) != 1 {
				t.Error("Token daily budget blocks the separately configured governance channel")
			}
		})
	}
}
func checkZoneSourceTotal(t *testing.T, m *Monitor, r acRule, end int64, want int) {
	t.Helper()
	var n int
	rvCheck(t, m.prodDB.QueryRow("SELECT count(*) FROM logs WHERE type=5 AND created_at>=? AND created_at<?", end-int64(r.Window)*60, end).Scan(&n))
	items, err := m.acReadProblems(m.storeDB, end, r.Window)
	rvCheck(t, err)
	got := 0
	for _, item := range items {
		got += item.Count
	}
	var ev acEvent
	rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND status='active'", r.ID).Take(&ev).Error)
	if n != want || got != n || ev.Through != end || !strings.Contains(ev.Evidence, fmt.Sprintf("%d 分钟 %d 次", r.Window, want)) {
		t.Fatal("source/window/event mismatch", n, got, ev.Through, end, ev.Evidence)
	}
}

// Waiters retain their identities across restart. All three unrelated zones
// deliver under the same load before a single Token attempt can be reserved.
func checkZoneBudgetRollover(t *testing.T) {
	for _, n := range []int{499, 500} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			p := newTokenMeterStorePaths(t)
			target := p.meter
			if n == 499 {
				target = ""
			}
			m := openTokenMeterTestStore(t, p, target)
			defer func() { closeTokenMeterTestStore(t, m) }()
			ts := zoneLiveCompany(t, m)
			sent := revZoneSetup(t, m)
			m.prodDB, _ = newCountingFakeProdDB(t)
			m.usageDayExpr = usageDayExprSQLite
			m.cfg.TokenMeterEnabled = true
			m.cfg.GroupGovernanceEnabled = true
			for _, r := range zoneRows(ts) {
				_, err := m.prodDB.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username) VALUES(?,?,?,?,5,?,?,?)", r.ID, r.UserID, r.ChannelID, r.CreatedAt, r.ModelName, r.Content, r.Username)
				rvCheck(t, err)
			}
			z := revZone("token")
			z.Mail.Aggregate = 1
			zoneTestRule(t, m, z, "token", ts)
			rvCheck(t, m.tokenMeterStore().Create(&TokenMeterState{SourceEpoch: "fixture", Task: "assess", Through: acMinute(ts) - tokenMeterSealDelay}).Error)
			for i := range tokenMeterDailyAttempts {
				code, _, err := reserveTokenAttempt(m.storeDB, ts-int64(tokenMeterDailyAttempts-i)*60, "alert_center", fmt.Sprint("attempt-", i))
				rvCheck(t, err)
				if code != "" {
					t.Fatal(code)
				}
			}
			zoneDeferredRows(t, m, ts, n)
			for range 5 {
				revTick(t, m, ts)
			}
			for i := range 20 {
				m.sendDelivery(t.Context(), ts+int64(i)+1)
			}
			count := func(where string) int64 {
				var v int64
				rvCheck(t, m.storeDB.Table("ac_delivery").Where(where).Count(&v).Error)
				return v
			}
			if len(*sent) != 0 || count("state='pending' AND result='token_daily' AND attempts=0") != int64(n) {
				t.Fatal("daily cap not reached")
			}
			zonePause(t, m, ts)
			for _, name := range []string{"governance", "maintenance", "troubleshoot"} {
				z := revZone(name)
				z.Mail.Aggregate = 1
				zoneTestRule(t, m, z, name, ts)
			}
			revTick(t, m, ts+21)
			if got := count("state IN ('leased','pending','sending') AND NOT " + acDeferredSQL); got != 7 {
				t.Fatal("live slots", got)
			}
			for i := range 4 {
				m.sendDelivery(t.Context(), ts+22+int64(i))
			}
			for name, want := range map[string]int64{"governance": 1, "maintenance": 3, "troubleshoot": 3} {
				if got := count("state='accepted' AND receiver='zone:" + name + "'"); got != want {
					t.Fatal("blocked", name, got)
				}
			}
			if len(*sent) != 3 || count("state='pending' AND result='token_daily'") != int64(n) {
				t.Fatal("cross-zone dispatch", len(*sent))
			}
			closeTokenMeterTestStore(t, m)
			m = openTokenMeterTestStore(t, p, target)
			sent = revZoneSetup(t, m)
			m.cfg.TokenMeterEnabled = true
			zonePut(t, m, ts, 1, 2, false)
			zonePut(t, m, ts, 2, 2, true)
			for i := range 22 {
				at := ts + 86400 + int64(i)*30
				revTick(t, m, at)
				m.sendDelivery(t.Context(), at+1)
			}
			var receipts struct{ N, UniqueIDs, Revised, Revoked int }
			rvCheck(t, m.storeDB.Raw(`SELECT count(*) n,count(DISTINCT json_extract(e.evidence,'$.Token.LogID')) AS unique_ids,
 sum(json_extract(e.evidence,'$.Token.Revision')=2) revised,sum(json_extract(e.evidence,'$.Token.LogID')=1) revoked
 FROM ac_delivery d JOIN ac_event e ON e.id=d.event WHERE d.state='accepted' AND d.receiver='zone:token'`).Scan(&receipts).Error)
			t.Logf("tokenHold=%d other zones=7 attempts after restart=%d receipts=%+v", n, len(*sent), receipts)
			if len(*sent) != 20 || receipts.N != n-1 || receipts.UniqueIDs != n-1 || receipts.Revoked != 0 || receipts.Revised != 1 || count("receiver='zone:token' AND state IN ('pending','leased','sending')") != 0 {
				t.Fatal("rollover lost or replayed candidates")
			}
		})
	}
}

func checkZoneScanIsolation(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	v := zoneRows(ts)[0]
	v.CreatedAt = ts - 90
	m := newLogChainExecMonitor(t, []logChainSeedRow{v})
	sent := revZoneSetup(t, m)
	z := revZone("troubleshoot")
	z.Triggers.Channel = acCountSettings{true, 1, 5}
	z.Triggers.Customer = acCountSettings{true, 10, 5}
	rules := zoneTestRule(t, m, z, "troubleshoot", ts)
	ch, customer := rules["errors/channel"], rules["errors/customer"]
	tick := func(at int64) {
		m.acEvaluate(t.Context(), time.Unix(at, 0))
		m.sendDelivery(t.Context(), at+1)
	}
	tick(ts)
	// The old minute now needs four pages to replace. A separate, complete
	// five-row live minute must be delivered before that replacement commits.
	tx, err := m.prodDB.Begin()
	rvCheck(t, err)
	for i := range 605 {
		at := ts - 90
		if i < 5 {
			at = ts + 15
		}
		_, err = tx.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username) VALUES(?,?,?,?,5,?,?,?)", i+2, v.UserID, v.ChannelID, at, v.ModelName, v.Content, v.Username)
		rvCheck(t, err)
	}
	rvCheck(t, tx.Commit())
	tick(ts + 60)
	a, err := acCursorFor(m.storeDB, ch)
	rvCheck(t, err)
	b, err := acCursorFor(m.storeDB, customer)
	rvCheck(t, err)
	if len(*sent) != 1 || a.Through != ts+60 || a.Status != "ok" || b.Through != ts || b.Status == "ok" || rvActive(t, m, customer) != 0 {
		t.Fatal("mixed projection", a, b, len(*sent))
	}
	old, err := m.acReadProblems(m.storeDB, ts, 10)
	rvCheck(t, err)
	if len(old) != 1 || old[0].Count != 1 {
		t.Fatal("published part of a revised minute", old)
	}
	tick(ts + 120)
	if len(*sent) != 2 || rvActive(t, m, customer) != 1 {
		t.Fatal("delayed customer window lost", len(*sent))
	}
	checkZoneSourceTotal(t, m, customer, ts+60, 606)
	tick(ts + 120)
	checkZoneSourceTotal(t, m, customer, ts+120, 606)
	if len(*sent) != 2 {
		t.Fatal("duplicate after catch-up")
	}
}

func checkZoneHistoricalResume(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	v := zoneRows(ts)[0]
	var rows []logChainSeedRow
	for i := range 801 {
		v.ID = int64(i + 1)
		rows = append(rows, v)
	}
	m := newLogChainExecMonitor(t, rows)
	sent := revZoneSetup(t, m)
	z := revZone("troubleshoot")
	z.Triggers.Customer.Enabled = false
	z.Triggers.Channel = acCountSettings{true, 1, 5}
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	for _, at := range []int64{ts, ts + 900, ts + 960, ts + 1020, ts + 1080, ts + 1140, ts + 1200} {
		m.acEvaluate(t.Context(), time.Unix(at, 0))
		m.sendDelivery(t.Context(), at+1)
	}
	c, err := acCursorFor(m.storeDB, r)
	rvCheck(t, err)
	if len(*sent) != 0 || c.Status != "ok" || c.Through != ts+1200 || rvActive(t, m, r) != 0 {
		t.Fatal("old page replayed or catch-up stalled", len(*sent), c)
	}
}

func checkZoneDeferredLease(t *testing.T) {
	ts := acMinute(time.Now().Unix())
	z := revZone("token")
	z.Mail.Aggregate = 1
	m, r, _ := revToken(t, true, ts, z)
	zoneDeferredRows(t, m, ts, 500)
	for range 5 {
		revTick(t, m, ts)
	}
	ok, err := acQueueRoom(m.storeDB, "test", "zone:maintenance")
	rvCheck(t, err)
	if ok {
		t.Fatal("ready queue limit bypassed")
	}
	// Each already waiting result gives up its live slot, but never admits
	// more from its own zone. Do not overwrite an outstanding lease.
	for _, why := range []string{"temporary_rejection", "before_send", "facts_pending", "waiting", "token_spacing", "token_daily"} {
		rvCheck(t, m.storeDB.Exec("UPDATE ac_delivery SET result=?,next_at=? WHERE rule=? AND state='pending' AND id IN (SELECT id FROM ac_delivery WHERE rule=? ORDER BY id LIMIT 25)", why, ts+3600, r.ID, r.ID).Error)
		for _, id := range []string{"zone:token", "zone:governance", "zone:maintenance", "zone:troubleshoot"} {
			ok, err = acQueueRoom(m.storeDB, "test", id)
			rvCheck(t, err)
			if ok != (id != r.Receiver) {
				t.Fatal("wrong admission", why, id, ok)
			}
		}
	}
	// A batch of 25 wakes, but only one live seat is left after other
	// zones have taken 24 of the returned slots.
	rvCheck(t, m.storeDB.Exec(`INSERT INTO ac_delivery SELECT 'other-'||id,env,'other-'||event,'other','open',sequence,'zone:maintenance',revision,'leased',0,?,'other-lease','',not_before FROM ac_delivery WHERE rule=? LIMIT 24`, ts+5000, r.ID).Error)
	rvCheck(t, m.storeDB.Exec("UPDATE ac_delivery SET next_at=CASE WHEN result='' THEN ? ELSE ? END WHERE rule=?", ts+5000, ts+60, r.ID).Error)
	d, err := m.claimDelivery(t.Context(), ts+61)
	rvCheck(t, err)
	room, err := acClaimRoom(m.storeDB, "test")
	rvCheck(t, err)
	if d.ID == "" || room != 0 {
		t.Fatal("live capacity exceeded", room)
	}
	next, err := m.claimDelivery(t.Context(), ts+62)
	rvCheck(t, err)
	if next.ID != "" {
		t.Fatal("leased more than one seat")
	}
	for _, q := range []string{"SELECT bucket FROM ac_problem_minute WHERE env='test' AND epoch='e' AND bucket>=100 AND bucket<200 ORDER BY bucket", "SELECT count(*) FROM ac_delivery WHERE env='test' AND state IN ('pending','leased','sending') AND NOT " + acDeferredSQL, "SELECT body FROM ac_problem_scan WHERE env='test' AND epoch='e'"} {
		var plan []struct{ Detail string }
		rvCheck(t, m.storeDB.Raw("EXPLAIN QUERY PLAN "+q).Scan(&plan).Error)
		t.Logf("queue/projection plan=%v", plan)
		if len(plan) == 0 || !strings.Contains(plan[0].Detail, "SEARCH") {
			t.Fatal("missing indexed range", plan)
		}
	}
}

func zoneDeferredRows(t *testing.T, m *Monitor, ts int64, n int) {
	t.Helper()
	first := zonePut(t, m, ts, 1, 1, true)
	rest := make([]TokenMeterFinding, 0, n-1)
	for i := 2; i <= n; i++ {
		v := first
		v.LogID = int64(i)
		rest = append(rest, v)
	}
	rvCheck(t, m.tokenMeterStore().CreateInBatches(&rest, 50).Error)
}
