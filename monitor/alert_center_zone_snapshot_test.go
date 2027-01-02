package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestAlertCenterRecoverySnapshot(t *testing.T) {
	t.Run("DenseLate", checkZoneDenseLate)
	t.Run("Upgrade", checkZoneSnapshotUpgrade)
	t.Run("Version", checkZoneSnapshotVersion)
	t.Run("MinuteCoverage", checkZoneSnapshotCoverage)
}

// The second pass has already read the most recent page at injection.
// Matching the two paged projections alone would send a false recovery.
func checkZoneDenseLate(t *testing.T) {
	for _, mode := range []string{"unchanged", "early", "late", "revision", "restart"} {
		t.Run(mode, func(t *testing.T) { checkZoneDenseSnapshot(t, mode) })
	}
}

func checkZoneDenseSnapshot(t *testing.T, mode string) {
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
	z.Mail.Aggregate = 1
	z.Mail.Recovery = true
	z.Triggers.Channel = acCountSettings{true, 15, 5}
	z.Triggers.Customer.Enabled = false
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	v := zoneRows(ts)[0]
	for h := range 5 {
		zoneEdgeAdd(t, m, v, int64(h+1), ts-330)
	}
	zoneEdgeTick(t, m, ts)
	var orig acEvent
	rvCheck(t, m.storeDB.Table("ac_event").Where("rule=? AND status='active'", r.ID).Take(&orig).Error)
	if zoneFlowReceipts(t, m, r, 11, "open") != 1 {
		t.Fatal("initial opening missing")
	}
	patchAt := 0
	bad := false
	var last acObjectWork
	for i := 1; i <= 21; i++ {
		at := ts + 60*int64(i)
		if i <= 10 {
			_, e := db.Exec("WITH RECURSIVE seq(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM seq WHERE i+1<81) INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username,request_id) SELECT ?+i,7,11,?,5,'model','status_code=503 unavailable','alice','f-'||(?+i) FROM seq", 1000*i, at-30, 1000*i)
			rvCheck(t, e)
		}
		if i == 9 {
			for j := range 4 {
				zoneEdgeAdd(t, m, v, int64(101+j), ts+530)
			}
		}
		if mode != "unchanged" && patchAt == 0 && last.Scan.BeforeID > 0 && (mode == "early" || last.Digest != "") && last.Scan.BeforeTs < ts+570 {
			patchAt = i
			if mode == "revision" {
				res, e := db.Exec("UPDATE logs SET content=? WHERE id=10080", v.Content)
				rvCheck(t, e)
				n, e := res.RowsAffected()
				rvCheck(t, e)
				if n != 1 {
					t.Fatal(n)
				}
			} else {
				zoneEdgeAdd(t, m, v, 50501, ts+590)
			}
			if mode == "restart" {
				old := *sent
				closeTokenMeterTestStore(t, m)
				m, sent = open()
				*sent = old
			}
		}
		reads.reset()
		zoneEdgeTick(t, m, at)
		pages := reads.logs.Load()
		if pages > 4 {
			t.Fatal(pages)
		}
		var work struct{ Body string }
		rvCheck(t, m.storeDB.Table("ac_problem_scan").Where("env=? AND epoch LIKE 'objects/verify/recovery/15/%'", "test").Order("updated DESC").Limit(1).Find(&work).Error)
		last = acObjectWork{}
		if work.Body != "" {
			rvCheck(t, json.Unmarshal([]byte(work.Body), &last))
		}
		if i < 9 {
			continue
		}
		c, e := acCursorFor(m.storeDB, r)
		rvCheck(t, e)
		var actual, local int
		rvCheck(t, db.QueryRow("SELECT count(distinct id) FROM logs WHERE channel_id=11 AND type=5 AND content=? AND created_at>=? AND created_at<?", v.Content, at-900, at).Scan(&actual))
		rows, e := m.acReadProblems(m.storeDB, at, 15)
		if e != nil {
			t.Fatalf("minute coverage at %d: %v", i, e)
		} else {
			for _, row := range rows {
				if row.subject("channel") == orig.Subject {
					local += row.Count
				}
			}
		}
		var event acEvent
		rvCheck(t, m.storeDB.Table("ac_event").Where("id=?", orig.ID).Take(&event).Error)
		rec := 0
		for _, body := range *sent {
			if strings.HasSuffix(strings.SplitN(body, "\n", 2)[0], " · 解除") && strings.Contains(body, " · 事件 "+orig.ID+"\n") {
				rec++
			}
		}
		var ack, op int
		rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_delivery WHERE event=? AND state='accepted' AND kind='recovery'", orig.ID).Scan(&ack).Error)
		rvCheck(t, m.storeDB.Raw("SELECT count(*) FROM ac_delivery d JOIN ac_event e ON d.event=e.id WHERE e.rule=? AND e.subject=? AND d.kind='open' AND d.state='accepted'", r.ID, orig.Subject).Scan(&op).Error)
		t.Logf("mode=%s t=%d pages=%d through=%dm revisedAt=%d cursor=%d digest=%t actual=%d local=%d status=%s opens=%d recoveries=%d envelopes=%d", mode, i, pages, (c.Through-ts)/60, patchAt, last.Scan.BeforeID, last.Digest != "", actual, local, event.Status, op, ack, rec)
		if i == 21 && (actual != local || c.Through != at) {
			t.Errorf("did not reconcile: source=%d local=%d through=%d expected=%d", actual, local, c.Through, at)
		}
		if mode == "unchanged" {
			if i == 21 && (ack != 1 || rec != 1 || actual != 4 || op != 1) {
				t.Error("genuine recovery lost")
			}
		} else if patchAt != 0 && actual >= 5 && (rec > 0 || ack > 0 || event.Status == "recovered" || op != 1) {
			bad = true
		}
	}
	if mode != "unchanged" && patchAt == 0 {
		t.Fatal("no injection")
	}
	if bad {
		t.Error("five errors still present before publication but incident was closed or mailed")
	}
}

func checkZoneSnapshotUpgrade(t *testing.T) {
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
	z.Mail.Recovery = true
	z.Mail.Aggregate = 1
	z.Triggers.Channel = acCountSettings{true, 15, 5}
	z.Triggers.Customer.Enabled = false
	r := zoneTestRule(t, m, z, "troubleshoot", ts)["errors/channel"]
	v := zoneRows(ts)[0]
	for i := range 5 {
		zoneEdgeAdd(t, m, v, int64(8+i), ts-330)
	}
	zoneEdgeTick(t, m, ts)
	if zoneFlowReceipts(t, m, r, 11, "open") != 1 {
		t.Fatal("setup")
	}
	var body string
	rvCheck(t, m.storeDB.Raw("SELECT body FROM ac_problem_minute WHERE bucket=?", ts-360).Scan(&body).Error)
	var old []acProblemCount
	rvCheck(t, json.Unmarshal([]byte(body), &old))
	if len(old) != 1 || old[0].Count != 5 {
		t.Fatal("legacy fixture")
	}
	old[0].IDs = nil
	rvCheck(t, m.storeDB.Exec("UPDATE ac_problem_minute SET body=? WHERE bucket=?", wbJSON(old), ts-360).Error)
	// Resume an old projection whose saved prefix had no row IDs.
	s := acProblemScan{From: ts - 900, To: ts, Target: ts, BeforeTs: ts - 330, BeforeID: 8, Minutes: []acProblemMinute{{Bucket: ts - 360, Rows: old}}}
	rvCheck(t, m.storeDB.Exec("INSERT OR REPLACE INTO ac_problem_scan VALUES(?,?,?,?)", "test", acProblemEpoch(m), wbJSON(s), ts).Error)
	oldMail := *sent
	closeTokenMeterTestStore(t, m)
	m, sent = open()
	*sent = oldMail
	for i := 1; i <= 13; i++ {
		at := ts + int64(i)*60
		reads.reset()
		zoneEdgeTick(t, m, at)
		if reads.logs.Load() > 4 {
			t.Fatal("over budget")
		}
		if i == 5 || i == 13 {
			a, b, o, h := zoneWindowObserve(t, m, r, at)
			t.Logf("tick=%d actual=%d local=%d open=%d recovery=%d envelopes=%d", i, a, b, o, h, len(*sent))
			if a != b || o != 1 || i == 5 && (a != 5 || h != 0) || i == 13 && (a != 0 || h != 1 || len(*sent) != 2) {
				t.Error("legacy count upgraded incorrectly")
			}
		}
	}
}

// Mutate the already read prefix without changing the number of rows,
// including a change of owner inside the same combined channel filter.
func checkZoneSnapshotVersion(t *testing.T) {
	m := newTestMonitor(t)
	db, reads := newCountingFakeProdDB(t)
	m.prodDB, m.usageDayExpr = db, usageDayExprSQLite
	revZoneSetup(t, m)
	ts := acMinute(time.Now().Unix())
	_, err := db.Exec("WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<260) INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,content,username,request_id) SELECT i,7,11,?,5,'model','status_code=503 unavailable','alice','s-'||i FROM seq", ts-30)
	rvCheck(t, err)
	zoneEdgeAdd(t, m, zoneRows(ts)[0], 300, ts-70)
	sc := logChainScope{FromTs: ts - 900, ToTs: ts, Limit: logChainMaxLimit}
	channels := []int64{11, 33}
	p := &acProblemChecks{pages: 2}
	work := acObjectWork{Scan: acProblemScan{From: sc.FromTs, To: sc.ToTs, Objects: []acProblemObject{{Channel: 11}, {Channel: 33}}}, Version: make(acObjectVersion)}
	ok, err := m.acObjectPass(t.Context(), ts, &work, p)
	rvCheck(t, err)
	if !ok || !work.Paged || work.Version[ts-60].Rows != 260 || work.Version[ts-120].Rows != 1 || p.pages != 0 {
		t.Fatal("missing page proof")
	}
	check := func(want bool) {
		t.Helper()
		reads.reset()
		same, e := m.acVerifyVersion(t.Context(), sc, channels, work.Version)
		rvCheck(t, e)
		if same != want || reads.logs.Load() != 1 {
			t.Fatal("snapshot", same, "want", want, "reads", reads.logs.Load())
		}
	}
	check(true)
	for _, q := range []string{
		"UPDATE logs SET channel_id=33 WHERE id=259",
		"UPDATE logs SET user_id=42 WHERE id=259",
		"UPDATE logs SET created_at=created_at-1 WHERE id=259",
		"UPDATE logs SET request_id='new' WHERE id=259",
		"UPDATE logs SET type=1 WHERE id=259",
		"UPDATE logs SET quota=0 WHERE id=259",
		"UPDATE logs SET id=999 WHERE id=259",
		"DELETE FROM logs WHERE id=259",
	} {
		_, err = db.Exec("SAVEPOINT mutate")
		rvCheck(t, err)
		_, err = db.Exec(q)
		rvCheck(t, err)
		check(false)
		_, err = db.Exec("ROLLBACK TO mutate")
		rvCheck(t, err)
		_, err = db.Exec("RELEASE mutate")
		rvCheck(t, err)
	}
	check(true)
	m.usageInteractiveWaiters.Add(1)
	reads.reset()
	same, e := m.acVerifyVersion(t.Context(), sc, channels, work.Version)
	m.usageInteractiveWaiters.Add(-1)
	if same || e == nil || reads.logs.Load() != 0 {
		t.Fatal("interactive budget")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if same, e = m.acVerifyVersion(ctx, sc, channels, work.Version); same || e == nil {
		t.Fatal("cancelled proof")
	}
	check(true)
}

func checkZoneSnapshotCoverage(t *testing.T) {
	m := newTestMonitor(t)
	revZoneSetup(t, m)
	ts := acMinute(time.Now().Unix())
	if _, err := m.acReadProblems(m.storeDB, ts, 1); !errors.Is(err, errWBConflict) {
		t.Fatal("missing bucket", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := m.acReadProblems(m.storeDB.WithContext(ctx), ts, 1); !errors.Is(err, context.Canceled) {
		t.Fatal("read cancellation obscured", err)
	}
	p := &acProblemChecks{checked: map[int64]bool{}, lastPaged: true}
	s := acProblemScan{From: ts - 60, To: ts}
	p.mark(s)
	if !p.scanned(s.From, ts) || p.covers(s.From, ts) {
		t.Fatal("paged read is not a snapshot")
	}
	p.lastPaged = false
	p.mark(s)
	if !p.covers(s.From, ts) {
		t.Fatal("fresh single page")
	}
}
