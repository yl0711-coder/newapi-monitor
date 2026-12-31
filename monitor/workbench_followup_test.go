package monitor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func verify17CurrentSpend(t *testing.T) {
	m, _ := wbFixture(t)
	chSeedCompany(t, m, "company-17", 17)
	day := time.Date(2026, 12, 17, 0, 0, 0, 0, cstLocation).Unix()
	ts := day + 36000
	for i := 0; i < 14; i++ {
		d := day - int64(i)*86400
		end := d + 86400
		if i == 0 {
			end = ts
		}
		rvCheck(t, m.storeDB.Create(&CustomerHealthMoneyDay{UserID: 17, DayTs: d, Version: customerMoneyVersion, ThroughTs: end, CheckedAt: ts}).Error)
		if i > 0 {
			rvCheck(t, m.storeDB.Create(&CustomerHealthMoneyBucket{UserID: 17, BucketTs: d + 900, SpendQuota: 100 * quotaPerUSD}).Error)
		}
	}
	r := rvMail(t, m, "spend", ts, 465)
	r.Confirm = 2
	r.Recovery = true
	r = rvSave(t, m, r, ts-120)
	var out []string
	mails := &out
	m.acSender = func(ctx context.Context, _ AlertConfig, subj, body, id string) error {
		cfg, options, received := acSMTPFixture(t, "success")
		err := sendSMTP(ctx, cfg, subj, body, id, options)
		if err == nil && <-received != "" {
			out = append(out, subj)
		}
		return err
	}
	var event string
	for _, minute := range []int64{1, 15, 16, 30, 45, 60} {
		now := time.Unix(ts+minute*60, 0).Add(customerHealthSourceFinalizeDelay)
		chSeedCompleteTodaySource(t, m, now)
		rvCheck(t, m.storeDB.Model(&CustomerHealthMoneyDay{}).Where("user_id=? AND day_ts=?", 17, day).Update("through_ts", ts+(minute/15)*900).Error)
		if minute == 15 {
			rvCheck(t, m.storeDB.Create(&CustomerHealthMoneyBucket{UserID: 17, BucketTs: ts, SpendQuota: 100 * quotaPerUSD}).Error)
		}
		if minute == 16 {
			rvCheck(t, m.storeDB.Model(&CustomerHealthMoneyBucket{}).Where("user_id=? AND bucket_ts=?", 17, ts).Update("spend_quota", 0).Error)
		}
		b := m.evaluateRule(t.Context(), r, acCursor{}, now, &acInputs{}, true)
		if len(b.Facts) != 1 || b.Facts[0].Unknown || b.Facts[0].Hit != (minute != 15) {
			t.Fatal("invalid control", minute, b)
		}
		m.acEvaluate(t.Context(), now)
		m.sendDelivery(t.Context(), now.Unix())
		var state acState
		rvCheck(t, m.storeDB.Table("ac_subject_state").Where("rule=?", r.ID).Take(&state).Error)
		var e acEvent
		rvCheck(t, m.storeDB.Table("ac_event").Where("rule=?", r.ID).Order("cycle desc").Limit(1).Find(&e).Error)
		switch minute {
		case 1, 15:
			if state.Hits != map[int64]int64{1: 1, 15: 0}[minute] || e.ID != "" || len(out) != 0 {
				t.Fatal("early alert", state, e)
			}
		case 16:
			event = e.ID
			if event == "" || e.Delivery != "history" || state.Hits != 2 || len(out) != 0 {
				t.Fatal("correction notified or lost", state, e)
			}
		default:
			if e.ID != event || e.Delivery != "accepted" || len(out) != 1 || rvActive(t, m, r) != 1 || !strings.HasSuffix(out[0], " · open") {
				t.Fatal("opening not exactly once", minute, e, out)
			}
		}
		t.Logf("minute=%d stamp=%d hit=%v streak=%d active=%d delivery=%q mail=%d", minute, (b.Facts[0].Stamp-ts)/60, b.Facts[0].Hit, state.Hits, rvActive(t, m, r), e.Delivery, len(*mails))
	}
	decLog(t, m, mails)
	if len(*mails) != 1 {
		t.Error("spend stays low for multiple new complete windows after an in-window correction but the first notification stays suppressed")
	}
}

func checkIndependent17RevokedCustomer(t *testing.T) {
	m, r := wbFixture(t)
	s := &m.cfg.Seedance
	s.Simulation = false
	s.Ark = true
	s.Environment = "fixture"
	var d sdDelivery
	wbCall(t, m, r, "/seedance/deliveries", sdDeliveryInput{Customer: "A", Alias: "review", Provider: "ark", Model: "fixture", Project: "demo", Account: "acct", Subject: "subject", Pool: "pool", ExternalRef: "ref", Verified: true, Concurrency: 2, Key: wbID(), Identifier: "server"}, &d, 200)
	now := time.Now().Unix()
	var k struct{ ID string }
	wbCall(t, m, r, "/seedance/cases", gin.H{"Delivery": d.ID, "Version": 1, "Occurred": now, "Zone": "Asia/Shanghai", "Operation": "create", "Impact": "单次", "Expected": "正常生成"}, &k, 200)
	spec := sdSpec{Mode: "standard", Scenario: "live", Kind: "text", Duration: 4, Payer: "support", Resolution: "480p"}
	rate := sdRate{Actor: "support", Payer: spec.Payer, Kind: spec.Kind, Duration: 4, Resolution: "480p", Proof: "price-v1", Currency: "CNY", Upper: 35, Single: 40, Daily: 150, Expires: now + 600}
	s.Contract = wbJSON([]sdContract{{Owner: "operator", Environment: s.Environment, Customer: "A", Delivery: d.ID, Version: 1, Account: d.Account, Project: d.Project, Model: d.Model, Identifier: d.Identifier, KeyVersion: "1", Expires: now + 900, Prices: []sdRate{rate}}})

	sdTestRoutes(t, m, d)
	// no deployment proof
	s.Egress = ""
	count := 0
	m.sdProvider = sdArk{client: &http.Client{Transport: sdWire(func(req *http.Request) (*http.Response, error) { count++; return nil, errSDNetwork })}}
	in := sdIPInput{Version: 1, Action: "lookup", Expires: now + 300, Addresses: []sdAddress{{Owner: "customer", IP: "1.1.1.1"}}}
	path := "/seedance/deliveries/" + d.ID + "/ip-policies"
	w := wbRequest(m, r, path, in, "support", roleRoot)
	var n int64
	rvCheck(t, m.storeDB.Table("sd_ip_address").Where("delivery=? AND owner='customer'", d.ID).Count(&n).Error)
	t.Logf("customer-only, no monitor binding: HTTP %d recorded=%d external=%d", w.Code, n, count)
	if w.Code != 200 || n != 1 {
		t.Error("cannot record a customer's pre-existing allowlist before the Monitor exit is proved")
	}
	if x, err := m.sdCheckNetwork(m.storeDB, d, "lookup"); err == nil || x.Allowed || count != 0 {
		t.Fatal("improper activation")
	}
	x := sdIPInput{Action: "lookup", Version: 1, Expected: 1, CustomerOnly: true, Receipt: "proof-v1", Outcome: "confirmed"}
	wbCall(t, m, r, path+"/1/confirm", x, nil, 200)
	wbCall(t, m, r, path+"/1/revoke", sdIPInput{Version: 1, Expected: 1, Action: "lookup", CustomerOnly: true}, nil, 200)
	endpoint := "/seedance/deliveries/" + d.ID + "/network"
	var view struct{ Items []sdNetCheck }
	wbCall(t, m, r, endpoint, nil, &view, 200)
	if view.Items[1].CustomerState != "revoked" {
		t.Fatal("bad revoke")
	}
	in.Expected = 1
	in.CustomerOnly = true
	in.Addresses = []sdAddress{{Owner: "customer", IP: "8.8.8.8"}}
	wbCall(t, m, r, path, in, nil, 200)
	x.Expected = 2
	x.Receipt = "proof-v2"
	wbCall(t, m, r, path+"/2/confirm", x, nil, 200)
	wbCall(t, m, r, endpoint, nil, &view, 200)
	v := view.Items[1]
	t.Logf("revoked v1; v2 submitted one different IP; GET revision=%d state=%s entries=%v monitor_allowed=%v network_requests=%d", v.CustomerPolicy, v.CustomerState, v.CustomerEntries, v.Allowed, count)
	if v.CustomerPolicy != 2 || v.CustomerState != "confirmed" || len(v.CustomerEntries) != 1 || v.CustomerEntries[0].IP != sdMask("8.8.8.8") || v.Allowed || count != 0 {
		t.Error("revoked customer address became confirmed again without a new submission")
	}
	verify17Inventory(t, m, r, d)
}
func TestTokenMeterExpiryCommittedCounts(t *testing.T) {
	now := time.Now().Add(-8 * 24 * time.Hour)
	f := newTokenMeterVendorPageFixture(t, now)
	f.setKeys("K0", "")
	f.readPage(t, "live", now)
	tokenMeterDrain(t, f.m, now)
	prior, _ := f.current(t)
	const corrected = "corrected-request-at-retention"
	if _, err := f.m.prodDB.Exec("UPDATE logs SET request_id=? WHERE id=8001", corrected); err != nil {
		t.Fatal(err)
	}
	f.readPage(t, "ingest", now.Add(10*time.Minute))
	official := f.official()
	official.SiteRequestID = corrected
	f.request(t, "evidence/vendor", f.root, f.csrf, official, 200)

	// Complete the first page with 999 valid receipts whose epoch still
	// awaits assessment. Put an ordinary expiring observation behind it.
	db := f.m.storeDB
	if err := db.Exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<999)
INSERT INTO token_meter_observations (source_epoch,log_id,created_at,channel_id,model,mapped_model,protocol,supplier,key_id,request_hmac,vendor_json,next_check_at)
SELECT 'pending-epoch',i,o.created_at,o.channel_id,o.model,o.mapped_model,o.protocol,o.supplier,o.key_id,printf('%064x',i),
json_set(o.vendor_json,'$[0].Epoch','pending-epoch','$[0].LogID',i,'$[0].RequestHMAC',printf('%064x',i)),1
FROM n CROSS JOIN token_meter_observations o WHERE o.source_epoch=? AND o.log_id=?`, prior.SourceEpoch, prior.LogID).Error; err != nil {
		t.Fatal(err)
	}
	tail := TokenMeterObservation{SourceEpoch: "pending-epoch", LogID: 1000, CreatedAt: f.at + 1}
	if err := db.Create(&tail).Error; err != nil {
		t.Fatal(err)
	}
	var before, after, deferred int64
	rvCheck(t, db.Model(&TokenMeterObservation{}).Count(&before).Error)
	f.m.cfg.TokenMeterMaxObservations = 5000000
	beforeFlow := f.m.tokenFlow()
	rvCheck(t, db.Exec("CREATE TRIGGER fail_defer BEFORE UPDATE OF next_phase ON token_meter_observations WHEN NEW.next_phase=-1 BEGIN SELECT RAISE(ABORT,'test rollback'); END").Error)
	if err := f.m.cleanupTokenMeter(t.Context(), time.Now()); err == nil || f.m.tokenFlow() != beforeFlow {
		t.Fatal("rollback changed committed totals", err, f.m.tokenFlow())
	}
	rvCheck(t, db.Exec("DROP TRIGGER fail_defer").Error)
	rvCheck(t, f.m.cleanupTokenMeter(t.Context(), time.Now()))
	rvCheck(t, db.Model(&TokenMeterObservation{}).Count(&after).Error)
	rvCheck(t, db.Model(&TokenMeterObservation{}).Where("next_phase=? AND next_check_at=1", tokenMeterReceiptAwaitingFinding).Count(&deferred).Error)
	health := gin.H{}
	states, err := tokenMeterStates(db, prior.SourceEpoch)
	rvCheck(t, err)
	rvCheck(t, f.m.tokenMeterDetectionHealth(db, health, states, prior.SourceEpoch, time.Now().Unix()))
	totals := health["committed_since_start"].(tokenMeterFlow)
	count := totals.Retired - beforeFlow.Retired
	if totals.Deferred-beforeFlow.Deferred != 1000 || totals.Handled-beforeFlow.Handled != 1001 {
		t.Error("committed processing budget", totals)
	}
	t.Logf("observations before=%d after=%d actual_deleted=%d deferred=%d detection_health.expired=%d", before, after, before-after, deferred, count)
	if before != 1001 || after != 1000 || deferred != 1000 {
		t.Fatal("fixture mismatch")
	}
	h := tokenWebJSON(t, f.request(t, "detection/health", f.root, "", nil, 200))
	committed := tokenObj(h["committed_since_start"])
	t.Logf("committed_since_start=%+v", committed)
	if committed["expiry_processed"] != 1001.0 || committed["expiry_deferred"] != 1000.0 || committed["expired"] != 1.0 {
		t.Error("HTTP flow mismatch", committed)
	}
	if count != before-after {
		t.Error("health counts deferrals as retired observations")
	}
}

func verify17Restart(t *testing.T, m *Monitor) *Monitor {
	t.Helper()
	var path string
	rvCheck(t, m.storeDB.Raw("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path).Error)
	if path == "" {
		t.Fatal("no persistent database")
	}
	n := &Monitor{cfg: m.cfg, acSender: m.acSender}
	m.Close()
	rvCheck(t, n.openStore(path))
	t.Cleanup(n.Close)
	return n
}

func checkIndependent17SpendRevision(t *testing.T) {
	t.Run("revised_window_smtp", verify17CurrentSpend)
	for _, policy := range []string{"silent", "cooldown", "notify", "global", "restart", "unknown", "ack", "normal", "historical", "leased", "stale", "failed", "rule", "undo_recovery", "change_receiver"} {
		t.Run(policy, func(t *testing.T) { verify17Policy(t, policy) })
	}
}

func verify17Policy(t *testing.T, policy string) {
	m, _ := wbFixture(t)
	ts := time.Now().Truncate(15 * time.Minute).Unix()
	r := rvMail(t, m, "spend", ts, 465)
	r.Confirm, r.Recovery = 2, true
	switch policy {
	case "silent":
		r.SilentFrom, r.SilentTo = ts+1200, ts+2200
	case "cooldown":
		r.Cooldown = 45
	}
	r = rvSave(t, m, r, ts-120)
	var sent []int64
	var at int64
	m.acSender = func(_ context.Context, _ AlertConfig, subject, _, _ string) error {
		if !strings.HasSuffix(subject, " · open") {
			t.Errorf("unexpected recovery or reminder %q", subject)
		}
		sent = append(sent, at-ts)
		switch policy {
		case "unknown":
			return errors.New("lost acknowledgement")
		case "failed":
			return errACRejected
		}
		return nil
	}
	publish := func(stamp, offset int64, hit, history bool) {
		at = ts + offset
		f := acFact{Subject: "公司 17", Membership: "fixed", Evidence: fmt.Sprint(hit), Hit: hit, Stamp: ts + stamp, Through: ts + stamp, Historical: history}
		rvPub(t, m, r, acBatch{Status: "ok", Through: f.Through, Facts: []acFact{f}}, at)
	}
	publish(0, 0, true, false)
	publish(900, 900, false, false)
	publish(900, 960, true, false)
	publish(900, 1020, true, false)
	m.sendDelivery(t.Context(), at)
	if rvActive(t, m, r) != 1 || len(sent) != 0 {
		t.Fatal("history admission")
	}
	want := int64(1800)
	switch policy {
	case "restart":
		m = verify17Restart(t, m)
	case "cooldown":
		// The last acknowledgement in the subject belongs to a prior cycle.
		rvCheck(t, m.storeDB.Exec("UPDATE ac_subject_state SET last_sent=? WHERE rule=?", ts-100, r.ID).Error)
		want = 2700
	case "notify", "rule":
		if policy == "notify" {
			r.Notify = false
		} else {
			r.Enabled = false
		}
		r = rvSave(t, m, r, ts+1100)
		want = 2700
		if policy == "rule" {
			want = 3600
		}
	case "global":
		m.cfg.AlertCenter.Notify = false
		want = 2700
	case "normal", "change_receiver":
		want = 0
	case "undo_recovery":
		want = 3600
	case "stale", "silent", "historical", "leased":
		want = 2700
	}
	for _, sec := range []int64{1800, 2700, 3600, 4500} {
		if r.Enabled {
			hit := policy != "normal" && !(policy == "undo_recovery" && sec <= 2700)
			publish(sec, sec, hit, policy == "historical" && sec == 1800)
			if policy == "undo_recovery" && sec == 2700 {
				if rvActive(t, m, r) != 0 {
					t.Fatal("missing recovery")
				}
				publish(sec, sec+60, true, false)
				if rvActive(t, m, r) != 1 {
					t.Fatal("correction lost event")
				}
			}
		}
		if (policy == "leased" || policy == "change_receiver") && sec == 1800 {
			d, e := m.claimDelivery(t.Context(), at)
			rvCheck(t, e)
			if d.ID == "" {
				t.Fatal("missing lease")
			}
			r.Notify = false
			r = rvSave(t, m, r, at+1)
		}
		if policy == "stale" && sec == 1800 {
			at += 301
		}
		for range 2 {
			m.sendDelivery(t.Context(), at)
		}
		if sec == 1800 {
			switch policy {
			case "notify", "leased", "rule", "change_receiver":
				if policy == "change_receiver" {
					var cfg AlertConfig
					rvCheck(t, m.storeDB.First(&cfg, 1).Error)
					cfg.Recipients = "changed@example.invalid"
					rvCheck(t, m.saveAlertConfig(cfg))
				}
				r.Notify, r.Enabled = true, true
				r = rvSave(t, m, r, ts+2000)
			case "global":
				m.cfg.AlertCenter.Notify = true
			case "unknown", "ack", "failed":
				if len(sent) != 1 {
					t.Fatal(sent)
				}
				// A stale display reason must never override the delivery ledger.
				rvCheck(t, m.storeDB.Exec("UPDATE ac_event SET delivery='history' WHERE rule=?", r.ID).Error)
				m = verify17Restart(t, m)
			}
		}
	}
	if policy == "change_receiver" {
		if len(sent) != 0 || rvActive(t, m, r) != 1 {
			t.Fatal("reassigned a cancelled delivery")
		}
		return
	}
	if want == 0 {
		if len(sent) != 0 || rvActive(t, m, r) != 0 {
			t.Fatal(sent)
		}
	} else if len(sent) != 1 || sent[0] != want || rvActive(t, m, r) != 1 {
		t.Fatal("unexpected opening", sent, want)
	}
}

func TestTokenMeterEntryWakePlan(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	db := m.storeDB
	ids := []string{"id", "shared"}
	args := []any{"one", "k", ids, "one", "k", ids}
	var details []string
	rows, err := db.Raw("EXPLAIN QUERY PLAN UPDATE token_meter_observations SET next_check_at=1 WHERE "+tokenMeterWakeRowIDs, args...).Rows()
	rvCheck(t, err)
	defer rows.Close()
	for rows.Next() {
		var a, b, c int
		var detail string
		rvCheck(t, rows.Scan(&a, &b, &c, &detail))
		details = append(details, detail)
	}
	rvCheck(t, rows.Err())
	plan := strings.Join(details, " ")
	t.Log(plan)
	for _, index := range []string{"idx_tm_obs_request (key_id=? AND request_hmac=?)", "idx_tm_obs_previous (previous_key_id=? AND previous_hmac=?)"} {
		if !strings.Contains(plan, index) {
			t.Fatal("identity seek missing", index)
		}
	}
	rvCheck(t, db.Exec("INSERT INTO token_meter_observations(source_epoch,log_id,key_id,request_hmac,previous_key_id,previous_hmac,next_check_at) VALUES ('one',1,'k','id','','',5),('one',2,'new','x','k','shared',5),('one',3,'k','id','k','shared',5),('other',4,'k','id','k','shared',5),('one',5,'bad','id','k','x',5)").Error)
	q := db.Exec("UPDATE token_meter_observations SET next_check_at=1 WHERE "+tokenMeterWakeRowIDs, args...)
	rvCheck(t, q.Error)
	if q.RowsAffected != 3 {
		t.Fatal(q.RowsAffected)
	}
	var keys []int64
	rvCheck(t, db.Raw("SELECT log_id FROM token_meter_observations WHERE next_check_at=1 ORDER BY log_id").Scan(&keys).Error)
	if fmt.Sprint(keys) != "[1 2 3]" {
		t.Fatal(keys)
	}
}

func verify17Inventory(t *testing.T, m *Monitor, router *gin.Engine, d sdDelivery) {
	t.Helper()
	path := "/seedance/deliveries/" + d.ID + "/ip-policies"
	endpoint := "/seedance/deliveries/" + d.ID + "/network"
	input := func(rev int64, ips ...string) sdIPInput {
		v := sdIPInput{Action: "lookup", CustomerOnly: true, Version: 1, Expected: rev, Expires: time.Now().Unix() + 600}
		for _, ip := range ips {
			v.Addresses = append(v.Addresses, sdAddress{"customer", ip})
		}
		return v
	}
	check := func(rev int64, state string, masks ...string) {
		t.Helper()
		var view struct{ Items []sdNetCheck }
		wbCall(t, m, router, endpoint, nil, &view, 200)
		x := view.Items[1]
		var actual []string
		for _, item := range x.CustomerEntries {
			actual = append(actual, item.IP)
		}
		if x.Allowed || x.Policy != 0 || x.CustomerState != state || x.CustomerPolicy != rev || fmt.Sprint(actual) != fmt.Sprint(masks) {
			t.Fatal("inventory", x)
		}
	}
	confirm := func(rev int64, outcome string, status int) {
		t.Helper()
		v := input(rev)
		v.Receipt, v.Outcome = "same-receipt-label", outcome
		wbCall(t, m, router, fmt.Sprintf("%s/%d/confirm", path, rev), v, nil, status)
	}
	a := input(2, "8.8.8.8", "9.9.9.9", "9.9.9.9")
	wbCall(t, m, router, path, a, nil, 200)
	wbCall(t, m, router, path, a, nil, 409)
	confirm(2, "confirmed", 409)
	check(3, "pending", "8.*.*.8", "9.*.*.9")
	confirm(3, "confirmed", 200)
	confirm(3, "confirmed", 409)
	wbCall(t, m, router, path, input(3, "9.9.9.9"), nil, 200)
	check(4, "pending", "9.*.*.9")
	confirm(4, "rejected", 200)
	wbCall(t, m, router, path, input(4, "1.0.0.1"), nil, 200)
	check(5, "pending", "1.*.*.1")
	rvCheck(t, m.storeDB.Exec("UPDATE sd_ip_policy SET expires=? WHERE delivery=? AND version=1 AND action='customer.lookup' AND revision=5", time.Now().Unix()-1, d.ID).Error)
	confirm(5, "confirmed", 409)
	check(5, "expired", "1.*.*.1")
	// No concurrent submission may extend or confirm the winning set.
	type result struct {
		code int
		mask string
	}
	results := make(chan result, 2)
	for _, ip := range []string{"8.8.4.4", "9.9.9.9"} {
		go func() {
			w := wbRequest(m, router, path, input(5, ip), "support", roleRoot)
			results <- result{w.Code, sdMask(ip)}
		}()
	}
	first, second := <-results, <-results
	if first.code != 200 {
		first, second = second, first
	}
	if first.code != 200 || second.code != 409 {
		t.Fatal(first, second)
	}
	m = verify17Restart(t, m)
	router = gin.New()
	m.registerWorkbenches(router)
	check(6, "pending", first.mask)
	confirm(6, "confirmed", 200)
	check(6, "confirmed", first.mask)
	var counts struct{ Versions, Receipts, Addresses, Sealed, Audits int64 }
	rvCheck(t, m.storeDB.Raw(`SELECT count(*) AS versions,count(DISTINCT NULLIF(receipt,'')) AS receipts,
 (SELECT count(*) FROM sd_ip_address WHERE delivery=? AND action='customer.lookup') AS addresses,
 (SELECT count(*) FROM sd_ip_address WHERE delivery=? AND action='customer.lookup' AND length(cipher)>16) AS sealed,
 (SELECT count(*) FROM sd_audit WHERE action LIKE 'inventory:%') AS audits FROM sd_ip_policy WHERE delivery=? AND action='customer.lookup'`, d.ID, d.ID, d.ID).Scan(&counts).Error)
	if counts.Versions != 6 || counts.Receipts != 5 || counts.Addresses != 7 || counts.Sealed != 7 || counts.Audits != 12 {
		t.Fatal(counts)
	}
	t.Logf("revisions=%+v winner=%s", counts, first.mask)
}

func TestTokenMeterExpiryBudget(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	m.cfg.TokenMeterMaxObservations = 5000000
	cut := time.Now().Unix() - tokenMeterObservationRetention
	db := m.storeDB
	rvCheck(t, db.Exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1301)
	INSERT INTO token_meter_observations (source_epoch,log_id,created_at,checked_at,next_check_at)
	SELECT 'scope',i,?-1,?-1,9223372036854775807 FROM n`, cut, cut).Error)
	// An abort in a later chunk must leave earlier commits visible and
	// discard every deletion in the transaction containing the failed row.
	rvCheck(t, db.Exec("CREATE TRIGGER test_retire BEFORE DELETE ON token_meter_observations WHEN OLD.log_id=201 BEGIN SELECT RAISE(ABORT,'rollback test'); END").Error)
	n, err := m.expireTokenMeterObservations(t.Context(), cut)
	var left int64
	rvCheck(t, db.Model(&TokenMeterObservation{}).Count(&left).Error)
	if err == nil || n != 200 || left != 1101 || m.tokenFlow().Retired != 200 {
		t.Fatal("partial commit accounting", err, n, left, m.tokenFlow())
	}
	rvCheck(t, db.Exec("DROP TRIGGER test_retire").Error)
	n, err = m.expireTokenMeterObservations(t.Context(), cut)
	rvCheck(t, err)
	if n != 1000 || m.tokenFlow().Handled != 1200 {
		t.Fatal("over budget", n, m.tokenFlow())
	}
	n, err = m.expireTokenMeterBatch(t.Context(), cut, true)
	rvCheck(t, err)
	if n != 101 || m.tokenFlow().Retired != 1301 {
		t.Fatal(n, m.tokenFlow())
	}
}

func TestTokenMeterPressureDeferral(t *testing.T) {
	now := time.Now().Add(-8 * 24 * time.Hour)
	f := newTokenMeterVendorPageFixture(t, now)
	f.setKeys("K0", "")
	f.readPage(t, "live", now)
	tokenMeterDrain(t, f.m, now)
	prior, _ := f.current(t)
	f.request(t, "evidence/vendor", f.root, f.csrf, f.official(), 200)
	// A trusted receipt without a matching published decision consumes
	// pressure budget without granting any new slots to a blocked writer.
	db := f.m.storeDB
	rvCheck(t, db.Exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<251)
	INSERT INTO token_meter_observations (source_epoch,log_id,created_at,channel_id,model,mapped_model,protocol,supplier,key_id,request_hmac,vendor_json,checked_at,next_check_at)
	SELECT 'reviews',i,o.created_at-1,o.channel_id,o.model,o.mapped_model,o.protocol,o.supplier,o.key_id,printf('%064x',i),
	json_set(o.vendor_json,'$[0].Epoch','reviews','$[0].OccurredAt',o.created_at-1,'$[0].LogID',i,'$[0].RequestHMAC',printf('%064x',i)),o.created_at,9223372036854775807
	FROM n CROSS JOIN token_meter_observations o WHERE o.source_epoch=? AND o.log_id=?`, prior.SourceEpoch, prior.LogID).Error)
	var witness TokenMeterObservation
	rvCheck(t, db.Where("source_epoch='reviews' AND log_id=1").Take(&witness).Error)
	if tokenMeterBoundVendor(witness) == nil {
		t.Fatal("receipt fixture does not match observation")
	}
	freed, err := f.m.expireTokenMeterBatch(t.Context(), time.Now().Unix()-tokenMeterObservationRetention, true)
	rvCheck(t, err)
	v := f.m.tokenFlow()
	if freed != 0 || v.Handled != 250 || v.Deferred != 250 || v.Retired != 0 {
		t.Fatal("deferred rows counted as free slots", freed, v)
	}
}
