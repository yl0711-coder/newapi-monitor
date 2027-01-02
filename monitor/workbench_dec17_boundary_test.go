package monitor

import (
	"context"
	"github.com/gin-gonic/gin"
	"net"
	"net/http"

	"strings"
	"testing"
	"time"
)

func TestIndependent17(t *testing.T) {
	t.Run("SpendClock", checkIndependent17SpendClock)
	t.Run("AddressRegister", checkIndependent17AddressRegister)
	t.Run("NetworkChange", checkIndependent17NetworkChange)
	t.Run("ProbeStatus", checkIndependent17ProbeStatus)
	t.Run("SpendRevision", checkIndependent17SpendRevision)
	t.Run("CustomerRevocation", checkIndependent17RevokedCustomer)
}

func checkIndependent17SpendClock(t *testing.T) {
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
	mails := decMail(t, m)
	for i := int64(1); i <= 2; i++ {
		now := time.Unix(ts+i*60, 0).Add(customerHealthSourceFinalizeDelay)
		chSeedCompleteTodaySource(t, m, now)
		rows, target, err := m.acMoneyRows(t.Context(), now)
		rvCheck(t, err)
		if len(rows) != 1 {
			t.Fatal(len(rows))
		}
		x := rows[0].SpendPattern
		f := acMoneyFact(r, rows[0], target)
		t.Logf("round=%d target=%d min spendThrough=%d trendCutoff=%d ruleStamp=%d ruleHit=%v reason=%s", i, (target-ts)/60, (rows[0].SpendThroughTs-ts)/60, (x.CutoffTs-ts)/60, (f.Stamp-ts)/60, f.Hit, x.Reason)
		if !f.Hit || x.CutoffTs != ts || f.Stamp != ts {
			t.Fatal("invalid control", x.Decision)
		}
		m.acEvaluate(t.Context(), now)
		m.sendDelivery(t.Context(), now.Unix())
	}
	decLog(t, m, mails)
	if rvActive(t, m, r) != 0 || len(*mails) > 0 {
		t.Error("same 15-minute spend observation counted twice")
	}
	checkSpendWindows(t, m, r, ts, day)
}

func checkSpendWindows(t *testing.T, m *Monitor, r acRule, ts, day int64) {
	t.Helper()
	var accepted []string
	m.acSender = func(ctx context.Context, _ AlertConfig, subject, body, id string) error {
		cfg, opt, msg := acSMTPFixture(t, "success")
		err := sendSMTP(ctx, cfg, subject, body, id, opt)
		if err == nil && <-msg != "" {
			accepted = append(accepted, subject)
		}
		return err
	}
	for _, minute := range []int64{15, 30, 31, 45} {
		now := time.Unix(ts+minute*60, 0).Add(customerHealthSourceFinalizeDelay)
		chSeedCompleteTodaySource(t, m, now)
		rvCheck(t, m.storeDB.Model(&CustomerHealthMoneyDay{}).Where("user_id=? AND day_ts=?", 17, day).Update("through_ts", ts+(minute/15)*900).Error)
		if minute == 30 {
			rvCheck(t, m.storeDB.Create(&CustomerHealthMoneyBucket{UserID: 17, BucketTs: ts + 900, SpendQuota: 100 * quotaPerUSD}).Error)
		}
		b := m.evaluateRule(t.Context(), r, acCursor{}, now, &acInputs{}, true)
		if len(b.Facts) != 1 || b.Facts[0].Stamp != ts+(minute/15)*900 || b.Facts[0].Unknown || b.Facts[0].Hit != (minute == 15) {
			t.Fatal(minute, b)
		}
		for range 2 {
			m.acEvaluate(t.Context(), now)
			m.sendDelivery(t.Context(), now.Unix())
		}
		var state acState
		rvCheck(t, m.storeDB.Table("ac_subject_state").Where("rule=?", r.ID).Take(&state).Error)
		t.Logf("minute=%d hits=%d misses=%d SMTP=%v", minute, state.Hits, state.Misses, accepted)
		if minute < 45 && (rvActive(t, m, r) != 1 || len(accepted) != 1) || minute == 15 && state.Hits != 2 || (minute == 30 || minute == 31) && state.Misses != 1 {
			t.Fatal("window counted incorrectly")
		}
	}
	if rvActive(t, m, r) != 0 || len(accepted) != 2 || !strings.HasSuffix(accepted[1], "recovery") {
		t.Fatal(accepted)
	}
}
func checkIndependent17AddressRegister(t *testing.T) {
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
	proof := s.Egress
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
	if w.Code != 200 {
		s.Egress = proof
		control := wbRequest(m, r, path, in, "support", roleRoot)
		t.Logf("identical customer input, deployment proof present: HTTP %d", control.Code)
		if control.Code != 200 {
			t.Fatal("control failed")
		}
	}
	x := sdIPInput{Action: "lookup", Version: 1, Expected: 1, CustomerOnly: true, Receipt: "receipt-test", Outcome: "confirmed"}
	wbCall(t, m, r, path+"/1/confirm", x, nil, 200)
	if v, e := m.sdCheckNetwork(m.storeDB, d, "lookup"); e == nil || v.Allowed {
		t.Fatal("customer addresses authorized Monitor")
	}
	// A confirmed customer-only entry must never grant a real preview.
	denied := wbRequest(m, r, "/seedance/cases/"+k.ID+"/preview", gin.H{"Delivery": d.ID, "Version": 1, "Spec": spec}, "support", roleRoot)
	if denied.Code != 403 {
		t.Fatal("missing exit proof", denied.Code)
	}
	var holds int64
	rvCheck(t, m.storeDB.Table("sd_budget_hold").Count(&holds).Error)
	if holds != 0 || count != 0 {
		t.Fatal("unexpected reservation or request")
	}
	s.Egress = proof
	sdTestAllow(t, m, r, d, "lookup", 0, false)
	endpoint := "/seedance/deliveries/" + d.ID + "/network"
	var view struct{ Items []sdNetCheck }
	wbCall(t, m, r, endpoint, nil, &view, 200)
	if len(view.Items) != 3 || !view.Items[1].Allowed || view.Items[1].CustomerState != "confirmed" || len(view.Items[1].CustomerEntries) != 1 || strings.Contains(wbJSON(view), "1.1.1.1") || wbRequest(m, r, endpoint, nil, "second", roleRoot).Code != 404 {
		t.Fatal("lost or exposed customer proof", view.Items)
	}
}
func checkIndependent17NetworkChange(t *testing.T) {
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

	sdTestNetwork(t, m, r, d)
	calls := 0
	m.sdProvider = sdArk{client: &http.Client{Transport: sdWire(func(req *http.Request) (*http.Response, error) {
		if req.Method == "POST" {
			calls++
			if calls == 1 {
				return sdResponse(200, wbJSON(gin.H{"id": "one"})), nil
			}
			return sdResponse(200, wbJSON(gin.H{"id": "two"})), nil
		}
		if strings.HasSuffix(req.URL.Path, "/one") {
			return sdResponse(200, wbJSON(gin.H{"id": "one", "status": "failed", "safety_identifier": m.sdIdentifier(d)})), nil
		}
		return sdResponse(200, wbJSON(gin.H{"id": "two", "status": "succeeded", "safety_identifier": m.sdIdentifier(d), "content": gin.H{"video_url": "https://fixture.invalid/video"}})), nil
	})}}
	path := "/seedance/cases/" + k.ID
	makeRun := func(after string) string {
		if after != "" {
			spec.Mode = "retest"
			spec.Parent = after
		}
		var p struct {
			Run           sdRun
			Digest, Nonce string
		}
		wbCall(t, m, r, path+"/preview", gin.H{"Delivery": d.ID, "Version": 1, "Spec": spec, "After": after}, &p, 200)
		var result struct{ Status string }
		wbCall(t, m, r, "/seedance/runs/"+p.Run.ID+"/confirm", gin.H{"Delivery": d.ID, "Version": 1, "Consent": true, "Digest": p.Digest, "Nonce": p.Nonce, "CaseID": k.ID}, &result, 202)
		if result.Status != "accepted" {
			t.Fatal(result.Status)
		}
		return p.Run.ID
	}
	first := makeRun("")
	rvCheck(t, m.sdPoll(t.Context(), first, now+30))
	second := makeRun(first)
	// Rotate only the lookup path after the second creation. Re-authorize the new fixed set.
	s.Egress = strings.Replace(s.Egress, "8.8.8.8", "8.8.4.4", 1)
	pol := "/seedance/deliveries/" + d.ID + "/ip-policies"
	wbCall(t, m, r, pol, sdIPInput{Action: "lookup", Expected: 1, Version: 1, Expires: now + 500, Addresses: []sdAddress{{"monitor", "8.8.4.4"}, {"monitor", "1.1.1.1"}}}, nil, 200)
	wbCall(t, m, r, pol+"/2/confirm", sdIPInput{Action: "lookup", Version: 1, Expected: 2, Receipt: "proof2", Outcome: "confirmed"}, nil, 200)
	rvCheck(t, m.sdPoll(t.Context(), second, now+60))
	var history []sdNetHistory
	rvCheck(t, sdHistory(m.storeDB, second, &history))
	for _, v := range history {
		t.Logf("seq=%d action=%s policy=%d mask=%s decision=%s", v.Seq, v.Action, v.Policy, v.Mask, v.Decision)
	}
	var cmp struct {
		Before, After sdRun
		Changes       []string
		Conclusion    string
	}
	wbCall(t, m, r, path+"/compare", gin.H{"Before": first, "After": second}, &cmp, 200)
	t.Logf("fake POST=%d first=%s second=%s changes=%v conclusion=%s", calls, cmp.Before.State, cmp.After.State, cmp.Changes, cmp.Conclusion)
	w := wbRequest(m, r, path+"/report", gin.H{"Audience": "upstream", "Export": true, "Delivery": d.ID}, "support", roleRoot)
	t.Logf("upstream export HTTP=%d same-condition recovery=%v", w.Code, strings.Contains(w.Body.String(), "同条件生成已恢复"))
	if strings.Contains(cmp.Conclusion, "同条件生成已恢复") {
		t.Error("actual lookup network changed but compare says same conditions")
	}
	if calls != 2 || !strings.Contains(cmp.Conclusion, "仅部分复现") || !strings.Contains(wbJSON(cmp.Changes), "查询网络绑定变化") {
		t.Fatal(cmp.Changes)
	}
	for _, aud := range []string{"customer", "upstream"} {
		out := wbRequest(m, r, path+"/report", gin.H{"Audience": aud, "Export": true, "Delivery": d.ID}, "support", roleRoot)
		if out.Code != 200 || !strings.Contains(out.Body.String(), "仅部分复现") || !strings.Contains(out.Body.String(), "查询网络绑定变化") || strings.Contains(out.Body.String(), "同条件生成已恢复") {
			t.Fatal("report disagreement", aud)
		}
	}
	rvCheck(t, m.storeDB.Exec("DELETE FROM sd_network_evidence WHERE run=? AND seq=2", second).Error)
	wbCall(t, m, r, path+"/compare", gin.H{"Before": first, "After": second}, &cmp, 200)
	if !strings.Contains(cmp.Conclusion, "仅部分复现") || !strings.Contains(wbJSON(cmp.Changes), "缺少实际网络证据") {
		t.Fatal(cmp.Changes)
	}
}
func checkIndependent17ProbeStatus(t *testing.T) {
	m, r := wbFixture(t)
	s := &m.cfg.Seedance
	s.Simulation = false
	s.Ark = true
	s.Probe = true
	s.Environment = "fixture"
	var d sdDelivery
	wbCall(t, m, r, "/seedance/deliveries", sdDeliveryInput{Customer: "A", Alias: "review", Provider: "ark", Model: "fixture", Project: "demo", Account: "acct", Subject: "subject", Pool: "pool", ExternalRef: "ref", Verified: true, Concurrency: 2, Key: wbID(), Identifier: "server"}, &d, 200)
	now := time.Now().Unix()
	var k struct{ ID string }
	wbCall(t, m, r, "/seedance/cases", gin.H{"Delivery": d.ID, "Version": 1, "Occurred": now, "Zone": "Asia/Shanghai", "Operation": "create", "Impact": "单次", "Expected": "正常生成"}, &k, 200)
	spec := sdSpec{Mode: "standard", Scenario: "live", Kind: "text", Duration: 4, Payer: "support", Resolution: "480p"}
	rate := sdRate{Actor: "support", Payer: spec.Payer, Kind: spec.Kind, Duration: 4, Resolution: "480p", Proof: "price-v1", Currency: "CNY", Upper: 35, Single: 40, Daily: 150, Expires: now + 600}
	s.Contract = wbJSON([]sdContract{{Owner: "operator", Environment: s.Environment, Customer: "A", Delivery: d.ID, Version: 1, Account: d.Account, Project: d.Project, Model: d.Model, Identifier: d.Identifier, KeyVersion: "1", Expires: now + 900, Prices: []sdRate{rate}, ArtifactHost: "fixture.invalid", MaxBytes: 2000}})

	sdTestNetwork(t, m, r, d)
	nget, nhead, npost := 0, 0, 0
	mode := "ip"
	wire := sdWire(func(req *http.Request) (*http.Response, error) {
		if req.Method == "POST" {
			npost++
			return sdResponse(200, wbJSON(gin.H{"id": "task1"})), nil
		}
		if req.Method == "HEAD" {
			nhead++
			if mode == "head" {
				return sdResponse(403, ""), nil
			}
			t.Fatal("unexpected HEAD after denied task lookup")
		}
		nget++
		switch mode {
		case "dns":
			return nil, &net.DNSError{Err: "no such host", Name: "fixture.invalid"}
		case "timeout":
			return nil, context.DeadlineExceeded
		case "plain":
			return sdResponse(403, wbJSON(gin.H{"error": gin.H{"code": "PermissionDenied"}})), nil
		case "limit":
			return sdResponse(429, wbJSON(gin.H{"error": gin.H{"code": "RateLimitExceeded"}})), nil
		}
		if nget == 1 || mode == "head" {
			return sdResponse(200, wbJSON(gin.H{"id": "task1", "status": "succeeded", "safety_identifier": m.sdIdentifier(d), "content": gin.H{"video_url": "https://fixture.invalid/video"}})), nil
		}
		return sdResponse(403, wbJSON(gin.H{"error": gin.H{"code": "PermissionDenied", "message": "source ip is not allowed"}})), nil
	})
	m.sdProvider = sdArk{client: &http.Client{Transport: wire}, output: &http.Client{Transport: wire}}
	path := "/seedance/cases/" + k.ID
	var p struct {
		Run           sdRun
		Digest, Nonce string
	}
	wbCall(t, m, r, path+"/preview", gin.H{"Delivery": d.ID, "Version": 1, "Spec": spec}, &p, 200)
	var result struct{ Status string }
	run := "/seedance/runs/" + p.Run.ID
	wbCall(t, m, r, run+"/confirm", gin.H{"Delivery": d.ID, "Version": 1, "Consent": true, "Digest": p.Digest, "Nonce": p.Nonce, "CaseID": k.ID}, &result, 202)
	if result.Status != "accepted" {
		t.Fatal("control rejected")
	}
	rvCheck(t, m.sdPoll(t.Context(), p.Run.ID, now+30))
	wbCall(t, m, r, run+"/probe", gin.H{"Version": 1, "Seq": 2}, nil, 200)
	var view struct {
		Run     sdRun
		Steps   []sdStep
		Network []sdNetHistory
		Stages  sdStages
	}
	wbCall(t, m, r, run, nil, &view, 200)
	if view.Run.State != "succeeded" || nget != 2 || nhead != 0 || len(view.Steps) == 0 {
		t.Fatal("invalid control", view.Run.State, nget, nhead)
	}
	step := view.Steps[0]
	t.Logf("mock GET 2 returned HTTP 403 explicit IP refusal; HEAD=%d, saved phase=%s status=%s HTTP=%d code=%q reason=%q generation=%s", nhead, step.Phase, step.Status, step.HTTP, step.Code, step.Reason, view.Stages.Generation)
	for _, v := range view.Network {
		if v.Seq == 3 {
			t.Logf("actual action=%s decision=%s", v.Action, v.Decision)
		}
	}
	for _, aud := range []string{"upstream", "customer"} {
		out := wbRequest(m, r, path+"/report", gin.H{"Audience": aud, "Export": true, "Delivery": d.ID}, "support", roleRoot)
		if out.Code != 200 {
			t.Fatal(out.Code)
		}
		t.Logf("%s report: records 403=%v records IP refusal=%v", aud, strings.Contains(out.Body.String(), "403"), strings.Contains(out.Body.String(), "IP"))
		if !strings.Contains(out.Body.String(), "IP") || !strings.Contains(out.Body.String(), "403") {
			t.Errorf("%s report lost the lookup refusal while probing", aud)
		}
	}

	if step.Phase != "probe_lookup" || step.HTTP != 403 || step.Code != "IPRestriction" || view.Steps[1].Status != "not_executed" || !strings.Contains(view.Stages.Artifact, "尚未执行") {
		t.Fatal(view.Stages)
	}
	for i, tc := range []struct {
		mode string
		get  int
		code string
	}{{"plain", 403, "PermissionDenied"}, {"limit", 429, "RateLimitExceeded"}, {"dns", 0, "DNSFailure"}, {"timeout", 0, "NetworkTimeout"}, {"head", 200, ""}} {
		mode = tc.mode
		wbCall(t, m, r, run+"/probe", gin.H{"Version": 1, "Seq": 3 + i}, nil, 200)
		wbCall(t, m, r, run, nil, &view, 200)
		get, head := view.Steps[0], view.Steps[1]
		t.Logf("%s GET=%d %s HEAD=%d %s", mode, get.HTTP, get.Code, head.HTTP, head.Status)
		if get.Phase != "probe_lookup" || get.HTTP != tc.get || get.Code != tc.code || get.At == 0 || strings.Contains(get.Reason, "IP 限制") || head.Phase != "probe" || view.Run.State != "succeeded" || npost != 1 {
			t.Fatal(mode, get, head)
		}
		for _, aud := range []string{"upstream", "customer"} {
			out := wbRequest(m, r, path+"/report", gin.H{"Audience": aud, "Export": true, "Delivery": d.ID}, "support", roleRoot)
			text := out.Body.String()
			if out.Code != 200 || !strings.Contains(text, "产物核验 GET") || !strings.Contains(text, "产物核验 HEAD") || !strings.Contains(text, tc.code) || strings.Contains(text, "fixture.invalid/video") {
				t.Fatal(aud, mode, out.Code)
			}
		}
		if mode == "head" {
			if head.HTTP != 403 || head.At == 0 || nhead != 1 || !strings.Contains(head.Reason, "访问被拒") {
				t.Fatal(head)
			}
		} else if head.Status != "not_executed" || head.HTTP != 0 || nhead != 0 {
			t.Fatal(head)
		}
	}
}
