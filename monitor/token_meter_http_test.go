package monitor

import (
	"archive/zip"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/yl0711-coder/newapi-monitor/internal/metering"
)

// Only an explicitly requested isolated UI test starts this loopback server.
// The temporary session belongs exclusively to this synthetic main store.
func TestTokenMeterLoopbackUIFixture(t *testing.T) {
	dir := os.Getenv("TOKEN_METER_UI_FIXTURE")
	if dir == "" {
		t.Skip("opt-in loopback UI fixture")
	}
	f := tokenWebFixture(t)
	if os.Getenv("TOKEN_METER_UI_DAY") == "1" {
		seedTokenMeterDayUI(t, f, dir)
	} else {
		day := time.Unix(f.at, 0).In(cstLocation)
		start := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, cstLocation).Unix()
		f.m.cfg.TokenMeterExportScopesJSON = fmt.Sprintf(`[{"id":"supplier-one.example","source_epoch":"fixture","from":%d,"to":%d,"channel_ids":[8],"allow_customer_pricing":true}]`, start, f.at+7200)
	}
	f.r.GET("/test-only/token-session", func(c *gin.Context) {
		http.SetCookie(c.Writer, &http.Cookie{Name: sessionCookie, Value: f.root, HttpOnly: true, Path: "/", SameSite: http.SameSiteStrictMode})
		c.Status(204)
	})
	srv := httptest.NewServer(f.r)
	defer srv.Close()
	if err := os.WriteFile(dir+"/origin", []byte(srv.URL), 0600); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(dir + "/origin")
	until := time.NewTimer(240 * time.Second)
	defer until.Stop()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-until.C:
			t.Fatal("fixture timed out")
		case <-tick.C:
			if _, err := os.Stat(dir + "/done"); err == nil {
				return
			}
		}
	}
}

type tokenMeterWebFixture struct {
	m                 *Monitor
	r                 *gin.Engine
	at                int64
	root, admin, csrf string
}

func TestTokenMeterExactTroubleshootingScope(t *testing.T) {
	m := Monitor{cfg: Settings{UsageFactsHistorySourceEpoch: "fixture"}}
	parse := func(epoch string) (logChainScope, error) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("GET", "/logchain/requests?from=2026-12-01&to=2026-12-01&from_time=15:01&to_time=15:01&scope=all&user_id=17&meter_log_id=9007199254740993&meter_epoch="+epoch, nil)
		return m.parseLogChainRequestScope(c, time.Date(2026, 12, 1, 16, 0, 0, 0, cstLocation))
	}
	if _, err := parse("other"); err == nil {
		t.Fatal("mismatched source accepted")
	}
	s, err := parse("fixture")
	if err != nil {
		t.Fatal(err)
	}
	where, args := logChainWhere(s, nil)
	if !strings.Contains(where, "id = ? AND type = 2") || s.ToTs-s.FromTs != 60 || !strings.Contains(fmt.Sprint(args), "9007199254740993") {
		t.Fatal("manual drilldown lost exact source identity or occurrence minute")
	}
}

func TestTokenMeterIngestHealthCoveringQuery(t *testing.T) {
	// Compare the incremental health response against a covering read of raw facts.
	const tokenMeterIngestHealthLinkSQL = "SELECT link_status,count(*) AS n,count(*) FILTER (WHERE next_check_at>0 AND next_check_at<?) AS active FROM token_meter_observations INDEXED BY idx_tm_health WHERE source_epoch=? GROUP BY link_status"
	f := tokenWebFixture(t)
	db := f.m.tokenMeterStore()
	for _, o := range []TokenMeterObservation{
		{SourceEpoch: "fixture", LogID: 90, CreatedAt: f.at, LinkStatus: "pending", NextCheckAt: f.at + 30},
		{SourceEpoch: "fixture", LogID: 91, CreatedAt: f.at, LinkStatus: "pending", NextCheckAt: math.MaxInt64},
		{SourceEpoch: "fixture", LogID: 92, CreatedAt: f.at, LinkStatus: "missing"},
		{SourceEpoch: "different-epoch", LogID: 90, CreatedAt: f.at, LinkStatus: "pending", NextCheckAt: f.at + 30},
	} {
		if err := db.Create(&o).Error; err != nil {
			t.Fatal(err)
		}
	}
	var plan []struct{ Detail string }
	if err := db.Raw("EXPLAIN QUERY PLAN "+tokenMeterIngestHealthLinkSQL, int64(math.MaxInt64), "fixture").Scan(&plan).Error; err != nil {
		t.Fatal(err)
	}
	if len(plan) != 1 || !strings.Contains(plan[0].Detail, "USING COVERING INDEX idx_tm_health") {
		t.Fatalf("expected direct covering scan, without sorting full rows: %+v", plan)
	}
	req := httptest.NewRequest(http.MethodGet, "/anomalies/token/health", nil)
	req.AddCookie(&http.Cookie{Name: sessionCookie, Value: f.admin})
	w := httptest.NewRecorder()
	f.r.ServeHTTP(w, req)
	var got struct {
		Available bool             `json:"available"`
		Facts     int              `json:"facts"`
		Waiting   int              `json:"unresolved_links"`
		Active    int              `json:"pending_links"`
		Closed    int              `json:"closed_link_reviews"`
		States    map[string]int64 `json:"link_states"`
	}
	want := map[string]int64{"linked": 4, "unique": 4, "pending": 2, "waiting": 2, "missing": 1, "pending_no_check": 2, "pending_checked": 0}
	if err := json.Unmarshal(w.Body.Bytes(), &got); w.Code != http.StatusOK || err != nil || !got.Available ||
		got.Facts != 7 || got.Waiting != 3 || got.Active != 1 || got.Closed != 6 || len(got.States) != len(want) {
		t.Fatalf("health results changed: HTTP %d, result %+v, decode %v", w.Code, got, err)
	}
	for key, n := range want {
		if v, ok := got.States[key]; !ok || v != n {
			t.Errorf("link state %s: got %d want %d", key, got.States[key], n)
		}
	}
}

func tokenWebFixture(t *testing.T) *tokenMeterWebFixture {
	t.Helper()
	m := newTestMonitor(t)
	m.cfg.SessionSecret = strings.Repeat("test-session-", 4)
	m.cfg.UsageFactsHistorySourceEpoch = "fixture"
	m.cfg.NginxEvidenceHMACKeyID = "test-1"
	m.cfg.NginxEvidenceHMACKey = strings.Repeat("fixture-", 5)
	now := time.Now().Unix()
	at := now - 100
	if err := m.storeDB.Create(&FinanceChannelDomainPeriod{ChannelID: 8, FromHourTs: at/3600*3600 - 3600, Domain: "supplier-one.example"}).Error; err != nil {
		t.Fatal(err)
	}
	m.cfg.TokenMeterExportScopesJSON = fmt.Sprintf(`[{"id":"supplier-one.example","source_epoch":"fixture","from":%d,"to":%d,"channel_ids":[8],"allow_customer_pricing":true}]`, at-200, now+120)
	r := gin.New()
	m.RegisterRoutes(r)
	f := &tokenMeterWebFixture{m: m, r: r, at: at, root: m.signSession("local-review", roleRoot, now), admin: m.signSession("local-admin", roleAdmin, now)}
	f.csrf = tokenMeterDigest(m.cfg.SessionSecret, "token-csrf", f.root)
	h := nginxEvidenceIDHMAC(m.cfg.NginxEvidenceHMACKey, "oneapi-request-id", "local-sample-request")
	// Keep one observation alongside its finding; both belong to one consumption.
	for i := int64(1); i <= 4; i++ {
		o := TokenMeterObservation{SourceEpoch: "fixture", LogID: i, CreatedAt: at, UserID: 17, ChannelID: 8, Model: "model-a", GroupName: "group", RequestHMAC: h, KeyID: "test-1", UsageJSON: `{"total":120,"fresh":100,"read":20,"output":5}`, LinkStatus: "linked", CheckedAt: now, AssessmentJSON: `{"usage_format":"clear","input_amplification":"clear"}`}
		if i == 4 {
			o.CheckedAt = 0
			o.RequestHMAC = ""
			o.AssessmentJSON = ""
		}
		if err := m.storeDB.Create(&o).Error; err != nil {
			t.Fatal(err)
		}
		if i > 2 {
			continue
		}
		quota, delta, low, high, scale := int64(9007199254740993), int64(5), int64(10), int64(20), int64(500000)
		finding := TokenMeterFinding{SourceEpoch: "fixture", LogID: i, Revision: 1, Current: true, Risk: true, OccurredAt: at, PublishedAt: now, UserID: 17, ChannelID: 8, Model: "model-a", GroupName: "group", Supplier: "supplier-one.example", RuleVersion: "rule-v1", EvidenceGrade: "exact", EventKey: "event-fixture", ActualQuota: &quota, FormulaDelta: &delta, EstimateLow: &low, EstimateHigh: &high, QuotaPerUnit: &scale, Subject: "customer", Unit: "USD", ResultHash: tokenMeterHash([]byte(fmt.Sprint(i))), RulesJSON: `[{"code":"price_difference","level":"exact","status":"hit","reason":"price_delta"}]`, EvidenceJSON: `{"usage":{"total":120,"fresh":100,"read":20,"write":0,"output":5,"fields":{"model_ratio":{"state":"valid","value":"1.75"}}},"entry":{"request_length":2048},"assessment":{"recomputed_quota":9007199254740988,"loss_method":"input_upper_reference_v1","cache_comparison":{"fresh_fraction":"2/3","read_fraction":"1/3","weighted_input_per_token":"123/77","compared":1,"changed":1,"samples":[{"log_id":1234567,"fresh_fraction":"1/7","read_fraction":"6/7","weighted_input_per_token":"9/11"}]},"reference":{"count":12,"median":90,"high":100,"samples":[{"channel_id":44444,"independent_source":"other-reference-supplier","verified_provider_group":"private-reference-supplier","log_id":1234567,"total":100,"request_bytes":2048}]}},"identity":{"request_hmac":"private-correlation-value"}}`}
		if i == 1 {
			// The second fixture deliberately predates parameter publication.
			var frozen map[string]json.RawMessage
			if err := json.Unmarshal([]byte(finding.EvidenceJSON), &frozen); err != nil {
				t.Fatal(err)
			}
			policy := m.tokenMeterRulePolicy("fixture")
			params, err := json.Marshal(policy)
			if err != nil {
				t.Fatal(err)
			}
			frozen["rule_config"] = params
			finding.EvidenceJSON = tokenMeterProjectionJSON(frozen)
			finding.RuleVersion = policy.RuleVersion
		}
		if i == 2 {
			finding.Supplier = "another-supplier"
			finding.EstimateLow = nil
			finding.EstimateHigh = nil
			finding.LossReason = "reference_unavailable"
		}
		if err := m.storeDB.Create(&finding).Error; err != nil {
			t.Fatal(err)
		}
	}
	for _, task := range []string{"ingest", "assess"} {
		if err := m.storeDB.Create(&TokenMeterState{SourceEpoch: "fixture", Task: task, Through: now, CoverageFrom: at - 100, LastSuccess: now}).Error; err != nil {
			t.Fatal(err)
		}
	}
	return f
}
func (f *tokenMeterWebFixture) request(t *testing.T, path, cookie, csrf string, body any, want int) *httptest.ResponseRecorder {
	t.Helper()
	method := "GET"
	var b []byte
	if body != nil {
		method = "POST"
		var err error
		b, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, "/anomalies/token/"+path, bytes.NewReader(b))
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	if cookie != "" {
		req.AddCookie(&http.Cookie{Name: sessionCookie, Value: cookie})
	}
	if csrf != "" {
		req.Header.Set("X-Monitor-Token-CSRF", csrf)
	}
	w := httptest.NewRecorder()
	f.r.ServeHTTP(w, req)
	if w.Code != want {
		t.Fatalf("%s: got %d want %d response %.250s", path, w.Code, want, w.Body.String())
	}
	if !strings.Contains(w.Header().Get("Cache-Control"), "no-store") {
		t.Fatalf("%s sensitive response cacheable", path)
	}
	return w
}
func tokenWebJSON(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var result map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}
func TestTokenMeterMainStoreReportHTTP(t *testing.T) {
	f := tokenWebFixture(t)
	q := gin.H{"source_epoch": "fixture", "from": f.at - 1, "to": f.at + 1, "limit": 1, "status": "candidate"}
	f.request(t, "detection/query", "", "", q, 401)
	first := tokenWebJSON(t, f.request(t, "detection/query", f.admin, "", q, 200))
	s := first["summary"].(map[string]any)
	if first["has_more"] != true || s["candidate_requests"] != float64(2) || s["unprocessed_requests"] != float64(1) {
		t.Fatalf("first page or coverage incorrect: %+v", s)
	}
	amounts := s["amounts"].(map[string]any)
	actual := amounts[tokenActual+"|customer|USD|500000"].(map[string]any)
	est := amounts[tokenEstimate+"|customer|USD|500000"].(map[string]any)
	if actual["quota"] != "18014398509481986" || est["count"] != float64(1) || est["quota"] != "10" || est["quota_high"] != "20" {
		t.Fatalf("amounts %+v %+v", actual, est)
	}
	item := first["items"].([]any)[0].(map[string]any)
	head := item["request"].(map[string]any)
	if _, ok := head["user_id"]; ok {
		t.Fatal("admin received customer identifier")
	}
	if head["log_id"] != float64(1) || item["display"].(map[string]any)["input_tokens"] != "120" {
		t.Fatal("display identity or usage lost")
	}
	q["after_id"] = 1
	q["after_at"] = f.at
	q["snapshot"] = first["snapshot"]
	if err := f.m.storeDB.Model(&TokenMeterState{}).Where("source_epoch='fixture' AND task='assess'").Updates(map[string]any{"last_success": f.at + 1000, "through": f.at + 1000}).Error; err != nil {
		t.Fatal(err)
	}
	unrelated := TokenMeterFinding{SourceEpoch: "fixture", LogID: 90, Revision: 1, Current: true, OccurredAt: f.at - 900, RulesJSON: "[]"}
	if err := f.m.storeDB.Create(&unrelated).Error; err != nil {
		t.Fatal(err)
	}
	next := tokenWebJSON(t, f.request(t, "detection/query", f.admin, "", q, 200))
	if next["has_more"] != false || next["items"].([]any)[0].(map[string]any)["request"].(map[string]any)["log_id"] != float64(2) {
		t.Fatal("cursor order")
	}
	if err := f.m.storeDB.Model(&TokenMeterFinding{}).Where("source_epoch='fixture' AND log_id=1").Update("result_hash", tokenMeterHash([]byte("changed"))).Error; err != nil {
		t.Fatal(err)
	}
	f.request(t, "detection/query", f.admin, "", q, 409)
	d := gin.H{"source_epoch": "fixture", "log_id": 1, "revision": 1}
	f.request(t, "detection/detail", f.admin, "", d, 403)
	details := tokenWebJSON(t, f.request(t, "detection/detail", f.root, "", d, 200))
	if details["actual_quota"] != "9007199254740993" || details["rules_version"] != metering.RuleVersion {
		t.Fatal("frozen quota or version")
	}
	markers := tokenWebJSON(t, f.request(t, "risk-markers", f.admin, "", gin.H{"from": f.at - 1, "to": f.at + 1, "channels": []int{8, 99}, "models": []string{"model-a"}}, 200))
	if markers["channels"].(map[string]any)["8"] != float64(2) || markers["models"].(map[string]any)["model-a"] != float64(2) {
		t.Fatal("risk markers inconsistent")
	}
	search := gin.H{"source_epoch": "fixture", "from": f.at - 1, "to": f.at + 1, "request_id": "local-sample-request"}
	f.request(t, "search", f.admin, "", search, 403)
	f.request(t, "search", f.root, "", search, 403)
	found := tokenWebJSON(t, f.request(t, "search", f.root, f.csrf, search, 200))
	if len(found["items"].([]any)) != 3 || strings.Contains(fmt.Sprint(found), "local-sample-request") {
		t.Fatal("exact search scope")
	}
}
func TestTokenMeterWindowAndSelectionSurviveListFilters(t *testing.T) {
	f := tokenWebFixture(t)
	q := gin.H{"from": f.at - 1, "to": f.at + 1, "model": "other", "status": "candidate", "limit": 1,
		"check_selection": []tokenMeterSelection{{LogID: "1", Revision: 1, DecisionHash: tokenMeterHash([]byte("1"))}}}
	f.request(t, "detection/query", f.admin, "", q, 403)
	check := func(wantIDs string) {
		t.Helper()
		report := tokenWebJSON(t, f.request(t, "detection/query", f.root, "", q, 200))
		p, s := tokenObj(report["latest_progress"]), tokenObj(report["summary"])
		if p["sample_count"] != 4.0 || tokenObj(p["states"])["pending"] != 1.0 || s["matched_results"] != 0.0 ||
			s["unprocessed_requests"] != 0.0 || len(report["items"].([]any)) != 0 || fmt.Sprint(report["current_selection"]) != wantIDs {
			t.Fatalf("window=%v matches=%v selection=%v", p, s["matched_results"], report["current_selection"])
		}
	}
	check("[1]")
	q["rule"] = "historical_price_difference"
	check("[1]")
	frozen := gin.H{"from": q["from"], "to": q["to"]}
	q["from"], q["to"], q["selection_range"] = f.at+86400, f.at+86430, frozen
	checkNextDay := func(wantIDs string) {
		t.Helper()
		report := tokenWebJSON(t, f.request(t, "detection/query", f.root, "", q, 200))
		if len(report["items"].([]any)) != 0 || tokenObj(report["latest_progress"])["sample_count"] != 0.0 ||
			fmt.Sprint(report["current_selection"]) != wantIDs {
			t.Fatalf("new day rows or frozen-range selection mismatch: %v", report["current_selection"])
		}
	}
	checkNextDay("[1]")
	f.request(t, "detection/query", f.admin, "", q, 403)
	q["selection_range"] = gin.H{"from": f.at - 1, "to": f.at}
	checkNextDay("[]")
	q["selection_range"] = gin.H{"from": f.at, "to": f.at + tokenMeterWindow + 1}
	f.request(t, "detection/query", f.root, "", q, 400)
	q["selection_range"] = frozen
	if err := f.m.storeDB.Model(&TokenMeterFinding{}).Where("source_epoch='fixture' AND log_id=1").Update("result_hash", tokenMeterHash([]byte("corrected"))).Error; err != nil {
		t.Fatal(err)
	}
	checkNextDay("[]")
	q["from"], q["to"] = frozen["from"], frozen["to"]
	delete(q, "selection_range")
	check("[]")
}

func TestTokenMeterStatusNavigationMatchesEachList(t *testing.T) {
	f := tokenWebFixture(t)
	tests := []struct {
		status, method string
		ids            string
		total          float64
		counts         [4]float64
		selectedRisks  float64
	}{
		{"candidate", "", "[1 2]", 4, [4]float64{2, 0, 1, 1}, 2},
		{"insufficient", "", "[]", 4, [4]float64{2, 0, 1, 1}, 0},
		{"not_hit", "", "[3]", 4, [4]float64{2, 0, 1, 1}, 0},
		{"pending", "", "[4]", 4, [4]float64{2, 0, 1, 1}, 0},
		{"", "", "[1 2 3 4]", 4, [4]float64{2, 0, 1, 1}, 2},
		{"insufficient", tokenEstimate, "[]", 1, [4]float64{1, 0, 0, 0}, 0},
	}
	for _, tt := range tests {
		q := gin.H{"source_epoch": "fixture", "from": f.at - 1, "to": f.at + 1, "status": tt.status, "method": tt.method}
		report := tokenWebJSON(t, f.request(t, "detection/query", f.admin, "", q, 200))
		s := report["summary"].(map[string]any)
		counts := report["analysis"].(map[string]any)["status_counts"].(map[string]any)
		var ids []any
		for _, raw := range report["items"].([]any) {
			item := raw.(map[string]any)
			if tt.status != "" && item["result"].(map[string]any)["status"] != tt.status {
				t.Fatalf("row status does not match chosen filter %q", tt.status)
			}
			head := tokenObj(item["request"])
			ids = append(ids, head["log_id"])
			if tt.status == "" && tt.method == "" {
				detail := tokenWebJSON(t, f.request(t, "detection/detail", f.root, "", gin.H{"source_epoch": "fixture", "log_id": head["log_id"], "revision": head["revision"]}, 200))
				if detail["status"] != tokenObj(item["result"])["status"] {
					t.Fatalf("log %v: list and detail disagree", head["log_id"])
				}
			}
		}
		if s["observed_results"] != tt.total || counts["candidate"] != tt.counts[0] || counts["insufficient"] != tt.counts[1] || counts["not_hit"] != tt.counts[2] || counts["pending"] != tt.counts[3] || fmt.Sprint(ids) != tt.ids || s["candidate_requests"] != tt.selectedRisks {
			t.Fatalf("status=%q method=%q total=%v counts=%v returned_ids=%v selected_risks=%v", tt.status, tt.method, s["observed_results"], counts, ids, s["candidate_requests"])
		}
		amounts := s["amounts"].(map[string]any)
		if tt.selectedRisks == 0 && len(amounts) != 0 {
			t.Fatalf("unselected amounts: %v", amounts)
		}
		if tt.selectedRisks == 2 && amounts[tokenActual+"|customer|USD|500000"].(map[string]any)["quota"] != "18014398509481986" {
			t.Fatalf("selected amounts: %v", amounts)
		}
		t.Logf("status=%q method=%q total=%.0f counts=%v returned_ids=%v selected_candidates=%.0f", tt.status, tt.method, tt.total, tt.counts, ids, tt.selectedRisks)
	}
}

func TestTokenMeterMainStoreExportHTTP(t *testing.T) {
	f := tokenWebFixture(t)
	scope := tokenWebJSON(t, f.request(t, "access", f.root, "", nil, 200))
	if scope["csrf_token"] != f.csrf || scope["export_enabled"] != true {
		t.Fatal("export grant unavailable")
	}
	q := gin.H{"source_epoch": "fixture", "from": f.at - 1, "to": f.at + 1, "target_id": "supplier-one.example", "request_id": "local-export-fixture", "selection": []gin.H{{"log_id": "1", "revision": 1, "decision_hash": tokenMeterHash([]byte("1"))}}}
	f.request(t, "exports", f.admin, "", q, 403)
	f.request(t, "exports", f.root, "", q, 403)
	receipt := tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, q, 200))
	same := tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, q, 200))
	if receipt["id"] != same["id"] {
		t.Fatal("idempotency")
	}
	path := "exports/" + receipt["id"].(string) + "/download"
	f.request(t, path, f.admin, "", gin.H{}, 403)
	w := f.request(t, path, f.root, f.csrf, gin.H{}, 200)
	if tokenMeterHash(w.Body.Bytes()) != receipt["sha256"] {
		t.Fatal("archive hash")
	}
	z, err := zip.NewReader(bytes.NewReader(w.Body.Bytes()), int64(w.Body.Len()))
	if err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{}
	for _, v := range z.File {
		r, err := v.Open()
		if err != nil {
			t.Fatal(err)
		}
		files[v.Name], err = io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range []string{"private-correlation-value", "local-sample-request", "44444", "private-reference-supplier", "123/77", "9/11", "1234567", "other-reference-supplier", "another-supplier", "9007199254740993", "1.75"} {
			if bytes.Contains(files[v.Name], []byte(p)) {
				t.Fatalf("unscoped field in %s", v.Name)
			}
		}
	}
	var mf struct {
		SHA256 map[string]string `json:"sha256"`
	}
	if err := json.Unmarshal(files["manifest.json"], &mf); err != nil {
		t.Fatal(err)
	}
	if len(files) != 5 || len(mf.SHA256) != 4 {
		t.Fatal("archive members")
	}
	var proof []struct {
		ReferenceSamples []struct {
			SampleAlias   string `json:"sample_alias"`
			ProviderAlias string `json:"provider_alias"`
		} `json:"reference_samples"`
		Cache struct {
			Request map[string]string `json:"request"`
			Samples []struct {
				Alias string `json:"sample_alias"`
			} `json:"samples"`
		} `json:"cache_comparison"`
	}
	if err := json.Unmarshal(files["evidence.json"], &proof); err != nil {
		t.Fatal(err)
	}
	if len(proof) != 1 || len(proof[0].ReferenceSamples) != 1 || len(proof[0].Cache.Samples) != 1 || proof[0].Cache.Request["fresh_fraction"] != "2/3" || proof[0].ReferenceSamples[0].ProviderAlias == "" || proof[0].ReferenceSamples[0].SampleAlias != proof[0].Cache.Samples[0].Alias {
		t.Fatal("cache evidence lost reference link or exact fractions")
	}
	for name, d := range mf.SHA256 {
		if tokenMeterHash(files[name]) != d {
			t.Fatal("component digest", name)
		}
	}
	q["request_id"] = "local-foreign-candidate"
	q["selection"] = []gin.H{{"log_id": "2", "revision": 1, "decision_hash": tokenMeterHash([]byte("2"))}}
	f.request(t, "exports", f.root, f.csrf, q, 403)
	q["request_id"] = "local-change-fixture"
	q["selection"] = []gin.H{{"log_id": "1", "revision": 1, "decision_hash": tokenMeterHash([]byte("stale"))}}
	f.request(t, "exports", f.root, f.csrf, q, 409)
	grant := f.m.cfg.TokenMeterExportScopesJSON
	f.m.cfg.TokenMeterExportScopesJSON = "[]"
	f.request(t, path, f.root, f.csrf, gin.H{}, 403)
	f.m.cfg.TokenMeterExportScopesJSON = grant
	q["request_id"] = "local-too-large-proof"
	q["selection"] = []gin.H{{"log_id": "1", "revision": 1, "decision_hash": tokenMeterHash([]byte("1"))}}
	if err := f.m.storeDB.Model(&TokenMeterFinding{}).Where("source_epoch='fixture' AND log_id=1").Update("evidence_json", strings.Repeat("x", 257<<10)).Error; err != nil {
		t.Fatal(err)
	}
	f.request(t, "exports", f.root, f.csrf, q, 413)
	var accepted, rejected int64
	if err := f.m.storeDB.Model(&TokenMeterAudit{}).Where("action='export_create'").Count(&accepted).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.m.storeDB.Model(&TokenMeterAudit{}).Where("action='export_rejected'").Count(&rejected).Error; err != nil {
		t.Fatal(err)
	}
	if accepted != 1 || rejected != 3 {
		t.Fatalf("export audit create=%d rejected=%d", accepted, rejected)
	}
	if err := f.m.storeDB.Model(&TokenMeterExport{}).Where("id=?", receipt["id"]).Update("expires_at", time.Now().Unix()-1).Error; err != nil {
		t.Fatal(err)
	}
	f.request(t, path, f.root, f.csrf, gin.H{}, 410)
}

func TestTokenMeterFrozenEstimateMethodsHTTP(t *testing.T) {
	f := tokenWebFixture(t)
	var first TokenMeterFinding
	if err := f.m.storeDB.Where("source_epoch='fixture' AND log_id=1").Take(&first).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.m.storeDB.Where("source_epoch='fixture'").Delete(&TokenMeterFinding{}).Error; err != nil {
		t.Fatal(err)
	}
	selections := []gin.H{}
	for i, method := range []string{tokenContemporaryEstimate, tokenHistoricalEstimate, tokenEstimate, ""} {
		row := first
		row.LogID = int64(20 + i)
		row.ResultHash = tokenMeterHash([]byte(fmt.Sprint(row.LogID)))
		low, high := int64(10*(i+1)), int64(11*(i+1))
		row.EstimateLow, row.EstimateHigh = &low, &high
		row.EvidenceJSON = fmt.Sprintf(`{"assessment":{"loss_method":%q,"loss_low_quota":%d,"loss_high_quota":%d}}`, method, low, high)
		if err := f.m.storeDB.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
		selections = append(selections, gin.H{"log_id": row.LogID, "revision": 1, "decision_hash": row.ResultHash})
	}
	q := gin.H{"source_epoch": "fixture", "from": f.at - 1, "to": f.at + 1, "status": "candidate"}
	get := func() map[string]any { return tokenWebJSON(t, f.request(t, "detection/query", f.root, "", q, 200)) }
	full := get()
	sum := full["summary"].(map[string]any)
	amounts := sum["amounts"].(map[string]any)
	if full["analysis"].(map[string]any)["calculable_candidates"].(map[string]any)[tokenEstimate] != float64(3) || sum["unavailable_by_method_and_reason"].(map[string]any)[tokenEstimate+":loss_method_unrecorded_or_unsupported"] != float64(1) {
		t.Fatal("method coverage includes unattributed old estimate")
	}
	for i, method := range []string{tokenContemporaryEstimate, tokenHistoricalEstimate, tokenEstimate} {
		a := amounts[method+"|customer|USD|500000"].(map[string]any)
		if a["count"] != float64(1) || a["quota"] != fmt.Sprint(10*(i+1)) || a["quota_high"] != fmt.Sprint(11*(i+1)) {
			t.Fatal("mixed estimate methods", method, a)
		}
		q["method"] = method
		if method == tokenEstimate {
			if len(get()["items"].([]any)) != 3 {
				t.Fatal("legacy filter lost generic estimate coverage")
			}
			q["estimate_method"] = method
		}
		items := get()["items"].([]any)
		if len(items) != 1 || items[0].(map[string]any)["request"].(map[string]any)["log_id"] != float64(20+i) {
			t.Fatal("amount drill-down crossed algorithms", method)
		}
	}
	delete(q, "estimate_method")
	q["unavailable"] = true
	if items := get()["items"].([]any); len(items) != 1 || items[0].(map[string]any)["request"].(map[string]any)["log_id"] != float64(23) {
		t.Fatal("unknown-method row not accessible")
	}
	detail := tokenWebJSON(t, f.request(t, "detection/detail", f.root, "", gin.H{"source_epoch": "fixture", "log_id": 23, "revision": 1}, 200))
	if detail["estimate_low_quota"] != "40" || detail["estimate_high_quota"] != "44" {
		t.Fatal("old frozen row lost its recorded operands")
	}
	export := gin.H{"source_epoch": "fixture", "target_id": "supplier-one.example", "from": f.at - 1, "to": f.at + 1, "request_id": "distinct-methods-fixture", "include_customer_pricing": true, "selection": selections}
	e := tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, export, 200))
	w := f.request(t, "exports/"+e["id"].(string)+"/download", f.root, f.csrf, gin.H{}, 200)
	z, err := zip.NewReader(bytes.NewReader(w.Body.Bytes()), int64(w.Body.Len()))
	if err != nil {
		t.Fatal(err)
	}
	sums := map[string]string{}
	for _, file := range z.File {
		if file.Name == "summary.csv" {
			r, err := file.Open()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			rows, err := csv.NewReader(r).ReadAll()
			if err != nil {
				t.Fatal(err)
			}
			for _, line := range rows[1:] {
				if line[7] != "" {
					sums[line[1]] = line[7] + "/" + line[8]
				} else if line[1] == "reference_estimate_coverage" && line[6] != "1" {
					t.Fatal("export unknown-method coverage", line)
				}
			}
		}
	}
	if sums[tokenContemporaryEstimate] != "10/11" || sums[tokenHistoricalEstimate] != "20/22" || sums[tokenEstimate] != "30/33" {
		t.Fatal("export mixed method totals", sums)
	}
	t.Log("contemporary=10..11 historical=20..22 recorded_legacy=30..33 unassigned=1 unknown_method_detail=40..44 generic_estimable=3 distinct_drilldowns=3 csv_matches=true")
	if err := f.m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch='fixture'").Update("next_check_at", int64(math.MaxInt64)).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch='fixture' AND log_id IN (3,4)").Update("next_check_at", 1).Error; err != nil {
		t.Fatal(err)
	}
	for i, start := range []int64{f.at - 10, f.at - 50} {
		if err := f.m.storeDB.Create(&TokenMeterState{SourceEpoch: "fixture", Task: fmt.Sprintf("peer/%d", i), WindowFrom: start, WindowTo: start + 12}).Error; err != nil {
			t.Fatal(err)
		}
	}
	health := tokenWebJSON(t, f.request(t, "health", f.root, "", nil, 200))
	if health["pending_links"] != float64(2) || health["closed_link_reviews"] != float64(2) {
		t.Fatal("terminal links counted as pending")
	}
	detect := tokenWebJSON(t, f.request(t, "detection/health", f.root, "", nil, 200))
	if detect["pending_reference_changes"] != float64(2) || detect["pending_sample_count"] != float64(2) {
		t.Fatal("reference repair backlog missing")
	}
	q["method"] = ""
	q["unavailable"] = false
	summary := get()["summary"].(map[string]any)
	if summary["pending_reference_changes"] != float64(1) || !strings.Contains(fmt.Sprint(summary["gaps"]), "reference_changes_pending") {
		t.Fatal("report advertised complete reference coverage during repair")
	}
	t.Log("closed_link_reviews=2 pending_links=2 reference_jobs=2 overlapping_reference_jobs=1 pending_or_requeued_requests=2")
}

func TestTokenMeterMainStoreLargeWindowHTTP(t *testing.T) {
	f := tokenWebFixture(t)
	// Match the 10,538 consumptions in three consecutive v215 five-minute
	// windows; the rule operands here are synthetic, with one common deficit.
	const outcomes = `{"usage_format":"clear","input_amplification":"unavailable","cache_structure":"unavailable","price_difference":"unavailable","data_gap":"hit"}`
	start := f.at - 800
	err := f.m.storeDB.Exec("WITH RECURSIVE n(i) AS (SELECT 10 UNION ALL SELECT i+1 FROM n WHERE i<10543) INSERT INTO token_meter_observations(source_epoch,log_id,created_at,checked_at,assessment_json,usage_json,check_hash) SELECT 'fixture',i,?+i%900,?,?,'{}','digest' FROM n", start, f.at+1, outcomes).Error
	if err != nil {
		t.Fatal(err)
	}
	q := gin.H{"source_epoch": "fixture", "from": start, "to": start + 900, "limit": 1, "status": "candidate"}
	for range 3 {
		begin := time.Now()
		result := tokenWebJSON(t, f.request(t, "detection/query", f.admin, "", q, 200))
		s, a := tokenObj(result["summary"]), tokenObj(result["analysis"])
		counts := tokenObj(a["rule_coverage"])
		if s["observed_results"] != float64(10538) || s["candidate_requests"] != float64(2) || s["insufficient_requests"] != float64(10534) ||
			fmt.Sprint(counts["usage_format"]) != "[10535 0]" || fmt.Sprint(counts["telemetry_gap"]) != "[10534 10534]" || fmt.Sprint(counts["historical_price_difference"]) != "[2 2]" {
			t.Fatalf("complete window counts with candidate filter: %v %v", s, counts)
		}
		t.Logf("synthetic 15m at observed scale: 10538 consumptions, candidate filter, rule_coverage=%v elapsed_ms=%d", counts, time.Since(begin).Milliseconds())
	}
	delete(q, "status")
	begin := time.Now()
	result := tokenWebJSON(t, f.request(t, "detection/query", f.admin, "", q, 200))
	s := result["summary"].(map[string]any)
	if s["truncated"] != true || s["candidate_requests"] != float64(2) || s["observed_results"] != float64(10538) || s["unprocessed_requests"] != float64(1) || s["insufficient_requests"] != float64(10534) || len(s["amounts"].(map[string]any)) != 0 {
		t.Fatal("large-window status counts or bounded money summary incorrect", s)
	}
	t.Logf("same window all statuses incl. tail fingerprint: 10538, money budget enforced, elapsed_ms=%d", time.Since(begin).Milliseconds())
	q["after_id"] = 1
	q["after_at"] = f.at
	q["snapshot"] = result["snapshot"]
	f.request(t, "detection/query", f.admin, "", q, 200)
	if err := f.m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch='fixture' AND log_id=5010").Update("check_hash", "revised-last").Error; err != nil {
		t.Fatal(err)
	}
	f.request(t, "detection/query", f.admin, "", q, 409)
}

func TestTokenMeterSourceToExportHTTP(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now()
	at := now.Unix()/60*60 - 120
	tokenMeterAddTestLog(t, m, 80001, at, 7, 100, 600000, "fixture-export-source")
	if err := m.storeDB.Create(&FinanceChannelDomainPeriod{ChannelID: 7, FromHourTs: at/3600*3600 - 3600, Domain: "provider.example"}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := m.scanTokenMeterPage(t.Context(), "live", now, 32); err != nil {
		t.Fatal(err)
	}
	if _, err := m.assessTokenMeter(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	m.cfg.SessionSecret = strings.Repeat("fixture-", 6)
	m.cfg.TokenMeterExportScopesJSON = fmt.Sprintf(`[{"id":"provider.example","source_epoch":"source-test","from":%d,"to":%d,"channel_ids":[7],"allow_customer_pricing":true}]`, at-100, at+100)
	r := gin.New()
	m.RegisterRoutes(r)
	f := tokenMeterWebFixture{m: m, r: r, at: at, root: m.signSession("local-test", roleRoot, now.Unix())}
	f.csrf = tokenMeterDigest(m.cfg.SessionSecret, "token-csrf", f.root)
	q := gin.H{"source_epoch": "source-test", "from": at - 1, "to": at + 1, "status": "candidate"}
	report := tokenWebJSON(t, f.request(t, "detection/query", f.root, "", q, 200))
	items := report["items"].([]any)
	if len(items) != 1 {
		t.Fatal("source candidate missing")
	}
	item := items[0].(map[string]any)
	head := item["request"].(map[string]any)
	if item["result"].(map[string]any)["formula_difference_quota"] != "599880" {
		t.Fatal("HTTP amount differs from original recorded operands")
	}
	if err := m.storeDB.Where("source_epoch=? AND log_id=?", "source-test", 80001).Delete(&TokenMeterObservation{}).Error; err != nil {
		t.Fatal(err)
	}
	search := gin.H{"source_epoch": "source-test", "from": at - 1, "to": at + 1, "request_id": "fixture-export-source"}
	matched := tokenWebJSON(t, f.request(t, "search", f.root, f.csrf, search, 200))
	if len(matched["items"].([]any)) != 1 {
		t.Fatal("retained candidate missing after observation expiry")
	}
	export := gin.H{"source_epoch": "source-test", "from": at - 1, "to": at + 1, "target_id": "provider.example", "include_customer_pricing": true, "request_id": "authorized-local-fixture", "selection": []gin.H{{"log_id": "80001", "revision": head["revision"], "decision_hash": head["decision_hash"]}}}
	receipt := tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, export, 200))
	w := f.request(t, "exports/"+receipt["id"].(string)+"/download", f.root, f.csrf, gin.H{}, 200)
	z, err := zip.NewReader(bytes.NewReader(w.Body.Bytes()), int64(w.Body.Len()))
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range z.File {
		if file.Name == "evidence.json" {
			rr, err := file.Open()
			if err != nil {
				t.Fatal(err)
			}
			defer rr.Close()
			var evidence []map[string]any
			if err := json.NewDecoder(rr).Decode(&evidence); err != nil {
				t.Fatal(err)
			}
			if len(evidence) != 1 || evidence[0]["computed"].(map[string]any)["recomputed_quota"] != "120" || evidence[0]["computed"].(map[string]any)["direct_difference_quota"] != "599880" {
				t.Fatal("export disagrees with source and report")
			}
			thresholds := tokenObj(evidence[0]["rule_thresholds"])
			if len(thresholds) != 3 || thresholds["min_input"] != "20000" || thresholds["input_multiple"] != "5" || thresholds["min_historical"] != "20" || evidence[0]["pricing_version"] != metering.PricingVersion {
				t.Fatal("supplier export did not preserve the effective thresholds and pricing version")
			}
		}
	}
	t.Log("source_rows=1 current_risks=1 actual_quota=600000 recomputed_quota=120 direct_delta=599880 supplier_packages=1 observation_expired=true")
	if dir := os.Getenv("TOKEN_METER_EVIDENCE"); dir != "" {
		if err := os.WriteFile(filepath.Join(dir, "supplier-export-fixture.zip"), w.Body.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		t.Logf("synthetic_package_sha256=%s bytes=%d", receipt["sha256"], w.Body.Len())
	}
}
