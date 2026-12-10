package monitor

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

type sharedMeterRead struct {
	Status int    `json:"http_status"`
	Hash   string `json:"business_projection_sha256"`
	Rows   int    `json:"rows"`
	Value  int64  `json:"count_or_quota"`
	Took   int64  `json:"elapsed_ms"`
}

func TestTokenMeterSharedHandlerParity(t *testing.T) {
	fixture := os.Getenv("TOKEN_METER_SHARED_FIXTURE")
	if fixture == "" {
		t.Skip("requires existing stopped offline Monitor snapshot")
	}
	dir := t.TempDir()
	main, facts := filepath.Join(dir, "nexus_monitor.db"), filepath.Join(dir, "usage-facts.db")
	for _, file := range []string{main, facts} {
		tokenMeterFixtureFile(t, filepath.Join(fixture, filepath.Base(file)), file)
	}
	backup := filepath.Join(dir, "recovery")
	if err := os.Mkdir(backup, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareCompressedMigrationSnapshot(t.Context(), main, facts, backup, main, facts); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{main, facts} {
		if err := VerifyStoreIntegrityForMaintenance(t.Context(), path); err != nil {
			t.Fatal(err)
		}
	}
	m, err := New(Settings{StorePath: main, UsageFactsStorePath: facts, StoreBackupDir: backup, LocalSnapshotOnly: true, AlertsDisabled: true, RetentionDays: 30})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	m.prodDB = newFakeProdDB(t)
	m.usageDayExpr = usageDayExprSQLite
	m.cfg.LocalSnapshotOnly = false
	// Offline New starts in disabled state. Only admit the local fixture
	// after its actual connection passed Ping. No supervisor is started.
	if err := m.prodDB.PingContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	m.setSourceState(sourceStateReady)
	if !m.sourceAccessAllowed() {
		t.Fatal("isolated source is not ready")
	}
	m.cfg.StabilityEnabled = true
	m.cfg.CloudWatchPreRouteEnabled = true
	m.cfg.CustomerHealthSourceEnabled = true
	m.cfg.CapacityEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "shared-test"
	m.cfg.NginxEvidenceHMACKeyID = "test"
	m.cfg.NginxEvidenceHMACKey = strings.Repeat("isolated-fixture-", 3)
	m.cfg.BackgroundSourceMinStartIntervalMS = 1
	var cursor CloudWatchPreRouteCursor
	if err = m.storeDB.First(&cursor).Error; err != nil {
		t.Fatal(err)
	}
	m.cloudWatchPreRouteFrom.Store(cursor.CoverageFromTs)
	m.cloudWatchPreRouteThrough.Store(cursor.ThroughTs)
	now := time.Date(2026, 12, 1, 12, 5, 0, 0, cstLocation)
	const uid = 1900321441
	g := CustomerGroup{Name: "token-parity-fixture"}
	if err = m.storeDB.Create(&g).Error; err != nil {
		t.Fatal(err)
	}
	if err = m.storeDB.Create(&TrackedUser{UserID: uid, GroupID: g.ID, Username: "fixture"}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err = m.prodDB.Exec("INSERT INTO users (id,username,email,quota,used_quota) VALUES (?,'fixture','',1000000,600000)", uid); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 111; i++ {
		kind, quota := 5, 0
		if i == 0 {
			kind, quota = 2, 600000
		}
		_, err = m.prodDB.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,quota,prompt_tokens,completion_tokens,`group`,request_id,other) VALUES(?,?,7,?,?,'model-a',?,100,10,'group-a',?,?)", i+1, uid, now.Unix()-120-int64(i), kind, quota, fmt.Sprintf("fixture-%d", i), tokenMeterPriceFixture)
		if err != nil {
			t.Fatal(err)
		}
	}
	gin.SetMode(gin.TestMode)
	r := gin.New()
	routes := []struct {
		name, path, query string
		handler           gin.HandlerFunc
		fields            []string
	}{
		{"logchain", "/logchain/requests", "from=2026-12-01&to=2026-12-01&anomaly=err_anom&limit=100", m.serveLogChainRequests, []string{"rows", "has_more", "actual_through_ts", "coverage_complete"}},
		{"alerts", "/alerts/rejections", "from=2026-12-01&to=2026-12-01&limit=100", m.getRejectAlertsHandler, []string{"rows", "row_total", "total", "statistics_complete", "actual_through_ts", "has_more"}},
		{"models", "/model-statistics/report", "from=2026-11-30T16:00:00Z&to=2026-12-01T16:00:00Z", m.serveModelStatisticsReport, []string{"models", "group_count", "from_ts", "to_ts", "actual_through_ts"}},
		{"frt", "/model-statistics/frt", "from=2026-11-30T16:00:00Z&to=2026-12-01T16:00:00Z", m.serveModelFRTReport, []string{"channels", "from", "to", "actual_through_ts", "coverage"}},
		{"usage", "/usage/matrix", "from=2026-12-01&to=2026-12-01&refresh=1", m.serveUsageMatrix, []string{"matrix", "matrix_available", "range_partial", "data_stale"}},
		{"sla", "/stability/report", "from=2026-10-19&to=2026-10-19", m.serveStabilityReport, []string{"groups", "summary", "previous", "delta_pp", "rankings"}},
	}
	for _, route := range routes {
		r.GET(route.path, route.handler)
	}
	run := func() map[string]sharedMeterRead {
		results := make(map[string]sharedMeterRead)
		for _, route := range routes {
			w := httptest.NewRecorder()
			start := time.Now()
			r.ServeHTTP(w, httptest.NewRequest("GET", route.path+"?"+route.query, nil))
			ms := time.Since(start).Milliseconds()
			if w.Code != 200 {
				t.Fatalf("%s http=%d", route.name, w.Code)
			}
			var body map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			selected := make(map[string]any)
			for _, k := range route.fields {
				selected[k] = body[k]
			}
			count := func(k string) int { rows, _ := body[k].([]any); return len(rows) }
			get := func(obj map[string]any, k string) int64 { v, _ := obj[k].(float64); return int64(v) }
			var n int
			var value int64
			switch route.name {
			case "logchain":
				n = count("rows")
				if n != 100 || body["has_more"] != true {
					t.Fatalf("first page rows=%d more=%v", n, body["has_more"])
				}
			case "alerts":
				n = count("rows")
				value = get(body, "total")
			case "models":
				n = count("models")
				for _, row := range body["models"].([]any) {
					value += get(row.(map[string]any), "requests")
				}
			case "frt":
				n = count("channels")
				if n > 0 {
					for _, row := range body["channels"].([]any) {
						metrics := row.(map[string]any)["frt"].(map[string]any)
						value += get(metrics, "observed")
					}
				}
			case "sla":
				n = count("groups")
				summary, _ := body["summary"].(map[string]any)
				value = get(summary, "requests")
			case "usage":
				matrix, _ := body["matrix"].(map[string]any)
				cells, _ := matrix["cells"].([]any)
				n = len(cells)
				for _, c := range cells {
					value += get(c.(map[string]any), "consume_quota")
				}
				if body["matrix_available"] != true || value != 600000 {
					t.Fatalf("usage rows=%d quota=%d available=%v", n, value, body["matrix_available"])
				}
			}
			if n < 1 {
				t.Fatalf("%s business projection empty (value=%d)", route.name, value)
			}
			payload, err := json.Marshal(selected)
			if err != nil {
				t.Fatal(err)
			}
			results[route.name] = sharedMeterRead{w.Code, fmt.Sprintf("%x", sha256.Sum256(payload)), n, value, ms}
			t.Logf("%s http=200 rows=%d aggregate=%d elapsed_ms=%d", route.name, n, value, ms)
		}
		return results
	}
	before := run()
	m.cfg.TokenMeterEnabled = true
	m.runTokenMeterSourceRound(t.Context(), now)
	if _, err := m.assessTokenMeter(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	findings := tokenMeterTestFacts(t, m)
	if len(findings) != 1 || findings[0].FormulaDelta == nil {
		var state TokenMeterState
		if err := m.storeDB.Where("task='live'").Take(&state).Error; err == nil {
			t.Logf("scan status=%s last_success=%d", state.Error, state.LastSuccess)
		}
		t.Fatalf("background findings=%d", len(findings))
	}
	after := run()
	for k, a := range before {
		if a.Hash != after[k].Hash {
			t.Fatalf("%s business fields changed", k)
		}
	}
	joint := exerciseTokenAndCustomerSources(t, m, uid, func() {
		for k, a := range run() {
			if before[k].Hash != a.Hash {
				t.Fatalf("shared readers changed fixed-window %s", k)
			}
		}
	})
	evidence := map[string]any{"before": before, "after": after, "token_current_findings": len(findings), "formula_delta_quota": *findings[0].FormulaDelta, "period_cst": "2026-12-01; SLA 2026-10-19", "inputs": "stopped main and usage-facts offline copies; synthesized new-api logs (110 error, 1 consumption) and one tracked user for LogChain/Usage; no network; timing is one local request per state"}
	evidence["concurrent_collection"] = joint
	if dest := os.Getenv("TOKEN_METER_EVIDENCE"); dest != "" {
		payload, err := json.MarshalIndent(evidence, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dest, "shared-handler-parity.json"), payload, 0600); err != nil {
			t.Fatal(err)
		}
	}
}

// Use a new synthetic source day so advancing the real collectors cannot
// change the historical report projections used for the parity comparison.
func exerciseTokenAndCustomerSources(t *testing.T, m *Monitor, uid int, verifyPages func()) map[string]any {
	t.Helper()
	var path string
	if err := m.prodDB.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path); err != nil {
		t.Fatal(err)
	}
	driverName := fmt.Sprintf("joint-source-%d", usageCountingDriverID.Add(1))
	sql.Register(driverName, modelFRTSQLDriver{m.prodDB.Driver()})
	db, err := sql.Open(driverName, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	prev := m.prodDB
	m.prodDB = db
	defer func() { m.prodDB = prev }()
	m.cfg.UsageFactsHistorySourceEpoch = "shared-test-joint"
	// The production sampler certifies minutes closed at the wall clock
	// when its query starts. Use a day whose first 15-minute bucket has
	// closed, including when the test runs just after Beijing midnight.
	const testOffset = 17 * time.Minute
	day := customerHealthDayStart(time.Now().Add(-testOffset).Unix())
	now := time.Unix(day, 0).Add(testOffset).In(cstLocation)
	end := day + 900
	customerMoneyTestMember(t, m, "isolated-joint", int64(uid))
	if _, err := db.Exec("INSERT INTO logs(id,user_id,channel_id,created_at,type,model_name,quota,prompt_tokens,completion_tokens,`group`,request_id,other) VALUES(1001,?,7,?,2,'model-a',501000,100,10,'group-a','shared-test',?)", uid, end-80, tokenMeterPriceFixture); err != nil {
		t.Fatal(err)
	}
	if err := m.saveCustomerHealthSourceCursor(day, day); err != nil {
		t.Fatal(err)
	}
	readEnd := func() int64 {
		v, err := m.modelStatisticsAvailableEnd(t.Context(), end, false)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	before := readEnd()
	leave, err := m.acquireBackgroundSourceLow(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		name       string
		err        error
		moneyRetry bool
	}
	done := make(chan result, 4)
	go func() {
		_, e := m.scanTokenMeterPage(t.Context(), "live", now, 500)
		if e == nil {
			_, e = m.assessTokenMeter(t.Context(), now)
		}
		done <- result{name: "token scan and assessment", err: e}
	}()
	go func() { done <- result{name: "balances", err: m.runCustomerHealthBalanceTurn(t.Context(), now)} }()
	go func() {
		published, e := m.runCustomerHealthMoneyTurn(t.Context(), now)
		done <- result{name: "money backfill", err: e, moneyRetry: !published}
	}()
	go func() {
		_, e := m.sampleCustomerHealthRangeLow(t.Context(), day, end)
		if e == nil {
			e = m.saveCustomerHealthSourceReadCursor(day, end, end)
		}
		done <- result{name: "model and FRT minute publication", err: e}
	}()
	peak := 0
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); {
		m.backgroundSourceScheduleMu.Lock()
		peak = max(peak, len(m.sourceAdmissionWaiters))
		m.backgroundSourceScheduleMu.Unlock()
		if peak == 4 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	// A fifth reader that cannot acquire the occupied gate must time out
	// without starting its callback or displacing an already queued worker.
	called := false
	_, waitErr := m.withBackgroundSourceLowRead(t.Context(), 10*time.Millisecond, time.Second, func(context.Context) error { called = true; return nil })
	leave()
	duringRows, duringMS := sharedCustomerFirstPage(t, m, uid, false)
	verifyPages()
	var moneyRetry bool
	for range 4 {
		r := <-done
		if r.err != nil {
			t.Errorf("%s: %v", r.name, r.err)
		}
		moneyRetry = moneyRetry || r.moneyRetry
	}
	if t.Failed() {
		t.FailNow()
	}
	if peak != 4 || waitErr == nil || called {
		t.Fatalf("queue=%d wait_error=%v callback=%v", peak, waitErr, called)
	}
	// A sampler commit can invalidate the in-flight source read. Check the
	// certified minute, then exercise the next regular five-second money turn.
	if moneyRetry {
		covered, e := customerMoneyMinutesCovered(m.storeDB, day, end)
		if e != nil || !covered {
			t.Fatal("money turn yielded without a completed minute replay", e)
		}
		published, e := m.runCustomerHealthMoneyTurn(t.Context(), now.Add(5*time.Second))
		if e != nil || !published {
			t.Fatal("money collector did not publish on the next turn", e)
		}
	}
	after := readEnd()
	var obs TokenMeterObservation
	var balance CustomerHealthBalance
	var bucket CustomerHealthMoneyBucket
	if err := m.storeDB.Where("source_epoch=? AND log_id=1001", m.cfg.UsageFactsHistorySourceEpoch).Take(&obs).Error; err != nil || obs.CheckedAt == 0 {
		t.Fatal("assessment", err)
	}
	var versions []TokenMeterFinding
	if err := m.storeDB.Where("source_epoch=? AND log_id=1001", obs.SourceEpoch).Find(&versions).Error; err != nil || len(versions) != 1 || !versions[0].Current || versions[0].FormulaDelta == nil || *versions[0].FormulaDelta != 500880 {
		t.Fatal("expected one current formula difference", len(versions), err)
	}
	if err := m.storeDB.Where("user_id=?", uid).Take(&balance).Error; err != nil || balance.Quota == nil || *balance.Quota != 1000000 {
		t.Fatal("quota", err)
	}
	if err := m.storeDB.Where("user_id=? AND bucket_ts=?", uid, day).Take(&bucket).Error; err != nil || bucket.SpendQuota != 501000 {
		t.Fatal("money", err)
	}
	if before != day || after != end {
		t.Fatalf("routed watermarks %d -> %d, want %d -> %d", before, after, day, end)
	}
	afterRows, afterMS := sharedCustomerFirstPage(t, m, uid, true)
	if duringRows != afterRows {
		t.Fatal("customer membership changed during collection")
	}
	_, queryErr := m.withBackgroundSourceLowRead(t.Context(), time.Second, time.Second, func(ctx context.Context) error {
		return db.QueryRowContext(ctx, "SELECT unknown_fixture_column").Scan(new(int))
	})
	reused, err := m.acquireBackgroundSourceLow(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	reused()
	m.backgroundSourceScheduleMu.Lock()
	free := !m.backgroundSourceActive && len(m.sourceAdmissionWaiters) == 0
	m.backgroundSourceScheduleMu.Unlock()
	if queryErr == nil || !free || db.Stats().InUse != 0 {
		t.Fatal("failed source read did not return its permits")
	}
	return map[string]any{"queued_workers": peak, "source_wait_timeout": true, "failed_read_released": true, "idle_connections_in_use": 0, "routed_from": before, "routed_through": after, "token_checked": true, "money_used_next_turn": moneyRetry, "net_quota": bucket.SpendQuota - bucket.RefundQuota, "balance_quota": *balance.Quota, "customer_first_page_companies": afterRows, "customer_during_ms": duringMS, "customer_after_ms": afterMS}
}

func sharedCustomerFirstPage(t *testing.T, m *Monitor, uid int, expectBalance bool) (int, int64) {
	t.Helper()
	r := gin.New()
	r.GET("/customer-health/report", m.serveCustomerHealthReport)
	w := httptest.NewRecorder()
	start := time.Now()
	r.ServeHTTP(w, httptest.NewRequest("GET", "/customer-health/report", nil))
	ms := time.Since(start).Milliseconds()
	var report CustomerHealthReport
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &report) != nil {
		t.Fatalf("customer first page http=%d", w.Code)
	}
	for _, company := range report.Rows {
		if company.Company != "isolated-joint" {
			continue
		}
		if len(company.SpendPattern.Days) != 14 || len(company.Members) != 1 || company.Members[0].UserID != int64(uid) {
			t.Fatal("customer first page missing facts or member")
		}
		b := company.Members[0].Balance
		if expectBalance && (b.USD == nil || *b.USD != 2 || b.CapturedAt <= 0) {
			t.Fatal("verified balance missing")
		}
		return len(report.Rows), ms
	}
	t.Fatal("synthetic maintenance company missing")
	return 0, 0
}

func TestTokenMeterConcurrentCustomerPublication(t *testing.T) {
	m := newTestMonitor(t)
	m.prodDB = newFakeProdDB(t)
	m.setSourceState(sourceStateReady)
	m.cfg.CustomerHealthSourceEnabled = true
	m.cfg.TokenMeterEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "shared-test-joint"
	m.cfg.NginxEvidenceHMACKeyID = "test"
	m.cfg.NginxEvidenceHMACKey = strings.Repeat("isolated-fixture-", 3)
	m.cfg.BackgroundSourceMinStartIntervalMS = 1
	const member = 17
	if _, err := m.prodDB.Exec("INSERT INTO users (id,username,quota) VALUES (?,'joint-member',1000000)", member); err != nil {
		t.Fatal(err)
	}
	evidence := exerciseTokenAndCustomerSources(t, m, member, func() {})
	t.Logf("concurrent isolated readers: %v", evidence)
}
