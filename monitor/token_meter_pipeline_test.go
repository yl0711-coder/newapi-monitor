package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/metering"
)

const tokenMeterSourceFixture = "CREATE TABLE logs (id INTEGER PRIMARY KEY, created_at INTEGER NOT NULL, type INTEGER NOT NULL, user_id INTEGER,channel_id INTEGER,model_name TEXT,`group` TEXT,prompt_tokens INTEGER,completion_tokens INTEGER,quota INTEGER,is_stream INTEGER,request_id TEXT,other TEXT); CREATE INDEX logs_type_time_id ON logs(type,created_at,id)"
const tokenMeterPriceFixture = `{"usage_semantic":"anthropic","billing_source":"wallet","billing_mode":"ratio","model_price":-1,"group_ratio":1,"model_ratio":1,"completion_ratio":2,"quota_per_unit":500000,"cache_tokens":0,"cache_creation_tokens":0,"request_path":"/v1/messages","is_model_mapped":true,"upstream_model_name":"text-model","config_version":"v1","private_field":"fixture-must-never-be-stored"}`

func TestTokenMeterTransportProjection(t *testing.T) {
	raw := cwNginxTransport(cloudWatchEvidenceInput{Message: `{"content_length":"9007199254740993","content_encoding":"gzip","cookie":"fixture-private"}`})
	projected := cwNginxTransport(cloudWatchEvidenceInput{Fields: map[string]string{"content_length": "9007199254740993", "content_encoding": "gzip"}})
	legacy := cwNginxTransport(cloudWatchEvidenceInput{Message: "{}"})
	if raw.ContentLength == nil || *raw.ContentLength != 9007199254740993 || tokenMeterProjectionJSON(raw) != tokenMeterProjectionJSON(projected) || !raw.Valid() || legacy.ContentLength != nil || legacy.ContentLengthState != "missing" {
		t.Fatal("transport size or legacy field state changed")
	}
	other := cwNginxTransport(cloudWatchEvidenceInput{Fields: map[string]string{"content_length": "0", "content_encoding": "identity"}})
	conflict := raw.Merge(other)
	if conflict.ContentLengthState != "conflict" || conflict.ContentLength != nil || conflict.ContentEncoding != "conflict" || strings.Contains(tokenMeterProjectionJSON(raw), "fixture-private") {
		t.Fatal("conflicting transport evidence was silently selected")
	}
}

func tokenMeterTestMonitor(t *testing.T) *Monitor {
	t.Helper()
	m := newTestMonitor(t)
	db, err := sql.Open("sqlite", t.TempDir()+"/isolated-newapi-source.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(tokenMeterSourceFixture); err != nil {
		t.Fatal(err)
	}
	m.prodDB = db
	m.cfg.UsageFactsHistorySourceEpoch = "source-test"
	m.cfg.TokenMeterEnabled = true
	m.cfg.NginxEvidenceHMACKeyID = "test-key-v1"
	m.cfg.NginxEvidenceHMACKey = strings.Repeat("local-fixture-", 3)
	m.cfg.BackgroundSourceMinStartIntervalMS = 1
	return m
}
func tokenMeterAddTestLog(t *testing.T, m *Monitor, id, at, channel, prompt, quota int64, request string) {
	t.Helper()
	_, err := m.prodDB.Exec("INSERT INTO logs VALUES(?,?,2,42,?,'model-a','group-a',?,10,?,0,?,?)", id, at, channel, prompt, quota, request, tokenMeterPriceFixture)
	if err != nil {
		t.Fatal(err)
	}
}
func tokenMeterTestFacts(t *testing.T, m *Monitor) []TokenMeterFinding {
	t.Helper()
	var fs []TokenMeterFinding
	if err := m.storeDB.Where("current=1 AND risk=1").Order("log_id").Find(&fs).Error; err != nil {
		t.Fatal(err)
	}
	return fs
}
func TestTokenMeterNoPageNeeded(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now()
	at := now.Unix()/60*60 - 120
	for _, id := range []int64{80001, 80002} {
		tokenMeterAddTestLog(t, m, id, at, 7, 100, 600000, fmt.Sprint("synthetic-request-", id))
	}
	// A historical recorded boundary suffices for attribution. A directory-only
	// channel and a record whose owner-change hour was unobserved stay unknown.
	if err := m.storeDB.Create(&FinanceChannelDomainPeriod{ChannelID: 7, FromHourTs: at/3600*3600 - 3600, Domain: "provider.example"}).Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	m.cfg.LogChainOnlySource = false
	m.cfg.sourceWorkerStart = func(context.Context, *Monitor) {}
	epoch, stop, workers := newSourceEpoch(ctx)
	m.startSourceEpoch(epoch, workers)
	m.startTokenMeterLocal(ctx)
	defer func() { cancel(); stop(); workers.SealAndWait(5 * time.Second); m.stopTokenMeterLocal() }()
	deadline := time.Now().Add(25 * time.Second)
	var findings []TokenMeterFinding
	var notices int64
	for time.Now().Before(deadline) {
		findings = tokenMeterTestFacts(t, m)
		if err := m.storeDB.Model(&TokenMeterNotice{}).Count(&notices).Error; err != nil {
			t.Fatal(err)
		}
		if len(findings) == 2 && notices > 0 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if len(findings) != 2 || notices == 0 {
		t.Fatalf("unattended pipeline findings=%d notices=%d delivery diagnostic=%v", len(findings), notices, m.runTokenMeterDelivery(t.Context(), time.Now()))
	}
	var actual, difference int64
	for _, f := range findings {
		if f.FormulaDelta == nil || *f.FormulaDelta != 599880 || f.EvidenceGrade != "exact" || f.Supplier != "provider.example" || f.EstimateLow != nil || f.Revision != 1 {
			t.Fatalf("unexpected frozen finding id=%d revision=%d", f.LogID, f.Revision)
		}
		if strings.Contains(f.EvidenceJSON, "fixture-must-never-be-stored") || strings.Contains(f.EvidenceJSON, "synthetic-request-") {
			t.Fatal("unapproved source field escaped projection")
		}
		var e struct{ Usage metering.Snapshot }
		if err := json.Unmarshal([]byte(f.EvidenceJSON), &e); err != nil {
			t.Fatal(err)
		}
		q, why := metering.Quote(e.Usage, nil)
		if q == nil || *q != 120 {
			t.Fatalf("freeze cannot be replayed: %s", why)
		}
		actual += *f.ActualQuota
		difference += *f.FormulaDelta
	}
	var sums struct{ N, Actual, Difference int64 }
	if err := m.storeDB.Raw("SELECT count(*) n,sum(actual_quota) actual,sum(formula_delta) difference FROM token_meter_findings WHERE current=1 AND risk=1").Scan(&sums).Error; err != nil {
		t.Fatal(err)
	}
	if sums.N != 2 || sums.Actual != actual || sums.Difference != difference {
		t.Fatal("amount deduplication changed totals")
	}
	t.Logf("no_http_requests=true source_rows=2 findings=2 notices=%d actual_quota=%d formula_delta=%d detection_to_observation_ms=%d", notices, actual, difference, time.Since(now).Milliseconds())
}

func TestTokenMeterPageCursorAndTakeover(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now()
	at := now.Unix()/60*60 - 120
	ctx := t.Context()
	for i := int64(0); i < 3; i++ {
		tokenMeterAddTestLog(t, m, 9007199254740993+i, at, 7, 100, 120, "")
	}
	m.cfg.TokenMeterMaxObservations = 1
	if _, err := m.scanTokenMeterPage(ctx, "live", now, 2); err == nil {
		t.Fatal("capacity guard accepted oversized page")
	}
	var state TokenMeterState
	if err := m.storeDB.Where("task='live'").Take(&state).Error; err != nil || state.CursorID != 0 || state.Through >= at || state.Error != "capacity" {
		t.Fatal("failed page advanced cursor", err)
	}
	m.cfg.TokenMeterMaxObservations = 10
	more, err := m.scanTokenMeterPage(ctx, "live", now, 2)
	if err != nil || !more {
		t.Fatalf("first page has_more=%t err=%v", more, err)
	}
	if err := m.storeDB.Where("task='live'").Take(&state).Error; err != nil || state.CursorID != 9007199254740994 || state.Through >= at {
		t.Fatal("unstable cursor", err)
	}
	if more, err = m.scanTokenMeterPage(ctx, "live", now, 2); err != nil || more {
		t.Fatal("last page", err, more)
	}
	s, ok, err := m.claimTokenMeter(ctx, TokenMeterState{Task: "live", SourceEpoch: "source-test"})
	if err != nil || !ok {
		t.Fatal(err)
	}
	if _, ok, err := m.claimTokenMeter(ctx, TokenMeterState{Task: "live", SourceEpoch: "source-test"}); err != nil || ok {
		t.Fatal("two owners")
	}
	if err := m.storeDB.Model(&TokenMeterState{}).Where("task='live'").Update("lease_until", 1).Error; err != nil {
		t.Fatal(err)
	}
	s2, ok, err := m.claimTokenMeter(ctx, TokenMeterState{Task: "live", SourceEpoch: "source-test"})
	if err != nil || !ok || s2.LeaseGeneration == s.LeaseGeneration {
		t.Fatal("takeover", err)
	}
	if err := tokenMeterCommit(m.storeDB, s, map[string]any{"through": at - 3600}); err == nil {
		t.Fatal("stale worker committed")
	}
	m.releaseTokenMeter(ctx, s2, "")
	if _, err := m.prodDB.Exec("DROP TABLE logs"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.scanTokenMeterPage(ctx, "live", now.Add(time.Minute), 2); err == nil {
		t.Fatal("source failure was hidden")
	}
	if err := m.storeDB.Where("task='live'").Take(&state).Error; err != nil || state.Error != "source_execute" || state.LastFailureReason != state.Error || state.Through != now.Unix()/60*60 {
		t.Fatal("failed read advanced water mark", err)
	}
}
