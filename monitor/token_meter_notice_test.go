package monitor

import (
	"bufio"
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"net/textproto"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

func testTokenMeterFinding(t *testing.T, m *Monitor, ts, id int64, rule, grade, model string, quota int64) TokenMeterFinding {
	t.Helper()
	per := int64(100)
	o := TokenMeterObservation{SourceEpoch: "local-fixture", ChannelID: 10, Model: model}
	f := TokenMeterFinding{SourceEpoch: o.SourceEpoch, LogID: id, Revision: 1, Current: true, Risk: true, OccurredAt: ts, PublishedAt: ts, EventKey: tokenMeterEventKey(o), ChannelID: o.ChannelID, Model: model, UserID: 1,
		Subject: "wallet", Unit: "quota", QuotaPerUnit: &per, ActualQuota: &quota, RulesJSON: fmt.Sprintf(`[{"code":%q,"level":%q,"status":"hit"}]`, rule, grade), EvidenceJSON: `{"assessment":{"input_multiple":"11/2"}}`}
	if rule == "price_difference" {
		f.FormulaDelta = &quota
	}
	if err := m.storeDB.Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(&f).Error; err != nil {
			return err
		}
		return markTokenMeterEvent(tx, f)
	}); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestTokenMeterNotificationThresholdsPauseAndRetraction(t *testing.T) {
	m := newTestMonitor(t)
	ts := int64(1740000000)
	m.cfg.TokenMeterEnabled = true
	f := testTokenMeterFinding(t, m, ts, 1, "input_amplification", "inferred", "text-model", 100)
	stage := func() {
		t.Helper()
		if err := m.stageTokenMeterEvents(t.Context(), ts, false); err != nil {
			t.Fatal(err)
		}
	}
	get := func() []TokenMeterNotice {
		t.Helper()
		var n []TokenMeterNotice
		if err := m.storeDB.Order("id").Find(&n).Error; err != nil {
			t.Fatal(err)
		}
		return n
	}
	stage()
	if len(get()) != 0 {
		t.Fatal("one weak observation must not notify")
	}
	for i := int64(2); i <= 5; i++ {
		testTokenMeterFinding(t, m, ts, i, "input_amplification", "inferred", "text-model", 100)
	}
	stage()
	n := get()
	if len(n) != 1 || n[0].Severity != "SEV3" || n[0].Status != "paused" {
		t.Fatalf("weak cluster failed: %+v", n)
	}
	body, err := tokenMeterNoticeBody("https://monitor.example.invalid", TokenMeterEvent{EventKey: f.EventKey}, n[0])
	if err != nil || !strings.Contains(body, "5.000000 USD") || !strings.Contains(body, "推断线索 5") || !strings.Contains(body, "https://monitor.example.invalid/#") {
		t.Fatalf("frozen weak summary: %v", err)
	}
	for i := int64(6); i <= 8; i++ {
		testTokenMeterFinding(t, m, ts, i, "input_amplification", "correlated", "text-model", 10)
	}
	stage()
	var upgraded TokenMeterNotice
	if err := m.storeDB.Where("severity='SEV2' AND status='paused'").Take(&upgraded).Error; err != nil {
		t.Fatal(err)
	}
	if len(get()) != 2 {
		t.Fatal("escalation required a distinct notification")
	}
	if err := m.storeDB.Model(&TokenMeterFinding{}).Where("event_key=?", f.EventKey).Update("risk", false).Error; err != nil {
		t.Fatal(err)
	}
	if err := markTokenMeterEvent(m.storeDB, f); err != nil {
		t.Fatal(err)
	}
	stage()
	for _, row := range get() {
		if row.Status != "superseded" {
			t.Fatal("retracted evidence remains deliverable")
		}
	}
	for i := int64(9); i <= 11; i++ {
		testTokenMeterFinding(t, m, ts, i, "cache_structure", "correlated", "cache-model", 200)
	}
	stage()
	var cache TokenMeterNotice
	if err := m.storeDB.Where("kind='cache' AND status='paused'").Take(&cache).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.runTokenMeterDelivery(t.Context(), time.Unix(ts+7200, 0)); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.First(&cache, "id=?", cache.ID).Error; err != nil || cache.Status != "failed" || cache.Attempts != 0 {
		t.Fatal("old paused messages must expire without delivery")
	}
}

func TestTokenMeterNoticeExpiredSendingFence(t *testing.T) {
	m := newTestMonitor(t)
	ts := int64(1740000000)
	notice := TokenMeterNotice{ID: "smtp-test", Status: "sending", LeaseOwner: "earlier", LeaseUntil: ts, Attempts: 1, ExpiresAt: ts + 3600}
	if err := m.storeDB.Create(&notice).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := tokenMeterNoticeClaim(m.storeDB, ts+1, false); err != nil {
		t.Fatal(err)
	}
	if err := finishTokenMeterNotice(m.storeDB, notice, "sent", "", ts+2); err != nil {
		t.Fatal(err)
	}
	var got TokenMeterNotice
	if err := m.storeDB.First(&got, "id=?", notice.ID).Error; err != nil || got.Status != "uncertain" || got.SentAt != 0 || got.NextRetryAt <= ts {
		t.Fatal("a stale owner acknowledged external delivery", err)
	}
}

func TestTokenMeterNoticeEstimateMethods(t *testing.T) {
	m := newTestMonitor(t)
	ts := int64(1740000000)
	type sample struct {
		method           string
		scale, low, high int64
	}
	rows := []sample{
		{tokenContemporaryEstimate, 100, 9007199254740993, 9007199254740995},
		{tokenContemporaryEstimate, 100, 17, 19},
		{tokenHistoricalEstimate, 100, 3, 7},
		{tokenContemporaryEstimate, 200, 2, 4},
		{"", 100, 900, 1000},
	}
	var key string
	for i, r := range rows {
		f := testTokenMeterFinding(t, m, ts, int64(i+1), "price_difference", "exact", "text-model", 200)
		key = tokenMeterNoticeWindow(f).EventKey
		err := m.storeDB.Model(&f).Updates(map[string]any{"estimate_low": r.low, "estimate_high": r.high, "quota_per_unit": r.scale, "evidence_json": fmt.Sprintf(`{"assessment":{"loss_method":%q}}`, r.method)}).Error
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := m.stageTokenMeterEvents(t.Context(), ts, false); err != nil {
		t.Fatal(err)
	}
	var ev TokenMeterEvent
	var n TokenMeterNotice
	if err := m.storeDB.Where("event_key=?", key).Take(&ev).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Where("event_key=?", key).Take(&n).Error; err != nil {
		t.Fatal(err)
	}
	var s tokenMeterNoticeSummary
	if err := json.Unmarshal([]byte(ev.SummaryJSON), &s); err != nil {
		t.Fatal(err)
	}
	if s.EstimatedRows != 4 || s.UnknownEstimateMethods != 1 || len(s.Estimates) != 3 {
		t.Fatal("estimate methods or scales conflated", s)
	}
	body, err := tokenMeterNoticeBody("", ev, n)
	if err != nil || !strings.Contains(body, "9007199254741010 至 9007199254741014") || !strings.Contains(body, tokenHistoricalEstimate) || !strings.Contains(body, "有 1 条区间缺少已支持的冻结算法") {
		t.Fatal("inconsistent frozen estimate summary", err)
	}
	// An older outbox payload might contain only combined USD endpoints.
	n.PayloadJSON = `{"SummaryJSON":"{\"known_estimate_rows\":2,\"estimate_low_usd\":\"77777\",\"estimate_high_usd\":\"88888\"}"}`
	body, err = tokenMeterNoticeBody("", ev, n)
	if err != nil || strings.Contains(body, "77777") || !strings.Contains(body, "有 2 条区间缺少已支持的冻结算法") {
		t.Fatal("legacy mixed amount was presented as calculable", err)
	}
	t.Log("frozen_method_windows=3 calculable_rows=4 excluded_missing_method=1 old_unmethoded_message_rows=2 integer_exact_above_2p53=true")
}

func TestTokenMeterNoticeDailyBudgetAndPacing(t *testing.T) {
	m := newTestMonitor(t)
	ts := int64(1740000000)
	if err := m.storeDB.Create(&TokenMeterEvent{EventKey: "local-budget-test", Status: "active"}).Error; err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b"} {
		n := TokenMeterNotice{ID: id, EventKey: "local-budget-test", Status: "paused", ExpiresAt: ts + 3600, NextRetryAt: ts - 60}
		if err := m.storeDB.Create(&n).Error; err != nil {
			t.Fatal(err)
		}
	}
	var prior []AlertLog
	for range tokenMeterDailyAttempts {
		prior = append(prior, AlertLog{Kind: "token_meter_attempt", Ts: ts - 86400 + 60, Target: "local-budget-test"})
	}
	if err := m.storeDB.Create(&prior).Error; err != nil {
		t.Fatal(err)
	}
	claim := func(at int64) TokenMeterNotice {
		t.Helper()
		var n TokenMeterNotice
		err := m.storeDB.Transaction(func(tx *gorm.DB) error { var err error; n, err = tokenMeterNoticeClaim(tx, at, true); return err })
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := claim(ts); n.ID != "" {
		t.Fatal("exceeded rolling daily SMTP budget")
	}
	n := claim(ts + 60)
	if n.ID == "" || n.Attempts != 1 {
		t.Fatal("daily budget did not release a paused notification")
	}
	if err := finishTokenMeterNotice(m.storeDB, n, "sent", "", ts+60); err != nil {
		t.Fatal(err)
	}
	if n := claim(ts + 89); n.ID != "" {
		t.Fatal("paused backlog bypassed spacing")
	}
	if n := claim(ts + 90); n.ID == "" {
		t.Fatal("another notice could not resume after spacing")
	}
	t.Logf("rolling_day_attempts=%d resume_spacing_s=30", tokenMeterDailyAttempts)
}

func TestTokenMeterNoticeGrowthAndSourceRecovery(t *testing.T) {
	m := newTestMonitor(t)
	ts := int64(1740000000)
	m.cfg.TokenMeterEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "source-test"
	ctx := t.Context()
	stage := func() {
		t.Helper()
		if err := m.stageTokenMeterEvents(ctx, ts, false); err != nil {
			t.Fatal(err)
		}
	}
	count := func(where string, want int64) {
		t.Helper()
		var got int64
		if err := m.storeDB.Model(&TokenMeterNotice{}).Where(where).Count(&got).Error; err != nil || got != want {
			t.Fatalf("notice count=%d want=%d err=%v", got, want, err)
		}
	}
	for i := int64(1); i <= 5; i++ {
		testTokenMeterFinding(t, m, ts, i, "input_amplification", "inferred", "text-model", 100)
	}
	stage()
	if err := m.storeDB.Model(&TokenMeterNotice{}).Where("kind='input'").Updates(map[string]any{"status": "sent", "sent_at": ts}).Error; err != nil {
		t.Fatal(err)
	}
	for i := int64(6); i <= 9; i++ {
		testTokenMeterFinding(t, m, ts, i, "input_amplification", "inferred", "text-model", 100)
	}
	stage()
	count("kind='input'", 1)
	testTokenMeterFinding(t, m, ts, 10, "input_amplification", "inferred", "text-model", 100)
	stage()
	count("kind='input'", 2)
	row := TokenMeterState{Task: "live", SourceEpoch: m.cfg.UsageFactsHistorySourceEpoch, Error: "capacity", LastFailure: ts}
	if err := m.storeDB.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	for _, s := range []int64{0, 100, 200, 299, 300} {
		if err := m.stageTokenMeterGaps(ctx, ts+s, false); err != nil {
			t.Fatal(err)
		}
		if s < 300 {
			count("kind='telemetry_gap'", 0)
		} else {
			count("kind='telemetry_gap' AND status='paused'", 1)
		}
	}
	if err := m.storeDB.Model(&row).Updates(map[string]any{"error": "", "last_success": ts + 301, "through": ts}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.stageTokenMeterGaps(ctx, ts+301, false); err != nil {
		t.Fatal(err)
	}
	count("kind='telemetry_gap' AND status='superseded'", 1)
}

func TestTokenMeterNoticeStartupGraceAndSharedWait(t *testing.T) {
	m := newTestMonitor(t)
	ts := int64(1740000000)
	run := func(at int64) {
		t.Helper()
		if err := m.stageTokenMeterGaps(t.Context(), at, false); err != nil {
			t.Fatal(err)
		}
	}
	count := func(st string, want int64) {
		t.Helper()
		var got int64
		if err := m.storeDB.Model(&TokenMeterNotice{}).Where("kind='telemetry_gap' AND status=?", st).Count(&got).Error; err != nil || got != want {
			t.Fatalf("status=%s count=%d want=%d err=%v", st, got, want, err)
		}
	}
	for _, elapsed := range []int64{0, 100, 200, 299} {
		run(ts + elapsed)
		count("paused", 0)
	}
	run(ts + 300)
	count("paused", 1)
	var cfg TokenMeterEvent
	if err := m.storeDB.Where("event_key=?", tokenMeterNoticeID("telemetry_gap", "", "source_configuration")).Take(&cfg).Error; err != nil || !strings.Contains(cfg.SummaryJSON, "source_epoch_missing") {
		t.Fatal("missing epoch has no explicit evidence", err)
	}
	m.cfg.UsageFactsHistorySourceEpoch = "test-startup"
	for _, elapsed := range []int64{301, 401, 501, 600} {
		run(ts + elapsed)
		count("paused", 0)
	}
	count("superseded", 1)
	run(ts + 601)
	count("paused", 1)
	var start TokenMeterEvent
	if err := m.storeDB.Where("event_key=?", tokenMeterNoticeID("telemetry_gap", m.cfg.UsageFactsHistorySourceEpoch, "source_startup")).Take(&start).Error; err != nil || !strings.Contains(start.SummaryJSON, "source_not_started") {
		t.Fatal("empty source state has no explicit evidence", err)
	}
	row := TokenMeterState{Task: "live", SourceEpoch: m.cfg.UsageFactsHistorySourceEpoch, Error: "source_wait", Through: ts + 601, LastFailure: ts + 602}
	if err := m.storeDB.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	for _, elapsed := range []int64{602, 702, 802, 902} {
		run(ts + elapsed)
		count("paused", 0)
	}
	count("superseded", 2)
	t.Log("empty_epoch_and_unstarted_grace_s=300 shared_wait_without_lag_notified=false recovery_superseded=2")
}

// Spawn only the TLS client test with a temporary trust anchor. Production's
// verified TLS and SMTP sender are exercised without any system trust change.
func TestTokenMeterLocalSMTP(t *testing.T) {
	// The client trusts the fixture certificate through SSL_CERT_FILE, which
	// Go honours only on Linux (macOS and Windows use the system verifier).
	// CI runs this on Linux; elsewhere the first dial fails verification.
	if runtime.GOOS != "linux" {
		t.Skip("SSL_CERT_FILE trust injection is supported on Linux only")
	}
	certServer := httptest.NewTLSServer(nil)
	cert := certServer.TLS.Certificates[0]
	certServer.Close()
	dir := t.TempDir()
	caPath := filepath.Join(dir, "fixture-ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	type receipt struct {
		id  string
		err error
	}
	receipts := make(chan receipt, 3)
	go func() {
		for i := 0; i < 3; i++ {
			conn, err := listener.Accept()
			if err != nil {
				receipts <- receipt{"", err}
				return
			}
			id, err := simulateTokenMeterSMTP(conn, i)
			conn.Close()
			receipts <- receipt{id, err}
			if err != nil {
				return
			}
		}
	}()
	proc, done := context.WithTimeout(t.Context(), 60*time.Second)
	defer done()
	cmd := exec.CommandContext(proc, os.Args[0], "-test.run=^TestTokenMeterSMTPFixtureClient$", "-test.v")
	cmd.Env = append(os.Environ(), "SSL_CERT_FILE="+caPath, "TOKEN_METER_SMTP_FIXTURE_PORT="+strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("isolated SMTP client: %v: %s", err, output)
	}
	for _, line := range strings.Split(string(output), "\n") {
		if strings.Contains(line, "loopback_smtp_attempt=") {
			t.Log(strings.TrimSpace(line))
		}
	}
	ids := []string{}
	for range 3 {
		select {
		case receipt := <-receipts:
			if receipt.err != nil {
				t.Fatal(receipt.err)
			}
			if receipt.id != "" {
				ids = append(ids, receipt.id)
			}
		case <-proc.Done():
			t.Fatal(proc.Err())
		}
	}
	if len(ids) != 2 || ids[0] != ids[1] || !strings.Contains(ids[0], "token-meter-") {
		t.Fatal("uncertain retry changed SMTP Message-ID")
	}
}

func simulateTokenMeterSMTP(conn net.Conn, attempt int) (string, error) {
	if err := conn.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
		return "", err
	}
	r := bufio.NewReader(conn)
	if _, err := fmt.Fprint(conn, "220 localhost ESMTP\r\n"); err != nil {
		return "", err
	}
	id := ""
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return id, err
		}
		verb := strings.ToUpper(strings.Fields(line)[0])
		reply := "250 ok\r\n"
		switch verb {
		case "EHLO":
			reply = "250-localhost\r\n250 AUTH PLAIN\r\n"
		case "AUTH":
			reply = "235 authenticated\r\n"
		case "RCPT":
			if attempt == 0 {
				reply = "451 temporary\r\n"
			}
		case "DATA":
			if _, err := fmt.Fprint(conn, "354 end with a dot\r\n"); err != nil {
				return id, err
			}
			headers, err := textproto.NewReader(r).ReadMIMEHeader()
			if err != nil {
				return id, err
			}
			id = headers.Get("Message-ID")
			for {
				record, err := r.ReadString('\n')
				if err != nil {
					return id, err
				}
				if record == ".\r\n" {
					break
				}
			}
			if attempt == 1 {
				return id, nil
			} // relay received DATA but no final response
		case "QUIT":
			_, err := fmt.Fprint(conn, "221 closing\r\n")
			return id, err
		}
		if _, err := fmt.Fprint(conn, reply); err != nil {
			return id, err
		}
	}
}

func TestTokenMeterSMTPFixtureClient(t *testing.T) {
	raw := os.Getenv("TOKEN_METER_SMTP_FIXTURE_PORT")
	if raw == "" {
		t.Skip("used by the isolated loopback SMTP transport test")
	}
	port, err := strconv.Atoi(raw)
	if err != nil || port <= 0 || port > 65535 {
		t.Fatal("invalid fixture port")
	}
	// Use a real fixed two-store recovery point. Both startups run the normal
	// migration gate, including the restart after an ambiguous SMTP result.
	dir := t.TempDir()
	main, facts := filepath.Join(dir, "nexus_monitor.db"), filepath.Join(dir, "usage-facts.db")
	backup := filepath.Join(dir, "recovery")
	if err := os.Mkdir(backup, 0700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{main, facts} {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec("CREATE TABLE token_notice_fixture (id INTEGER PRIMARY KEY)")
		if err = errors.Join(err, db.Close()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := PrepareCompressedMigrationSnapshot(t.Context(), main, facts, backup, main, facts); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{main, facts} {
		if err := VerifyStoreIntegrityForMaintenance(t.Context(), path); err != nil {
			t.Fatal(err)
		}
	}
	m, err := New(Settings{StorePath: main, UsageFactsStorePath: facts, StoreBackupDir: backup, LocalSnapshotOnly: true, TokenMeterEnabled: true, TokenMeterEmailEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	cfg := defaultAlertConfig()
	cfg.Enabled = true
	cfg.SMTPSSL = true
	cfg.SMTPPort = port
	cfg.SMTPHost = "127.0.0.1"
	cfg.SMTPUser = "fixture@example.invalid"
	cfg.SMTPFrom = cfg.SMTPUser
	cfg.Recipients = "ops@example.invalid"
	if err = m.saveAlertConfig(cfg); err != nil {
		t.Fatal(err)
	}
	ts := int64(1740000000)
	testTokenMeterFinding(t, m, ts, 1, "price_difference", "exact", "text-model", 200)
	for i, want := range []string{"retry", "uncertain", "sent"} {
		if i == 2 {
			// A fresh Monitor must continue from the uncertain persisted attempt.
			old := m
			old.Close()
			m, err = New(old.cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
		}
		if err = m.runTokenMeterDelivery(t.Context(), time.Unix(ts, 0)); err != nil {
			t.Fatal(err)
		}
		var notice TokenMeterNotice
		if err = m.storeDB.Take(&notice).Error; err != nil || notice.Status != want || notice.Attempts != i+1 {
			t.Fatalf("attempt %d state=%s class=%s %v", i+1, notice.Status, notice.LastError, err)
		}
		if notice.Status != "sent" && notice.SentAt != 0 {
			t.Fatal("failure entered sent cooldown")
		}
		t.Logf("loopback_smtp_attempt=%d state=%s recovered_after_restart=%t", notice.Attempts, notice.Status, i == 2)
		ts = notice.NextRetryAt
	}
	var sent, tries int64
	err = errors.Join(m.storeDB.Model(&AlertLog{}).Where("kind='token_meter_sent'").Count(&sent).Error, m.storeDB.Model(&AlertLog{}).Where("kind='token_meter_attempt'").Count(&tries).Error)
	if err != nil || sent != 1 || tries != 3 {
		t.Fatal("missing durable SMTP audit")
	}
}
