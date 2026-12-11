package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// financeLaneSource carries the columns both finance lanes read. Data is
// fictional and stays inside the test's temporary directory.
func financeLaneSource(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", t.TempDir()+"/finance-lane-source.db")
	if err != nil {
		t.Fatal(err)
	}
	return financeLaneSchema(t, db)
}

func financeLaneSchema(t *testing.T, db *sql.DB) *sql.DB {
	t.Helper()
	if _, err := db.Exec(`CREATE TABLE logs(
		id INTEGER PRIMARY KEY,user_id INTEGER,created_at INTEGER,type INTEGER,quota INTEGER,
		channel_id INTEGER DEFAULT 0,prompt_tokens INTEGER DEFAULT 0,completion_tokens INTEGER DEFAULT 0,
		token_id INTEGER,token_name TEXT,request_id TEXT,content TEXT,other TEXT,"group" TEXT DEFAULT '');
		CREATE TABLE users(id INTEGER PRIMARY KEY,created_at INTEGER);`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// newFinanceLaneMonitor starts one day before now so the internal lane has a
// single bounded batch of closed hours to publish.
func newFinanceLaneMonitor(t *testing.T, giftEnabled bool) (*Monitor, int64) {
	t.Helper()
	return newFinanceLaneMonitorFrom(t, giftEnabled, financeLaneSource(t))
}

func newFinanceLaneMonitorFrom(t *testing.T, giftEnabled bool, source *sql.DB) (*Monitor, int64) {
	t.Helper()
	m := newStabilityTestMonitor(t)
	m.prodDB = source
	m.cfg.FinanceEnabled = false
	m.cfg.FinanceFactsSyncEnabled = true
	m.cfg.FinanceGiftFactsSyncEnabled = giftEnabled
	m.cfg.UsageFactsEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "source-v1"
	m.cfg.UsageFactsQueryTimeoutSec = 20
	m.cfg.BackgroundSourceMinStartIntervalMS = -1
	m.cfg.FinanceStartDate = time.Now().In(usageCST).AddDate(0, 0, -1).Format("2006-01-02")
	start, err := financeStartHour(m.cfg.FinanceStartDate)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&FinanceInternalAccount{UserID: 41, Username: "internal-fixture", CreatedAt: start, UpdatedAt: start}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := m.prodDB.Exec(`INSERT INTO logs(id,user_id,created_at,type,quota,channel_id,prompt_tokens,completion_tokens,token_id,token_name,request_id,content,other)
		VALUES(1,41,?,2,500000,5,10,5,1,'fixture','req-fixture','',''),
		      (2,404,?,3,0,0,0,0,0,'','','管理员增加用户额度 ＄100.000000 额度','')`, start+20, start+30); err != nil {
		t.Fatal(err)
	}
	return m, start
}

func financeGiftStateRows(t *testing.T, m *Monitor) int64 {
	t.Helper()
	var n int64
	if err := m.usageFactsStore().Model(&FinanceFactSyncState{}).Count(&n).Error; err != nil {
		t.Fatal(err)
	}
	return n
}

func TestFinanceGiftLaneDisabledKeepsInternalLaneAndSharedBackoffClean(t *testing.T) {
	m, start := newFinanceLaneMonitor(t, false)
	progressed, err := m.syncNextFinanceFactHour(context.Background())
	if err != nil || progressed {
		t.Fatalf("disabled gift lane ran: progressed=%v err=%v", progressed, err)
	}
	if n := financeGiftStateRows(t, m); n != 0 {
		t.Fatalf("disabled gift lane touched its cursor: rows=%d", n)
	}
	progressed, err = m.syncNextFinanceInternalAccountBatch(context.Background())
	if err != nil || !progressed {
		t.Fatalf("internal lane did not advance: progressed=%v err=%v", progressed, err)
	}
	status, err := m.financeInternalFactSyncStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if status.NextHour <= start || status.FailureStreak != 0 || status.Status == "error" {
		t.Fatalf("internal lane status=%+v", status)
	}
	var facts int64
	if err := m.usageFactsStore().Model(&FinanceInternalAccountHourFact{}).Where("user_id=?", 41).Count(&facts).Error; err != nil || facts != 1 {
		t.Fatalf("internal facts=%d err=%v", facts, err)
	}
	if streak := m.usageFactsSourceFailureStreak.Load(); streak != 0 || m.usageFactSourceBackoffActive(time.Now()) {
		t.Fatalf("shared facts source backoff armed: streak=%d", streak)
	}
	m.cfg.UsageFactsReadEnabled = false
	m.usageFactsLoopHeartbeat.Store(time.Now().Unix())
	response, _ := m.readyStatus(time.Now())
	if slices.Contains(response.DegradedReasons, "facts_source_backoff") {
		t.Fatalf("ready reported gift-induced backoff: %v", response.DegradedReasons)
	}
	if _, err := m.RunFinanceFactBackfill(context.Background(), 1); err == nil {
		t.Fatal("gift backfill command ran with gift lane disabled")
	}
}

func TestFinanceGiftLaneFailureStaysLaneLocal(t *testing.T) {
	m, start := newFinanceLaneMonitor(t, true)
	// User 404 is referenced by a recognized adjustment but does not exist, so
	// gift classification fails closed inside the source snapshot.
	progressed, err := m.syncNextFinanceFactHour(context.Background())
	if err == nil || progressed {
		t.Fatalf("broken gift hour advanced: progressed=%v err=%v", progressed, err)
	}
	var state FinanceFactSyncState
	if err := m.usageFactsStore().First(&state, financeFactSyncStateID).Error; err != nil {
		t.Fatal(err)
	}
	if state.NextHourTs != start || state.FailureStreak != 1 || state.Status != "error" {
		t.Fatalf("gift state=%+v", state)
	}
	if streak := m.usageFactsSourceFailureStreak.Load(); streak != 0 || m.usageFactSourceBackoffActive(time.Now()) {
		t.Fatalf("gift failure armed shared backoff: streak=%d", streak)
	}
	// The lane-local retry delay prevents an immediate repeat of the heavy read.
	progressed, err = m.syncNextFinanceFactHour(context.Background())
	if err != nil || progressed {
		t.Fatalf("gift retry ignored lane delay: progressed=%v err=%v", progressed, err)
	}
	if err := m.usageFactsStore().First(&state, financeFactSyncStateID).Error; err != nil || state.FailureStreak != 1 {
		t.Fatalf("delayed retry changed state: %+v err=%v", state, err)
	}
	if progressed, err := m.syncNextFinanceInternalAccountBatch(context.Background()); err != nil || !progressed {
		t.Fatalf("internal lane blocked by gift failure: progressed=%v err=%v", progressed, err)
	}
	if m.syncNextFinanceGiftHourIsolated(context.Background()) {
		t.Fatal("delayed gift lane reported progress")
	}
}

func TestFinanceGiftSourceQueryRowCapDoesNotArmSharedBackoff(t *testing.T) {
	m := newStabilityTestMonitor(t)
	m.cfg.UsageFactsQueryTimeoutSec = 20
	rowCap := fmt.Errorf("gift boundary hour exceeds %d rows", financeGiftBoundaryMaxRows)
	if err := m.withFinanceGiftSourceQuery(context.Background(), func(context.Context) error { return rowCap }); !errors.Is(err, rowCap) {
		t.Fatalf("row cap error not returned: %v", err)
	}
	if streak := m.usageFactsSourceFailureStreak.Load(); streak != 0 || m.usageFactSourceBackoffActive(time.Now()) {
		t.Fatalf("row cap armed shared backoff: streak=%d", streak)
	}
	// Usage/internal lanes keep the original shared-backoff semantics.
	if err := m.withUsageFactSourceQuery(context.Background(), func(context.Context) error { return rowCap }); err == nil {
		t.Fatal("shared query swallowed error")
	}
	if m.usageFactsSourceFailureStreak.Load() != 1 || !m.usageFactSourceBackoffActive(time.Now()) {
		t.Fatal("shared facts query no longer arms backoff")
	}
	// An already-active shared backoff is still honored by the gift lane.
	called := false
	if err := m.withFinanceGiftSourceQuery(context.Background(), func(context.Context) error { called = true; return nil }); !errors.Is(err, errUsageFactSourceBusy) || called {
		t.Fatalf("gift lane ignored active shared backoff: err=%v called=%v", err, called)
	}
}

func TestFinanceGiftLaneRetryDelayIsBounded(t *testing.T) {
	cases := map[int64]time.Duration{0: 0, 1: 5 * time.Minute, 2: 10 * time.Minute, 5: 60 * time.Minute, 50: 60 * time.Minute}
	for streak, want := range cases {
		if got := financeGiftLaneRetryDelay(streak); got != want {
			t.Fatalf("streak %d delay=%v want %v", streak, got, want)
		}
	}
}

func TestFinanceSettingsAcceptPausedReportWithInternalSync(t *testing.T) {
	paused := Settings{FinanceFactsSyncEnabled: true, FinanceFactsReadIsolationEnabled: true, FinanceStartDate: "2026-05-01",
		UsageFactsEnabled: true, UsageFactsHistorySourceMode: "complete", UsageFactsHistorySourceEpoch: "finance-source-v1"}
	if err := validateFinanceSettings(paused); err != nil {
		t.Fatalf("paused finance with internal sync rejected: %v", err)
	}
	withGift := paused
	withGift.FinanceGiftFactsSyncEnabled = true
	if err := validateFinanceSettings(withGift); err != nil {
		t.Fatalf("gift lane with facts sync rejected: %v", err)
	}
	invalid := []Settings{
		{FinanceGiftFactsSyncEnabled: true, FinanceStartDate: "2026-05-01"},
		{FinanceFactsReadIsolationEnabled: true, FinanceStartDate: "2026-05-01"},
		func() Settings { s := paused; s.FinanceFastSnapshotEnabled = true; return s }(),
		func() Settings {
			s := paused
			s.FinanceCURArtifactEnabled = true
			s.FinanceCURArtifactPath = "/data/cur.json"
			return s
		}(),
	}
	for index, cfg := range invalid {
		if err := validateFinanceSettings(cfg); err == nil {
			t.Fatalf("invalid paused settings[%d] accepted", index)
		}
	}
}

func TestFinanceFactSyncStatusReportsDisabledGiftLaneWithoutStaleError(t *testing.T) {
	m := newStabilityTestMonitor(t)
	m.cfg.FinanceFactsSyncEnabled = true
	m.cfg.FinanceGiftFactsSyncEnabled = false
	m.cfg.FinanceStartDate = "2026-09-01"
	m.cfg.UsageFactsHistorySourceEpoch = "source-v1"
	start, err := financeStartHour(m.cfg.FinanceStartDate)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.usageFactsStore().Create(&FinanceFactSyncState{ID: financeFactSyncStateID, SourceEpoch: "source-v1", StartHourTs: start,
		NextHourTs: start + 3600, Status: "error", FailureStreak: 9, LastError: "gift boundary hour exceeds 50000 rows"}).Error; err != nil {
		t.Fatal(err)
	}
	status, err := m.financeFactSyncStatus(context.Background(), time.Unix(start+48*3600, 0))
	if err != nil {
		t.Fatal(err)
	}
	if status.Enabled || !status.FactsSyncEnabled || status.Status != "disabled" || status.FailureStreak != 0 || status.LastError != "" {
		t.Fatalf("status=%+v", status)
	}
	m.cfg.FinanceGiftFactsSyncEnabled = true
	status, err = m.financeFactSyncStatus(context.Background(), time.Unix(start+48*3600, 0))
	if err != nil {
		t.Fatal(err)
	}
	if !status.Enabled || status.Status != "error" || status.FailureStreak != 9 {
		t.Fatalf("enabled gift lane hid its failure: %+v", status)
	}
}

func TestFinanceRetentionStillProtectedWhenOnlyFactsSyncRuns(t *testing.T) {
	m := newFinanceReportTestMonitor(t, "retention.example")
	m.cfg.FinanceEnabled = false
	m.cfg.FinanceFactsSyncEnabled = true
	m.cfg.FinanceGiftFactsSyncEnabled = false
	const cutoff = int64(1800000000)
	got, err := m.financeProtectedAggregateCutoff(cutoff)
	if err != nil || got >= cutoff {
		t.Fatalf("paused finance lost retention protection: %d %v", got, err)
	}
}

func TestServeMeExposesFinanceReportFeature(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, enabled := range []bool{false, true} {
		m := &Monitor{cfg: Settings{FinanceEnabled: enabled}}
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, "/me", nil)
		c.Set("uname", "fixture-admin")
		c.Set("urole", roleAdmin)
		m.serveMe(c)
		var body struct {
			Name     string          `json:"name"`
			IsRoot   bool            `json:"is_root"`
			Features map[string]bool `json:"features"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body.Name != "fixture-admin" || body.IsRoot || body.Features["finance_report"] != enabled {
			t.Fatalf("me=%s", w.Body.String())
		}
	}
}
