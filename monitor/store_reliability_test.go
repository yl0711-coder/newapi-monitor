package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestPreflightStoreIntegrityAcceptsValidAndRejectsCorrupt(t *testing.T) {
	dir := t.TempDir()
	valid := filepath.Join(dir, "valid store.db")
	db, err := sql.Open("sqlite", valid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE facts(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO facts(value) VALUES ('ok')"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	checked, err := preflightStoreIntegrity(valid)
	if err != nil || !checked {
		t.Fatalf("valid store rejected: checked=%v err=%v", checked, err)
	}

	corrupt := filepath.Join(dir, "corrupt.db")
	if err := os.WriteFile(corrupt, []byte("not a sqlite database"), 0o600); err != nil {
		t.Fatal(err)
	}
	checked, err = preflightStoreIntegrity(corrupt)
	if err == nil || !checked {
		t.Fatalf("corrupt store must be rejected before migration: checked=%v err=%v", checked, err)
	}
}

func TestNewDerivesIndependentUsageFactsStorePath(t *testing.T) {
	dir := t.TempDir()
	m, err := New(Settings{
		StorePath:          filepath.Join(dir, "monitor.db"),
		LocalSnapshotOnly:  true,
		StoreBackupEnabled: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	want := filepath.Join(dir, "usage-facts.db")
	if m.cfg.UsageFactsStorePath != want || m.usageFactsDB == nil || m.usageFactsDB == m.storeDB {
		t.Fatalf("默认事实库路径/连接未隔离: got=%q want=%q", m.cfg.UsageFactsStorePath, want)
	}
}

func TestCreateStoreBackupIsReadableAndPreservesData(t *testing.T) {
	t.Run("BoundedRestore", checkBoundedStoreRestore)
	m := newTestMonitor(t)
	backupDir := filepath.Join(t.TempDir(), "verified backups")
	m.cfg.StoreBackupEnabled = true
	m.cfg.StoreBackupDir = backupDir
	m.cfg.StoreBackupRetention = 3
	if err := m.storeDB.Create(&TrackedUser{UserID: 99001, Username: "backup-check"}).Error; err != nil {
		t.Fatal(err)
	}

	backup, err := m.createStoreBackup(context.Background(), time.Date(2026, 8, 13, 9, 30, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(backup)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 || info.Size() == 0 {
		t.Fatalf("unexpected backup mode/size: mode=%o size=%d", info.Mode().Perm(), info.Size())
	}
	if m.storeBackupLastSuccess.Load() == 0 || m.storeBackupBytes.Load() != info.Size() {
		t.Fatalf("backup health state not updated: success=%d bytes=%d", m.storeBackupLastSuccess.Load(), m.storeBackupBytes.Load())
	}
	status := m.storeReliabilityStatus()
	if !status.BackupEnabled || !status.IntegrityOK || status.IntegrityCheckedAt == 0 ||
		status.LastBackupSuccessAt == 0 || status.LastBackupBytes != info.Size() ||
		status.BackupRetention != 3 {
		t.Fatalf("unexpected store reliability status: %+v", status)
	}

	backupDB, err := sql.Open("sqlite", sqliteReadOnlyDSN(backup))
	if err != nil {
		t.Fatal(err)
	}
	defer backupDB.Close()
	if err := sqliteQuickCheck(context.Background(), backupDB); err != nil {
		t.Fatalf("backup quick_check: %v", err)
	}
	var username string
	if err := backupDB.QueryRow("SELECT username FROM tracked_users WHERE user_id = 99001").Scan(&username); err != nil {
		t.Fatal(err)
	}
	if username != "backup-check" {
		t.Fatalf("backup data mismatch: %q", username)
	}
}

func TestRuntimeBackupSetUsesSourceV2MigrationPlanAfterSchemaEnable(t *testing.T) {
	dir := t.TempDir()
	m := &Monitor{cfg: Settings{
		StorePath: filepath.Join(dir, "main.db"), UsageFactsStorePath: filepath.Join(dir, "facts.db"),
		StoreBackupEnabled: true, StoreBackupDir: filepath.Join(dir, "backups"), StoreBackupRetention: 2,
		NginxSourceV2Enabled: true,
	}}
	if err := m.openStore(m.cfg.StorePath); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	manifestPath, err := m.createStoreBackupSet(context.Background(), time.Date(2026, 8, 31, 6, 0, 0, 0, time.UTC), true, true)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := verifyStoreBackupSetManifest(context.Background(), manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.MigrationPlan != preMigrationCombinedPlanID {
		t.Fatalf("combined runtime backup was mislabeled: got=%q want=%q", manifest.MigrationPlan, preMigrationCombinedPlanID)
	}
}

func TestUsageFactsStoreIsIndependentBackedUpAndFailureIsolated(t *testing.T) {
	dir := t.TempDir()
	mainPath := filepath.Join(dir, "monitor.db")
	factsPath := filepath.Join(dir, "usage-facts.db")
	backupDir := filepath.Join(dir, "backups")
	m := &Monitor{cfg: Settings{
		UsageFactsStorePath:  factsPath,
		StoreBackupEnabled:   true,
		StoreBackupDir:       backupDir,
		StoreBackupRetention: 3,
	}}
	if err := m.openStore(mainPath); err != nil {
		t.Fatal(err)
	}
	if m.usageFactsDB == nil || m.usageFactsDB == m.storeDB {
		t.Fatal("生产形态必须使用独立的用量事实 SQLite")
	}
	if m.storeDB.Migrator().HasTable(&UsageHourFact{}) || !m.usageFactsDB.Migrator().HasTable(&UsageHourFact{}) {
		t.Fatal("用量事实表不得迁移到 Monitor 主库")
	}
	if m.usageFactsDB.Migrator().HasTable(&TrackedUser{}) || !m.storeDB.Migrator().HasTable(&TrackedUser{}) {
		t.Fatal("权限/控制表不得迁移到用量事实库")
	}
	if err := m.storeDB.Create(&TrackedUser{UserID: 99101, Username: "main-store"}).Error; err != nil {
		t.Fatal(err)
	}
	fact := UsageHourFact{
		HourTs: usageFactTestDay().Unix(), DayTs: usageFactTestDay().Unix(), UserID: 99101,
		ChannelID: 1, Grp: "g", ModelName: "m", TokenID: 1, Requests: 1, ConsumeQuota: 123,
	}
	if err := m.usageFactsDB.Create(&fact).Error; err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 8, 13, 9, 30, 0, 0, time.UTC)
	mainBackup, err := m.createStoreBackup(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	factsBackup, err := m.createUsageFactsBackup(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(filepath.Base(mainBackup), storeBackupPrefix) ||
		!strings.HasPrefix(filepath.Base(factsBackup), usageFactsBackupPrefix) || mainBackup == factsBackup {
		t.Fatalf("主库和事实库备份命名/目标未隔离: main=%q facts=%q", mainBackup, factsBackup)
	}
	mainCopy, err := sql.Open("sqlite", sqliteReadOnlyDSN(mainBackup))
	if err != nil {
		t.Fatal(err)
	}
	defer mainCopy.Close()
	var username string
	if err := mainCopy.QueryRow("SELECT username FROM tracked_users WHERE user_id = 99101").Scan(&username); err != nil || username != "main-store" {
		t.Fatalf("主库备份内容错误: username=%q err=%v", username, err)
	}
	if err := mainCopy.QueryRow("SELECT COUNT(*) FROM usage_hour_facts").Scan(new(int64)); err == nil {
		t.Fatal("主库备份不应包含用量事实表")
	}
	factsCopy, err := sql.Open("sqlite", sqliteReadOnlyDSN(factsBackup))
	if err != nil {
		t.Fatal(err)
	}
	defer factsCopy.Close()
	var quota int64
	if err := factsCopy.QueryRow("SELECT consume_quota FROM usage_hour_facts WHERE user_id = 99101").Scan(&quota); err != nil || quota != 123 {
		t.Fatalf("事实库备份内容错误: quota=%d err=%v", quota, err)
	}
	if err := factsCopy.QueryRow("SELECT COUNT(*) FROM tracked_users").Scan(new(int64)); err == nil {
		t.Fatal("事实库备份不应包含权限/控制表")
	}
	if mainStatus, factsStatus := m.storeReliabilityStatus(), m.usageFactsStoreReliabilityStatus(); !mainStatus.IntegrityOK || !factsStatus.IntegrityOK || mainStatus.LastBackupSuccessAt == 0 || factsStatus.LastBackupSuccessAt == 0 {
		t.Fatalf("两库可靠性状态应独立成功: main=%+v facts=%+v", mainStatus, factsStatus)
	}

	// 迁移前快照是双库共同闸门：即使仍处于 write-only/shadow，只要现有
	// facts 库损坏，就必须在主库任何 AutoMigrate 前拒绝整个新进程启动。
	m.Close()
	if err := os.WriteFile(factsPath, []byte("corrupt usage facts"), 0o600); err != nil {
		t.Fatal(err)
	}
	degraded := &Monitor{cfg: Settings{UsageFactsStorePath: factsPath}}
	if err := degraded.openStore(mainPath); err == nil {
		degraded.Close()
		t.Fatal("write-only 阶段也不得越过损坏 facts 库执行主库迁移")
	}

	strict := &Monitor{cfg: Settings{UsageFactsStorePath: factsPath, UsageFactsReadEnabled: true}}
	if err := strict.openStore(mainPath); err == nil {
		strict.Close()
		t.Fatal("已切读时事实库损坏必须阻止启动，不能静默回退来源 logs")
	}
}

func TestStoreReliabilityStatusDoesNotClaimBackupForMemoryStore(t *testing.T) {
	m := newTestMonitor(t)
	m.cfg.StorePath = ":memory:"
	m.cfg.StoreBackupEnabled = true
	status := m.storeReliabilityStatus()
	if status.BackupEnabled {
		t.Fatalf("memory store must not report backup enabled: %+v", status)
	}
}

func TestManualStoreBackupIsAsyncSingleFlightAndKeepsStoresReadable(t *testing.T) {
	const (
		restoreLegacySessionSecret = "production-session-secret-used-before-credential-split"
		restoreCredentialSecret    = "production-dedicated-upstream-credential-secret"
		restoreUpstreamDomain      = "restored-upstream.example"
	)
	dir := t.TempDir()
	m := &Monitor{cfg: Settings{
		StorePath:                    filepath.Join(dir, "main.db"),
		UsageFactsStorePath:          filepath.Join(dir, "facts.db"),
		StoreBackupEnabled:           true,
		StoreBackupDir:               filepath.Join(dir, "backups"),
		StoreBackupRetention:         3,
		UsageFactsEnabled:            true,
		UsageFactsReadEnabled:        true,
		UsageFactsFullHistoryEnabled: true,
		UsageFactsHistorySourceMode:  "complete",
		UsageFactsHistorySourceEpoch: "restore-source-epoch-20260817",
		LocalSnapshotOnly:            true,
		UsageFactsLocalReadOnly:      true,
		SessionSecret:                restoreLegacySessionSecret,
	}}
	if err := m.openStore(m.cfg.StorePath); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	if err := m.storeDB.Create(&TrackedUser{UserID: 7, Username: "backup-user"}).Error; err != nil {
		t.Fatal(err)
	}
	// The runtime backup must carry a genuinely publishable full-history
	// checkpoint, not merely two syntactically valid SQLite files. Model a
	// signed no-history member so the restored zero-network process can prove
	// its read authority without contacting the source database.
	publishedNow := time.Now()
	publishedThrough := m.usageFactFinalizedHour(publishedNow)
	publishedFloor := usageFactDayStart(publishedThrough - 2*usageFactDaySeconds)
	verifiedThrough := usageFactDayStart(publishedThrough)
	if err := m.usageFactsStore().Create(&UsageFactMemberState{
		UserID: 7, Active: true, TrackedRevision: 1,
		SourceFloorHour: &publishedFloor, CoverageThroughHour: &verifiedThrough,
		TailThroughHour: &publishedThrough, VerifyNextHour: &verifiedThrough,
		VerifiedThroughHour: &verifiedThrough, VerificationStatus: "complete",
		VerifiedAt: publishedNow.Unix(), SourceFloorCheckedAt: publishedNow.Unix(),
		SourceHistoryStatus: "no_history", CoverageStatus: "ready",
		ClassificationVersion: userTrafficClassificationVersion,
		QuerySemanticsVersion: usageFactQuerySemanticsVersion,
		SourceEpoch:           "restore-source-epoch-20260817", UpdatedAt: publishedNow.Unix(),
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.usageFactsStore().Create(&UsageFactPublishedMember{
		UserID: 7, TrackedRevision: 1, SourceEpoch: "restore-source-epoch-20260817",
		ClassificationVersion: userTrafficClassificationVersion,
		QuerySemanticsVersion: usageFactQuerySemanticsVersion,
		SourceFloorHour:       publishedFloor, VerifiedThroughHour: verifiedThrough,
		PublishedAt: publishedNow.Unix(),
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.usageFactsStore().Model(&UsageFactSyncState{}).Where("id = ?", 1).Updates(map[string]any{
		"traffic_class_version": userTrafficClassificationVersion,
		"generation":            1, "serving_generation": 1,
		"published_fingerprint": portalMemberFingerprintFromIDs([]int64{7}),
		"published_range_start": publishedFloor, "published_through": publishedThrough,
		"published_at": publishedNow.Unix(),
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.usageFactsStore().Create(&UsageDailyFact{DateTs: 1, UserID: 7, ChannelID: 1, Grp: "g", ModelName: "m", TokenID: 1, Requests: 1}).Error; err != nil {
		t.Fatal(err)
	}
	sealedUpstream, err := m.sealUpstreamCredential(restoreUpstreamDomain, upstreamProviderNewAPI, newAPICredential{AccessToken: "restored-access-token"})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&ChannelUpstreamAccount{
		Domain: restoreUpstreamDomain, Provider: upstreamProviderNewAPI,
		Credential: sealedUpstream, CredentialVersion: upstreamCredentialVersion,
	}).Error; err != nil {
		t.Fatal(err)
	}
	// Keep both a published pricing observation and an in-progress dense-hour
	// checkpoint in the runtime main store. The paired backup/restore path must
	// preserve both: losing the checkpoint would repeat upstream reads, while
	// losing the observed hour would erase the audit trail.
	pricingHour := int64(1786582800 - 1786582800%3600)
	pricingAccount := ChannelUpstreamAccount{Domain: restoreUpstreamDomain, Provider: upstreamProviderNewAPI, UserID: 31}
	pricingItem, err := decodeNewAPIUsageItem(json.RawMessage(`{"created_at":1786582801,"quota":500000,"prompt_tokens":2,"completion_tokens":1,"group":"codex","model_name":"gpt-5.5","other":{"group_ratio":1.2}}`))
	if err != nil {
		t.Fatal(err)
	}
	pricingEvidence, pricingHourState, err := buildNewAPIPricingHour(pricingAccount, []newAPIPricingUsageItem{pricingItem}, pricingHour, publishedNow.Unix())
	if err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&pricingEvidence).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&pricingHourState).Error; err != nil {
		t.Fatal(err)
	}
	checkpointJSON, err := json.Marshal(pricingEvidence)
	if err != nil {
		t.Fatal(err)
	}
	pricingCheckpoint := ChannelUpstreamPricingPageCheckpoint{
		Domain: restoreUpstreamDomain, AccountEpoch: newAPIUpstreamAccountEpoch(pricingAccount), SemanticsVersion: upstreamPricingSemanticsVersion,
		HourTs: pricingHour, NextPage: 2, Total: 1, SourceRows: 1,
		FirstPageFingerprint: strings.Repeat("a", 64), AggregatesJSON: string(checkpointJSON), UpdatedAt: publishedNow.Unix(),
	}
	if err := m.storeDB.Create(&pricingCheckpoint).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&ChannelUpstreamPricingSyncState{
		Domain: restoreUpstreamDomain, AccountEpoch: pricingCheckpoint.AccountEpoch, SemanticsVersion: upstreamPricingSemanticsVersion,
		Status: "paging", Progress: "1/2 页", BackfillStartHour: pricingHour, BackfillNextHour: pricingHour,
		BackfillTargetHour: pricingHour + 3600, LastAttemptAt: publishedNow.Unix(), UpdatedAt: publishedNow.Unix(),
	}).Error; err != nil {
		t.Fatal(err)
	}
	if !m.triggerManualStoreBackup() {
		t.Fatal("首次手动备份应启动")
	}
	if m.triggerManualStoreBackup() {
		t.Fatal("备份进行中不应排队第二份")
	}
	deadline := time.Now().Add(5 * time.Second)
	for m.storeManualBackupRunning.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if m.storeManualBackupRunning.Load() {
		t.Fatal("手动备份超时")
	}
	mainStatus, factsStatus := m.storeReliabilityStatus(), m.usageFactsStoreReliabilityStatus()
	if mainStatus.LastBackupSuccessAt == 0 || factsStatus.LastBackupSuccessAt == 0 || mainStatus.BackupRunning || factsStatus.BackupRunning ||
		!mainStatus.BackupSetVerified || !factsStatus.BackupSetVerified || mainStatus.BackupSetSuccessAt == 0 {
		t.Fatalf("两份 SQLite 备份状态错误: main=%+v facts=%+v", mainStatus, factsStatus)
	}
	entries, err := os.ReadDir(m.cfg.StoreBackupDir)
	if err != nil {
		t.Fatal(err)
	}
	var mainCopies, factsCopies, setCopies int
	var manifestPath string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), storeBackupPrefix) {
			mainCopies++
		}
		if strings.HasPrefix(entry.Name(), usageFactsBackupPrefix) {
			factsCopies++
		}
		if strings.HasPrefix(entry.Name(), storeBackupSetPrefix) && strings.HasSuffix(entry.Name(), storeBackupSetSuffix) {
			setCopies++
			manifestPath = filepath.Join(m.cfg.StoreBackupDir, entry.Name())
		}
	}
	if mainCopies != 1 || factsCopies != 1 || setCopies != 1 {
		t.Fatalf("应产生一个已校验双库备份集: main=%d facts=%d sets=%d", mainCopies, factsCopies, setCopies)
	}
	manifest, err := verifyStoreBackupSetManifest(context.Background(), manifestPath)
	if err != nil || manifest.Main == nil || manifest.Facts == nil || manifest.MigrationPlan != preMigrationPlanID ||
		manifest.ActiveMemberManifestSHA == "" || manifest.PublishedSignatureSHA == "" {
		t.Fatalf("双库备份集不可恢复校验: manifest=%+v err=%v", manifest, err)
	}
	concurrentDir := filepath.Join(dir, "concurrent-restore-volume")
	if err := os.Mkdir(concurrentDir, 0o700); err != nil {
		t.Fatal(err)
	}
	const contenders = 4
	start := make(chan struct{})
	results := make(chan error, contenders)
	var restores sync.WaitGroup
	for i := 0; i < contenders; i++ {
		restores.Add(1)
		go func() {
			defer restores.Done()
			<-start
			results <- RestoreStoreBackupSet(context.Background(), manifestPath, concurrentDir, "main.db", "facts.db")
		}()
	}
	close(start)
	restores.Wait()
	close(results)
	var successes int
	for restoreErr := range results {
		if restoreErr == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("并发恢复必须只有一个O_EXCL所有者成功，实际成功=%d", successes)
	}
	for _, name := range []string{"main.db", "facts.db", storeBackupRestoreReadyName} {
		if info, err := os.Lstat(filepath.Join(concurrentDir, name)); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("并发loser破坏winner产物 %s: info=%v err=%v", name, info, err)
		}
	}
	if _, err := os.Lstat(filepath.Join(concurrentDir, storeBackupRestoreBusyName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("并发成功后仍留有IN_PROGRESS: %v", err)
	}
	restoreDir := filepath.Join(dir, "restored-runtime-volume")
	if err := RestoreStoreBackupSet(context.Background(), manifestPath, restoreDir, "nexus_monitor.db", "usage-facts.db"); err != nil {
		t.Fatalf("运行期备份集恢复失败: %v", err)
	}
	for _, name := range []string{"nexus_monitor.db", "usage-facts.db", storeBackupRestoreReadyName} {
		info, err := os.Lstat(filepath.Join(restoreDir, name))
		if err != nil || !info.Mode().IsRegular() {
			t.Fatalf("恢复产物 %s 缺失或不是普通文件: info=%v err=%v", name, info, err)
		}
	}
	restoredMainPath := filepath.Join(restoreDir, "nexus_monitor.db")
	restoredFactsPath := filepath.Join(restoreDir, "usage-facts.db")
	restoredMain, err := sql.Open("sqlite", restoredMainPath+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	var restoredUsers int64
	if err := restoredMain.QueryRow("SELECT COUNT(*) FROM tracked_users WHERE user_id=7").Scan(&restoredUsers); err != nil || restoredUsers != 1 {
		t.Fatalf("恢复主库成员数据错误: users=%d err=%v", restoredUsers, err)
	}
	for table, want := range map[string]int64{
		"channel_upstream_pricing_hour_evidence":    1,
		"channel_upstream_pricing_hour_states":      1,
		"channel_upstream_pricing_sync_states":      1,
		"channel_upstream_pricing_page_checkpoints": 1,
	} {
		var got int64
		if err := restoredMain.QueryRow("SELECT COUNT(*) FROM " + quoteSQLiteIdentifier(table)).Scan(&got); err != nil || got != want {
			t.Fatalf("恢复计价账本表 %s 错误: rows=%d err=%v", table, got, err)
		}
	}
	if err := restoredMain.Close(); err != nil {
		t.Fatal(err)
	}
	restoredFacts, err := sql.Open("sqlite", restoredFactsPath+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	var restoredRows int64
	if err := restoredFacts.QueryRow("SELECT COUNT(*) FROM usage_daily_facts WHERE user_id=7").Scan(&restoredRows); err != nil || restoredRows != 1 {
		t.Fatalf("恢复 facts 数据错误: rows=%d err=%v", restoredRows, err)
	}
	if err := restoredFacts.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(restoreDir, storeBackupRestoreBusyName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("成功恢复仍留有 IN_PROGRESS: %v", err)
	}
	// Exercise the exact standalone, zero-network restore-audit environment from
	// the runbook. In particular, the file names and signed full-history source
	// contract must be explicit; Dockerfile defaults would otherwise point at a
	// different main database or reject full-history mode before READY activation.
	t.Setenv("MONITOR_STORE_PATH", restoredMainPath)
	t.Setenv("MONITOR_USAGE_FACTS_STORE_PATH", restoredFactsPath)
	t.Setenv("MONITOR_ADDR", ":8090")
	t.Setenv("MONITOR_PORTAL_ADDR", ":8091")
	t.Setenv("MONITOR_STORE_BACKUP_ENABLED", "false")
	auditBackupDir := filepath.Join(dir, "restore-audit-backups")
	t.Setenv("MONITOR_STORE_BACKUP_DIR", auditBackupDir)
	t.Setenv("MONITOR_LOCAL_SNAPSHOT_ONLY", "true")
	t.Setenv("MONITOR_SOURCE_WORKER_ENABLED", "false")
	t.Setenv("MONITOR_SOURCE_LEASE_REQUIRED", "false")
	t.Setenv("MONITOR_SESSION_SECRET", restoreLegacySessionSecret)
	t.Setenv("MONITOR_UPSTREAM_CREDENTIAL_SECRET", restoreCredentialSecret)
	t.Setenv("MONITOR_USAGE_FACTS_ENABLED", "true")
	t.Setenv("MONITOR_USAGE_FACTS_READ_ENABLED", "true")
	t.Setenv("MONITOR_USAGE_FACTS_FULL_HISTORY_ENABLED", "true")
	t.Setenv("MONITOR_USAGE_FACTS_LOCAL_READ_ONLY", "true")
	t.Setenv("MONITOR_USAGE_FACTS_HISTORY_SOURCE_MODE", "complete")
	t.Setenv("MONITOR_USAGE_FACTS_HISTORY_SOURCE_EPOCH", "restore-source-epoch-20260817")
	t.Setenv("MONITOR_UPSTREAM_SYNC_ENABLED", "false")
	t.Setenv("MONITOR_STABILITY_ENABLED", "false")
	restoreSettings := LoadSettings()
	// Restore onto a new volume follows the normal offline migration gate.
	// Pin the actual restored pair and certify both closed files before boot.
	if _, err := PrepareCompressedMigrationSnapshot(t.Context(), restoredMainPath, restoredFactsPath, auditBackupDir, restoredMainPath, restoredFactsPath); err != nil {
		t.Fatal(err)
	}
	for _, restored := range []string{restoredMainPath, restoredFactsPath} {
		if err := VerifyStoreIntegrityForMaintenance(t.Context(), restored); err != nil {
			t.Fatal(err)
		}
	}
	activated, err := New(restoreSettings)
	if err != nil {
		t.Fatalf("完整 READY 备份集无法通过启动前激活: %v", err)
	}
	var restoredUpstream ChannelUpstreamAccount
	if err := activated.storeDB.First(&restoredUpstream, "domain = ?", restoreUpstreamDomain).Error; err != nil {
		t.Fatal(err)
	}
	var restoredPricingCheckpoint ChannelUpstreamPricingPageCheckpoint
	if err := activated.storeDB.First(&restoredPricingCheckpoint, "domain = ?", restoreUpstreamDomain).Error; err != nil {
		t.Fatal(err)
	}
	if decoded, err := decodePricingCheckpointEvidence(restoredPricingCheckpoint); err != nil || len(decoded) != 1 {
		t.Fatalf("恢复后计价分页断点不可续传: rows=%d err=%v", len(decoded), err)
	}
	if restoredUpstream.Credential != sealedUpstream {
		t.Fatal("offline activation must preserve the restored legacy upstream credential")
	}
	// Offline activation does not rotate credentials. Verify the preserved
	// ciphertext independently with its original key; online rotation is covered
	// by TestLegacyUpstreamCredentialsAreTransactionallyRotatedToDedicatedSecret.
	legacyVerifier := &Monitor{cfg: Settings{SessionSecret: restoreLegacySessionSecret}}
	var restoredCredential newAPICredential
	if err := legacyVerifier.openUpstreamCredential(restoredUpstream, &restoredCredential); err != nil || restoredCredential.AccessToken != "restored-access-token" {
		t.Fatalf("offline activation damaged restored upstream credential: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	activated.Start(ctx)
	t.Cleanup(cancel)
	lifecycleEventually(t, time.Second, func() bool {
		return activated.localStoreProbeOK.Load() && activated.localFactsProbeOK.Load() && activated.usageFactsReadReady.Load()
	}, "restored offline snapshot did not become locally ready")
	gin.SetMode(gin.TestMode)
	router := gin.New()
	activated.RegisterRoutes(router)
	for _, path := range []string{"/live", "/ready"} {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		router.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("restored zero-network route %s unavailable: code=%d body=%s", path, w.Code, w.Body.String())
		}
	}
	if activated.prodDB != nil || activated.cfg.sourceWorkerIsEnabled() || activated.sourceWorkerRunning.Load() {
		t.Fatal("restored offline audit unexpectedly enabled a source connection or worker")
	}
	cancel()
	activated.Close()
	if _, err := os.Stat(filepath.Join(restoreDir, storeBackupRestoreActiveName)); err != nil {
		t.Fatalf("完整恢复未发布持久 ACTIVATED 审计标记: %v", err)
	}
	if _, err := os.Stat(filepath.Join(restoreDir, storeBackupRestoreReadyName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("READY 未原子激活: %v", err)
	}
	if snapshots := preMigrationSnapshotDirs(t, auditBackupDir); len(snapshots) != 1 {
		t.Fatalf("恢复审计的迁移前快照未写入独立backup目标: %v", snapshots)
	}
	if _, err := os.Stat(filepath.Join(restoreDir, "backups")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("恢复审计意外在data卷内创建备份目录: %v", err)
	}
	reopened, err := New(restoreSettings)
	if err != nil {
		t.Fatalf("已激活恢复卷重启失败: %v", err)
	}
	reopened.Close()
	activePath := filepath.Join(restoreDir, storeBackupRestoreActiveName)
	activeData, err := os.ReadFile(activePath)
	if err != nil {
		t.Fatal(err)
	}
	var historicalActive storeBackupRestoreReady
	if err := json.Unmarshal(activeData, &historicalActive); err != nil {
		t.Fatal(err)
	}
	historicalActive.MigrationPlan = "main-facts-schema-historical-origin"
	activeData, err = json.MarshalIndent(historicalActive, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(activePath, append(activeData, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	upgradedAfterRestore, err := New(restoreSettings)
	if err != nil {
		t.Fatalf("历史ACTIVATED来源计划不得阻止未来镜像的普通迁移门禁: %v", err)
	}
	upgradedAfterRestore.Close()
	activeWrongFactsPath := filepath.Join(dir, "active-wrong-facts", "usage-facts.db")
	misconfiguredActive, err := New(Settings{
		StorePath: restoredMainPath, UsageFactsStorePath: activeWrongFactsPath,
		StoreBackupEnabled: false, LocalSnapshotOnly: true, UsageFactsLocalReadOnly: true,
	})
	if err == nil {
		misconfiguredActive.Close()
		t.Fatal("ACTIVATED 恢复卷配到另一 facts 目录仍被启动")
	}
	if _, err := os.Stat(activeWrongFactsPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ACTIVATED 错配置启动创建了新 facts: %v", err)
	}

	wrongConfigDir := filepath.Join(dir, "ready-wrong-config")
	if err := RestoreStoreBackupSet(context.Background(), manifestPath, wrongConfigDir, "nexus_monitor.db", "usage-facts.db"); err != nil {
		t.Fatal(err)
	}
	wrongFactsPath := filepath.Join(dir, "wrong-facts-location", "usage-facts.db")
	misconfigured, err := New(Settings{
		StorePath: filepath.Join(wrongConfigDir, "nexus_monitor.db"), UsageFactsStorePath: wrongFactsPath,
		StoreBackupEnabled: false, LocalSnapshotOnly: true, UsageFactsLocalReadOnly: true,
	})
	if err == nil {
		misconfigured.Close()
		t.Fatal("READY 恢复卷配到另一 facts 目录仍被启动")
	}
	if !strings.Contains(err.Error(), "路径") {
		t.Fatalf("READY 错路径错误不明确: %v", err)
	}
	if _, err := os.Stat(wrongFactsPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("错配置启动创建了新 facts: %v", err)
	}

	crashDir := filepath.Join(dir, "crash-after-main-publication")
	if err := os.Mkdir(crashDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(crashDir, storeBackupRestoreBusyName), []byte("interrupted\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mainData, err := os.ReadFile(restoredMainPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(crashDir, "nexus_monitor.db"), mainData, 0o600); err != nil {
		t.Fatal(err)
	}
	partial, err := New(Settings{
		StorePath: filepath.Join(crashDir, "nexus_monitor.db"), UsageFactsStorePath: filepath.Join(crashDir, "usage-facts.db"),
		StoreBackupEnabled: false, LocalSnapshotOnly: true, UsageFactsLocalReadOnly: true,
	})
	if err == nil {
		partial.Close()
		t.Fatal("恢复在仅发布 main 后崩溃，启动却创建了空 facts 库")
	}
	if !strings.Contains(err.Error(), "未完成") {
		t.Fatalf("恢复中间态错误不明确: %v", err)
	}
	if _, err := os.Stat(filepath.Join(crashDir, "usage-facts.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("启动门禁在拒绝前创建了 facts: %v", err)
	}
	if err := RestoreStoreBackupSet(context.Background(), manifestPath, restoreDir, "nexus_monitor.db", "usage-facts.db"); err == nil ||
		!strings.Contains(err.Error(), "全新的空目录") {
		t.Fatalf("恢复工具不得覆盖已有卷: %v", err)
	}
	if err := RestoreStoreBackupSet(context.Background(), manifestPath, filepath.Join(dir, "unsafe-name"), "/", "facts.db"); err == nil {
		t.Fatal("恢复工具接受了绝对主库路径")
	}
	var users int64
	if err := m.storeDB.Model(&TrackedUser{}).Count(&users).Error; err != nil || users != 1 {
		t.Fatalf("备份期间运行库应继续可读: users=%d err=%v", users, err)
	}
}

func TestRuntimeBackupSetRejectsCrossStoreRevisionMismatchAndTampering(t *testing.T) {
	dir := t.TempDir()
	m := &Monitor{cfg: Settings{
		StorePath: filepath.Join(dir, "main.db"), UsageFactsStorePath: filepath.Join(dir, "facts.db"),
		StoreBackupEnabled: true, StoreBackupDir: filepath.Join(dir, "backups"), StoreBackupRetention: 2,
	}}
	if err := m.openStore(m.cfg.StorePath); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	if err := m.storeDB.Create(&TrackedUser{UserID: 77, Username: "pair-user"}).Error; err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 8, 17, 10, 0, 0, 0, time.UTC)
	through := time.Date(2026, 8, 17, 0, 0, 0, 0, usageCST).Unix()
	floor := through - usageFactDaySeconds
	published := UsageFactPublishedMember{
		UserID: 77, TrackedRevision: 2, SourceEpoch: "pair-epoch",
		ClassificationVersion: userTrafficClassificationVersion, QuerySemanticsVersion: usageFactQuerySemanticsVersion,
		SourceFloorHour: floor, VerifiedThroughHour: through, PublishedAt: now.Unix(),
	}
	if err := m.usageFactsStore().Create(&published).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.usageFactsStore().Model(&UsageFactSyncState{}).Where("id=1").Updates(map[string]any{
		"published_fingerprint": portalMemberFingerprintFromIDs([]int64{77}),
		"published_range_start": floor, "published_through": through, "published_at": now.Unix(),
		"serving_generation": 2,
	}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := m.createStoreBackupSet(context.Background(), now, true, true); err == nil ||
		!strings.Contains(err.Error(), "权限版本不一致") {
		t.Fatalf("跨库 revision 不一致仍发布备份集: %v", err)
	}
	entries, err := os.ReadDir(m.cfg.StoreBackupDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), storeBackupSetPrefix) || strings.HasPrefix(entry.Name(), storeBackupPrefix) ||
			strings.HasPrefix(entry.Name(), usageFactsBackupPrefix) {
			t.Fatalf("失败的备份集留下可误恢复文件: %s", entry.Name())
		}
	}

	// The first lifecycle used revision 0 in legacy facts stores while the
	// migrated main-store control starts at revision 1. It must remain a valid
	// recoverable pair; only later lifecycle mismatches are unsafe.
	if err := m.usageFactsStore().Model(&UsageFactPublishedMember{}).Where("user_id=77").Update("tracked_revision", 0).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Model(&UsageMemberControl{}).Where("user_id=77").Update("active", false).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := m.createStoreBackupSet(context.Background(), now.Add(time.Second), true, true); err == nil ||
		!strings.Contains(err.Error(), "权限版本不一致") {
		t.Fatalf("主库非活动成员不得被 facts revision 0 绕过: %v", err)
	}
	if err := m.storeDB.Model(&UsageMemberControl{}).Where("user_id=77").Update("active", true).Error; err != nil {
		t.Fatal(err)
	}
	manifestPath, err := m.createStoreBackupSet(context.Background(), now.Add(2*time.Second), true, true)
	if err != nil {
		t.Fatalf("旧格式 facts revision 0 与 main revision 1 应可成套备份: %v", err)
	}
	manifest, err := verifyStoreBackupSetManifest(context.Background(), manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	legacyRestoreDir := filepath.Join(dir, "legacy-revision-restore")
	if err := RestoreStoreBackupSet(context.Background(), manifestPath, legacyRestoreDir, "main.db", "facts.db"); err != nil {
		t.Fatalf("旧格式 revision 0/1 备份集无法端到端恢复: %v", err)
	}
	legacyMain, err := sql.Open("sqlite", sqliteReadOnlyDSN(filepath.Join(legacyRestoreDir, "main.db")))
	if err != nil {
		t.Fatal(err)
	}
	var restoredMainRevision int64
	var restoredActive bool
	if err := legacyMain.QueryRow("SELECT tracked_revision,active FROM usage_member_controls WHERE user_id=77").Scan(&restoredMainRevision, &restoredActive); err != nil {
		_ = legacyMain.Close()
		t.Fatal(err)
	}
	if err := legacyMain.Close(); err != nil {
		t.Fatal(err)
	}
	legacyFacts, err := sql.Open("sqlite", sqliteReadOnlyDSN(filepath.Join(legacyRestoreDir, "facts.db")))
	if err != nil {
		t.Fatal(err)
	}
	var restoredFactsRevision int64
	if err := legacyFacts.QueryRow("SELECT tracked_revision FROM usage_fact_published_members WHERE user_id=77").Scan(&restoredFactsRevision); err != nil {
		_ = legacyFacts.Close()
		t.Fatal(err)
	}
	if err := legacyFacts.Close(); err != nil {
		t.Fatal(err)
	}
	if restoredMainRevision != 1 || !restoredActive || restoredFactsRevision != 0 {
		t.Fatalf("旧格式恢复后跨库版本被改写: main=%d active=%v facts=%d", restoredMainRevision, restoredActive, restoredFactsRevision)
	}
	// Runtime backup Version, not the creating image's migration-plan ID, is
	// the restore compatibility contract. Model the real v14 -> v15 upgrade:
	// the v15 binary must restore and activate the existing v14 set before its
	// ordinary migration snapshot/gate runs.
	historicalDir := filepath.Join(dir, "historical-plan-backup")
	if err := os.Mkdir(historicalDir, 0o700); err != nil {
		t.Fatal(err)
	}
	manifest.MigrationPlan = "main-facts-schema-20260822-v14"
	for _, file := range []*storeBackupFileManifest{manifest.Main, manifest.Facts} {
		data, readErr := os.ReadFile(filepath.Join(m.cfg.StoreBackupDir, file.File))
		if readErr != nil {
			t.Fatal(readErr)
		}
		if writeErr := os.WriteFile(filepath.Join(historicalDir, file.File), data, 0o600); writeErr != nil {
			t.Fatal(writeErr)
		}
	}
	historicalManifestData, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	historicalManifestPath := filepath.Join(historicalDir, filepath.Base(manifestPath))
	if err := os.WriteFile(historicalManifestPath, append(historicalManifestData, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	historicalRestoreDir := filepath.Join(dir, "historical-plan-restore")
	if err := RestoreStoreBackupSet(context.Background(), historicalManifestPath, historicalRestoreDir, "main.db", "facts.db"); err != nil {
		t.Fatalf("v15 无法恢复 v14 备份集: %v", err)
	}
	activation := &Monitor{}
	if err := activation.preflightStoreRestoreActivation(context.Background(), filepath.Join(historicalRestoreDir, "main.db"), filepath.Join(historicalRestoreDir, "facts.db")); err != nil {
		t.Fatalf("v14 READY 无法由 v15 启动门禁激活: %v", err)
	}
	if _, err := os.Stat(filepath.Join(historicalRestoreDir, storeBackupRestoreActiveName)); err != nil {
		t.Fatalf("跨 plan 恢复未发布 ACTIVATED: %v", err)
	}
	factsPath := filepath.Join(m.cfg.StoreBackupDir, manifest.Facts.File)
	f, err := os.OpenFile(factsPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("tamper")); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := verifyStoreBackupSetManifest(context.Background(), manifestPath); err == nil {
		t.Fatal("被篡改的备份集仍通过 hash/quick_check 恢复门禁")
	}
	restoreDir := filepath.Join(dir, "tampered-restore")
	if err := RestoreStoreBackupSet(context.Background(), manifestPath, restoreDir, "main.db", "facts.db"); err == nil {
		t.Fatal("被篡改的备份集仍可恢复")
	}
	if _, err := os.Stat(filepath.Join(restoreDir, storeBackupRestoreReadyName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("失败恢复不得发布 READY: %v", err)
	}
}

func TestReadyStatusRequiresVerifiedRuntimeBackupSet(t *testing.T) {
	dir := t.TempDir()
	m := &Monitor{cfg: Settings{
		StorePath: filepath.Join(dir, "main.db"), UsageFactsStorePath: filepath.Join(dir, "facts.db"),
		StoreBackupEnabled: true, StoreBackupIntervalHours: 24,
	}}
	if err := m.openStore(m.cfg.StorePath); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	now := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)
	nowUnix := now.Unix()
	m.localStoreProbeOK.Store(true)
	m.localStoreProbeAt.Store(nowUnix)
	m.storeIntegrityOK.Store(true)
	m.storeIntegrityCheckedAt.Store(nowUnix)
	m.processStartedAt.Store(nowUnix - int64((20 * time.Minute).Seconds()))
	m.storeBackupLastSuccess.Store(nowUnix - 60)
	m.usageFactsBackupLastSuccess.Store(nowUnix - 60)
	m.storeBackupSetLastSuccess.Store(nowUnix - 60)
	m.storeBackupSetLastFailure.Store(nowUnix)
	m.storeBackupSetVerified.Store(true)

	status, code := m.readyStatus(now)
	if code != http.StatusOK || status.Status != "degraded" ||
		!slices.Contains(status.DegradedReasons, "backup_set_failed") {
		t.Fatalf("failed paired manifest was hidden: code=%d status=%+v", code, status)
	}

	m.storeBackupSetLastFailure.Store(0)
	m.storeBackupSetVerified.Store(false)
	status, _ = m.readyStatus(now)
	if !slices.Contains(status.DegradedReasons, "backup_set_unverified") {
		t.Fatalf("unverified paired manifest was hidden: %+v", status)
	}

	m.storeBackupSetVerified.Store(true)
	status, _ = m.readyStatus(now)
	if slices.Contains(status.DegradedReasons, "backup_set_failed") ||
		slices.Contains(status.DegradedReasons, "backup_set_unverified") ||
		slices.Contains(status.DegradedReasons, "backup_set_missing") {
		t.Fatalf("verified paired manifest remained degraded: %+v", status)
	}
}

func TestPruneStoreBackupsKeepsNewestVerifiedFilesOnly(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{
		"monitor-20260810-000000.000000000.db",
		"monitor-20260811-000000.000000000.db",
		"monitor-20260812-000000.000000000.db",
		"monitor-20260813-000000.000000000.db",
		"unrelated.db",
		".monitor-incomplete.tmp",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := pruneStoreBackups(dir, 2); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var kept []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), storeBackupPrefix) && strings.HasSuffix(entry.Name(), storeBackupSuffix) {
			kept = append(kept, entry.Name())
		}
	}
	want := []string{"monitor-20260812-000000.000000000.db", "monitor-20260813-000000.000000000.db"}
	if strings.Join(kept, ",") != strings.Join(want, ",") {
		t.Fatalf("kept=%v want=%v", kept, want)
	}
	if _, err := os.Stat(filepath.Join(dir, "unrelated.db")); err != nil {
		t.Fatalf("unrelated file removed: %v", err)
	}
}

func checkBoundedStoreRestore(t *testing.T) {
	const size = 16<<20 + 3
	src := strings.Repeat("a", size-3) + "end"
	for _, tc := range []struct {
		name   string
		input  int
		cancel bool
	}{
		{"exact", size, false}, {"short_chunk", size - 4, false}, {"short_tail", size - 1, false},
		{"grown", size + 2, false}, {"cancel", size, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "restore-")
			rvCheck(t, err)
			defer f.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				cancel()
			}
			input := strings.NewReader((src + "++")[:tc.input])
			err = copyStoreRestoreMember(ctx, f, input, size)
			if tc.cancel {
				if !errors.Is(err, context.Canceled) || input.Len() != size {
					t.Fatal("cancelled restore", err)
				}
				return
			}
			if tc.input != size {
				if err == nil || tc.input > size && input.Len() != 1 {
					t.Fatal("unbounded or undetected size mismatch", err)
				}
				return
			}
			rvCheck(t, err)
			rvCheck(t, f.Sync())
			got, err := os.ReadFile(f.Name())
			rvCheck(t, err)
			if string(got) != src {
				t.Fatal("corrupted member across flush boundary")
			}
		})
	}
}
