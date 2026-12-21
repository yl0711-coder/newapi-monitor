package monitor

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/financecredit"
)

func TestFetchFinanceInternalAccountFactsKeepsChannelAndGroupDimensions(t *testing.T) {
	db, err := sql.Open("sqlite", "file:finance-internal-source?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("CREATE TABLE logs (created_at INTEGER,user_id INTEGER,channel_id INTEGER,type INTEGER,quota INTEGER,prompt_tokens INTEGER,completion_tokens INTEGER,`group` TEXT,token_id INTEGER,token_name TEXT,content TEXT,request_id TEXT);" +
		"INSERT INTO logs VALUES (100,7,5,2,500000,10,5,'paid',1,'customer','','r1'),(200,7,6,2,250000,20,6,'test',2,'customer','','r2'),(300,8,5,2,900000,30,7,'paid',3,'customer','','r3')"); err != nil {
		t.Fatal(err)
	}
	rows, err := fetchFinanceInternalAccountHourFacts(context.Background(), db, 0, 3600, []int64{7})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].UserID != 7 || rows[0].ChannelID != 5 || rows[0].Grp != "paid" || rows[0].Tokens != 15 || rows[0].ConsumeQuota != 500000 || rows[1].ChannelID != 6 || rows[1].Grp != "test" || rows[1].Tokens != 26 {
		t.Fatalf("unexpected internal facts: %+v", rows)
	}
}

func TestResolveFinanceInternalAccountsUsesStableUserIDAndRejectsAmbiguousName(t *testing.T) {
	m := newStabilityTestMonitor(t)
	if err := m.storeDB.Create(&[]UserDirectoryEntry{
		{UserID: 7, Username: "internal-a", SyncedAt: 1},
		{UserID: 8, Username: "duplicate", SyncedAt: 1},
		{UserID: 9, Username: "duplicate", SyncedAt: 1},
	}).Error; err != nil {
		t.Fatal(err)
	}
	rows, err := m.resolveFinanceInternalAccounts(context.Background(), "internal-a, #7")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].UserID != 7 || rows[0].Username != "internal-a" {
		t.Fatalf("unexpected resolved accounts: %+v", rows)
	}
	if _, err := m.resolveFinanceInternalAccounts(context.Background(), "duplicate"); err == nil || !strings.Contains(err.Error(), "多个用户 ID") {
		t.Fatalf("ambiguous username was accepted: %v", err)
	}
	rows, err = m.resolveFinanceInternalAccounts(context.Background(), "1")
	if err != nil || len(rows) != 1 || rows[0].UserID != 1 || rows[0].Username != "" {
		t.Fatalf("explicit id missing from an offline directory must remain configurable: rows=%+v err=%v", rows, err)
	}
}

func TestFinanceUserFactsExcludeConfiguredInternalAccountAndUncheckedGroup(t *testing.T) {
	m := newFinanceReportTestMonitor(t, "example.test")
	hour := int64(1_788_195_600)
	if err := m.storeDB.Create(&ChannelSnap{ID: 5, Name: "channel", BaseDomain: "example.test", Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	for _, row := range []StabilityHourSample{
		{HourTs: hour, ChannelID: 5, ModelName: "m", Grp: "paid", Success: 3, Quota: 3_000_000, TrafficClassVersion: stabilityTrafficClassificationVersion},
		{HourTs: hour, ChannelID: 5, ModelName: "m", Grp: "test-only", Success: 1, Quota: 8_000_000, TrafficClassVersion: stabilityTrafficClassificationVersion},
	} {
		if err := m.storeDB.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := m.storeDB.Create(&StabilityHourIngestState{HourTs: hour, Status: "complete", Requests: 4, TrafficClassVersion: stabilityTrafficClassificationVersion}).Error; err != nil {
		t.Fatal(err)
	}
	internal := financeConfiguredInternalEvidence{Complete: true, Requests: 1, NetQuota: 1_000_000, Rows: []FinanceInternalAccountHourFact{{HourTs: hour, UserID: 7, ChannelID: 5, Grp: "paid", Requests: 1, ConsumeQuota: 1_000_000}}}
	statement, coverage, domains, err := m.loadFinanceUserFacts(context.Background(), stabilityScope{FromTs: hour, ToTs: hour + 3600}, hour+7200, internal, map[string]bool{"test-only": false})
	if err != nil {
		t.Fatal(err)
	}
	if !coverage.Complete || statement.KnownUserConsumption.MicroUSD != "4000000" || statement.InternalTestConsumption.MicroUSD != "2000000" || statement.InternalTestRequests != 1 {
		t.Fatalf("unexpected internal-account exclusion: statement=%+v coverage=%+v", statement, coverage)
	}
	if got := domains["example.test"]; got.ConsumeQuota != 2_000_000 || got.Requests != 2 {
		t.Fatalf("domain total was not conserved: %+v", got)
	}
}

func TestConfiguredInternalCostOnlyExcludesPureChannelHour(t *testing.T) {
	m := newFinanceReportTestMonitor(t, "example.test")
	hour := int64(1_788_195_600)
	publication := insertEconomicsReportHour(t, m, "example.test", strings.Repeat("b", 64), hour, 5, 2_000_000, 1_000_000, 1_000_000, 1_000_000)
	if err := m.storeDB.Model(&ChannelEconomicsHourPublication{}).Where("publication_id=?", publication.PublicationID).Updates(map[string]any{"local_requests": int64(2), "local_consume_quota": int64(1_000_000), "local_net_quota": int64(1_000_000)}).Error; err != nil {
		t.Fatal(err)
	}
	insertEconomicsReportManifest(t, m, "example.test", strings.Repeat("b", 64), hour, publication)
	evidence, err := m.loadFinanceInternalTestCostEvidence(context.Background(), stabilityScope{FromTs: hour, ToTs: hour + 3600}, financeConfiguredInternalEvidence{Complete: true, Rows: []FinanceInternalAccountHourFact{{HourTs: hour, UserID: 7, ChannelID: 5, Grp: "paid", Requests: 2, ConsumeQuota: 1_000_000}}})
	if err != nil {
		t.Fatal(err)
	}
	if !evidence.Complete || evidence.StrictPairs != 1 || evidence.MixedPairs != 0 || evidence.Total.CorrectedCostMicroUSD != 1_000_000 || evidence.ExcludeByDomain["example.test"].RevenueMicroUSD != 2_000_000 {
		t.Fatalf("pure internal channel hour was not classified exactly: %+v", evidence)
	}
}

func TestChannelManagementFiltersConfiguredInternalUsageAndStrictCost(t *testing.T) {
	evidence := financeConfiguredInternalEvidence{
		Complete: true,
		Accounts: 8,
		Rows: []FinanceInternalAccountHourFact{
			{HourTs: 100, UserID: 1, ChannelID: 5, Grp: "paid", Requests: 2, Tokens: 30, ConsumeQuota: 700_000},
			{HourTs: 100, UserID: 2, ChannelID: 5, Grp: "paid", Requests: 1, Tokens: 20, ConsumeQuota: 300_000},
		},
	}
	usage, err := channelInternalUsageByChannelGroup(evidence)
	if err != nil {
		t.Fatal(err)
	}
	fact := usage[channelInternalUsageKey{ChannelID: 5, Group: "paid"}]
	if fact.Requests != 3 || fact.Tokens != 50 || fact.Quota != 1_000_000 {
		t.Fatalf("unexpected configured-account usage: %+v", fact)
	}
	row := channelManagementUsageRow{ChannelID: 5, Grp: "paid", Requests: 10, Tokens: 500, Quota: 5_000_000}
	if shortfall, short := subtractChannelInternalUsage(&row, fact); short {
		t.Fatalf("unexpected shortfall %+v", shortfall)
	}
	if row.Requests != 7 || row.Tokens != 450 || row.Quota != 4_000_000 {
		t.Fatalf("configured-account usage was not excluded: %+v", row)
	}

	metrics := ChannelUpstreamUsageMetrics{
		Available: true, CostUSD: 10,
		AdjustedCostAvailable: true, AdjustedCostUSD: 5,
	}
	filtered := applyChannelInternalCostFilter(metrics, financeInternalTestCostFact{
		UpstreamCostMicroUSD: 2_000_000, CorrectedCostMicroUSD: 1_000_000,
	}, 8, true)
	if !filtered.BusinessCostAvailable || filtered.BusinessCostUSD != 8 ||
		!filtered.BusinessAdjustedCostAvailable || filtered.BusinessAdjustedCostUSD != 4 ||
		filtered.InternalExcludedCostUSD != 2 || filtered.InternalExcludedAdjustedUSD != 1 ||
		filtered.InternalFilterStatus != "complete" {
		t.Fatalf("unexpected strict upstream cost filter: %+v", filtered)
	}

	backfilling := applyChannelInternalCostFilter(metrics, financeInternalTestCostFact{}, 8, false)
	if backfilling.BusinessCostAvailable || backfilling.BusinessAdjustedCostAvailable || backfilling.InternalFilterStatus != "backfilling" {
		t.Fatalf("incomplete evidence must fail closed: %+v", backfilling)
	}
}

func TestInternalCostEvidenceFailureIsIsolatedByDomain(t *testing.T) {
	evidence := financeInternalTestCostEvidence{
		SourceComplete: true,
		Events: []financeInternalTestCostEvent{
			{Domain: "bad.example", State: "mixed"},
			{Domain: "good.example", State: "strict"},
		},
	}
	if financeInternalCostDomainComplete(evidence, "bad.example") {
		t.Fatal("mixed domain must fail closed")
	}
	if !financeInternalCostDomainComplete(evidence, "good.example") {
		t.Fatal("one mixed domain must not blank an unrelated verified domain")
	}
	evidence.Events = append(evidence.Events, financeInternalTestCostEvent{State: "unverified"})
	if financeInternalCostDomainComplete(evidence, "good.example") {
		t.Fatal("an unowned unverified pair must remain a global blocker")
	}
}

func TestFinanceFactWakeInterruptsIdleWait(t *testing.T) {
	m := &Monitor{}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan bool, 1)
	go func() { done <- m.waitFinanceFactsSync(ctx, time.Hour) }()
	m.notifyFinanceFactsSync()
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("wake should resume the finance worker")
		}
	case <-time.After(250 * time.Millisecond):
		t.Fatal("finance worker did not wake promptly")
	}
}

func TestFinanceInternalFactConfigChangeKeepsCurrentAccountsUntilAtomicReplacement(t *testing.T) {
	m := newStabilityTestMonitor(t)
	m.cfg.FinanceStartDate = "2026-05-01"
	m.cfg.UsageFactsHistorySourceEpoch = "epoch-a"
	start, err := financeStartHour(m.cfg.FinanceStartDate)
	if err != nil {
		t.Fatal(err)
	}
	oldAccounts := []FinanceInternalAccount{{UserID: 1}, {UserID: 2}}
	if err := m.usageFactsStore().Create(&FinanceInternalAccountFactState{
		ID: financeInternalFactStateID, ConfigHash: financeInternalAccountHash(oldAccounts), SourceEpoch: "epoch-a",
		StartHourTs: start, NextHourTs: start + 86400, Status: "running",
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.usageFactsStore().Create(&[]FinanceInternalAccountHourFact{
		{HourTs: start, UserID: 1, ChannelID: 10, Grp: "paid", Requests: 1},
		{HourTs: start, UserID: 2, ChannelID: 20, Grp: "paid", Requests: 1},
	}).Error; err != nil {
		t.Fatal(err)
	}
	state, err := m.financeInternalFactState(context.Background(), []FinanceInternalAccount{{UserID: 1}}, "epoch-a")
	if err != nil {
		t.Fatal(err)
	}
	if state.NextHourTs != start || state.Status != "pending" {
		t.Fatalf("state was not reset for rebuild: %+v", state)
	}
	var rows []FinanceInternalAccountHourFact
	if err := m.usageFactsStore().Order("user_id").Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].UserID != 1 {
		t.Fatalf("current-account facts should remain while removed accounts are pruned: %+v", rows)
	}
}

func TestConfiguredAccountCostEvidenceDoesNotDependOnAutomaticProbePairs(t *testing.T) {
	m := newFinanceReportTestMonitor(t, "example.test")
	hour := int64(1_788_195_600)
	publication := insertEconomicsReportHour(t, m, "example.test", strings.Repeat("c", 64), hour, 5, 2_000_000, 1_000_000, 1_000_000, 1_000_000)
	if err := m.storeDB.Model(&ChannelEconomicsHourPublication{}).Where("publication_id=?", publication.PublicationID).
		Updates(map[string]any{"local_requests": int64(2), "local_consume_quota": int64(1_000_000), "local_net_quota": int64(1_000_000)}).Error; err != nil {
		t.Fatal(err)
	}
	insertEconomicsReportManifest(t, m, "example.test", strings.Repeat("c", 64), hour, publication)
	if err := m.storeDB.Create(&ChannelTestHourSample{HourTs: hour, ChannelID: 99, Requests: 1, TrafficClassVersion: stabilityTrafficClassificationVersion}).Error; err != nil {
		t.Fatal(err)
	}
	evidence, err := m.loadFinanceConfiguredAccountCostEvidence(context.Background(), stabilityScope{FromTs: hour, ToTs: hour + 3600}, financeConfiguredInternalEvidence{
		Complete: true,
		Rows:     []FinanceInternalAccountHourFact{{HourTs: hour, UserID: 1, ChannelID: 5, Grp: "paid", Requests: 2, ConsumeQuota: 1_000_000}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !evidence.Complete || evidence.TestPairs != 1 || evidence.StrictPairs != 1 || evidence.UnverifiedPairs != 0 {
		t.Fatalf("automatic probe pair leaked into configured-account evidence: %+v", evidence)
	}
}

func TestChannelManagementReportExcludesConfiguredInternalAccountUsage(t *testing.T) {
	m := newStabilityTestMonitor(t)
	m.cfg.FinanceStartDate = "2026-05-01"
	hour := time.Now().Add(-4 * time.Hour).Truncate(time.Hour).Unix()
	if err := m.storeDB.Create(&ChannelSnap{ID: 5, Name: "channel", BaseDomain: "example.test", Status: 1, Groups: "paid"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&StabilityHourSample{
		HourTs: hour, ChannelID: 5, ModelName: "m", Grp: "paid", Success: 5,
		Tokens: 500, Quota: 5_000_000, TrafficClassVersion: stabilityTrafficClassificationVersion,
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&StabilityHourIngestState{HourTs: hour, Status: "complete", Requests: 5, TrafficClassVersion: stabilityTrafficClassificationVersion}).Error; err != nil {
		t.Fatal(err)
	}
	accounts := []FinanceInternalAccount{{UserID: 1, CreatedAt: hour, UpdatedAt: hour}}
	if err := m.storeDB.Create(&accounts).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.usageFactsStore().Create(&FinanceInternalAccountHourFact{
		HourTs: hour, UserID: 1, ChannelID: 5, Grp: "paid", Requests: 2, Tokens: 200, ConsumeQuota: 2_000_000,
	}).Error; err != nil {
		t.Fatal(err)
	}
	start, err := financeStartHour(m.cfg.FinanceStartDate)
	if err != nil {
		t.Fatal(err)
	}
	finalized := m.usageFactFinalizedHour(time.Now())
	if err := m.usageFactsStore().Create(&FinanceInternalAccountFactState{
		ID: financeInternalFactStateID, ConfigHash: financeInternalAccountHash(accounts), StartHourTs: start,
		NextHourTs: finalized, LastCompletedHour: finalized - 3600, Status: "caught_up", UpdatedAt: time.Now().Unix(),
	}).Error; err != nil {
		t.Fatal(err)
	}
	report, err := m.buildChannelManagementReport(context.Background(), stabilityScope{FromTs: hour, ToTs: hour + 3600}, hour+7200, false)
	if err != nil {
		t.Fatal(err)
	}
	if report.Summary.Usage.Requests != 3 || report.Summary.Usage.Tokens != 300 || report.Summary.Usage.CostUSD != 6 {
		t.Fatalf("configured internal account remained in channel report: %+v", report.Summary.Usage)
	}
	if report.InternalAccounts.Status != "caught_up" {
		t.Fatalf("unexpected internal-account status: %+v", report.InternalAccounts)
	}
	// A closed historical range remains complete while the global tail is still
	// backfilling. The sync projection must retain the same scope contract.
	if err := m.usageFactsStore().Model(&FinanceInternalAccountFactState{}).Where("id=?", financeInternalFactStateID).
		Update("next_hour_ts", hour+3600).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&ChannelUpstreamAccount{Domain: "example.test", Provider: upstreamProviderNewAPI, Enabled: true, UsageSyncEnabled: true}).Error; err != nil {
		t.Fatal(err)
	}
	scope := stabilityScope{FromTs: hour, ToTs: hour + 3600}
	// Outside the channel cost closure whitelist the pairing can never be
	// verified: that is reported as a scope limit, not as pending ownership.
	outside, err := m.buildChannelDataStatus(context.Background(), scope, hour+7200)
	if err != nil {
		t.Fatal(err)
	}
	if got := outside.Domains[0].UpstreamUsage; got.InternalFilterStatus != channelInternalCostOutsideClosure || len(got.InternalFilterReasons) != 0 || got.BusinessCostAvailable {
		t.Fatalf("outside closure: %+v", got)
	}
	m.cfg.ChannelCostClosureEnabled, m.cfg.ChannelCostClosureDomains = true, []string{"example.test"}
	report, err = m.buildChannelManagementReport(context.Background(), scope, hour+7200, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Exec("PRAGMA query_only=ON").Error; err != nil {
		t.Fatal(err)
	}
	status, err := m.buildChannelDataStatus(context.Background(), scope, hour+7200)
	if err != nil {
		t.Fatal(err)
	}
	if !report.InternalScopeComplete || !status.InternalScopeComplete || status.InternalAccounts.Status != "backfilling" {
		t.Fatalf("historical range mislabeled: %+v", status.InternalAccounts)
	}
	if len(report.Domains) != 1 || len(status.Domains) != 1 || !reflect.DeepEqual(report.Domains[0].UpstreamUsage, status.Domains[0].UpstreamUsage) {
		t.Fatal("sync and channel cost evidence differ")
	}
	// No cost publication exists for the pair, so the owner falls back to the
	// channel's own upstream: the pair is unverified for that upstream only,
	// not an unknown owner that would mark every upstream.
	if got := status.Domains[0].UpstreamUsage.InternalFilterReasons; !reflect.DeepEqual(got, []string{channelInternalPairingUnverified}) {
		t.Fatalf("unverified pairing not attributed to the channel's upstream: %v", got)
	}
}

func TestExcludeFinanceGiftUsersPreventsDoubleDeduction(t *testing.T) {
	result := financeGiftAllocationResult{Coverage: financeGiftCoverageView{FromTs: 0, ToTs: 3600, Complete: true}, ledger: []financecredit.LedgerEvent{
		{UserID: 7, At: 10, Sequence: 1, Kind: financecredit.EventTrialGiftGrant, AmountMicroUSD: 2_000_000},
		{UserID: 7, At: 20, Sequence: 2, Kind: financecredit.EventNetUsage, AmountMicroUSD: 1_000_000},
		{UserID: 8, At: 10, Sequence: 3, Kind: financecredit.EventTrialGiftGrant, AmountMicroUSD: 2_000_000},
		{UserID: 8, At: 20, Sequence: 4, Kind: financecredit.EventNetUsage, AmountMicroUSD: 500_000},
	}}
	filtered, err := excludeFinanceGiftUsers(result, map[int64]bool{7: true})
	if err != nil {
		t.Fatal(err)
	}
	if filtered.Allocation.PeriodGiftConsumptionMicroUSD != 500_000 || filtered.Coverage.GiftUsers != 1 || filtered.Coverage.EligibleGrants != 1 {
		t.Fatalf("internal gift usage was still deducted: %+v", filtered)
	}
}

// Missing sampler hours make internal facts exceed the sampled row. The row is
// clamped and the shortfall reported with its hours; the report never fails.
func TestChannelInternalUsageShortfallIsReportedNotFatal(t *testing.T) {
	row := channelManagementUsageRow{ChannelID: 195, Grp: "internal", Requests: 1, Tokens: 4236, Quota: 1491}
	shortfall, short := subtractChannelInternalUsage(&row, channelInternalUsageFact{Requests: 5, Tokens: 21182, Quota: 7709})
	if !short || row.Requests != 0 || row.Tokens != 0 || row.Quota != 0 ||
		shortfall.Requests != 4 || shortfall.Tokens != 16946 || shortfall.Quota != 6218 {
		t.Fatalf("row=%+v shortfall=%+v", row, shortfall)
	}
	internal := financeConfiguredInternalEvidence{Complete: true, Accounts: 1, Rows: []FinanceInternalAccountHourFact{
		{HourTs: 3600, ChannelID: 195, Grp: "internal", Requests: 2, Tokens: 10, ConsumeQuota: 10},
		{HourTs: 7200, ChannelID: 195, Grp: "internal", Requests: 3, Tokens: 10, ConsumeQuota: 10},
		{HourTs: 7200, ChannelID: 9, Grp: "internal", Requests: 9, Tokens: 9, ConsumeQuota: 9},
	}}
	sampled := map[int64]channelInternalUsageFact{3600: {Requests: 2, Tokens: 10, Quota: 10}, 7200: {Requests: 1, Tokens: 10, Quota: 10}}
	hours, truncated := channelInternalShortfallHours(internal, sampled, 195, "internal")
	if truncated || len(hours) != 1 || hours[0] != 7200 {
		t.Fatalf("short hours = %v truncated=%v", hours, truncated)
	}
}

// Gap hours: sampled rows whose group differs only by spaces are added, not
// overwritten; past the row limit no partial hour list is shown.
func TestLocateChannelDataWarningHoursTrimmedGroupsAndLimit(t *testing.T) {
	m := newStabilityTestMonitor(t)
	if err := m.storeDB.Create(&[]StabilityHourSample{
		{HourTs: 3600, ChannelID: 195, ModelName: "a", Grp: "internal", TrafficClassVersion: 7, Success: 1, Tokens: 5, Quota: 5},
		{HourTs: 3600, ChannelID: 195, ModelName: "a", Grp: "internal ", TrafficClassVersion: 7, Success: 1, Tokens: 5, Quota: 5},
		{HourTs: 7200, ChannelID: 195, ModelName: "a", Grp: "internal", TrafficClassVersion: 7, Success: 1, Tokens: 10, Quota: 10},
	}).Error; err != nil {
		t.Fatal(err)
	}
	internal := financeConfiguredInternalEvidence{Complete: true, Accounts: 1, Rows: []FinanceInternalAccountHourFact{
		{HourTs: 3600, ChannelID: 195, Grp: "internal", Requests: 2, Tokens: 10, ConsumeQuota: 10},
		{HourTs: 7200, ChannelID: 195, Grp: "internal", Requests: 3, Tokens: 10, ConsumeQuota: 10},
	}}
	scope := stabilityScope{FromTs: 0, ToTs: 3 * 3600}
	warnings := []ChannelManagementDataWarning{{ChannelID: 195, Group: "internal"}}
	if err := m.locateChannelDataWarningHours(context.Background(), scope, internal, warnings); err != nil {
		t.Fatal(err)
	}
	if len(warnings[0].Hours) != 1 || warnings[0].Hours[0] != 7200 || warnings[0].HoursTruncated {
		t.Fatalf("hours = %v truncated=%v (hour 3600 is fully sampled across both group spellings)", warnings[0].Hours, warnings[0].HoursTruncated)
	}
	// One INSERT ... SELECT for the over-limit hours (thousands of ORM inserts
	// are slow under the race detector).
	if err := m.storeDB.Exec(`WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i < ?)
		INSERT INTO stability_hour_samples (hour_ts, channel_id, model_name, grp, traffic_class_version, success)
		SELECT (10+i)*3600, 195, 'a', 'internal', 7, 1 FROM n`, maxChannelManagementRows).Error; err != nil {
		t.Fatal(err)
	}
	scope.ToTs = int64(20+maxChannelManagementRows) * 3600
	warnings = []ChannelManagementDataWarning{{ChannelID: 195, Group: "internal", Hours: []int64{1}}}
	if err := m.locateChannelDataWarningHours(context.Background(), scope, internal, warnings); err != nil {
		t.Fatal(err)
	}
	if len(warnings[0].Hours) != 0 || !warnings[0].HoursTruncated {
		t.Fatalf("over the row limit: hours=%v truncated=%v", warnings[0].Hours, warnings[0].HoursTruncated)
	}
}
