package monitor

import (
	"context"
	"testing"
)

// Production: a long report range failed with "too many SQL variables"
// because each unpublished hour x channel added the channel ID again to one
// IN list. 33 000 hours of one channel exceed SQLite's 32 766 variables.
func TestFinanceInternalCostEvidenceDeduplicatesUnownedChannels(t *testing.T) {
	m, scope, _ := dailyBillFixture(t)
	const hours = 33000
	scope.ToTs = scope.FromTs + hours*3600
	rows := make([]ChannelTestHourSample, 0, hours)
	for i := int64(0); i < hours; i++ {
		rows = append(rows, ChannelTestHourSample{HourTs: scope.FromTs + i*3600, ChannelID: 1, Requests: 1, TrafficClassVersion: stabilityTrafficClassificationVersion})
	}
	if err := m.storeDB.CreateInBatches(rows, 2000).Error; err != nil {
		t.Fatal(err)
	}
	evidence, err := m.loadFinanceInternalCostEvidence(context.Background(), scope, financeConfiguredInternalEvidence{Complete: true, VerifiedScope: scope}, true)
	if err != nil {
		t.Fatalf("long range failed: %v", err)
	}
	if evidence.UnverifiedPairs != hours || evidence.UnverifiedReasons["channel_cost_not_published"] != hours {
		t.Fatalf("every unpublished pair must still be counted: %+v", evidence.UnverifiedReasons)
	}
}
