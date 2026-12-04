package monitor

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestTokenForceHistoryFirstWindowTimeoutBacksOffInsteadOfPausing(t *testing.T) {
	queued := &upstreamLocalQueueError{err: context.DeadlineExceeded}
	if _, pause := upstreamPauseRetryAt(queued, 1000); !pause {
		t.Fatal("precondition: a local queue timeout is booked as a 10 s pause")
	}
	converted := tokenForceHistoryWindowTooLarge(queued)
	if _, pause := upstreamPauseRetryAt(converted, 1000); pause || isUpstreamLocalQueueTimeout(converted) {
		t.Fatalf("an unfinished first window must enter normal backoff, got %v", converted)
	}
	other := errors.New("upstream 500")
	if tokenForceHistoryWindowTooLarge(other) != other { //nolint:errorlint // Identity check: other errors must be returned as the same value, not wrapped.
		t.Fatal("other errors must be returned unchanged")
	}
}

func TestTokenForceHistoryFirstWindowQueueTimeoutCountsAsFailure(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	now := time.Date(2026, 11, 12, 7, 30, 0, 0, cstLocation).Unix()
	from := time.Date(2026, 11, 9, 12, 0, 0, 0, cstLocation).Unix()
	row := tokenForceHistoryRow("hainahn.test", from)
	plan := upstreamUsageSyncPlan{backfillFrom: from, backfillTo: from + 3600}
	syncUsage := func(context.Context, int64, int64, *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
		return upstreamUsageResult{}, &upstreamLocalQueueError{err: context.DeadlineExceeded}
	}
	retryAt := int64(0)
	before := row.UsageBackfillConsecutiveFails
	err := m.syncTokenForceHistoryWindows(context.Background(), &row, plan, now, nil, syncUsage, &retryAt, noTokenForceHistorySecrets)
	// Before the fix: fails unchanged and retry in 10 s, every 10 s, forever.
	if err == nil || row.UsageBackfillCursor != from || row.UsageBackfillConsecutiveFails != before+1 || row.UsageBackfillNextSyncAt <= now+60 {
		t.Fatalf("a window that cannot finish in one round must back off as a failure: err=%v fails=%d next=%d", err, row.UsageBackfillConsecutiveFails, row.UsageBackfillNextSyncAt-now)
	}
}

func TestTokenForceHistoryKeepsYieldAfterProgress(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	row := &ChannelUpstreamAccount{Domain: "hainahn.com", Provider: upstreamProviderTokenForce}
	today := cstDayStart(1796227200 + 3600)
	plan := upstreamUsageSyncPlan{backfillFrom: today - 3*3600}
	calls := 0
	syncUsage := func(_ context.Context, from, to int64, _ *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
		calls++
		if calls == 1 {
			return upstreamUsageResult{}, nil
		}
		return upstreamUsageResult{}, &upstreamLocalQueueError{err: context.DeadlineExceeded}
	}
	var retryAt int64
	err := m.syncTokenForceHistoryWindows(context.Background(), row, plan, today+3600, nil, syncUsage, &retryAt, func() []string { return nil })
	if err != nil || row.UsageBackfillCursor != plan.backfillFrom+3600 || row.UsageBackfillConsecutiveFails != 0 {
		t.Fatalf("a committed window followed by a time-out is a healthy yield: err=%v cursor=%d fails=%d", err, row.UsageBackfillCursor, row.UsageBackfillConsecutiveFails)
	}
}
