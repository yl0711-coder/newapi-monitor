package monitor

import (
	"context"
	"time"

	"gorm.io/gorm"
)

// upstreamLocalStoreBetweenRetries is a test seam: it runs after a busy
// attempt has finished and before the next one starts. Nil in production.
var upstreamLocalStoreBetweenRetries func()

// Shared by verified, idempotent local writes only. Never include an upstream
// HTTP request or credential refresh in operation. Each attempt must own and
// finish its transaction before returning (and before waiting).
func retryUpstreamLocalStore(ctx context.Context, operation func() error) error {
	return retryUpstreamLocalStoreWithStats(ctx, operation, nil)
}

func retryUpstreamLocalStoreWithStats(ctx context.Context, operation func() error, stats *localWriteRetryStats) error {
	delays := [...]time.Duration{50 * time.Millisecond, 150 * time.Millisecond, 500 * time.Millisecond}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if stats != nil {
			stats.Attempts++
		}
		err := operation()
		if err == nil || (!isUpstreamUsageLocalStoreBusy(err) && !stabilityLocalWriteBusy(err)) || attempt >= len(delays) {
			return err
		}
		if upstreamLocalStoreBetweenRetries != nil {
			upstreamLocalStoreBetweenRetries()
		}
		started := time.Now()
		timer := time.NewTimer(delays[attempt])
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		if stats != nil {
			stats.Wait += time.Since(started)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// retryUpstreamAccountWrite runs one main-store transaction for an account
// change and repeats it briefly while another writer holds the SQLite lock.
// Only the local transaction is repeated; credential checks against the
// upstream have already finished. The row is restored before each attempt
// because the transaction may adjust it.
func (m *Monitor) retryUpstreamAccountWrite(ctx context.Context, row *ChannelUpstreamAccount, write func(*gorm.DB) error) error {
	original := *row
	return retryUpstreamLocalStore(ctx, func() error {
		*row = original
		return m.storeDB.WithContext(ctx).Transaction(write)
	})
}
