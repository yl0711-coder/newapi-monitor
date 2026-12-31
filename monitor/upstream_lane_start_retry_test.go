package monitor

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestUpstreamLaneStartCountRetriesInsteadOfGivingUp(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	prev := upstreamLaneStartRetry
	upstreamLaneStartRetry = 50 * time.Millisecond
	t.Cleanup(func() { upstreamLaneStartRetry = prev })
	if err := m.storeDB.Migrator().DropTable(&ChannelUpstreamAccount{}); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(200 * time.Millisecond)
		// One transaction, so the retry never reads the table before its row.
		_ = m.storeDB.Transaction(func(tx *gorm.DB) error {
			if err := tx.AutoMigrate(&ChannelUpstreamAccount{}); err != nil {
				return err
			}
			return tx.Create(&ChannelUpstreamAccount{Domain: "example.com", Provider: upstreamProviderNewAPI}).Error
		})
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if n, ok := m.countUpstreamAccountsWithRetry(ctx); !ok || n != 1 {
		t.Fatalf("count=%d ok=%v: a failed read must be retried, not stop the lanes for the epoch", n, ok)
	}
	done, stop := context.WithCancel(context.Background())
	stop()
	if err := m.storeDB.Migrator().DropTable(&ChannelUpstreamAccount{}); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.countUpstreamAccountsWithRetry(done); ok {
		t.Fatal("the end of the source epoch must end the retry")
	}
}
