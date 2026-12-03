package monitor

import (
	"context"
	"testing"
	"time"
)

// One failed cursor load (e.g. SQLITE_BUSY while the writer is busy at
// startup) used to end the CloudWatch Nginx goroutine until the next restart.
func TestCloudWatchNginxCursorLoadRetriesAfterFailure(t *testing.T) {
	m := newTestMonitor(t)
	m.cfg.CloudWatchNginxPollSeconds = 1
	if err := m.storeDB.Migrator().DropTable(&CloudWatchNginxCursor{}); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		_ = m.storeDB.AutoMigrate(&CloudWatchNginxCursor{})
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started := time.Now()
	if _, ok := m.loadCloudWatchNginxCursorWithRetry(ctx); !ok {
		t.Fatal("cursor load must be retried until it succeeds")
	}
	if time.Since(started) < 900*time.Millisecond {
		t.Fatal("the first load was expected to fail and wait one retry interval")
	}
	cancelled, stop := context.WithCancel(context.Background())
	stop()
	if err := m.storeDB.Migrator().DropTable(&CloudWatchNginxCursor{}); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.loadCloudWatchNginxCursorWithRetry(cancelled); ok {
		t.Fatal("shutdown must end the retry loop")
	}
}
