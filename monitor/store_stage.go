package monitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"time"
)

type storeOperationKey struct{}

func storeOperationContext(ctx context.Context, operation string) context.Context {
	return context.WithValue(ctx, storeOperationKey{}, operation)
}

// Each slow gate has its own start, running and completion record. In
// particular, a deadline must identify the scan that exhausted its budget.
func runStoreStage(ctx context.Context, stage, path string, run func() error) error {
	start := time.Now()
	attrs := []any{"stage", stage, "store", filepath.Base(path)}
	if operation, ok := ctx.Value(storeOperationKey{}).(string); ok {
		attrs = append(attrs, "operation", operation)
	}
	if deadline, ok := ctx.Deadline(); ok {
		attrs = append(attrs, "budget_ms", max(0, time.Until(deadline).Milliseconds()))
	}
	logger := slog.With(attrs...)
	logger.Info("SQLite 阶段开始")
	done, stopped := make(chan struct{}), make(chan struct{})
	(*Monitor)(nil).goGuarded("sqlite_stage_progress", func() {
		defer close(stopped)
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		contextDone := ctx.Done()
		for {
			select {
			case <-done:
				return
			case <-contextDone:
				logger.Warn("SQLite 阶段已取消，等待实际操作停止", "elapsed_ms", time.Since(start).Milliseconds(), "timeout", errors.Is(ctx.Err(), context.DeadlineExceeded), "cancelled", errors.Is(ctx.Err(), context.Canceled))
				contextDone = nil
			case <-ticker.C:
				logger.Info("SQLite 阶段仍在执行", "elapsed_ms", time.Since(start).Milliseconds())
			}
		}
	})
	defer func() {
		close(done)
		<-stopped
	}()
	err := run()
	if ctxErr := ctx.Err(); ctxErr != nil {
		if err == nil {
			err = ctxErr
		} else if !errors.Is(err, ctxErr) {
			err = fmt.Errorf("%w: %w", ctxErr, err)
		}
	}
	elapsed := time.Since(start).Milliseconds()
	if err != nil {
		logger.Error("SQLite 阶段失败", "elapsed_ms", elapsed, "timeout", errors.Is(err, context.DeadlineExceeded), "cancelled", errors.Is(err, context.Canceled), "err", err)
	} else {
		logger.Info("SQLite 阶段完成", "elapsed_ms", elapsed)
	}
	return err
}
