package monitor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"syscall"
	"time"
)

// snapshotOperation emits bounded metadata only: no paths, SQL, rows, secrets
// or raw error messages. Start records identify a blocked operation even if a
// process is terminated before the matching finish record can be written.
func (t *startupTimer) snapshotOperation(ctx context.Context, phase, role string, run func() error) error {
	start := time.Now()
	if t != nil {
		t.log().InfoContext(ctx, "启动快照分段耗时", "phase", phase, "role", role, "event", "start")
	}
	err := ctx.Err()
	if err == nil {
		err = run()
	}
	if err != nil && ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
		err = errors.Join(ctx.Err(), err)
	}
	if t != nil {
		t.log().InfoContext(ctx, "启动快照分段耗时", "phase", phase, "role", role, "event", "finish",
			"elapsed_ms", time.Since(start).Milliseconds(), "ok", err == nil,
			"error_class", startupErrorClass(err))
	}
	return err
}

func startupErrorClass(err error) string {
	switch {
	case err == nil:
		return "none"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, syscall.ENOSPC):
		return "disk_full"
	case errors.Is(err, os.ErrPermission):
		return "permission"
	case errors.Is(err, io.ErrShortWrite):
		return "short_write"
	default:
		return "operation_failed"
	}
}

// startupTimer records startup timing before the HTTP listeners open.
type startupTimer struct {
	start, last time.Time
	logger      *slog.Logger
}

func (t *startupTimer) log() *slog.Logger {
	if t.logger != nil {
		return t.logger
	}
	return slog.Default()
}

func newStartupTimer() *startupTimer {
	now := time.Now()
	return &startupTimer{start: now, last: now}
}

// mark logs the time since the previous mark and since the timer started.
func (t *startupTimer) mark(phase string) {
	if t == nil {
		return
	}
	now := time.Now()
	t.log().Info("启动阶段耗时", "phase", phase,
		"elapsed_ms", now.Sub(t.last).Milliseconds(), "total_ms", now.Sub(t.start).Milliseconds())
	t.last = now
}

// snapshotStep reports an inner step without changing the outer startup marks.
func (t *startupTimer) snapshotStep(phase string, began time.Time, err error) {
	if t != nil {
		t.log().Info("启动快照分段耗时", "phase", phase, "elapsed_ms", time.Since(began).Milliseconds(), "ok", err == nil)
	}
}

// StartupMark records a startup phase from outside the package (main).
func (m *Monitor) StartupMark(phase string) {
	if m != nil {
		m.startupTimer.mark(phase)
	}
}
