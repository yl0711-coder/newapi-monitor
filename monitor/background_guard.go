package monitor

// background_guard.go: a panic in one background task must not take the whole
// process (pages, portal, every other collector) down with it. Go cannot
// recover a panic from another goroutine, so each background goroutine starts
// through one of these helpers:
//
//   - goSupervised: long-running loops. A panic is recovered, logged with its
//     stack, alerted, surfaced in /ready, and the loop is started again after a
//     growing delay. A loop that returns normally (context done, feature off)
//     is not restarted.
//   - goGuarded: one-shot tasks. A panic is recovered and reported the same
//     way; the task is not retried, so callers keep their own retry policy.
//
// Deferred calls inside the task (wg.Done, running flags, lease release) still
// run while the panic unwinds, before the recover here.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"
)

const (
	backgroundPanicStackLimit  = 16 << 10
	backgroundPanicReadyWindow = 6 * time.Hour
	backgroundPanicAlertKind   = "infra_background_panic"
)

var backgroundRestartDelays = []time.Duration{10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute}

type backgroundPanicRecord struct {
	Task  string `json:"task"`
	At    int64  `json:"at"`
	Count int64  `json:"count"`
}

type backgroundPanicState struct {
	mu    sync.Mutex
	count int64
	last  backgroundPanicRecord
}

// runGuarded runs fn on the current goroutine and reports whether it panicked.
func (m *Monitor) runGuarded(task string, fn func()) (panicked bool) {
	defer func() {
		if value := recover(); value != nil {
			panicked = true
			m.recordBackgroundPanic(task, value, debug.Stack())
		}
	}()
	fn()
	return false
}

func (m *Monitor) goGuarded(task string, fn func()) {
	go m.runGuarded(task, fn)
}

func (m *Monitor) goSupervised(ctx context.Context, task string, fn func(context.Context)) {
	go m.superviseBackground(ctx, task, fn)
}

func (m *Monitor) superviseBackground(ctx context.Context, task string, fn func(context.Context)) {
	for attempt := 0; ; attempt++ {
		if !m.runGuarded(task, func() { fn(ctx) }) || ctx.Err() != nil {
			return
		}
		delay := backgroundRestartDelays[min(attempt, len(backgroundRestartDelays)-1)]
		slog.Error("后台任务异常退出，稍后自动重启", "task", task, "restart_in", delay.String())
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (m *Monitor) recordBackgroundPanic(task string, value any, stack []byte) {
	if len(stack) > backgroundPanicStackLimit {
		stack = stack[:backgroundPanicStackLimit]
	}
	now := time.Now().Unix()
	if m == nil {
		slog.Error("后台任务发生异常，已拦截，未影响其他功能", "task", task, "panic", fmt.Sprint(value), "stack", string(stack))
		return
	}
	m.backgroundPanics.mu.Lock()
	m.backgroundPanics.count++
	m.backgroundPanics.last = backgroundPanicRecord{Task: task, At: now, Count: m.backgroundPanics.count}
	m.backgroundPanics.mu.Unlock()
	slog.Error("后台任务发生异常，已拦截，未影响其他功能", "task", task, "panic", fmt.Sprint(value), "stack", string(stack))
	if m.cfg.AlertsDisabled || m.storeDB == nil {
		return
	}
	// Alerting must never turn a recovered panic into a new one.
	defer func() { _ = recover() }()
	subject := fmt.Sprintf("monitor 后台任务 %s 发生异常，已拦截", task)
	body := subject + "\n\n异常：" + fmt.Sprint(value) +
		"\n\n该任务已停止本轮并按策略自动重启，网页、客户门户和其他后台任务不受影响。完整堆栈见 monitor 日志（level=ERROR，task=" + task + "）。"
	m.fire(m.loadAlertConfig(), backgroundPanicAlertKind, task, subject, body, now)
}

func (m *Monitor) lastBackgroundPanic() (backgroundPanicRecord, bool) {
	if m == nil {
		return backgroundPanicRecord{}, false
	}
	m.backgroundPanics.mu.Lock()
	defer m.backgroundPanics.mu.Unlock()
	return m.backgroundPanics.last, m.backgroundPanics.count > 0
}

// appendRuntimeReadyReasons holds /ready reasons that come from in-process
// runtime state rather than from stores or collectors.
func (m *Monitor) appendRuntimeReadyReasons(reasons []string, now time.Time) []string {
	if m.usageCache != nil && m.usageCache.remote != nil && m.usageCache.remoteBackoffUntil.Load() > now.UnixNano() {
		reasons = appendReason(reasons, "redis_degraded")
	}
	if last, ok := m.lastBackgroundPanic(); ok && now.Unix()-last.At < int64(backgroundPanicReadyWindow.Seconds()) {
		reasons = appendReason(reasons, "background_task_panicked")
	}
	return reasons
}

// errBackgroundTaskPanicked stands in for the result of a task whose panic was
// recovered, so a caller waiting on that result fails the item instead of
// treating a missing value as success or waiting forever.
var errBackgroundTaskPanicked = errors.New("后台任务异常，已拦截")
