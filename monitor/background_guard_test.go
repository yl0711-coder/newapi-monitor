package monitor

import (
	"context"
	"database/sql"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunGuardedRecoversPanicAndRecordsIt(t *testing.T) {
	m := &Monitor{cfg: Settings{AlertsDisabled: true}}
	ran := false
	if m.runGuarded("ok", func() { ran = true }) || !ran {
		t.Fatal("a normal task was reported as panicked")
	}
	if _, ok := m.lastBackgroundPanic(); ok {
		t.Fatal("a normal task recorded a panic")
	}
	cleaned := false
	if !m.runGuarded("token_detection", func() {
		defer func() { cleaned = true }()
		var missing *sql.Conn
		_ = missing.Close()
		panic("unreachable")
	}) {
		t.Fatal("panic was not reported")
	}
	last, ok := m.lastBackgroundPanic()
	if !ok || last.Task != "token_detection" || last.Count != 1 || !cleaned {
		t.Fatal("panic record or task defers missing", last, ok, cleaned)
	}
	reasons := m.appendRuntimeReadyReasons(nil, time.Now())
	if !slices.Contains(reasons, "background_task_panicked") {
		t.Fatal("recent panic is not visible in /ready", reasons)
	}
	if reasons := m.appendRuntimeReadyReasons(nil, time.Now().Add(backgroundPanicReadyWindow+time.Minute)); slices.Contains(reasons, "background_task_panicked") {
		t.Fatal("old panic stays in /ready forever", reasons)
	}
}

func TestGoSupervisedRestartsAfterPanicAndStopsOnNormalReturn(t *testing.T) {
	saved := backgroundRestartDelays
	backgroundRestartDelays = []time.Duration{time.Millisecond}
	defer func() { backgroundRestartDelays = saved }()
	m := &Monitor{cfg: Settings{AlertsDisabled: true}}
	var runs atomic.Int32
	done := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		defer close(done)
		m.superviseBackground(ctx, "loop", func(context.Context) {
			if runs.Add(1) < 3 {
				panic("boom")
			}
		})
	}()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("supervisor did not stop after the loop returned normally")
	}
	if runs.Load() != 3 {
		t.Fatal("loop was not restarted exactly until it returned", runs.Load())
	}
	if last, _ := m.lastBackgroundPanic(); last.Count != 2 {
		t.Fatal("each panic must be recorded", last)
	}
}

func TestGoSupervisedDoesNotRestartAfterCancel(t *testing.T) {
	m := &Monitor{cfg: Settings{AlertsDisabled: true}}
	ctx, cancel := context.WithCancel(context.Background())
	var runs atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.superviseBackground(ctx, "loop", func(context.Context) {
			runs.Add(1)
			cancel()
			panic("during shutdown")
		})
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("supervisor kept waiting after cancel")
	}
	if runs.Load() != 1 {
		t.Fatal("cancelled loop was restarted", runs.Load())
	}
}

func TestSourceEpochWorkerPanicEndsTheEpoch(t *testing.T) {
	m := &Monitor{cfg: Settings{AlertsDisabled: true}}
	ctx, cancel, group := m.newSourceEpoch(context.Background())
	defer cancel()
	var siblingStopped atomic.Bool
	group.Go(ctx, func(workerCtx context.Context) {
		<-workerCtx.Done()
		siblingStopped.Store(true)
	})
	group.Go(ctx, func(context.Context) { panic("worker bug") })
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("a panicking source worker did not end its epoch")
	}
	if drained, _ := group.SealAndWait(5 * time.Second); !drained || !siblingStopped.Load() {
		t.Fatal("epoch workers did not drain after the panic")
	}
	if last, ok := m.lastBackgroundPanic(); !ok || last.Task != "source_epoch_worker" {
		t.Fatal("source worker panic was not recorded", last)
	}
}
