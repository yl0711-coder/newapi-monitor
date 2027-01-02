package monitor

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"gorm.io/gorm"
)

// localWritePriority is deliberately small. Token coverage keeps the
// continuous prefix moving, while aged lower-priority requests are promoted
// after a bounded wait.
type localWritePriority uint8

const (
	localWriteBackground localWritePriority = iota
	localWriteNormal
	localWriteTokenCoverage
)

const localWriteAging = 2 * time.Second

type localWriteRetryStats struct {
	Attempts                   int
	Wait                       time.Duration
	Queue, Begin, Body, Finish time.Duration
	Stage                      string
}

type localWriteRequest struct {
	ctx      context.Context
	priority localWritePriority
	queuedAt time.Time
	sequence uint64
	claimed  atomic.Bool
	callers  [6]uintptr // Resolved only when the write was slow.
	write    func(*gorm.DB) error
	result   chan localWriteResult
}

type localWriteResult struct {
	err   error
	stats localWriteRetryStats
}

func (m *Monitor) initLocalWriteScheduler() {
	if m == nil {
		return
	}
	m.localWriteInitOnce.Do(func() {
		m.localWriteRequests = make(chan *localWriteRequest)
		m.localWriteStop = make(chan struct{})
		m.localWriteDone = make(chan struct{})
		m.goGuarded("local_write_loop", m.localWriteLoop)
	})
}

func (m *Monitor) localWriteLoop() {
	defer close(m.localWriteDone)
	queue := make([]*localWriteRequest, 0, 8)
	var sequence uint64
	for {
		if len(queue) == 0 {
			select {
			case req := <-m.localWriteRequests:
				if req != nil {
					sequence++
					req.sequence = sequence
					queue = append(queue, req)
				}
			case <-m.localWriteStop:
				return
			}
		}
		for {
			select {
			case req := <-m.localWriteRequests:
				if req != nil {
					sequence++
					req.sequence = sequence
					queue = append(queue, req)
				}
			default:
				goto drained
			}
		}
	drained:
		if len(queue) == 0 {
			continue
		}
		if m.localWriteClosed.Load() {
			m.cancelLocalWriteQueue(queue)
			return
		}
		index := chooseLocalWrite(queue, time.Now())
		req := queue[index]
		queue = append(queue[:index], queue[index+1:]...)
		if !req.claimed.CompareAndSwap(false, true) {
			continue
		}
		result := m.guardedLocalWrite(req)
		s := result.stats
		if s.Begin+s.Body+s.Finish >= 500*time.Millisecond {
			slog.Warn("Shared SQLite writer elapsed", "task", req.task(), "phase", m.tokenBackupPhase(), "priority", req.priority, "stage", s.Stage, "begin_us", s.Begin.Microseconds(), "body_us", s.Body.Microseconds(), "finish_us", s.Finish.Microseconds(), "attempts", s.Attempts, "failure", localWriteFailureType(result.err))
		}
		req.result <- result
	}
}

// task names the functions that queued the write, nearest first.
func (r *localWriteRequest) task() string {
	var names []string
	n := 0
	for n < len(r.callers) && r.callers[n] != 0 {
		n++
	}
	if n == 0 {
		return ""
	}
	frames := runtime.CallersFrames(r.callers[:n])
	for {
		f, more := frames.Next()
		name := filepath.Base(f.Function)
		name = name[strings.LastIndex(name, ")")+1:]
		name = strings.TrimPrefix(strings.TrimPrefix(name, "monitor"), ".")
		if name != "" && name != "runLocalWrite" && len(names) < 3 {
			names = append(names, name)
		}
		if !more {
			return strings.Join(names, "<")
		}
	}
}

// Recovery must run on the writer goroutine, outside GORM's rollback defer.
// A panic fails just this request. It must never retry a partly run callback.
func (m *Monitor) guardedLocalWrite(req *localWriteRequest) (result localWriteResult) {
	stats := &result.stats
	stats.Queue, stats.Stage = time.Since(req.queuedAt), "queue"
	if m.runGuarded("local_write", func() {
		// The shared guard logs and alerts on its panic value. Keep callback
		// payloads out of both, while retaining the stack and ready signal.
		defer func() {
			if recover() != nil {
				panic(errBackgroundTaskPanicked)
			}
		}()
		result.err = retryUpstreamLocalStoreWithStats(req.ctx, func() error {
			return m.executeLocalWrite(req, stats)
		}, stats)
	}) {
		result.err = errBackgroundTaskPanicked
	}
	return result
}

// Measure lock acquisition separately from the callback and commit/rollback.
func (m *Monitor) executeLocalWrite(req *localWriteRequest, stats *localWriteRetryStats) error {
	return executeStoreWrite(m.queuedWriteStore(), req, stats)
}

func executeStoreWrite(db *gorm.DB, req *localWriteRequest, stats *localWriteRetryStats) error {
	start := time.Now()
	stats.Stage = "begin"
	var end time.Time
	defer func() {
		if end.IsZero() {
			stats.Begin += time.Since(start)
		} else {
			stats.Finish += time.Since(end)
		}
	}()
	err := db.WithContext(req.ctx).Transaction(func(tx *gorm.DB) error {
		stats.Begin += time.Since(start)
		stats.Stage = "write"
		body := time.Now()
		defer func() {
			end = time.Now()
			stats.Body += end.Sub(body)
		}()
		err := req.write(tx)
		if err == nil {
			stats.Stage = "commit"
		}
		return err
	})
	if err == nil {
		stats.Stage = ""
	} else if req.ctx.Err() != nil && localSQLiteInterrupted(err) {
		// Preserve both SQLite's failure and the budget that interrupted it.
		return errors.Join(req.ctx.Err(), err)
	}
	return err
}

func (m *Monitor) cancelLocalWriteQueue(queue []*localWriteRequest) {
	for _, req := range queue {
		if req == nil {
			continue
		}
		req.result <- localWriteResult{err: context.Canceled, stats: localWriteRetryStats{Queue: time.Since(req.queuedAt), Stage: "queue"}}
	}
}

func chooseLocalWrite(queue []*localWriteRequest, now time.Time) int {
	oldest := -1
	urgent := -1
	best := -1
	for i, req := range queue {
		if req == nil {
			continue
		}
		if oldest < 0 || req.queuedAt.Before(queue[oldest].queuedAt) ||
			req.queuedAt.Equal(queue[oldest].queuedAt) && req.sequence < queue[oldest].sequence {
			oldest = i
		}
		// A short background write (minute coverage or bounded retention)
		// needs a chance to finish before another long batch starts. Keep
		// the original order on admission and for all fully aged requests.
		if req.priority == localWriteBackground && req.ctx != nil && !req.queuedAt.IsZero() && now.Sub(req.queuedAt) >= localWriteAging/8 {
			if end, ok := req.ctx.Deadline(); ok && end.After(now) && end.Sub(now) <= localWriteAging+localWriteAging/8 &&
				(urgent < 0 || req.sequence < queue[urgent].sequence) {
				urgent = i
			}
		}
		if best < 0 || req.priority > queue[best].priority ||
			req.priority == queue[best].priority && req.sequence < queue[best].sequence {
			best = i
		}
	}
	if oldest >= 0 && !queue[oldest].queuedAt.IsZero() && now.Sub(queue[oldest].queuedAt) >= localWriteAging {
		return oldest
	}
	if urgent >= 0 {
		return urgent
	}
	return best
}

func (m *Monitor) runLocalWrite(ctx context.Context, priority localWritePriority, write func(*gorm.DB) error) error {
	_, err := m.runLocalWriteWithStats(ctx, priority, write)
	return err
}

func (m *Monitor) runLocalWriteWithStats(ctx context.Context, priority localWritePriority, write func(*gorm.DB) error) (localWriteRetryStats, error) {
	if m == nil || m.storeDB == nil {
		return localWriteRetryStats{Stage: "queue"}, errors.New("本地存储未打开")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return localWriteRetryStats{Stage: "queue"}, err
	}
	if m.localWriteClosed.Load() {
		return localWriteRetryStats{Stage: "queue"}, errors.New("本地写入调度已关闭")
	}
	m.initLocalWriteScheduler()
	if m.localWriteRequests == nil {
		return localWriteRetryStats{Stage: "queue"}, errors.New("本地写入调度未初始化")
	}
	req := &localWriteRequest{ctx: ctx, priority: priority, queuedAt: time.Now(), write: write, result: make(chan localWriteResult, 1)}
	runtime.Callers(2, req.callers[:])
	select {
	case m.localWriteRequests <- req:
	case <-ctx.Done():
		return localWriteRetryStats{Queue: time.Since(req.queuedAt), Stage: "queue"}, ctx.Err()
	case <-m.localWriteStop:
		return localWriteRetryStats{Queue: time.Since(req.queuedAt), Stage: "queue"}, context.Canceled
	}
	select {
	case result := <-req.result:
		return result.stats, result.err
	case <-ctx.Done():
		// Abandon only a queued callback. An accepted callback still owns
		// caller buffers until the transaction commits or rolls back.
		if req.claimed.CompareAndSwap(false, true) {
			return localWriteRetryStats{Queue: time.Since(req.queuedAt), Stage: "queue"}, ctx.Err()
		}
		result := <-req.result
		return result.stats, result.err
	}
}

func (m *Monitor) closeLocalWriteScheduler() {
	if m == nil {
		return
	}
	m.localWriteClosed.Store(true)
	m.localWriteInitOnce.Do(func() {})
	if m.localWriteStop == nil {
		return
	}
	m.localWriteStopOnce.Do(func() { close(m.localWriteStop) })
	<-m.localWriteDone
}

func localSQLiteInterrupted(err error) bool {
	var coded interface{ Code() int }
	return errors.As(err, &coded) && coded.Code()&255 == 9 // SQLITE_INTERRUPT
}

func localWriteFailureType(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, errBackgroundTaskPanicked) {
		return "callback_panic"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "context_deadline"
	}
	if errors.Is(err, context.Canceled) {
		return "context_canceled"
	}
	if localSQLiteInterrupted(err) {
		return "sqlite_interrupt"
	}
	if isUpstreamUsageLocalStoreBusy(err) || stabilityLocalWriteBusy(err) {
		return "sqlite_busy"
	}
	if errors.Is(err, errTokenMeterCapacity) {
		return "capacity"
	}
	if errors.Is(err, errTokenMeterLease) {
		return "lease_lost"
	}
	return "local_store_error"
}
