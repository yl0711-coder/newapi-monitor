package monitor

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/go-sql-driver/mysql"
)

// One bounded, process-local sample per task. It contains no query parameters
// or raw errors. A failed page has timings but never changes its cursor.
type tokenMeterTaskTiming struct {
	BackupPhase         string `json:"backup_phase,omitempty"`
	WALBefore           int64  `json:"wal_bytes_before,omitempty"`
	WALAfter            int64  `json:"wal_bytes_after,omitempty"`
	ObservationUS       int64  `json:"observation_us,omitempty"`
	BulkUpdateUS        int64  `json:"bulk_update_us,omitempty"`
	BulkRows            int    `json:"bulk_rows,omitempty"`
	SlowestRowUS        int64  `json:"slowest_row_us,omitempty"`
	ReferenceUS         int64  `json:"reference_us,omitempty"`
	RevisionUS          int64  `json:"revision_us,omitempty"`
	PeerUS              int64  `json:"peer_us,omitempty"`
	ObservedAt          int64  `json:"observed_at"`
	Rows                int    `json:"rows"`
	SourceBytes         int    `json:"source_bytes,omitempty"`
	PageLimit           int    `json:"page_limit,omitempty"`
	LagSeconds          int64  `json:"lag_seconds,omitempty"`
	Status              string `json:"status"`
	Failure             string `json:"failure,omitempty"`
	WaitUS              int64  `json:"wait_us,omitempty"`
	SourceSQLUS         int64  `json:"source_sql_us,omitempty"`
	PoolIdle            int    `json:"pool_idle"`
	PoolInUse           int    `json:"pool_in_use"`
	PoolLimit           int    `json:"pool_limit,omitempty"`
	PoolWaits           int64  `json:"pool_waits,omitempty"`
	PoolWaitUS          int64  `json:"pool_wait_us,omitempty"`
	ConnectionUS        int64  `json:"connection_us,omitempty"`
	ExecuteUS           int64  `json:"execute_us,omitempty"`
	ReceiveUS           int64  `json:"receive_us,omitempty"`
	ProjectUS           int64  `json:"project_us,omitempty"`
	ClaimUS             int64  `json:"claim_us,omitempty"`
	ComputeUS           int64  `json:"compute_us,omitempty"`
	QueueUS             int64  `json:"queue_us,omitempty"`
	BeginUS             int64  `json:"begin_us,omitempty"`
	BodyUS              int64  `json:"body_us,omitempty"`
	FinishUS            int64  `json:"finish_us,omitempty"`
	WriteUS             int64  `json:"write_us,omitempty"`
	TransactionAttempts int    `json:"transaction_attempts,omitempty"`
	TransactionWaitUS   int64  `json:"transaction_wait_us,omitempty"`
	FailureStage        string `json:"failure_stage,omitempty"`
	FailureType         string `json:"failure_type,omitempty"`
	FinalFailure        string `json:"final_failure,omitempty"`
	TransactionRows     int    `json:"transaction_rows,omitempty"`
	FirstAssessUS       int64  `json:"first_assess_us,omitempty"`
	EntryUS             int64  `json:"entry_us,omitempty"`
	AssessBatchUS       int64  `json:"assess_batch_us,omitempty"`
	DueReadUS           int64  `json:"due_read_us,omitempty"`
	PersistUS           int64  `json:"persist_us,omitempty"`
	WatermarkUS         int64  `json:"watermark_us,omitempty"`
	LocalStep           string `json:"local_step,omitempty"`
	FirstAssessRows     int    `json:"first_assess_rows"`
}

func (m *Monitor) tokenWALSize() int64 {
	path := m.cfg.StorePath
	if m.tokenMeterDB != nil && m.tokenMeterDB != m.storeDB {
		path = m.cfg.TokenMeterStorePath
	}
	if storeUsesFile(path) {
		if fi, err := os.Stat(path + "-wal"); err == nil {
			return fi.Size()
		}
	}
	return 0
}

func (s *tokenMeterTaskTiming) writeResult(stats localWriteRetryStats, rows int, err error) {
	s.TransactionAttempts = stats.Attempts
	s.TransactionRows = rows
	s.TransactionWaitUS = tokenMeterMicros(stats.Wait)
	s.QueueUS = tokenMeterMicros(stats.Queue)
	s.BeginUS = tokenMeterMicros(stats.Begin)
	s.BodyUS = tokenMeterMicros(stats.Body)
	s.FinishUS = tokenMeterMicros(stats.Finish)
	if err != nil {
		s.FailureStage = "local_" + stats.Stage
		s.FailureType = localWriteFailureType(err)
		s.FinalFailure = s.FailureType
	}
}

func (s *tokenMeterTaskTiming) firstDecisions(firstTimes map[int64]int64, previous map[int64]*TokenMeterFinding) {
	s.FirstAssessRows, s.FirstAssessUS = 0, 0
	for id, elapsed := range firstTimes {
		if previous[id] == nil {
			s.FirstAssessRows++
			s.FirstAssessUS += elapsed
		}
	}
}

func tokenMeterMicros(d time.Duration) int64 {
	if d == 0 {
		return 0
	}
	return max(int64(1), d.Microseconds())
}

func (m *Monitor) recordTokenMeterTiming(task string, sample tokenMeterTaskTiming) {
	sample.ObservedAt = time.Now().Unix()
	sample.Status = "success"
	if sample.Failure != "" {
		sample.Status = "failed"
	}
	l := &m.tokenMeterLifecycle
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.timings == nil {
		l.timings = make(map[string]tokenMeterTaskTiming, 4)
	}
	l.timings[task] = sample
	if sample.PageLimit > 0 && tokenSourceTask(task) && (sample.Failure == "" || sample.Failure == "source_receive_timeout" || sample.Failure == "source_execute_timeout" || sample.Failure == "capacity" || sample.Failure == "local_commit") {
		if l.nextPages == nil {
			l.nextPages = make(map[string]int, 4)
		}
		l.nextPages[task] = tokenMeterNextPageSize(tokenMeterPageLimit, &sample)
	}
}

func (m *Monitor) tokenMeterLastTiming(task string) *tokenMeterTaskTiming {
	l := &m.tokenMeterLifecycle
	l.mu.Lock()
	defer l.mu.Unlock()
	v, ok := l.timings[task]
	if !ok {
		return nil
	}
	return &v
}

func tokenMeterReadFailure(t backgroundSourceReadTiming, err error) string {
	code := "source_" + t.Stage
	if t.Query == 0 {
		code = "source_wait"
	}
	var server *mysql.MySQLError
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &server) && server.Number == 3024) {
		return code + "_timeout"
	}
	if errors.Is(err, context.Canceled) {
		return code + "_canceled"
	}
	return code
}

// Committed rows since process start. Future schedules are not due work.
// The authoritative queue and its delta come from two health snapshots.
type tokenMeterFlow struct {
	ScheduleOnly int64 `json:"schedule_only"`
	Superseded   int64 `json:"superseded"`
	EntryWake    int64 `json:"entry_wake"`
	PeerWake     int64 `json:"peer_wake"`
	RuleWake     int64 `json:"rule_wake"`
	ReceiptWake  int64 `json:"receipt_wake"`
	SourceWake   int64 `json:"source_wake"`
	Timed        int64 `json:"timed"`
	Added        int64 `json:"added"`
	First        int64 `json:"first_completed"`
	Rechecked    int64 `json:"rechecked"`
	Rescheduled  int64 `json:"requeued_after_recheck"`
	Scheduled    int64 `json:"scheduled_after_first"`
	Retired      int64 `json:"expired"`
	Deferred     int64 `json:"expiry_deferred"`
	Handled      int64 `json:"expiry_processed"`
}

func (m *Monitor) recordTokenFlow(added int64, expiry tokenExpiry) {
	l := &m.tokenMeterLifecycle
	l.mu.Lock()
	defer l.mu.Unlock()
	l.flow.Added += added
	l.flow.Retired += expiry.Deleted
	l.flow.Deferred += expiry.Deferred
	l.flow.Handled += expiry.handled()
}
func (m *Monitor) tokenFlow() tokenMeterFlow {
	l := &m.tokenMeterLifecycle
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.flow
}
func (m *Monitor) recordTokenDecisions(ds []tokenMeterDecision, now int64) {
	l := &m.tokenMeterLifecycle
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, d := range ds {
		if !d.saved {
			l.flow.Superseded++
			continue
		}
		if d.unchanged {
			l.flow.ScheduleOnly++
		}
		mask := d.before.WakeReasons
		if mask&tokenWakeEntry != 0 {
			l.flow.EntryWake++
		}
		if mask&tokenWakePeer != 0 {
			l.flow.PeerWake++
		}
		if mask&tokenWakeRule != 0 {
			l.flow.RuleWake++
		}
		if mask&tokenWakeVendor != 0 {
			l.flow.ReceiptWake++
		}
		if mask&tokenWakeSource != 0 {
			l.flow.SourceWake++
		}
		if mask == 0 && !d.initial {
			l.flow.Timed++
		}
		again := d.o.NextCheckAt > now && d.o.NextCheckAt < 1<<63-1
		if d.initial {
			l.flow.First++
			if again {
				l.flow.Scheduled++
			}
		} else {
			l.flow.Rechecked++
			if again {
				l.flow.Rescheduled++
			}
		}
	}
}
