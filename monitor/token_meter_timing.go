package monitor

import (
	"context"
	"errors"
	"time"

	"github.com/go-sql-driver/mysql"
)

// One bounded, process-local sample per task. It contains no query parameters
// or raw errors. A failed page has timings but never changes its cursor.
type tokenMeterTaskTiming struct {
	ObservedAt      int64  `json:"observed_at"`
	Rows            int    `json:"rows"`
	PageLimit       int    `json:"page_limit,omitempty"`
	LagSeconds      int64  `json:"lag_seconds,omitempty"`
	Status          string `json:"status"`
	Failure         string `json:"failure,omitempty"`
	WaitUS          int64  `json:"wait_us,omitempty"`
	SourceSQLUS     int64  `json:"source_sql_us,omitempty"`
	ConnectionUS    int64  `json:"connection_us,omitempty"`
	ExecuteUS       int64  `json:"execute_us,omitempty"`
	ReceiveUS       int64  `json:"receive_us,omitempty"`
	ProjectUS       int64  `json:"project_us,omitempty"`
	WriteUS         int64  `json:"write_us,omitempty"`
	FirstAssessUS   int64  `json:"first_assess_us,omitempty"`
	EntryUS         int64  `json:"entry_us,omitempty"`
	AssessBatchUS   int64  `json:"assess_batch_us,omitempty"`
	FirstAssessRows int    `json:"first_assess_rows"`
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
