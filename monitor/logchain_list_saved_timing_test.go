package monitor

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func TestLogChainListSavedDiagnosisTiming(t *testing.T) {
	const size, rounds = 100, 20
	const raw = `{"channel_id":7,"attempt_id":"try-1","stream_status":{"end_reason":"eof","error_count":1}}`
	day := time.Date(2026, 9, 8, 0, 0, 0, 0, cstLocation)
	at := day.Add(12 * time.Hour).Unix()
	seeds := make([]logChainSeedRow, size)
	for i := range seeds {
		seeds[i] = logChainSeedRow{ID: int64(i + 1), CreatedAt: at, Type: 2, UserID: 7, ChannelID: 7,
			RequestID: fmt.Sprintf("ListSavedTimingFixture%03d", i), IsStream: 1, UseTime: 20, Other: raw}
	}
	normal := seeds[0]
	normal.ID, normal.RequestID = size+1, "ListSavedTimingNormal"
	normal.Quota, normal.CompletionTokens, normal.Other = 100, 8, `{"stream_status":{"end_reason":"eof"}}`
	m := newLogChainExecMonitor(t, append(seeds, normal))
	m.cfg.CloudWatchEvidenceHMACKey, m.cfg.CloudWatchEvidenceHMACKeyID = logChainCloudWatchTestKey, "list-timing"
	if err := m.storeDB.AutoMigrate(&logChainDiagnosticPublication{}); err != nil {
		t.Fatal(err)
	}
	source, more, err := m.queryLogChain(t.Context(), logChainScope{
		FromTs: day.Unix(), ToTs: day.AddDate(0, 0, 1).Unix(), Limit: size, Anomaly: anomalyErrAnom,
	}, nil)
	if err != nil || more || len(source) != size {
		t.Fatalf("source page: rows=%d more=%t err=%v", len(source), more, err)
	}
	parser, err := m.customerDiagnosticEvidenceParser(false)
	if err != nil {
		t.Fatal(err)
	}
	versions := make(map[int64]string, size)
	for _, row := range source {
		if row.ID == normal.ID || row.StreamErrorCount != 1 || !slices.Contains(row.AnomalyTags, "stream") ||
			row.DiagnosticVersion != "" || row.Fault != faultUnknown || row.Diagnosis != nil && row.Diagnosis.CauseKnown {
			t.Fatal("only unresolved source stream errors should match the default anomaly page")
		}
		msg := "[ERR] 2026/09/08 - 12:00:20 | " + row.RequestID +
			` | relay error {"channel_id":7,"attempt_id":"try-1","error_source":"upstream","failure_stage":"await_response_headers","transport_error":"response_header_timeout"}`
		event, err := parser.parseNewAPI(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: row.RequestID, TimestampMS: (at + 20) * 1000, Message: msg})
		if err != nil {
			t.Fatal(err)
		}
		task := workerRootFixtureTask(m, row, event)
		live := task.Requests[0]
		if !live.diagnosticBoundRefs[event.EventRef] || live.Diagnosis == nil || !live.Diagnosis.CauseKnown || live.Diagnosis.ResponsibilityCode != string(RespUpstream) {
			t.Fatal("the independently bound Worker event did not establish the upstream cause")
		}
		if err := m.saveLogChainDiagnoses(t.Context(), &task, 1); err != nil {
			t.Fatal(err)
		}
		if versions[row.ID] = task.Requests[0].DiagnosticVersion; versions[row.ID] == "" {
			t.Fatal("missing publication version")
		}
	}

	var selects int
	var selected int64
	err = m.storeDB.Callback().Query().After("gorm:query").Register("test:count_saved_diagnosis_selects", func(tx *gorm.DB) {
		if tx.Statement.Table == (logChainDiagnosticPublication{}).TableName() {
			selects++
			if tx.Error == nil {
				selected += tx.RowsAffected
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.GET("/logchain/requests", m.serveLogChainRequests)
	const list = "/logchain/requests?from=2026-09-08&to=2026-09-08&from_time=00:00&to_time=23:59&anomaly=err_anom&limit=100"
	fetch := func(t *testing.T, query string, rows, hits int, degraded bool) time.Duration {
		t.Helper()
		calls, count := selects, selected
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, query, nil))
		var page struct {
			OK         bool
			Rows       []LogChainRow
			HasMore    bool   `json:"has_more"`
			CacheError string `json:"diagnosis_cache_error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || w.Code != http.StatusOK || !page.OK || page.HasMore || len(page.Rows) != rows {
			t.Fatalf("source page status=%d ok=%t rows=%d more=%t err=%v", w.Code, page.OK, len(page.Rows), page.HasMore, err)
		}
		wantError := ""
		if degraded {
			wantError = "已读取源日志，但本地补证结论暂不可读取"
		}
		if page.CacheError != wantError || selects-calls != 1 || selected-count != int64(hits) {
			t.Fatalf("saved read: degraded=%t queries=%d SQLite matches=%d", page.CacheError != "", selects-calls, selected-count)
		}
		for i, row := range page.Rows {
			expect := seeds[rows-i-1]
			if row.ID != expect.ID || row.RequestID != expect.RequestID || row.StreamErrorCount != 1 || !slices.Contains(row.AnomalyTags, "stream") {
				t.Fatal("source row identity, default anomaly tag or stable order changed")
			}
			if hits != 0 {
				if row.DiagnosticVersion != versions[row.ID] || row.DiagnosticConflict || row.Diagnosis == nil ||
					!row.Diagnosis.CauseKnown || row.Diagnosis.ResponsibilityCode != string(RespUpstream) || row.Diagnosis.Variant != "response_header_timeout" {
					t.Fatal("list did not project the published responsibility and version")
				}
			} else if row.Fault != faultUnknown || row.DiagnosticVersion != "" || row.DiagnosticSavedAt != 0 || row.Diagnosis != nil && row.Diagnosis.CauseKnown {
				t.Fatal("source-only row acquired a saved cause despite a miss or read failure")
			}
		}
		for _, part := range strings.Split(w.Header().Get("Server-Timing"), ",") {
			if value, ok := strings.CutPrefix(strings.TrimSpace(part), "saved_diagnosis;dur="); ok {
				duration, err := time.ParseDuration(value + "ms")
				if err != nil || duration < 0 {
					t.Fatalf("invalid saved_diagnosis timing %q", value)
				}
				return duration
			}
		}
		t.Fatal("missing saved_diagnosis timing")
		return 0
	}
	t.Run("published_row", func(t *testing.T) {
		fetch(t, list+"&request_id="+seeds[0].RequestID, 1, 1, false)
	})
	for _, tc := range []struct {
		name, keyID string
		hits        int
	}{{"page_hits", "list-timing", size}, {"page_misses", "other-list-timing", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			m.cfg.CloudWatchEvidenceHMACKeyID = tc.keyID
			var samples []time.Duration
			startCalls, startRows := selects, selected
			for round := 1; round <= rounds; round++ {
				duration := fetch(t, list, size, tc.hits, false)
				samples = append(samples, duration)
				t.Logf("round=%02d saved_diagnosis_ms=%.3f", round, float64(duration)/float64(time.Millisecond))
			}
			slices.Sort(samples)
			t.Logf("stage=saved_diagnosis rows_per_page=%d n=%d sqlite_queries=%d sqlite_matches=%d p50_ms=%.3f p95_ms=%.3f max_ms=%.3f",
				size, rounds, selects-startCalls, selected-startRows, float64(samples[9])/float64(time.Millisecond),
				float64(samples[18])/float64(time.Millisecond), float64(samples[19])/float64(time.Millisecond))
		})
	}
	t.Run("sqlite_read_failure", func(t *testing.T) {
		m.cfg.CloudWatchEvidenceHMACKeyID = "list-timing"
		if err := m.storeDB.Migrator().DropTable(&logChainDiagnosticPublication{}); err != nil {
			t.Fatal(err)
		}
		fetch(t, list+"&request_id="+seeds[0].RequestID, 1, 0, true)
	})
}
