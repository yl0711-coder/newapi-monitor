package monitor

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// cappedLogSource behaves like NewAPI: total stops at 10000, rows are newest
// first, and /stat sums every row of the inclusive range.
type cappedLogSource struct {
	*httptest.Server
	mu         sync.Mutex
	logCalls   int
	statCalls  int
	statStatus int     // non-zero: answer /stat with this HTTP status
	statDelta  float64 // added to the true sum
	statFrom   string
	statTo     string
}

func newCappedLogSource(t *testing.T, rows []upstreamUsageFixtureRow) *cappedLogSource {
	t.Helper()
	s := &cappedLogSource{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		q := r.URL.Query()
		if r.Header.Get("Authorization") != "Bearer usage-token" || r.Header.Get("New-Api-User") != "31" || q.Get("type") != "2" {
			http.Error(w, `{"message":"bad auth"}`, http.StatusUnauthorized)
			return
		}
		from, _ := strconv.ParseInt(q.Get("start_timestamp"), 10, 64)
		to, _ := strconv.ParseInt(q.Get("end_timestamp"), 10, 64)
		var hit []upstreamUsageFixtureRow
		var sum float64
		for i := len(rows) - 1; i >= 0; i-- {
			if rows[i].CreatedAt >= from && rows[i].CreatedAt <= to {
				row := rows[i]
				if row.Quota == 0 {
					row.Quota = 500000
				}
				sum += float64(row.Quota)
				hit = append(hit, row)
			}
		}
		var data any
		switch r.URL.Path {
		case "/api/log/self/stat":
			s.statCalls++
			s.statFrom, s.statTo = q.Get("start_timestamp"), q.Get("end_timestamp")
			if s.statStatus != 0 {
				http.Error(w, `{"message":"no stat"}`, s.statStatus)
				return
			}
			data = map[string]any{"quota": sum + s.statDelta, "rpm": 0, "tpm": 0}
		case "/api/log/self":
			s.logCalls++
			page, _ := strconv.Atoi(q.Get("p"))
			size, _ := strconv.Atoi(q.Get("page_size"))
			total := min(len(hit), 10000)
			start := min((page-1)*size, len(hit))
			items := []map[string]any{}
			for i, row := range hit[start:min(start+size, len(hit))] {
				items = append(items, map[string]any{"id": start + i + 1, "created_at": row.CreatedAt, "quota": row.Quota, "prompt_tokens": 2, "completion_tokens": 1})
			}
			data = map[string]any{"page": page, "page_size": size, "total": total, "items": items}
		default:
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *cappedLogSource) account(from int64) ChannelUpstreamAccount {
	return ChannelUpstreamAccount{Domain: s.Listener.Addr().String(), Provider: upstreamProviderNewAPI, BaseURL: s.URL,
		UserID: 31, BalanceUnit: 500000, UsageDataUntil: from, UsageTailMode: upstreamUsageTailModePaged}
}

var cappedLogCred = newAPICredential{AccessToken: "usage-token"}

func cappedLogHour() int64 {
	return time.Date(2026, 12, 16, 20, 0, 0, 0, cstLocation).Unix()
}

func publishedHourCount(t *testing.T, m *Monitor, domain string, hour int64) int64 {
	t.Helper()
	var n int64
	if err := m.storeDB.Model(&ChannelUpstreamUsageHour{}).Where("domain = ? AND hour_ts = ?", domain, hour).Count(&n).Error; err != nil {
		t.Fatal(err)
	}
	return n
}

// runCappedTail runs live rounds until the forward range is published.
func runCappedTail(t *testing.T, m *Monitor, row *ChannelUpstreamAccount, from, now int64) error {
	t.Helper()
	for range 20 {
		pacer := newUpstreamUsageRequestPacer(upstreamUsageMaxRequestsPerRun, 0)
		before := row.UsageDataUntil
		result, yield, _, err := m.syncNewAPITailIncremental(t.Context(), *row, cappedLogCred, from, now, now, pacer)
		if pacer.calls > upstreamUsageMaxRequestsPerRun {
			t.Fatalf("round used %d requests", pacer.calls)
		}
		if result.DataUntil > before && publishedHourCount(t, m, row.Domain, from) != 1 {
			t.Fatal("watermark moved past an unpublished hour")
		}
		row.UsageDataUntil = result.DataUntil
		if err != nil {
			return err
		}
		if !yield && result.DataUntil == now {
			return nil
		}
	}
	t.Fatal("live range never completed")
	return nil
}

func TestNewAPITailReadsHourAboveSourceCap(t *testing.T) {
	from := cappedLogHour()
	for _, tc := range []struct {
		name  string
		count int
		span  int64
	}{{"spread", 17500, 3600}, {"burst in one segment", 12000, 300}, {"exactly at cap", 10000, 3600}} {
		t.Run(tc.name, func(t *testing.T) {
			src := newCappedLogSource(t, usageFixtureRows(tc.count, from, tc.span))
			m := newChannelUpstreamTestMonitor(t)
			t.Cleanup(m.Close)
			row := src.account(from)
			if err := runCappedTail(t, m, &row, from, from+3900); err != nil {
				t.Fatal(err)
			}
			var h ChannelUpstreamUsageHour
			if err := m.storeDB.First(&h, "domain = ? AND hour_ts = ?", row.Domain, from).Error; err != nil {
				t.Fatal(err)
			}
			if h.Requests != int64(tc.count) || h.Tokens != int64(tc.count)*3 || h.Quota != float64(tc.count)*500000 || h.CostUSD != float64(tc.count) {
				t.Fatalf("published %+v", h)
			}
			if src.statCalls != 1 || src.statFrom != strconv.FormatInt(from, 10) || src.statTo != strconv.FormatInt(from+3599, 10) {
				t.Fatalf("stat calls=%d range=%s..%s", src.statCalls, src.statFrom, src.statTo)
			}
		})
	}
}

func TestNewAPITailRequestsUnchangedBelowSourceCap(t *testing.T) {
	from := cappedLogHour()
	src := newCappedLogSource(t, usageFixtureRows(5500, from, 3600))
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	row := src.account(from)
	if err := runCappedTail(t, m, &row, from, from+3600); err != nil {
		t.Fatal(err)
	}
	// 55 pages and one closing probe, as before the cap was handled.
	if src.logCalls != 56 || src.statCalls != 0 {
		t.Fatalf("log calls=%d stat calls=%d", src.logCalls, src.statCalls)
	}
}

func TestNewAPITailDropsCappedCheckpoint(t *testing.T) {
	from := cappedLogHour()
	src := newCappedLogSource(t, usageFixtureRows(10500, from, 3600))
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	row := src.account(from)
	old := NewAPIUsageTailCheckpoint{NewAPIUsageBackfillCheckpoint: NewAPIUsageBackfillCheckpoint{Domain: row.Domain, WindowFrom: from, WindowTo: from + 3600, NextPage: 100, Total: 10000,
		SourceRows: 9900, Requests: 9900, Quota: 9900 * 500000, FirstPageFingerprint: strings.Repeat("a", 64)}}
	if err := m.storeDB.Create(&old).Error; err != nil {
		t.Fatal(err)
	}
	if err := runCappedTail(t, m, &row, from, from+3900); err != nil {
		t.Fatal(err)
	}
	var h ChannelUpstreamUsageHour
	if err := m.storeDB.First(&h, "domain = ? AND hour_ts = ?", row.Domain, from).Error; err != nil || h.Requests != 10500 {
		t.Fatalf("%+v %v", h, err)
	}
}

func TestNewAPITailStatOutcome(t *testing.T) {
	from := cappedLogHour()
	for _, tc := range []struct {
		name      string
		status    int
		delta     float64
		wantError string
	}{
		{"sum differs", 0, 500000, "逐条合计与上游统计不一致"},
		{"endpoint missing", http.StatusNotFound, 0, ""},
		{"too slow", http.StatusGatewayTimeout, 0, ""},
		{"rate limited", http.StatusTooManyRequests, 0, "429"},
		{"server error", http.StatusBadGateway, 0, "502"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := newCappedLogSource(t, usageFixtureRows(10500, from, 3600))
			src.statStatus, src.statDelta = tc.status, tc.delta
			m := newChannelUpstreamTestMonitor(t)
			t.Cleanup(m.Close)
			row := src.account(from)
			err := runCappedTail(t, m, &row, from, from+3900)
			if tc.wantError == "" {
				if err != nil || publishedHourCount(t, m, row.Domain, from) != 1 {
					t.Fatalf("not published: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("err=%v", err)
			}
			if publishedHourCount(t, m, row.Domain, from) != 0 || row.UsageDataUntil != from {
				t.Fatal("unverified hour was published")
			}
			if tc.status != 0 {
				return // the host guard now pauses this source, as for any 429
			}
			// Once the source agrees again the hour completes by itself.
			src.mu.Lock()
			src.statStatus, src.statDelta = 0, 0
			src.mu.Unlock()
			if err := runCappedTail(t, m, &row, from, from+3900); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNewAPITailBudgetEndAfterPublishedHourIsProgress(t *testing.T) {
	from := cappedLogHour()
	rows := append(usageFixtureRows(1000, from, 3600), usageFixtureRows(17500, from+3600, 3600)...)
	src := newCappedLogSource(t, rows)
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	row := src.account(from)
	// 11 requests publish the first hour, one finds the cap, one more starts a step.
	result, yield, _, err := m.syncNewAPITailIncremental(t.Context(), row, cappedLogCred, from, from+7200, from+7200, newUpstreamUsageRequestPacer(13, 0))
	if err != nil || !yield || result.DataUntil != from+3600 {
		t.Fatalf("until=%d yield=%v err=%v", result.DataUntil-from, yield, err)
	}
}

func runCappedBackfill(t *testing.T, m *Monitor, row ChannelUpstreamAccount, from int64) (upstreamUsageResult, error) {
	t.Helper()
	for range 60 {
		pacer := newUpstreamUsageRequestPacer(upstreamUsageHistoryMaxRequestsPerRun, 0)
		result, _, complete, err := m.syncNewAPIUsageBackfillWindow(t.Context(), row, cappedLogCred, from, from+3600, pacer)
		if err != nil || complete {
			return result, err
		}
	}
	t.Fatal("history hour never completed")
	return upstreamUsageResult{}, nil
}

func TestNewAPIHistoryReadsHourAboveSourceCap(t *testing.T) {
	from := cappedLogHour()
	for _, tc := range []struct {
		name  string
		count int
		span  int64
	}{{"spread", 17500, 3600}, {"below ten seconds", 12000, 4}} {
		t.Run(tc.name, func(t *testing.T) {
			src := newCappedLogSource(t, usageFixtureRows(tc.count, from, tc.span))
			m := newChannelUpstreamTestMonitor(t)
			t.Cleanup(m.Close)
			result, err := runCappedBackfill(t, m, src.account(from), from)
			if err != nil || len(result.Hours) != 1 || result.Hours[0].Requests != int64(tc.count) || result.Hours[0].Quota != float64(tc.count)*500000 {
				t.Fatalf("%+v %v", result, err)
			}
			if src.statCalls != 1 {
				t.Fatalf("stat calls=%d", src.statCalls)
			}
		})
	}
}

func TestNewAPIHistoryRejectsUnreadableOrMismatchedHour(t *testing.T) {
	from := cappedLogHour()
	src := newCappedLogSource(t, usageFixtureRows(10000, from, 1))
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	if _, err := runCappedBackfill(t, m, src.account(from), from); err == nil || !strings.Contains(err.Error(), "单秒") {
		t.Fatalf("single dense second: %v", err)
	}

	src = newCappedLogSource(t, usageFixtureRows(10500, from, 3600))
	src.statDelta = 500000
	row := src.account(from)
	_, err := runCappedBackfill(t, m, row, from)
	var mismatch *newAPIQuotaMismatch
	if !errors.As(err, &mismatch) {
		t.Fatalf("mismatch: %v", err)
	}
	var left int64
	if err := m.storeDB.Model(&NewAPIUsageBackfillSegment{}).Where("domain = ?", row.Domain).Count(&left).Error; err != nil || left != 0 {
		t.Fatalf("stale segments=%d %v", left, err)
	}
	src.mu.Lock()
	src.statDelta = 0
	src.mu.Unlock()
	if result, err := runCappedBackfill(t, m, row, from); err != nil || result.Hours[0].Requests != 10500 {
		t.Fatalf("%+v %v", result, err)
	}
}

func TestPricingLedgerRefusesHourAtSourceCap(t *testing.T) {
	from := cappedLogHour()
	src := newCappedLogSource(t, usageFixtureRows(17500, from, 3600))
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	_, _, _, complete, err := m.fetchNewAPIPricingHour(t.Context(), src.account(from), cappedLogCred, from, newUpstreamUsageRequestPacer(200, 0), from+7200)
	if complete || !newAPIUsageWindowTooDense(err) || src.logCalls != 1 {
		t.Fatalf("complete=%v calls=%d err=%v", complete, src.logCalls, err)
	}
}
