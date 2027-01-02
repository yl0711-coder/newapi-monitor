package monitor

import (
	"database/sql"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/metering"
)

// Explicit offline sizing run. Use the same normalized source fact and frozen
// decision shapes used by the workers. No upstream or edge reader is opened.
func TestTokenMeterRetentionSizing(t *testing.T) {
	if os.Getenv("TOKEN_METER_OFFLINE_SIZING") != "1" {
		t.Skip("opt in to the isolated main-store disk and retention measurement")
	}
	m := newTestMonitor(t)
	ts := time.Now().Unix()
	q := int64(120)
	str := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	raw := tokenMeterSourceRow{id: 1, at: ts, prompt: str("100"), output: str("10"), quota: &q, model: str("text-model"), group: str("default"), other: []byte(tokenMeterPriceFixture)}
	o := m.tokenMeterObservation("isolated-sizing", raw, ts)
	d, err := m.decideTokenMeter(t.Context(), o, tokenMeterEntry{Status: "missing"}, ts)
	if err != nil || d.f.Risk {
		t.Fatal("expected a valid normal fact", err)
	}
	// This fixture measures deletion of settled facts. Complete the final
	// comparison before replicating the row across the retention boundary.
	final, err := m.decideTokenMeter(t.Context(), d.o, tokenMeterEntry{Status: "missing"}, ts+3600)
	if err != nil || final.o.NextPhase != 4 || final.o.NextCheckAt != 1<<63-1 || final.f.Risk {
		t.Fatal("unsettled sizing input", err)
	}
	normal := final.o
	q = 600000
	o = m.tokenMeterObservation("isolated-sizing", raw, ts)
	d, err = m.decideTokenMeter(t.Context(), o, tokenMeterEntry{Status: "missing"}, ts)
	if err != nil || !d.f.Risk {
		t.Fatal("expected frozen formula evidence", err)
	}
	var stores []struct{ Name, File string }
	if err := m.storeDB.Raw("PRAGMA database_list").Scan(&stores).Error; err != nil {
		t.Fatal(err)
	}
	main := ""
	for _, s := range stores {
		if s.Name == "main" {
			main = s.File
		}
	}
	if main == "" {
		t.Fatal("missing main store")
	}
	peakWAL := int64(0)
	size := func() int64 {
		t.Helper()
		if st, err := os.Stat(main + "-wal"); err == nil {
			peakWAL = max(peakWAL, st.Size())
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if err := m.storeDB.Exec("PRAGMA wal_checkpoint(TRUNCATE)").Error; err != nil {
			t.Fatal(err)
		}
		var allocated int64
		if err := m.storeDB.Raw("SELECT (page_count-freelist_count)*page_size FROM pragma_page_count, pragma_freelist_count, pragma_page_size").Scan(&allocated).Error; err != nil {
			t.Fatal(err)
		}
		return allocated
	}
	lastSize := size()
	measure := func(kind string, n int, batch func(int) any) {
		t.Helper()
		var timings []time.Duration
		for i := 0; i < n; i += 50 {
			rows := batch(i)
			start := time.Now()
			if err := m.storeDB.CreateInBatches(rows, 50).Error; err != nil {
				t.Fatal(err)
			}
			timings = append(timings, time.Since(start))
		}
		next := size()
		slices.Sort(timings)
		t.Logf("stage=%s rows=%d batch=50 commits=%d new_bytes=%d bytes_per_row=%.2f commit_p50_ms=%.2f commit_p95_ms=%.2f commit_max_ms=%.2f", kind, n, len(timings), next-lastSize, float64(next-lastSize)/float64(n), float64(timings[(len(timings)-1)/2].Microseconds())/1000, float64(timings[(len(timings)*95+99)/100-1].Microseconds())/1000, float64(timings[len(timings)-1].Microseconds())/1000)
		lastSize = next
	}
	const facts = 10000
	measure("assessed_normal", facts, func(first int) any {
		rows := make([]TokenMeterObservation, 50)
		for i := range rows {
			v := normal
			v.LogID = int64(first + i + 1)
			v.RequestHMAC = tokenMeterProjectionHash(v.LogID)
			v.KeyID = "isolated-key"
			v.CreatedAt = ts - 7*86400 - 1
			if v.LogID == facts {
				v.CreatedAt++
			}
			rows[i] = v
		}
		return rows
	})
	m.cfg.TokenMeterMaxObservations = facts
	if err := m.tokenMeterCapacity(m.storeDB, normal.SourceEpoch, []TokenMeterObservation{{LogID: facts}}); err != nil {
		t.Fatal(err)
	}
	if err := m.tokenMeterCapacity(m.storeDB, normal.SourceEpoch, []TokenMeterObservation{{LogID: facts + 1}}); !errors.Is(err, errTokenMeterCapacity) {
		t.Fatal("capacity guard accepted a new identity", err)
	}
	measure("frozen_issue", 1000, func(first int) any {
		rows := make([]TokenMeterFinding, 50)
		for i := range rows {
			v := *d.f
			v.LogID = int64(first + i + 1)
			v.Revision = 1
			v.OccurredAt = ts - 90*86400 - 1
			if v.LogID == 1000 {
				v.OccurredAt++
			}
			rows[i] = v
		}
		return rows
	})
	ref := metering.Reference{Kind: "historical", Count: 20, Channels: 3, Providers: 3, Version: tokenMeterProjectionHash(1)}
	for i := range 20 {
		ref.Samples = append(ref.Samples, metering.ReferenceSample{SourceEpoch: normal.SourceEpoch, LogID: int64(1 + i), ChannelID: int64(i%3 + 1), CreatedAt: ts - 60, RequestBytes: 4096, Total: 1000})
	}
	measure("historical_reference_20_samples", 1000, func(first int) any {
		rows := make([]TokenMeterReference, 50)
		for i := range rows {
			id := first + i + 1
			expiry := ts - 1
			if id == 1000 {
				expiry++
			}
			rows[i] = TokenMeterReference{Version: tokenMeterProjectionHash(id), BucketKey: tokenMeterProjectionHash(id % 70), CreatedAt: expiry - 30*86400, ExpiresAt: expiry, SamplesJSON: tokenMeterProjectionJSON(ref)}
		}
		return rows
	})
	check := func(model any, want int64) {
		t.Helper()
		var count int64
		if err := m.storeDB.Model(model).Count(&count).Error; err != nil || count != want {
			t.Fatalf("cleanup %T count=%d want=%d err=%v", model, count, want, err)
		}
	}
	for i, want := range []int64{2000, 1} {
		start := time.Now()
		if err := m.cleanupTokenMeter(t.Context(), time.Unix(ts, 0)); err != nil {
			t.Fatal(err)
		}
		check(&TokenMeterObservation{}, want)
		check(&TokenMeterFinding{}, 1)
		check(&TokenMeterReference{}, 1)
		t.Logf("cleanup_round=%d remaining_facts=%d findings=1 references=1 wall_ms=%d", i+1, want, time.Since(start).Milliseconds())
	}
	size()
	t.Logf("wal_observed_max_bytes=%d retention_days_normal=7 finding=90 reference=30 capped_rows=%d sustain_rows_day_at_7d=%d normal_usage_bytes=%d frozen_json_bytes=%d reference_json_bytes=%d", peakWAL, tokenMeterDefaultObservationLimit, tokenMeterDefaultObservationLimit/7, len(normal.UsageJSON), len(d.f.EvidenceJSON), len(tokenMeterProjectionJSON(ref)))
}
