package monitor

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestTokenMeterAssessmentBudget(t *testing.T) {
	for _, tc := range []struct {
		name  string
		batch time.Duration
		want  int
	}{
		{"slow single commit", 3300 * time.Millisecond, 1},
		{"leave headroom", 2300 * time.Millisecond, 1},
		{"second batch fits with headroom", 2100 * time.Millisecond, 2},
		{"two batches fit", 2 * time.Second, 2},
		{"fast backlog remains bounded", 10 * time.Millisecond, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				start := time.Now()
				rows, err := runTokenMeterBatches(ctx, start, func(c context.Context, now time.Time) (int, error) {
					if c != ctx || !now.Equal(start) {
						t.Fatal("batch reset the shared budget or assessment timestamp")
					}
					time.Sleep(tc.batch)
					return 32, c.Err()
				})
				if err != nil || rows != tc.want*32 || time.Since(start) != time.Duration(tc.want)*tc.batch {
					t.Fatalf("rows=%d elapsed=%v err=%v", rows, time.Since(start), err)
				}
				if tokenMeterAssessmentPace.next(time.Minute, rows, err) != 5*time.Second {
					t.Fatal("a productive early yield must not back off")
				}
			})
		})
	}
}

func TestTokenMeterAssessmentRoundStops(t *testing.T) {
	failure := errors.New("commit failed")
	for _, tc := range []struct {
		name   string
		second int
		err    error
		want   int
	}{
		{"queue drained", 0, nil, 32},
		{"partial batch", 5, nil, 37},
		{"failed batch not counted", 32, failure, 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			rows, err := runTokenMeterBatches(t.Context(), time.Now(), func(context.Context, time.Time) (int, error) {
				calls++
				if calls == 1 {
					return 32, nil
				}
				return tc.second, tc.err
			})
			if calls != 2 || rows != tc.want || !errors.Is(err, tc.err) {
				t.Fatalf("calls=%d rows=%d err=%v", calls, rows, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := runTokenMeterBatches(ctx, time.Now(), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled round returned %v", err)
	}
}

func TestTokenMeterPendingIndexUpgradeAndWatermark(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	db := m.tokenMeterDB
	// Simulate an existing split database from before the index was added.
	if err := db.Exec("DROP INDEX idx_tm_pending_through").Error; err != nil {
		t.Fatal(err)
	}
	const epoch = "budget"
	for _, state := range []TokenMeterState{
		{SourceEpoch: epoch, Task: "ingest", CoverageFrom: 100, Through: 200},
		{SourceEpoch: epoch, Task: "assess"},
	} {
		if err := db.Create(&state).Error; err != nil {
			t.Fatal(err)
		}
	}
	for _, o := range []TokenMeterObservation{
		{SourceEpoch: "other", LogID: 1, CreatedAt: 100},
		{SourceEpoch: epoch, LogID: 2, CreatedAt: 99},
		{SourceEpoch: epoch, LogID: 3, CreatedAt: 100, CheckedAt: 0, NextCheckAt: 999},
		{SourceEpoch: epoch, LogID: 4, CreatedAt: 101, CheckedAt: 10, NextCheckAt: 3},
		{SourceEpoch: epoch, LogID: 5, CreatedAt: 130, CheckedAt: 10, NextCheckAt: 1},
		{SourceEpoch: epoch, LogID: 6, CreatedAt: 150, CheckedAt: 10, NextCheckAt: 2},
		{SourceEpoch: epoch, LogID: 7, CreatedAt: 200},
	} {
		if err := db.Create(&o).Error; err != nil {
			t.Fatal(err)
		}
	}
	closeTokenMeterTestStore(t, m)
	m = openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	db = m.tokenMeterDB
	// A populated store gets its missing index after startup, not during it.
	if !m.tokenMeterUpgrading.Load() {
		t.Fatal("expected a background upgrade")
	}
	m.runTokenMeterStoreMigration(t.Context())
	// Match a split from an old main database: report indexes can be newer
	// than the pending index. A fresh fixture alone missed this regression.
	for _, sql := range []string{
		"DROP INDEX idx_tm_report_obs",
		"CREATE INDEX idx_tm_report_obs ON token_meter_observations(source_epoch,created_at,log_id)",
	} {
		if err := db.Exec(sql).Error; err != nil {
			t.Fatal(err)
		}
	}
	var plan []struct{ Detail string }
	if err := db.Raw("EXPLAIN QUERY PLAN "+tokenMeterFirstPendingSQL, epoch, 100, 200).Scan(&plan).Error; err != nil {
		t.Fatal(err)
	}
	if len(plan) != 1 || !strings.Contains(plan[0].Detail, "idx_tm_pending_through") || !strings.Contains(plan[0].Detail, "SEARCH") {
		t.Fatalf("expected ordered pending-index seek without sorting: %+v", plan)
	}
	check := func(want int64, pendingRules bool) {
		t.Helper()
		if err := advanceTokenMeterAssessThrough(db, epoch, pendingRules); err != nil {
			t.Fatal(err)
		}
		var s TokenMeterState
		if err := db.Where("source_epoch=? AND task='assess'", epoch).Take(&s).Error; err != nil || s.Through != want || s.CoverageFrom != 100 {
			t.Fatalf("coverage=%d through=%d want=%d err=%v", s.CoverageFrom, s.Through, want, err)
		}
	}
	check(100, false)
	for _, step := range []struct{ id, want int64 }{{3, 130}, {5, 150}, {6, 200}} {
		if err := db.Exec("UPDATE token_meter_observations SET checked_at=300,next_check_at=0 WHERE source_epoch=? AND log_id=?", epoch, step.id).Error; err != nil {
			t.Fatal(err)
		}
		check(step.want, false)
	}
	if err := db.Create(&TokenMeterState{SourceEpoch: epoch, Task: "peer/fixture", WindowFrom: 120, WindowTo: 150}).Error; err != nil {
		t.Fatal(err)
	}
	check(120, false)
	check(100, true)
}

// Exercise the original eight-batch, 32-row policy against the common budget loop.
func runTokenMeterBatches(ctx context.Context, now time.Time, assess func(context.Context, time.Time) (int, error)) (int, error) {
	return runMeterAssessmentBatches(ctx, now, 8, func(int) int { return 32 }, func(c context.Context, t time.Time, _ int) (int, error) { return assess(c, t) })
}
