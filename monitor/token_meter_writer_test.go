package monitor

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

type tokenTestInterrupt struct{}

func (tokenTestInterrupt) Code() int     { return 9 }
func (tokenTestInterrupt) Error() string { return "interrupted (9)" }

func checkLocalWriteBudgetInterruption(t *testing.T) {
	m := newTestMonitor(t)
	defer m.Close()
	if localWriteFailureType(tokenTestInterrupt{}) != "sqlite_interrupt" {
		t.Fatal("unclassified SQLite interruption")
	}
	for _, deadline := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
		stats, err := m.runLocalWriteWithStats(ctx, localWriteTokenCoverage, func(tx *gorm.DB) error {
			if err := tx.Create(&TokenMeterState{Task: "live", SourceEpoch: "rollback"}).Error; err != nil {
				return err
			}
			if !deadline {
				cancel()
			}
			<-ctx.Done()
			return tokenTestInterrupt{}
		})
		cancel()
		if !errors.Is(err, ctx.Err()) || !localSQLiteInterrupted(err) || stats.Attempts != 1 || stats.Stage != "write" || stats.Finish == 0 {
			t.Fatal(err, stats)
		}
		if deadline != (localWriteFailureType(err) == "context_deadline") {
			t.Fatal("wrong cause", err)
		}
	}
	rvCheck(t, m.runLocalWrite(t.Context(), localWriteNormal, func(tx *gorm.DB) error {
		return tx.Create(&TokenMeterState{Task: "live", SourceEpoch: "recovered"}).Error
	}))
	var rolledBack int64
	rvCheck(t, m.storeDB.Model(&TokenMeterState{}).Where("source_epoch='rollback'").Count(&rolledBack).Error)
	if rolledBack != 0 {
		t.Fatal("interrupted write committed")
	}
}

func TestTokenMeterAdaptiveWriter(t *testing.T) {
	t.Run("RecentRecheckWithoutFirsts", checkTokenRecentRecheckWithoutFirsts)
	t.Run("AssessmentKeyPlan", checkTokenMeterAssessmentKeyPlan)
	t.Run("ObservationBatch", checkTokenObservationBatch)
	m := tokenMeterTestMonitor(t)
	if m.tokenAssessmentLimit() != 32 {
		t.Fatal("default")
	}
	for _, tc := range []struct {
		limit               int
		body, finish, queue int64
		want                int
	}{
		{32, 310000, 0, 0, 16}, {16, 1000, 300000, 0, 8}, {8, 1000, 0, 450000, 4}, {4, 400000, 0, 0, 4}, {4, 30000, 0, 0, 8},
	} {
		m.recordTokenMeterTiming("assess", tokenMeterTaskTiming{PageLimit: tc.limit, BodyUS: tc.body, FinishUS: tc.finish, QueueUS: tc.queue})
		if got := m.tokenAssessmentLimit(); got != tc.want {
			t.Errorf("got %d for %+v", got, tc)
		}
	}
	m.recordTokenMeterTiming("assess", tokenMeterTaskTiming{PageLimit: 32})
	for _, stage := range []int32{backupSnapshot, backupIntegrity, backupDigest, backupPublish, backupCheckpoint} {
		m.tokenMeterLifecycle.backupPhase.Store(stage)
		if m.tokenAssessmentLimit() > 8 {
			t.Fatal(stage)
		}
	}
}

func checkResumeTokenPressure(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	m.cfg.TokenMeterMaxObservations = 300
	now := time.Now().Truncate(time.Minute)
	cutoff := now.Unix() - tokenMeterObservationRetention
	rvCheck(t, m.storeDB.Exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<300)
 INSERT INTO token_meter_observations(source_epoch,log_id,created_at,checked_at,next_check_at)
 SELECT 'source-test',i,?,?,9223372036854775807 FROM n`, cutoff-10, cutoff).Error)
	tokenMeterAddTestLog(t, m, 301, now.Unix()-60, 7, 100, 120, "")
	m.runTokenMeterSourceRound(t.Context(), now)
	if m.tokenFlow().Retired != 250 || !m.tokenMeterLifecycle.pressureDue.Load() {
		t.Fatal("expected bounded first pass", m.tokenFlow())
	}
	m.runTokenMeterSourceRound(t.Context(), now.Add(30*time.Second))
	if m.tokenFlow().Retired != 300 || m.tokenMeterLifecycle.pressureDue.Load() {
		t.Fatal("abandoned pressure cleanup", m.tokenFlow())
	}
	var n int64
	rvCheck(t, m.storeDB.Model(&TokenMeterObservation{}).Where("log_id=301").Count(&n).Error)
	if n != 1 {
		t.Fatal("lost live page")
	}
}

func checkTokenObservationBatch(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	defer m.Close()
	const epoch = "source-test"
	now := time.Now().Truncate(time.Minute).Unix()
	var ds []tokenMeterDecision
	size := int64(4200)
	for i := int64(1); i <= 6; i++ {
		before := TokenMeterObservation{SourceEpoch: epoch, LogID: i, InputHash: "input", LinkStatus: "pending", CreatedAt: now - 60, CheckedAt: now - 10, FirstCheckedAt: now - 10, NextCheckAt: 1, WorkVersion: 3, WakeReasons: tokenWakeRule, EdgeJSON: "{}", CheckHash: "before"}
		rvCheck(t, m.storeDB.Create(&before).Error)
		o := before
		o.NextCheckAt = now + 60
		o.CheckedAt = now
		o.NextPhase = 2
		o.WakeReasons = 0
		if i != 2 {
			o.CheckHash = "after"
			o.LinkStatus = "pilot"
			o.EdgeBytes = &size
			o.Excluded = true
		}
		ds = append(ds, tokenMeterDecision{o: o, before: before, unchanged: i == 2, f: &TokenMeterFinding{}})
	}
	rvCheck(t, m.storeDB.Exec("UPDATE token_meter_observations SET work_version=4 WHERE log_id=3").Error)
	rvCheck(t, m.storeDB.Exec("UPDATE token_meter_observations SET input_hash='changed' WHERE log_id=4").Error)
	rvCheck(t, m.storeDB.Exec("UPDATE token_meter_observations SET vendor_json='[]' WHERE log_id=5").Error)
	var plan []struct{ Detail string }
	query, args := tokenObservationUpdate(ds, []int{0, 2, 3, 4, 5}, false)
	rvCheck(t, m.storeDB.Raw("EXPLAIN QUERY PLAN "+query, args...).Scan(&plan).Error)
	var indexed bool
	for _, p := range plan {
		t.Log(p.Detail)
		indexed = indexed || strings.Contains(p.Detail, "SEARCH o USING INDEX sqlite_autoindex_token_meter_observations_1")
	}
	if !indexed {
		t.Fatal("expected indexed lookup")
	}
	cancelled := errors.New("rollback after update")
	for _, rollback := range []bool{true, false} {
		var s tokenMeterTaskTiming
		err := m.tokenMeterLocalWrite(t.Context(), func(tx *gorm.DB) error {
			if err := s.persistTokenMeterBatch(tx, ds, nil); err != nil {
				return err
			}
			if rollback {
				return cancelled
			}
			return nil
		})
		if rollback && !errors.Is(err, cancelled) || !rollback && err != nil || s.BulkRows != 3 || s.BulkUpdateUS == 0 {
			t.Fatal(err, s)
		}
		var all []TokenMeterObservation
		rvCheck(t, m.storeDB.Order("log_id").Find(&all).Error)
		if len(all) != 6 {
			t.Fatal(len(all))
		}
		for i, o := range all {
			saved := o.LogID <= 2 || o.LogID == 6
			if saved != ds[i].saved {
				t.Fatal("stale result", o.LogID)
			}
			if !saved || rollback {
				if o.WakeReasons != tokenWakeRule || o.CheckedAt != now-10 || o.LinkStatus != "pending" {
					t.Fatal("changed stale row", o.LogID)
				}
			} else if o.WakeReasons != 0 || o.CheckedAt != now || o.NextCheckAt != now+60 || o.NextPhase != 2 ||
				o.LogID == 2 && (o.CheckHash != "before" || o.LinkStatus != "pending") ||
				o.LogID != 2 && (o.EdgeBytes == nil || *o.EdgeBytes != size || !o.Excluded || o.CheckHash != "after" || o.LinkStatus != "pilot") {
				t.Fatal("incorrect observation", o.LogID)
			}
		}
		var total, pilot int64
		rvCheck(t, m.storeDB.Raw("SELECT sum(n),sum(n*(link_status='pilot')) FROM token_meter_health_counts WHERE source_epoch=?", epoch).Row().Scan(&total, &pilot))
		if total != 6 || rollback && pilot != 0 || !rollback && pilot != 2 {
			t.Fatal("counter drift", total, pilot)
		}
	}
}
