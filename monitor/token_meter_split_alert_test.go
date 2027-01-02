package monitor

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"
)

// Exercise both upgraded and newly enabled rules with no metering tables
// left in the main store. Nothing in this fixture delivers mail.
func checkSplitMeterAlertJournal(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	ts := acMinute(time.Now().Unix())
	open := func(path string) *Monitor {
		m := openTokenMeterTestStore(t, p, path)
		m.cfg.TokenMeterEnabled = true
		m.cfg.UsageFactsHistorySourceEpoch = "epoch"
		m.cfg.AlertCenter.Environment = "test"
		return m
	}
	put := func(m *Monitor, id int64) {
		t.Helper()
		rvCheck(t, m.tokenMeterLocalWrite(t.Context(), func(tx *gorm.DB) error {
			return tx.Create(&TokenMeterFinding{SourceEpoch: "epoch", UserID: 7, LogID: id, Revision: 1, Current: true, Risk: true, PublishedAt: ts - 1, OccurredAt: ts - 1, RulesJSON: "[]"}).Error
		}))
	}
	m := open("")
	defer func() {
		if m != nil {
			closeTokenMeterTestStore(t, m)
		}
	}()
	rvCheck(t, m.storeDB.Create(&TokenMeterState{SourceEpoch: "epoch", Task: "assess", Through: ts - tokenMeterSealDelay}).Error)
	draft := acTestRule()
	draft.Kind = "token"
	r, err := m.acSaveRule(m.storeDB, "test", "support", draft, ts-10, "epoch")
	rvCheck(t, err)
	put(m, 51)
	closeTokenMeterTestStore(t, m)
	m = open(p.meter)
	if !m.tokenMeterMigrating.Load() || m.acTokens(m.storeDB, r, acCursor{}, ts, false).Status == "ok" {
		t.Fatal("an unfinished copy was treated as current")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	m.runTokenMeterStoreMigration(ctx)
	if m.tokenMeterMigrating.Load() || tokenMeterSchemaCount(t, m.storeDB) != 0 || m.storeDB.Migrator().HasTable("ac_token_clock") {
		t.Fatal("legacy token tables not retired")
	}
	b := m.acTokens(m.storeDB, r, acCursor{}, ts, false)
	if b.Status != "ok" || b.Position != 1 || len(b.Facts) != 1 {
		t.Fatalf("lost existing notification journal: %+v", b)
	}
	closeTokenMeterTestStore(t, m)
	m = open(p.meter)
	current, err := m.acSaveRule(m.storeDB, "test", "support", draft, ts-5, "epoch")
	rvCheck(t, err)
	if current.Baseline != 1 {
		t.Fatalf("wrong restart baseline %d", current.Baseline)
	}
	// A channel/configuration write must not hold up the independent ledger.
	main := m.storeDB.Begin()
	rvCheck(t, main.Error)
	defer main.Rollback()
	rvCheck(t, main.Exec("UPDATE ac_rule SET version=version WHERE id=?", r.ID).Error)
	put(m, 52)
	rvCheck(t, main.Rollback().Error)
	b = m.acTokens(m.storeDB, current, acCursor{}, ts, false)
	if b.Status != "ok" || b.Position != 2 || len(b.Facts) != 1 {
		t.Fatalf("replayed old event or lost new publication: %+v", b)
	}
	b = m.acTokens(m.storeDB, current, acCursor{Epoch: "epoch", Position: 2}, ts, false)
	if len(b.Facts) != 0 || b.Position != 2 || b.Status != "ok" {
		t.Fatal("duplicate publication", b.Status)
	}
	rvCheck(t, m.tokenMeterDB.Where("source_epoch=? AND log_id=?", "epoch", 51).Delete(&TokenMeterFinding{}).Error)
	if tokenMeterTableCount(t, m.tokenMeterDB, "ac_token_publication") != 1 {
		t.Fatal("orphaned publication after retention")
	}
}
