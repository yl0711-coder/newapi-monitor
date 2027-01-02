package monitor

import (
	"database/sql"
	"errors"
	"testing"
	"time"

	"gorm.io/gorm"
)

// Remove the isolated upstream row after its first successful fetch. A retry
// of the upstream query would now lose the row, while a publication retry
// must preserve both its original projection and the fenced cursor.
func TestTokenMeterLocalRetryPublishesOnce(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now()
	at := now.Unix()/60*60 - 120
	const id = int64(4001)
	tokenMeterAddTestLog(t, m, id, at, 7, 100, 600000, "local-retry-fixture")
	creates := map[string]int{}
	cb := m.queuedWriteStore().Callback().Create()
	if e := cb.After("gorm:create").Register("test:busy-token-publication", func(tx *gorm.DB) {
		table := tx.Statement.Table
		if table != "token_meter_observations" && table != "token_meter_findings" {
			return
		}
		creates[table]++
		if creates[table] != 1 {
			return
		}
		if table == "token_meter_observations" {
			if _, err := m.prodDB.Exec("DELETE FROM logs WHERE id=?", id); err != nil {
				_ = tx.AddError(err)
				return
			}
		}
		_ = tx.AddError(errors.New("database is locked (517)"))
	}); e != nil {
		t.Fatal(e)
	}
	defer func() { _ = cb.Remove("test:busy-token-publication") }()
	if _, err := m.scanTokenMeterPage(t.Context(), "live", now, 32); err != nil {
		t.Fatal(err)
	}
	if _, err := m.assessTokenMeter(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	var state TokenMeterState
	if e := m.storeDB.First(&state, "source_epoch=? AND task='live'", m.cfg.UsageFactsHistorySourceEpoch).Error; e != nil {
		t.Fatal(e)
	}
	var findings []TokenMeterFinding
	if e := m.storeDB.Where("source_epoch=? AND log_id=?", state.SourceEpoch, id).Find(&findings).Error; e != nil {
		t.Fatal(e)
	}
	if state.Through != now.Unix()/60*60 || state.LeaseOwner != "" || len(findings) != 1 || !findings[0].Current || findings[0].Revision != 1 || creates["token_meter_observations"] != 2 || creates["token_meter_findings"] != 2 {
		t.Fatal("retried journal publication or fence was not atomic", creates, state.Through, len(findings))
	}
	t.Log("source removed after first fetch; scan/assessment each rolled back once and committed once; one current revision; watermark and lease verified")
}

// Force SQLite itself to report an obsolete read snapshot. Retrying a write
// within that same transaction cannot succeed; the entire local transaction
// must reopen and reread the local work queue.
func TestTokenMeterPeerWriteSnapshotRetry(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	// BEGIN IMMEDIATE prevents this interleaving. Exercise the fallback.
	m.queuedWriteRetryAt = time.Now().Add(time.Minute)
	const now = int64(1740000000)
	o := TokenMeterObservation{SourceEpoch: "isolated", ChannelID: 7, UserID: 1, Model: "model", GroupName: "group", Protocol: "anthropic", CreatedAt: now}
	if e := queueTokenMeterPeerChange(m.storeDB, o, now); e != nil {
		t.Fatal(e)
	}
	var path string
	if e := m.storeDB.Raw("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path).Error; e != nil {
		t.Fatal(e)
	}
	writer, e := sql.Open("sqlite", path)
	if e != nil {
		t.Fatal(e)
	}
	defer writer.Close()
	visits := 0
	cb := m.storeDB.Callback().Query()
	if e = cb.After("gorm:query").Register("test:advance-wal", func(tx *gorm.DB) {
		if tx.Statement.Table != "token_meter_states" {
			return
		}
		visits++
		if visits == 1 {
			_, err := writer.Exec("UPDATE token_meter_states SET last_success=last_success+1 WHERE source_epoch='isolated'")
			if err != nil {
				_ = tx.AddError(err)
			}
		}
	}); e != nil {
		t.Fatal(e)
	}
	if e = m.advanceTokenMeterPeers(t.Context(), "isolated", now); e != nil {
		t.Fatal(e)
	}
	if e = cb.Remove("test:advance-wal"); e != nil {
		t.Fatal(e)
	}
	var n int64
	if e = m.storeDB.Model(&TokenMeterState{}).Where("source_epoch='isolated'").Count(&n).Error; e != nil || n != 0 || visits != 2 {
		t.Fatal("stale snapshot retry failed", visits, n, e)
	}
	t.Log("two SQLite connections; newer WAL commit between queue read and write; one fresh transaction retried; job completed")
}
