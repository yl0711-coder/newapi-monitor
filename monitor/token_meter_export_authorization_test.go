package monitor

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

func reopenTokenMeterHTTPFixture(t *testing.T, f *tokenMeterWebFixture) {
	t.Helper()
	var path string
	if err := f.m.storeDB.Raw("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path).Error; err != nil || path == "" {
		t.Fatal("temporary main database not found")
	}
	// Reopening the main store transfers neither its writer nor the
	// writer's independent SQLite handle. Leave the source/edge fixtures
	// to their owners, and join the old writer before closing the pool.
	f.m.closeLocalWriteScheduler()
	f.m.closeQueuedWriteStore()
	conn, err := f.m.storeDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	if err = conn.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	next := &Monitor{cfg: f.m.cfg, storeDB: db}
	t.Cleanup(func() {
		next.closeLocalWriteScheduler()
		next.closeQueuedWriteStore()
		_ = raw.Close()
	})
	f.m = next
	f.r = gin.New()
	f.m.RegisterRoutes(f.r)
}

func TestTokenMeterCurrentExportOwner(t *testing.T) {
	f := tokenWebFixture(t)
	selectOld := func(key string) gin.H {
		return gin.H{"source_epoch": "fixture", "from": f.at - 1, "to": f.at + 1, "target_id": "supplier-one.example", "request_id": key, "selection": []gin.H{{"log_id": "1", "revision": 1, "decision_hash": tokenMeterHash([]byte("1"))}}}
	}
	create := func(key string) string {
		return tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, selectOld(key), 200))["id"].(string)
	}
	revise := func(supplier string, ch, occurredAt int64) {
		t.Helper()
		err := f.m.storeDB.Transaction(func(tx *gorm.DB) error {
			var old TokenMeterFinding
			if err := tx.Where("source_epoch='fixture' AND log_id=1 AND current=1").Take(&old).Error; err != nil {
				return err
			}
			if err := tx.Model(&old).Update("current", false).Error; err != nil {
				return err
			}
			old.Revision++
			old.Current = true
			old.Supplier = supplier
			old.ChannelID = ch
			old.OccurredAt = occurredAt
			old.ResultHash = tokenMeterHash([]byte(fmt.Sprint("revision-", old.Revision)))
			return tx.Create(&old).Error
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	legacy := create("legacy-owner-receipt")
	grant, _ := f.m.tokenMeterGrant("supplier-one.example")
	oldScope, _ := json.Marshal(grant)
	if err := f.m.storeDB.Model(&TokenMeterExport{}).Where("id=?", legacy).Update("scope_json", string(oldScope)).Error; err != nil {
		t.Fatal(err)
	}
	modern := create("new-owner-receipt")
	download := func(id string, code int) {
		t.Helper()
		f.request(t, "exports/"+id+"/download", f.root, f.csrf, gin.H{}, code)
	}
	revise("supplier-one.example", 8, f.at)
	reopenTokenMeterHTTPFixture(t, f)
	sameOwner := create("historical-same-owner")
	for _, id := range []string{legacy, modern, sameOwner} {
		download(id, 200)
	}
	f.m.cfg.UsageFactsHistorySourceEpoch = "other-source"
	download(modern, 403)
	f.request(t, "exports", f.root, f.csrf, selectOld("foreign-epoch-history"), 403)
	f.m.cfg.UsageFactsHistorySourceEpoch = "fixture"
	// Change the authoritative effective period without refreshing any
	// finding. A matching current snapshot cannot override a corrected,
	// unknown, or absent historical owner.
	changeOwner := func(domain string) {
		t.Helper()
		if err := f.m.storeDB.Model(&FinanceChannelDomainPeriod{}).Where("channel_id=8 AND from_hour_ts>0").Update("domain", domain).Error; err != nil {
			t.Fatal(err)
		}
	}
	changeOwner("supplier-two.example")
	reopenTokenMeterHTTPFixture(t, f)
	for _, key := range []string{"corrected-stale-finding", "new-owner-receipt", "legacy-owner-receipt"} {
		f.request(t, "exports", f.root, f.csrf, selectOld(key), 403)
	}
	download(legacy, 403)
	download(modern, 403)
	changeOwner("")
	download(modern, 403)
	if err := f.m.storeDB.Where("channel_id=8").Delete(&FinanceChannelDomainPeriod{}).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.m.storeDB.Create(&FinanceChannelDomainPeriod{ChannelID: 8, Domain: "supplier-one.example"}).Error; err != nil {
		t.Fatal(err)
	}
	download(legacy, 403)
	f.request(t, "exports", f.root, f.csrf, selectOld("zero-hour-baseline-only"), 403)
	if err := f.m.storeDB.Create(&FinanceChannelDomainPeriod{ChannelID: 8, FromHourTs: f.at/3600*3600 - 3600, Domain: "supplier-one.example"}).Error; err != nil {
		t.Fatal(err)
	}
	download(modern, 200)
	revise("supplier-two.example", 8, f.at)
	reopenTokenMeterHTTPFixture(t, f)
	for _, key := range []string{"new-old-owner-request", "new-owner-receipt", "legacy-owner-receipt"} {
		f.request(t, "exports", f.root, f.csrf, selectOld(key), 403)
	}
	for _, id := range []string{legacy, modern, sameOwner} {
		download(id, 403)
	}
	// Returning to the original supplier does not authorize another channel
	// or an occurrence outside the selected window inside a broader grant.
	revise("supplier-one.example", 9, f.at)
	download(modern, 403)
	revise("supplier-one.example", 8, f.at+20)
	download(modern, 403)
	revise("supplier-one.example", 8, f.at)
	download(modern, 200)
	var flood []TokenMeterFinding
	for i := 0; i < 2049; i++ {
		flood = append(flood, TokenMeterFinding{SourceEpoch: "fixture", LogID: int64(500 + i), Revision: 1, OccurredAt: f.at, Supplier: "supplier-one.example", ChannelID: 8})
	}
	if err := f.m.storeDB.CreateInBatches(flood, 50).Error; err != nil {
		t.Fatal(err)
	}
	download(legacy, 403)
	download(modern, 200)
	if err := f.m.storeDB.Where("source_epoch='fixture' AND log_id=1 AND current=1").Delete(&TokenMeterFinding{}).Error; err != nil {
		t.Fatal(err)
	}
	download(modern, 403)
	t.Log("same_owner_historical=allowed authoritative_owner_changed_before_reassessment=403 unknown_or_baseline_only_owner=403 create_after_reassignment=403 idempotent_after_reassignment=403 existing_old_and_new_packages=403 restart_verified=true out_of_scope_channel_or_window=403 legacy_overflow=403 new_receipt_dense_second=200 missing_current=403")
}
