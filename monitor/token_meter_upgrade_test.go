package monitor

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func tokenMeterSchemaObjects(t *testing.T, db *gorm.DB) string {
	t.Helper()
	var names []string
	rvCheck(t, db.Raw("SELECT type||':'||name FROM sqlite_schema WHERE tbl_name NOT IN ('token_meter_legacy_copies','token_meter_store_migrations') ORDER BY 1").Scan(&names).Error)
	return fmt.Sprint(names)
}

// downgradeTokenMeter leaves the metering file as the previous release did.
func downgradeTokenMeter(t *testing.T, db *gorm.DB) {
	t.Helper()
	for _, name := range []string{"tm_health_insert", "tm_health_delete", "tm_health_update", "ac_token_publish", "ac_token_prune"} {
		rvCheck(t, db.Exec("DROP TRIGGER "+name).Error)
	}
	for _, index := range tokenMeterScanIndexes {
		rvCheck(t, db.Exec("DROP INDEX "+index.name).Error)
	}
	for _, name := range []string{"token_meter_health_counts", "ac_token_publication", "ac_token_clock", "ac_token_watch"} {
		rvCheck(t, db.Exec("DROP TABLE "+name).Error)
	}
	rvCheck(t, db.Exec("DROP INDEX ac_token_preview").Error)
	for _, column := range []string{"work_version", "wake_reasons"} {
		rvCheck(t, db.Exec("ALTER TABLE token_meter_observations DROP COLUMN "+column).Error)
	}
}

func TestTokenMeterUpgradeRunsAfterStartupAndResumes(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	seedLegacyTokenMeter(t, m.tokenMeterDB, 1234)
	want, counts := tokenMeterSchemaObjects(t, m.tokenMeterDB), tokenMeterCounts(t, m.tokenMeterDB)
	downgradeTokenMeter(t, m.tokenMeterDB)
	closeTokenMeterTestStore(t, m)

	// Startup must not touch the observations, and everything stays paused.
	m = openTokenMeterTestStore(t, p, p.meter)
	if !m.tokenMeterMigrating.Load() || !m.tokenMeterUpgrading.Load() {
		t.Fatal("a populated old store must be upgraded after startup")
	}
	if m.tokenMeterDB.Migrator().HasTable("token_meter_health_counts") || m.tokenMeterDB.Migrator().HasColumn(&TokenMeterObservation{}, "wake_reasons") {
		t.Fatal("startup changed the large table")
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/", nil)
	if _, _, ok := m.tokenMeterReadDB(c); ok || w.Code != 503 || !strings.Contains(w.Body.String(), "后台升级") {
		t.Fatalf("upgrade not reported: %d %s", w.Code, w.Body)
	}
	if _, err := m.createStoreBackupSet(t.Context(), time.Now(), true, true); !errors.Is(err, errMeterBackupWaiting) {
		t.Fatalf("backup ran during the upgrade: %v", err)
	}
	// A cancelled attempt must leave a store that the next start continues.
	rvCheck(t, m.tokenMeterDB.AutoMigrate(&TokenMeterObservation{}))
	rvCheck(t, m.tokenMeterDB.Exec(tokenMeterScanIndexes[0].sql).Error)
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	m.runTokenMeterStoreMigration(stopped)
	if !m.tokenMeterMigrating.Load() {
		t.Fatal("a cancelled upgrade was published as finished")
	}
	closeTokenMeterTestStore(t, m)

	m = openTokenMeterTestStore(t, p, p.meter)
	if !m.tokenMeterUpgrading.Load() {
		t.Fatal("a partial upgrade must resume")
	}
	ctx, done := context.WithTimeout(t.Context(), time.Minute)
	defer done()
	m.runTokenMeterStoreMigration(ctx)
	if m.tokenMeterMigrating.Load() || m.tokenMeterUpgrading.Load() {
		t.Fatal("upgrade did not finish")
	}
	if got := tokenMeterSchemaObjects(t, m.tokenMeterDB); got != want {
		t.Fatalf("schema differs from a fresh install:\n got %s\nwant %s", got, want)
	}
	if got := tokenMeterCounts(t, m.tokenMeterDB); fmt.Sprint(got) != fmt.Sprint(counts) {
		t.Fatal("report counts changed")
	}
	total := func() (n int64) {
		rvCheck(t, m.tokenMeterDB.Raw("SELECT sum(n) FROM token_meter_health_counts").Scan(&n).Error)
		return
	}
	if total() != 1234 {
		t.Fatalf("health count=%d", total())
	}
	rvCheck(t, m.tokenMeterDB.Create(&TokenMeterObservation{SourceEpoch: "fixture-epoch", LogID: 9999, CreatedAt: 1_700_009_999, InputHash: "late"}).Error)
	if total() != 1235 {
		t.Fatal("health triggers are not live")
	}
	closeTokenMeterTestStore(t, m)

	m = openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	if m.tokenMeterMigrating.Load() || m.tokenMeterUpgrading.Load() {
		t.Fatal("a finished upgrade ran again")
	}
}

func TestTokenMeterUpgradeStartsWithLocalWorkers(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	seedLegacyTokenMeter(t, m.tokenMeterDB, 50)
	downgradeTokenMeter(t, m.tokenMeterDB)
	closeTokenMeterTestStore(t, m)
	m = openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	ctx, cancel := context.WithCancel(t.Context())
	m.startTokenMeterLocal(ctx)
	defer func() { cancel(); m.stopTokenMeterLocal() }()
	for end := time.Now().Add(20 * time.Second); m.tokenMeterMigrating.Load(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("background upgrade did not finish")
		}
	}
}
