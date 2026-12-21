package monitor

import (
	"context"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

// Hold a real SQLite write transaction open on the meter while repeatedly
// using the channel configuration save path on the main store.
func TestTokenMeterStoreWriteDuringChannelSaves(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for round := range 5 {
		err := m.tokenMeterDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			for i := range 10 {
				if err := tx.Create(&TokenMeterObservation{SourceEpoch: "concurrent", LogID: int64(round*10 + i + 1), CreatedAt: 1700000000, InputHash: "synthetic"}).Error; err != nil {
					return err
				}
				row := ChannelUpstreamAccount{Domain: "fixture.invalid", Provider: upstreamProviderNewAPI, BalanceUSD: float64(round*10 + i + 1)}
				if err := m.persistUpstreamAccountIdentityChange(ctx, &row, false, false); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	var row ChannelUpstreamAccount
	if err := m.storeDB.Take(&row, "domain = ?", "fixture.invalid").Error; err != nil || row.BalanceUSD != 50 {
		t.Fatalf("saved balance %v err=%v", row.BalanceUSD, err)
	}
	if n := tokenMeterTableCount(t, m.tokenMeterDB, "token_meter_observations"); n != 50 {
		t.Fatalf("meter count=%d", n)
	}
}

func TestTokenMeterStoreResumeChecksContent(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	old := openTokenMeterTestStore(t, p, "")
	seedLegacyTokenMeter(t, old.storeDB, 24)
	closeTokenMeterTestStore(t, old)
	m := openTokenMeterTestStore(t, p, p.meter)
	// Use the actual SQL copy path: GORM Create omits read-only fields
	// such as report_generation. Damage one copied value, not the production
	// source (whose UPDATE triggers also change the report generation).
	if err := m.tokenMeterDB.Connection(func(c *gorm.DB) error {
		if err := c.Exec("ATTACH DATABASE ? AS legacy", p.main).Error; err != nil {
			return err
		}
		defer c.Exec("DETACH DATABASE legacy")
		return c.Exec("INSERT INTO main.token_meter_observations SELECT * FROM legacy.token_meter_observations ORDER BY rowid LIMIT 8").Error
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.tokenMeterDB.Exec("UPDATE token_meter_observations SET input_hash='corrupt' WHERE log_id=1").Error; err != nil {
		t.Fatal(err)
	}
	closeTokenMeterTestStore(t, m)
	m = openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	if err := m.copyTokenMeterLegacy(t.Context()); err == nil || !strings.Contains(err.Error(), "断点与原表内容不一致") {
		t.Fatalf("stale prefix: %v", err)
	}
	if err := m.dropTokenMeterLegacy(t.Context()); err == nil {
		t.Fatal("allowed deletion of unmatched source")
	}
	if n := tokenMeterTableCount(t, m.storeDB, "token_meter_observations"); n != 24 {
		t.Fatal(n)
	}
	if err := m.tokenMeterDB.Exec("UPDATE token_meter_observations SET input_hash=? WHERE log_id=1", "h1").Error; err != nil {
		t.Fatal(err)
	}
	if err := m.copyTokenMeterLegacy(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m.tokenMeterMigrationDone.Load() != m.tokenMeterMigrationTotal.Load() {
		t.Fatal("incomplete progress")
	}
	if n := tokenMeterTableCount(t, m.tokenMeterDB, "token_meter_observations"); n != 24 {
		t.Fatal(n)
	}
}
