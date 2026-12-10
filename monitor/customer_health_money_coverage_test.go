package monitor

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestCustomerHealthMoneyCoveragePruning(t *testing.T) {
	m := newTestMonitor(t)
	today := customerHealthDayStart(time.Now().Unix())
	day := today - 13*86400
	id := int64(45)
	customerMoneyTestMember(t, m, "sparse", id)
	start := day + 9*3600
	end := start + 3600
	if err := m.saveCustomerHealthSourceCursor(day, day+86400); err != nil {
		t.Fatal(err)
	}
	if err := publishCustomerMoneyMinutes(m.storeDB, day, day+86400); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&CapacityUserMinuteSample{BucketTs: start, UserID: id, ChannelID: 1, Quota: 100 * quotaPerUSD}).Error; err != nil {
		t.Fatal(err)
	}
	slice := customerMoneySlice{day: day, from: day, to: end, ids: []int64{id}}
	m.cfg.LocalSnapshotOnly = true
	if err := m.storeDB.Exec("UPDATE capacity_user_minute_samples SET traffic_class_version=NULL WHERE user_id=?", id).Error; err != nil {
		t.Fatal(err)
	}
	view := CustomerHealthRow{Members: []CustomerHealthMember{{UserID: id}}}
	m.attachCustomerHealthSpend(context.Background(), &view, day, end, time.Unix(today, 0))
	if view.TodaySpendUSD != nil {
		t.Fatal("obsolete source classification presented as a true zero")
	}
	if _, ok, err := customerMoneyLocalRows(m.storeDB, slice); err != nil || ok {
		t.Fatal("old classification entered compact projection", err)
	}
	if err := m.storeDB.Exec("UPDATE capacity_user_minute_samples SET traffic_class_version=? WHERE user_id=?", stabilityTrafficClassificationVersion, id).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Transaction(func(tx *gorm.DB) error {
		rows, valid, err := customerMoneyLocalRows(tx, slice)
		if err != nil || !valid || len(rows) != 1 || rows[0].SpendQuota != 100*quotaPerUSD {
			t.Fatalf("local facts %+v valid=%t err=%v", rows, valid, err)
		}
		return publishCustomerMoney(tx, slice, rows, today)
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.pruneMetricRange(start, end); err != nil {
		t.Fatal(err)
	}
	_, valid, err := customerMoneyLocalRows(m.storeDB, slice)
	if err != nil || valid {
		t.Fatal("removed hour still certified", err)
	}
	// Both cleanup paths may remove the raw week. They never delete independently
	// certified buckets that are still inside the customer-money time horizon.
	if err = m.pruneCustomerHealthHistoryBefore(today - 7*86400); err != nil {
		t.Fatal(err)
	}
	if _, err = m.pruneOlderThan(today - 6*86400); err != nil {
		t.Fatal(err)
	}
	if err = m.storeDB.Transaction(func(tx *gorm.DB) error { return pruneCustomerMoney(tx, today) }); err != nil {
		t.Fatal(err)
	}
	m.cfg.LocalSnapshotOnly = true
	report, err := m.buildCustomerHealthReport(context.Background(), time.Unix(today+43200, 0))
	if err != nil || len(report.Rows) != 1 || report.FromTs != day || report.Rows[0].MetricsReady {
		t.Fatal("money-only snapshot mixed metrics", err, report.Day)
	}
	p := report.Rows[0].SpendPattern
	customerMoneyTestAmount(t, p.TodayUSD, 100)
	if p.AsOfTs != end || report.Rows[0].SpendThroughTs != end {
		t.Fatal("independent cutoff missing", p)
	}
	if err = m.storeDB.Model(&CustomerHealthMoneyDay{}).Where("day_ts=?", day).Update("version", customerMoneyVersion-1).Error; err != nil {
		t.Fatal(err)
	}
	report, err = m.buildCustomerHealthReport(context.Background(), time.Unix(today+43200, 0))
	if err != nil || report.Rows[0].SpendPattern.TodayUSD != nil {
		t.Fatal("stale rule certified spend", err)
	}
	if err = m.storeDB.Transaction(func(tx *gorm.DB) error { return pruneCustomerMoney(tx, today+86400) }); err != nil {
		t.Fatal(err)
	}
	for _, model := range []any{&CustomerHealthMoneyDay{}, &CustomerHealthMoneyBucket{}} {
		var count int64
		if err = m.storeDB.Model(model).Count(&count).Error; err != nil || count != 0 {
			t.Fatal("oldest day not retired", count, err)
		}
	}
}

func TestCustomerHealthMoneyReplayLegacyCoverage(t *testing.T) {
	dir := t.TempDir()
	cfg := Settings{StorePath: filepath.Join(dir, "monitor.db"), UsageFactsStorePath: filepath.Join(dir, "usage-facts.db"), StoreBackupDir: filepath.Join(dir, "recovery"), LocalSnapshotOnly: true}
	m := &Monitor{cfg: cfg}
	if err := m.openStore(cfg.StorePath); err != nil {
		t.Fatal(err)
	}
	customerMoneyTestMember(t, m, "legacy-replay", 101)
	day := customerHealthDayStart(time.Now().Unix()) - 86400
	end := day + customerMoneyStep
	if err := m.saveCustomerHealthSourceCursor(day, end); err != nil {
		t.Fatal(err)
	}
	// Recreate the v71 projection and its previously complete bitmap. The old
	// sampler left the original and corrected model rows for one $45 charge.
	if err := m.storeDB.Exec("ALTER TABLE customer_health_money_minute_coverages DROP COLUMN version").Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Exec("INSERT INTO customer_health_money_minute_coverages(bucket_ts,minutes,revision) VALUES(?,32767,1)", day).Error; err != nil {
		t.Fatal(err)
	}
	for _, model := range []string{"original", "corrected"} {
		r := CapacityUserMinuteSample{BucketTs: day, UserID: 101, ChannelID: 1, ModelName: model, Quota: 45 * quotaPerUSD, TrafficClassVersion: stabilityTrafficClassificationVersion}
		if err := m.storeDB.Create(&r).Error; err != nil {
			t.Fatal(err)
		}
	}
	legacy := CustomerHealthMoneyDay{UserID: 101, DayTs: day, ThroughTs: end, Version: 100 + stabilityTrafficClassificationVersion}
	if err := m.storeDB.Create(&legacy).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&CustomerHealthMoneyBucket{UserID: 101, BucketTs: day, SpendQuota: 90 * quotaPerUSD, FromMinutes: true}).Error; err != nil {
		t.Fatal(err)
	}
	m.Close()
	m = &Monitor{cfg: cfg}
	if _, err := m.createPreMigrationSnapshot(t.Context(), cfg.StorePath, cfg.UsageFactsStorePath, time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{cfg.StorePath, cfg.UsageFactsStorePath} {
		if err := VerifyStoreIntegrityForMaintenance(t.Context(), path); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.openStore(cfg.StorePath); err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	src := customerMoneyTestMinuteSource(t, m)
	read := customerMoneyTestReport(t, m)
	checkMissing := func() {
		t.Helper()
		report := read("", 200)
		if len(report.Rows) != 1 || report.Rows[0].TodaySpendUSD != nil || report.Rows[0].SpendPattern.TodayUSD != nil || report.Rows[0].SpendPattern.Low {
			t.Fatal("old group totals presented as verified")
		}
	}
	checkMissing()
	if _, err := src.Exec("INSERT INTO logs(created_at,type,user_id,channel_id,model_name,quota,prompt_tokens,completion_tokens) VALUES(?,2,101,1,'corrected',?,4,1)", day+1, 45*quotaPerUSD); err != nil {
		t.Fatal(err)
	}
	if _, err := m.sampleCustomerHealthRangeLow(t.Context(), day, day+60); err != nil {
		t.Fatal(err)
	}
	if ok, err := customerMoneyMinutesCovered(m.storeDB, day, end); err != nil || ok {
		t.Fatal("one resampled minute recertified the old bitmap", err)
	}
	checkMissing()
	if _, err := m.sampleCustomerHealthRangeLow(t.Context(), day+60, end); err != nil {
		t.Fatal(err)
	}
	if ok, err := m.runCustomerHealthMoneyTurn(t.Context(), time.Unix(end+120, 0)); err != nil || !ok {
		t.Fatal("bounded scheduler did not replace the legacy day", err)
	}
	row := read("", 200).Rows[0]
	customerMoneyTestAmount(t, row.TodaySpendUSD, 45)
	customerMoneyTestAmount(t, row.SpendPattern.TodayUSD, 45)
	t.Log("v71 $90 and all 15 old coverage bits withheld; one fresh minute did not recertify the rest; 15 fresh minutes and a regular money turn published $45")
}

func TestCustomerHealthMoneyWeekendAndRefund(t *testing.T) {
	weekend := time.Date(2026, 2, 14, 0, 0, 0, 0, cstLocation).Unix()
	for _, tc := range []struct {
		name               string
		day                int64
		net, gross, refund float64
		wantLow            bool
		reason             string
	}{
		{"weekend low baseline", weekend, 25, 25, 0, false, "净消耗达到本公司预警下限"},
		{"weekday growth", weekend - 3*86400, 180, 180, 0, false, "净消耗达到本公司预警下限"},
		{"refund caused weekly comparison", weekend - 3*86400, 9, 69, 60, false, "退款主导净消耗下降"},
		{"verified zero", weekend - 3*86400, 0, 0, 0, true, "消耗偏低"},
		{"zero debits with incidental refund", weekend - 3*86400, -0.01, 0, 0.01, true, "消耗偏低"},
		{"large refund outweighs a real debit decline", weekend - 3*86400, -5, 65, 70, false, "退款主导净消耗下降"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			amounts := map[int64]customerMoneyAggregate{}
			for i := range customerMoneyDays {
				d := tc.day - int64(i)*86400
				normal := int64(100)
				if customerMoneyClass(d) == "weekend" {
					normal = 25
				}
				if i == 7 && customerMoneyClass(d) == "weekday" {
					normal = 98
				}
				a := customerMoneyAggregate{DayTs: d, ThroughTs: d + 86400, OffsetTs: 43200, SameSpend: normal * quotaPerUSD, Spend: (normal + 30) * quotaPerUSD}
				if i == 0 {
					a.ThroughTs = d + 43200
					a.Spend = int64(tc.gross * quotaPerUSD)
					a.Refund = int64(tc.refund * quotaPerUSD)
					a.SameSpend, a.SameRefund = a.Spend, a.Refund
				}
				amounts[d] = a
			}
			p := customerMoneyPattern(CustomerHealthRow{}, tc.day, tc.day+43200, amounts)
			customerMoneyTestAmount(t, p.TodayUSD, tc.net)
			if p.Low != tc.wantLow || p.Reason != tc.reason {
				t.Fatalf("wrong result %+v", p)
			}
		})
	}
}

func TestCustomerHealthMoneySampleMinimumByPeriod(t *testing.T) {
	for _, tc := range []struct {
		day     time.Time
		minimum int
	}{
		{time.Date(2026, 2, 11, 0, 0, 0, 0, cstLocation), 5},
		{time.Date(2026, 2, 14, 0, 0, 0, 0, cstLocation), 3},
	} {
		day := tc.day.Unix()
		class := customerMoneyClass(day)
		t.Run(class, func(t *testing.T) {
			amounts := map[int64]customerMoneyAggregate{day: {DayTs: day, ThroughTs: day + 43200, OffsetTs: 43200}}
			for age, count := int64(1), 0; count < tc.minimum; age++ {
				date := day - age*86400
				if customerMoneyClass(date) != class {
					continue
				}
				count++
				// The newest comparable date covers noon but not the full day.
				end := date + 86400
				if count == 1 {
					end = date + 43200
				}
				amounts[date] = customerMoneyAggregate{DayTs: date, ThroughTs: end, Spend: 180 * quotaPerUSD, SameSpend: 100 * quotaPerUSD}
				p := customerMoneyPattern(CustomerHealthRow{}, day, day+43200, amounts)
				period := p.Weekday
				if class == "weekend" {
					period = p.Weekend
				}
				if period.Full.N != count-1 || period.Full.MedianUSD != nil || period.Full.P25USD != nil || period.Full.P75USD != nil {
					t.Fatalf("no full-day baseline at %d samples: %+v", count-1, period.Full)
				}
				qualified := count == tc.minimum
				s := period.SameTime
				if s.N != count || (s.MedianUSD != nil) != qualified || (s.P25USD != nil) != qualified || (s.P75USD != nil) != qualified || (p.TypicalUSD != nil) != qualified {
					t.Fatalf("same-time baseline at %d samples: %+v", count, s)
				}
			}
		})
	}
}
