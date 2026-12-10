package monitor

import (
	"testing"
	"time"
)

// A completed day is re-read from the replica no more than hourly; within the
// hour every turn must stay off the source.
func TestCustomerMoneyCompletedDaysRepairHourly(t *testing.T) {
	m := newTestMonitor(t)
	customerMoneyTestSource(t, m)
	customerMoneyTestMember(t, m, "repair", 1)
	now := time.Date(2026, 12, 7, 15, 0, 0, 0, cstLocation)
	today := customerHealthDayStart(now.Unix())
	seed := func(checkedAt int64) {
		t.Helper()
		if err := m.storeDB.Where("user_id=1").Delete(&CustomerHealthMoneyDay{}).Error; err != nil {
			t.Fatal(err)
		}
		for i := int64(0); i < customerMoneyDays; i++ {
			day := today - i*86400
			d := CustomerHealthMoneyDay{UserID: 1, DayTs: day, Version: customerMoneyVersion, ThroughTs: day + 86400, RepairNextTs: day, CheckedAt: checkedAt}
			if err := m.storeDB.Create(&d).Error; err != nil {
				t.Fatal(err)
			}
		}
	}
	seed(now.Unix() - 600)
	if s, err := m.nextCustomerMoneySlice(t.Context(), now); err != nil || len(s.ids) != 0 {
		t.Fatal("completed days re-read within the hour", s, err)
	}
	seed(now.Unix() - customerMoneyRepairInterval)
	if s, err := m.nextCustomerMoneySlice(t.Context(), now); err != nil || len(s.ids) != 1 || !s.repair {
		t.Fatal("completed day not repaired after an hour", s, err)
	}
}
