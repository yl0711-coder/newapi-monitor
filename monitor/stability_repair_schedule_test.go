package monitor

import (
	"testing"
	"time"
)

func TestNextStabilityRepairDelayRunsSoonAfterEachHourIsFinalized(t *testing.T) {
	base := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
	cases := map[time.Duration]time.Duration{
		0:                               2 * time.Minute,
		time.Minute:                     time.Minute,
		2 * time.Minute:                 30 * time.Minute,
		10 * time.Minute:                22 * time.Minute,
		32 * time.Minute:                30 * time.Minute,
		59*time.Minute + 59*time.Second: 2*time.Minute + time.Second,
	}
	for offset, want := range cases {
		if got := nextStabilityRepairDelay(base.Add(offset)); got != want {
			t.Fatalf("at +%s: got %s want %s", offset, got, want)
		}
	}
}
