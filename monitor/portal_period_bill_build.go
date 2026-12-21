package monitor

import (
	"time"
)

// Helpers of the day ledger (portal_period_ledger*.go).

// periodAnchor is the latest frozen month boundary at or before the period
// start, or the registration (balance 0).
func periodAnchor(in simpleOrgInput, uid int64, start time.Time) (int64, int64) {
	month, _ := simpleMonthStart(start.Format("2006-01"))
	first, _ := simpleMonthStart(simpleMonthOf(in.Snapshot.Registered[uid]))
	for t := month; !t.Before(first); t = t.AddDate(0, -1, 0) {
		if f, ok := in.Frozen[simpleBoundaryKey{uid, t.Format("2006-01")}]; ok {
			return t.Unix(), f.Raw
		}
	}
	return first.Unix(), 0
}

// periodAllocate splits total cents over the parts; a cent that cannot be
// placed within one cent of any part goes to the largest one.
func periodAllocate(total int64, parts []int64) []int64 {
	if out, ok := simpleAllocate(total, parts); ok {
		return out
	}
	out := make([]int64, len(parts))
	largest := 0
	left := total
	for i, p := range parts {
		out[i] = simpleHalfUpCents(p)
		left -= out[i]
		if p > parts[largest] {
			largest = i
		}
	}
	out[largest] += left
	return out
}
