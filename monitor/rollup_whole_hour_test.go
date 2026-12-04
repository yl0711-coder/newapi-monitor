package monitor

import "testing"

// Production 2026-12-03: hour_samples older than the minute retention kept
// only 5–19% of their requests, and stability_reject_hours of hours closed
// during uptime only their last minutes. Both rollups overwrite whole rows
// and were run from a mid-hour start, so each pass re-summed the oldest hour
// from its remaining minutes. These tests drive the real maintenance passes
// across an hour boundary and require the hour to stay complete.

func TestMinuteRetentionKeepsOldestHourComplete(t *testing.T) {
	m := newTestMonitor(t)
	m.cfg.RetentionDays = 1
	const hour = int64(1_700_000_000) / 3600 * 3600
	var rows []MetricSample
	for ts := hour; ts < hour+2*3600; ts += 60 {
		rows = append(rows, MetricSample{BucketTs: ts, ChannelID: 1, ModelName: "m", Grp: "g", Success: 1, Quota: 10})
	}
	if err := m.upsertSamples(rows); err != nil {
		t.Fatal(err)
	}
	// Maintenance runs about every 11 minutes; walk the cutoff from before
	// the hour until well after it.
	start := hour + 86400 + metricFinalizeDelaySec - 600
	for now := start; metricMinuteRetentionCutoff(now, 1) < hour+2*3600+600; now += 660 {
		m.maintainMinuteRetention(now)
	}
	var success, quota int64
	if err := m.storeDB.Raw(`SELECT success, quota FROM hour_samples WHERE hour_ts = ?`, hour).Row().Scan(&success, &quota); err != nil {
		t.Fatal(err)
	}
	if success != 60 || quota != 600 {
		t.Fatalf("oldest hour lost minutes: success=%d quota=%d, want 60/600", success, quota)
	}
	var left int64
	if err := m.storeDB.Raw(`SELECT COUNT(*) FROM metric_samples WHERE bucket_ts < ?`, hour+2*3600).Row().Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatalf("minutes behind the whole-hour line must still be pruned, %d left", left)
	}
}

func TestRecentStabilityRollupKeepsClosedHourComplete(t *testing.T) {
	m := newTestMonitor(t)
	const hour = int64(1_700_000_000) / 3600 * 3600
	var minutes []MetricSample
	var rejects []RejectionSample
	for ts := hour; ts < hour+3*3600; ts += 60 {
		minutes = append(minutes, MetricSample{BucketTs: ts, ChannelID: 1, ModelName: "m", Grp: "g", Success: 1})
		rejects = append(rejects, RejectionSample{BucketTs: ts, Node: "n", Reason: "r", Model: "m", Grp: "g", Count: 1})
	}
	if err := m.upsertSamples(minutes); err != nil {
		t.Fatal(err)
	}
	if err := m.upsertRejections(rejects); err != nil {
		t.Fatal(err)
	}
	// Every 5 minutes, re-sum the last two hours until `now-2h` has passed
	// the end of the hour.
	for now := hour + 3600; now <= hour+3*3600+600; now += 300 {
		m.rollupRecentStability(now)
	}
	var rejected, success int64
	if err := m.storeDB.Raw(`SELECT SUM(count) FROM stability_reject_hours WHERE hour_ts = ?`, hour).Row().Scan(&rejected); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Raw(`SELECT SUM(success) FROM stability_hour_samples WHERE hour_ts = ?`, hour).Row().Scan(&success); err != nil {
		t.Fatal(err)
	}
	if rejected != 60 || success != 60 {
		t.Fatalf("closed hour shrank: rejected=%d success=%d, want 60/60", rejected, success)
	}
}

func TestHourFloorAndCeil(t *testing.T) {
	for _, c := range []struct{ in, floor, ceil int64 }{{7200, 7200, 7200}, {7201, 7200, 10800}, {10799, 7200, 10800}} {
		if hourFloor(c.in) != c.floor || hourCeil(c.in) != c.ceil {
			t.Fatalf("%d: floor=%d ceil=%d", c.in, hourFloor(c.in), hourCeil(c.in))
		}
	}
}
