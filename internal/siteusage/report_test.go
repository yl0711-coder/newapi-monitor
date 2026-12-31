package siteusage

import "testing"

const cst = 8 * 3600

func TestReportSplitsLocalDaysAndLeavesOutInternalRecords(t *testing.T) {
	s := openTestStore(t, ":memory:")
	ctx := t.Context()
	midnight := int64(testMinute) - (int64(testMinute)+cst)%86400 // 00:00 in UTC+8
	if _, err := s.Exclude(ctx, Key{HongKongSite, 99}, "synthetic", 1); err != nil {
		t.Fatal(err)
	}
	row := func(id, at, user, token, quota int64, kind, channel string) Envelope {
		return event(map[string]any{"source_log_id": id, "created_at": at, "user_id": user, "token_id": token, "quota": quota,
			"event_type": kind, "channel_id": 11, "channel_name": channel, "model": "m", "group": "g",
			"prompt_tokens": 10, "completion_tokens": 2, "cache_read_tokens": 4, "cache_write_tokens": nil})
	}
	mustImport(t, s, archiveFor(t, "a", "b",
		row(1, midnight-1, 2, 5, 100, "consume", "old"),
		row(2, midnight, 2, 5, 200, "consume", "old"),
		row(3, midnight+86399, 3, 6, 400, "consume", "new"),
		row(4, midnight+86400, 2, 5, 800, "consume", "new"),
		row(5, midnight+10, 2, 5, 50, "refund", "new"),
		row(6, midnight+20, 1, 0, 1600, "consume", "new"), // channel test
		row(7, midnight+30, 1, 9, 3200, "consume", "new"), // root's own API call counts
		row(99, midnight+40, 2, 5, 6400, "consume", "new")))
	r, err := s.ReadReport(ctx, HongKongSite, midnight, midnight+86400, 0, cst)
	if err != nil {
		t.Fatal(err)
	}
	want := Totals{Requests: 3, Refunds: 1, Quota: 3800, RefundQuota: 50, PromptTokens: 30, CompletionTokens: 6, CacheReadTokens: 12}
	if r.Summary != want || r.ChannelTests != 1 {
		t.Fatalf("summary %+v tests %d", r.Summary, r.ChannelTests)
	}
	var days Totals
	for _, d := range r.Days {
		if d.Day != (midnight+cst)/86400 {
			t.Fatalf("wrong local day %+v", d)
		}
		days.Requests, days.Quota = days.Requests+d.Requests, days.Quota+d.Quota
	}
	if len(r.Days) != 3 || days.Requests != want.Requests || days.Quota != want.Quota {
		t.Fatalf("days %+v", r.Days)
	}
	for name, dim := range map[string][]Dimension{"group": r.Groups, "model": r.Models, "channel": r.Channels} {
		if len(dim) != 1 || dim[0].Totals != want {
			t.Fatalf("%s does not add up: %+v", name, dim)
		}
	}
	if r.Channels[0].Key != "#11 new" {
		t.Fatalf("renamed channel %q", r.Channels[0].Key)
	}
	one, err := s.ReadReport(ctx, HongKongSite, midnight, midnight+86400, 3, cst)
	if err != nil || one.Summary.Requests != 1 || one.Summary.Quota != 400 {
		t.Fatalf("single user %+v %v", one.Summary, err)
	}
	if _, err := s.ReadReport(ctx, "other", 0, 60, 0, cst); err == nil {
		t.Fatal("unknown site accepted")
	}
}
