package siteusage

import "testing"

func TestLogsPageFilterAndCount(t *testing.T) {
	s := openTestStore(t, ":memory:")
	ctx := t.Context()
	if _, err := s.Exclude(ctx, Key{HongKongSite, 99}, "synthetic", 1); err != nil {
		t.Fatal(err)
	}
	at := int64(testMinute)
	row := func(id, when, user, quota int64, kind, model string) Envelope {
		return event(map[string]any{"source_log_id": id, "created_at": when, "user_id": user, "token_id": user + 10, "quota": quota,
			"event_type": kind, "channel_id": 11, "channel_name": "c", "model": model, "group": "g",
			"prompt_tokens": 10, "completion_tokens": 2, "cache_read_tokens": 4, "cache_write_tokens": nil})
	}
	mustImport(t, s, archiveFor(t, "a", "b",
		row(1, at, 2, 100, "consume", "a_x"), row(2, at+1, 2, 200, "consume", "abx"),
		row(3, at+1, 3, 400, "consume", "a_x"), row(4, at+2, 2, 50, "refund", "a_x"),
		row(99, at+3, 2, 6400, "consume", "a_x")))
	// Records sharing one second must neither repeat nor go missing between pages.
	var got []int64
	var after *LogCursor
	for {
		rows, more, err := s.ReadLogs(ctx, HongKongSite, LogFilter{}, after, 0, 1)
		if err != nil || len(rows) != 1 {
			t.Fatalf("page %v %v", rows, err)
		}
		got = append(got, rows[0].ID)
		if !more {
			break
		}
		after = &LogCursor{rows[0].CreatedAt, rows[0].ID}
	}
	if len(got) != 4 || got[0] != 4 || got[1] != 3 || got[2] != 2 || got[3] != 1 {
		t.Fatalf("order %v", got)
	}
	if rows, more, err := s.ReadLogs(ctx, HongKongSite, LogFilter{}, nil, 2, 2); err != nil || more || len(rows) != 2 || rows[0].ID != 2 || !rows[0].CacheReadTokens.Valid || rows[0].CacheWriteTokens.Valid {
		t.Fatalf("offset %+v %v %v", rows, more, err)
	}
	for name, x := range map[string]struct {
		f        LogFilter
		n, quota int64
	}{
		"all":     {LogFilter{}, 4, 700},
		"consume": {LogFilter{EventType: "consume"}, 3, 700},
		"refund":  {LogFilter{EventType: "refund"}, 1, 0},
		"user":    {LogFilter{UserIDs: []int64{3}}, 1, 400},
		"token":   {LogFilter{TokenIDs: []int64{12}}, 3, 300},
		"channel": {LogFilter{ChannelID: 12}, 0, 0},
		"time":    {LogFilter{Start: at + 1, End: at + 1}, 2, 600},
		"model":   {LogFilter{Model: "abx"}, 1, 200},
		"like":    {LogFilter{Model: "a!_%", ModelLike: true}, 3, 500},
		"group":   {LogFilter{Group: "other"}, 0, 0},
	} {
		if n, q, err := s.CountLogs(ctx, HongKongSite, x.f); err != nil || n != x.n || q != x.quota {
			t.Errorf("%s: %d %d %v", name, n, q, err)
		}
	}
	if g, err := s.LogGroups(ctx, HongKongSite); err != nil || len(g) != 1 || g[0] != "g" {
		t.Fatalf("groups %v %v", g, err)
	}
	if _, _, err := s.ReadLogs(ctx, "other", LogFilter{}, nil, 0, 1); err == nil {
		t.Fatal("unknown site accepted")
	}
	if _, _, err := s.ReadLogs(ctx, HongKongSite, LogFilter{}, nil, 0, 101); err == nil {
		t.Fatal("oversized page accepted")
	}
}
