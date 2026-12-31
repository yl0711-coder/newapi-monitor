package siteusage

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const testHour = 1796637600

func text(v string) *string { return &v }

func hourOf(hour, at int64, totals HourTotals, ids ...int64) HourSnapshot {
	s := HourSnapshot{SchemaVersion: 1, Kind: HoursKind, Site: HongKongSite, CapturedAt: at, HourStart: hour, HourTotals: totals, Pricing: []RecordPricing{}}
	for _, id := range ids {
		s.Pricing = append(s.Pricing, RecordPricing{ID: id, GroupRatio: text("3.5"), UserGroupRatio: text("-1"), BillingSource: text("wallet")})
	}
	return s
}

func putHour(t *testing.T, b *fakeBucket, s HourSnapshot) string {
	t.Helper()
	a, err := makeHoursArchive(s)
	if err != nil {
		t.Fatal(err)
	}
	b.put(a.key, a.body)
	return a.key
}

func TestDecodeHoursIsStrict(t *testing.T) {
	good := `{"schema_version":1,"record_kind":"hours","site_id":"aliyun-hk","captured_at":7300,"hour_start":3600,"consume_count":1,"consume_quota":7,` +
		`"refund_count":1,"refund_quota":3,"max_id":9,"pricing":[{"id":9,"group_ratio":"3.5","user_group_ratio":null,"billing_source":"wallet","wallet_quota_deducted":null}]}`
	s, err := DecodeHours(HongKongSite, []byte(good))
	if err != nil || s.ConsumeQuota != 7 || *s.Pricing[0].GroupRatio != "3.5" || s.Pricing[0].UserGroupRatio != nil {
		t.Fatalf("%+v %v", s, err)
	}
	if body, err := json.Marshal(s); err != nil || string(body) != good {
		t.Fatalf("canonical form changed: %s %v", body, err)
	}
	for _, change := range [][2]string{
		{`"hour_start":3600`, `"hour_start":3601`}, {`7300`, `7199`}, {`"max_id":9`, `"max_id":0`}, {`"max_id":9`, `"max_id":8`},
		{`"consume_count":1`, `"consume_count":0`}, {`"3.5"`, `3.5`}, {`"3.5"`, `"x"`}, {`"wallet"`, `"a<b"`}, {`,"user_group_ratio":null`, ``},
		{`"id":9`, `"id":null`}, {`"id":9`, `"id":9,"ip":"x"`}, {`aliyun-hk`, `main`}, {`"pricing":[`, `"other":[`}, {`"refund_count":1,`, ``},
	} {
		if _, err := DecodeHours(HongKongSite, []byte(strings.Replace(good, change[0], change[1], 1))); !errors.Is(err, ErrRecord) {
			t.Fatalf("accepted %v: %v", change, err)
		}
	}
}

func TestReceiverStoresHoursBesideUsage(t *testing.T) {
	body, _ := json.Marshal(hourOf(testHour, testHour+4200, HourTotals{ConsumeCount: 1, ConsumeQuota: 5, MaxID: 1}, 1))
	f := newReceiverFixture(t, map[string]Page{"start": {"next", []Envelope{event(nil), {HoursKind, body}, {HoursKind, []byte(`{}`)}}}})
	f.r.Snapshots = f.r.Archive.(*S3Archive)
	res, err := f.r.Step(t.Context(), binding())
	if err != nil || res.Records != 1 || res.Hours != 1 || res.BadHours != 1 || res.Names+res.BadNames+res.Channels != 0 || f.files.writes != 2 {
		t.Fatalf("%+v %v writes=%d", res, err, f.files.writes)
	}
	assertCursor(t, f.cursor, "next", 1)
}

func complete(t *testing.T, s *SQLiteStore, hour int64) (done bool, checked int64) {
	t.Helper()
	if err := s.db.QueryRowContext(t.Context(), "SELECT complete,checked_at FROM site_usage_hours WHERE hour_start=?", hour).Scan(&done, &checked); err != nil {
		t.Fatal(err)
	}
	return done, checked
}

func hourEvents(t *testing.T, b *fakeBucket, from, to string, at int64, ids ...int64) {
	t.Helper()
	var list []Envelope
	for _, id := range ids {
		list = append(list, event(map[string]any{"source_log_id": id, "created_at": at, "quota": 10}))
	}
	a := archiveFor(t, from, to, list...)
	b.put(a.key, a.body)
}

func TestHourIsCompleteOnlyWhenEventsAndRatiosMatch(t *testing.T) {
	bucket := newFakeBucket()
	r, err := NewArchiveReader(bucket, "fixture-bucket")
	if err != nil {
		t.Fatal(err)
	}
	s := openTestStore(t, ":memory:")
	turn := func(want bool, checked int64) {
		t.Helper()
		if _, err := SyncFromArchive(t.Context(), r, s); err != nil {
			t.Fatal(err)
		}
		if _, err := SyncHours(t.Context(), r, s); err != nil {
			t.Fatal(err)
		}
		if done, at := complete(t, s, testHour); done != want || at != checked {
			t.Fatalf("complete=%v checked=%d, want %v %d", done, at, want, checked)
		}
	}
	first := int64(testHour + 4200)
	// The check arrives before the usage it describes.
	putHour(t, bucket, hourOf(testHour, first, HourTotals{ConsumeCount: 2, ConsumeQuota: 20, MaxID: 2}, 1, 2))
	turn(false, first)
	hourEvents(t, bucket, "a", "b", testHour, 1)
	turn(false, first)
	hourEvents(t, bucket, "b", "c", testHour+3599, 2)
	hourEvents(t, bucket, "c", "d", testHour+3600, 3) // the next hour does not count
	turn(true, first)

	// A late record takes the mark off in the same import.
	hourEvents(t, bucket, "d", "e", testHour+9, 4)
	if _, err := SyncFromArchive(t.Context(), r, s); err != nil {
		t.Fatal(err)
	}
	if done, _ := complete(t, s, testHour); done {
		t.Fatal("an hour with a new record is still complete")
	}
	turn(false, first)
	// The second reading has it, in two parts; both ratios parts are needed.
	second := int64(testHour + 3600 + 86400)
	all := HourTotals{ConsumeCount: 3, ConsumeQuota: 30, MaxID: 4}
	putHour(t, bucket, hourOf(testHour, second, all, 1, 2))
	turn(false, second)
	putHour(t, bucket, hourOf(testHour, second, all, 4))
	turn(true, second)

	// An older reading that shows up late changes nothing.
	old := hourOf(testHour, first+60, HourTotals{ConsumeCount: 2, ConsumeQuota: 21, MaxID: 2}, 1, 2)
	old.Pricing[0].GroupRatio = text("9")
	putHour(t, bucket, old)
	turn(true, second)
	var ratio string
	if err := s.db.QueryRowContext(t.Context(), "SELECT group_ratio FROM site_usage_pricing WHERE source_log_id=1").Scan(&ratio); err != nil || ratio != "3.5" {
		t.Fatal(ratio, err)
	}
	// The same count with another quota is not the same hour.
	putHour(t, bucket, hourOf(testHour, second+60, HourTotals{ConsumeCount: 3, ConsumeQuota: 31, MaxID: 4}))
	turn(false, second+60)
}

func TestExcludedRecordNeedsNoRatioButStillCounts(t *testing.T) {
	bucket := newFakeBucket()
	r, _ := NewArchiveReader(bucket, "fixture-bucket")
	s := openTestStore(t, ":memory:")
	hourEvents(t, bucket, "a", "b", testHour, 1, 2)
	putHour(t, bucket, hourOf(testHour, testHour+4200, HourTotals{ConsumeCount: 2, ConsumeQuota: 20, MaxID: 2}, 1))
	key := Key{HongKongSite, 2}
	for _, step := range []struct {
		do   func() (bool, error)
		want bool
	}{
		{func() (bool, error) { return true, nil }, false},
		{func() (bool, error) { return s.Exclude(t.Context(), key, "internal", 5) }, true},
		{func() (bool, error) { return s.Include(t.Context(), key) }, false},
	} {
		if _, err := SyncFromArchive(t.Context(), r, s); err != nil {
			t.Fatal(err)
		}
		if ok, err := step.do(); err != nil || !ok {
			t.Fatal(ok, err)
		}
		if _, err := SyncHours(t.Context(), r, s); err != nil {
			t.Fatal(err)
		}
		if done, _ := complete(t, s, testHour); done != step.want {
			t.Fatalf("complete=%v want %v", done, step.want)
		}
	}
}

func TestSyncHoursReportsDamageGapsAndRechecksAfterRestart(t *testing.T) {
	bucket := newFakeBucket()
	r, _ := NewArchiveReader(bucket, "fixture-bucket")
	s := openTestStore(t, ":memory:")
	if st, err := s.ReadHourChecks(t.Context(), HongKongSite, testHour); err != nil || st != (HoursState{}) {
		t.Fatal(st, err)
	}
	key := putHour(t, bucket, hourOf(testHour, testHour+4200, HourTotals{ConsumeCount: 1, ConsumeQuota: 1, MaxID: 1}))
	bucket.put(key, []byte(`{}`))
	putHour(t, bucket, hourOf(testHour, testHour+4300, HourTotals{}))
	putHour(t, bucket, hourOf(testHour+3*3600, testHour+4*3600+600, HourTotals{ConsumeCount: 1, ConsumeQuota: 1, MaxID: 7}))
	n, err := SyncHours(t.Context(), r, s)
	if n != 2 || !errors.Is(err, ErrBatch) {
		t.Fatal(n, err)
	}
	if done, _ := complete(t, s, testHour); !done {
		t.Fatal("an empty hour without events is complete")
	}
	st, err := s.ReadHourChecks(t.Context(), HongKongSite, testHour+4*3600)
	if err != nil || st.First != testHour || st.Last != testHour+3*3600 || st.Missing != 2 || st.Open != 1 {
		t.Fatalf("%+v %v", st, err)
	}
	if n, err = SyncHours(t.Context(), r, s); n != 0 || !errors.Is(err, ErrBatch) {
		t.Fatal("damage must stay visible", n, err)
	}
	// An older Monitor imports events without touching the marks.
	hourEvents(t, bucket, "a", "b", testHour, 1)
	if _, err := SyncFromArchive(t.Context(), r, s); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(t.Context(), "UPDATE site_usage_hours SET complete=1"); err != nil {
		t.Fatal(err)
	}
	again, err := OpenSQLite(t.Context(), s.db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := SyncHours(t.Context(), r, again); !errors.Is(err, ErrBatch) {
		t.Fatal(err)
	}
	if done, _ := complete(t, s, testHour); done {
		t.Fatal("a restart must look at every hour again")
	}
}

func TestPeriodsReplayEveryListInOrder(t *testing.T) {
	bucket := newFakeBucket()
	r, _ := NewArchiveReader(bucket, "fixture-bucket")
	s := openTestStore(t, ":memory:")
	const day = hkFirstUsage + 86400
	host := func(h string, id int64) SiteChannel { return SiteChannel{ID: id, Name: "c", Status: 1, Host: h} }
	putNames := func(n NameSnapshot) {
		a, err := makeNamesArchive(n)
		if err != nil {
			t.Fatal(err)
		}
		bucket.put(a.key, a.body)
	}
	putChannels(t, bucket, snapshot(day, host("a.example", 1)))
	putChannels(t, bucket, snapshot(day+10, host("b.example", 1), host("", 2)))
	bucket.put(putChannels(t, bucket, snapshot(day+15, host("z.example", 1))), []byte(`{}`))
	putChannels(t, bucket, snapshot(day+20, host("b.example", 1)))
	putNames(names(day, []SiteName{{4, "old"}}, []SiteName{{4, "key"}}))
	putNames(names(day+10, []SiteName{{4, "new"}}, []SiteName{}))
	if err := SyncPeriods(t.Context(), r, s); !errors.Is(err, ErrBatch) {
		t.Fatal(err)
	}
	putChannels(t, bucket, snapshot(day+30, host("a.example", 1), host("", 2)))
	putNames(names(day+30, []SiteName{{4, "old"}}, []SiteName{{4, "key"}}))
	for range 2 {
		if err := SyncPeriods(t.Context(), r, s); err != nil {
			t.Fatal(err)
		}
	}
	dump := func(query string) string {
		list, err := queryColumn[string](t.Context(), s.db, query)
		if err != nil {
			t.Fatal(err)
		}
		return strings.Join(list, " ")
	}
	if got := dump("SELECT channel_id||':'||(from_ts-1796659200)||':'||host||':'||observed FROM site_channel_periods ORDER BY channel_id,from_ts"); got !=
		"1:-86400:a.example:0 1:0:a.example:1 1:10:b.example:1 1:30:a.example:1 2:-86400::0 2:10::1" {
		t.Fatal(got)
	}
	if got := dump("SELECT kind||':'||(from_ts-1796659200)||':'||name FROM site_name_periods ORDER BY kind,from_ts"); got != "token:0:key user:0:old user:10:new user:30:old" {
		t.Fatal(got)
	}
}
