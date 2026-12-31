package siteusage

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func snapshot(at int64, channels ...SiteChannel) ChannelSnapshot {
	return ChannelSnapshot{SchemaVersion: 1, Kind: ChannelsKind, Site: HongKongSite, CapturedAt: at, Channels: channels}
}

func channelsEnvelope(s ChannelSnapshot) Envelope {
	body, _ := json.Marshal(s)
	return Envelope{ChannelsKind, body}
}

func TestDecodeChannelsIsStrict(t *testing.T) {
	good := `{"schema_version":1,"record_kind":"channels","site_id":"aliyun-hk","captured_at":5,"channels":[{"id":1,"name":"a","status":1,"host":"api.example.com"}]}`
	if s, err := DecodeChannels(HongKongSite, []byte(good)); err != nil || len(s.Channels) != 1 || s.Channels[0].Host != "api.example.com" {
		t.Fatalf("%+v %v", s, err)
	}
	for _, change := range [][2]string{
		{`"host":"api.example.com"`, `"host":"https://api.example.com/v1"`}, {`"host":"api.example.com"`, `"host":"u@h"`},
		{`"status":1`, `"status":1,"key":"x"`}, {`"status":1`, `"status":null`}, {`"status":1`, `"status":-1`}, {`"id":1`, `"id":0`},
		{`"captured_at":5`, `"captured_at":0`}, {`aliyun-hk`, `main`}, {`"captured_at":5`, `"captured_at":5,"captured_at":6`},
		{`[{"id":1,"name":"a","status":1,"host":"api.example.com"}]`, `[]`}, {`"schema_version":1`, `"schema_version":2`},
		{`"host":"api.example.com"}`, `"host":""},{"id":1,"name":"b","status":1,"host":""}`},
	} {
		if _, err := DecodeChannels(HongKongSite, []byte(strings.Replace(good, change[0], change[1], 1))); !errors.Is(err, ErrRecord) {
			t.Fatalf("accepted %v: %v", change, err)
		}
	}
}

func TestReceiverStoresChannelsBesideUsage(t *testing.T) {
	snap := channelsEnvelope(snapshot(1796639700, SiteChannel{1, "a<b", 1, "api.example.com"}))
	bad := Envelope{ChannelsKind, []byte(`{"key":"x"}`)}
	f := newReceiverFixture(t, map[string]Page{"start": {"next", []Envelope{event(nil), snap, bad}}, "next": {"last", []Envelope{snap}}})
	if _, err := f.r.Step(t.Context(), binding()); !errors.Is(err, ErrBatch) {
		t.Fatal("a receiver without a channel sink must not drop the list", err)
	}
	assertCursor(t, f.cursor, "start", 0)
	f.r.Snapshots = f.r.Archive.(*S3Archive)
	f.files.putFault = true
	if _, err := f.r.Step(t.Context(), binding()); err == nil {
		t.Fatal("storage failure hidden")
	}
	assertCursor(t, f.cursor, "start", 0)
	f.files.putFault = false
	res, err := f.r.Step(t.Context(), binding())
	if err != nil || res.Records != 1 || res.Channels != 1 || res.BadChannels != 1 || f.files.writes != 2 {
		t.Fatalf("%+v %v writes=%d", res, err, f.files.writes)
	}
	// The same snapshot delivered twice is one object; its page is otherwise empty.
	if res, err = f.r.Step(t.Context(), binding()); err != nil || res.Records != 0 || res.Channels != 1 || f.files.writes != 3 {
		t.Fatalf("replay %+v %v writes=%d", res, err, f.files.writes)
	}
	assertCursor(t, f.cursor, "last", 2)
}

func putChannels(t *testing.T, b *fakeBucket, s ChannelSnapshot) string {
	t.Helper()
	a, err := makeChannelsArchive(s)
	if err != nil {
		t.Fatal(err)
	}
	b.put(a.key, a.body)
	return a.key
}

func TestSyncChannelsKeepsTheNewestCompleteList(t *testing.T) {
	bucket, r, s := syncFixture(t)
	if list, at, err := s.ReadChannels(t.Context(), HongKongSite); err != nil || at != 0 || list != nil {
		t.Fatalf("before any list: %v %d %v", list, at, err)
	}
	for at := int64(100); at < 105; at++ {
		putChannels(t, bucket, snapshot(at, SiteChannel{1, "old", 2, "old.example"}))
	}
	putChannels(t, bucket, snapshot(200, SiteChannel{1, "a", 1, "a.example"}, SiteChannel{2, "b", 1, "b.example"}))
	if ok, err := SyncChannels(t.Context(), r, s); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if ok, err := SyncChannels(t.Context(), r, s); err != nil || ok {
		t.Fatal("unchanged list applied again", ok, err)
	}
	putChannels(t, bucket, snapshot(300, SiteChannel{1, "a2", 3, "a.example"}))
	if _, err := SyncChannels(t.Context(), r, s); err != nil {
		t.Fatal(err)
	}
	list, at, err := s.ReadChannels(t.Context(), HongKongSite)
	if err != nil || at != 300 || len(list) != 2 || list[0].Name != "a2" || list[0].Status != 3 || list[0].DeletedAt != 0 ||
		list[1].DeletedAt != 300 || list[1].Host != "b.example" {
		t.Fatalf("%+v %d %v", list, at, err)
	}
	// A damaged newer object changes nothing and is reported.
	key := putChannels(t, bucket, snapshot(400, SiteChannel{1, "x", 1, ""}))
	bucket.put(key, []byte(`{}`))
	if _, err := SyncChannels(t.Context(), r, s); !errors.Is(err, ErrBatch) {
		t.Fatal(err)
	}
	if _, at, _ = s.ReadChannels(t.Context(), HongKongSite); at != 300 {
		t.Fatal("damaged list applied")
	}
	// Usage batches and channel lists live under separate prefixes, and the
	// store still opens with the unchanged schema version.
	if rep, err := SyncFromArchive(t.Context(), r, s); err != nil || rep.Listed != 3 || rep.Foreign != 0 {
		t.Fatalf("%+v %v", rep, err)
	}
	if _, err := OpenReader(t.Context(), s.db); err != nil {
		t.Fatal(err)
	}
}
