package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

type memSource struct {
	pages map[string]siteusage.Page
	pulls int
}

func (m *memSource) PullPage(_ context.Context, _ siteusage.Binding, cursor string, _ int) (siteusage.Page, error) {
	m.pulls++
	if p, ok := m.pages[cursor]; ok {
		return p, nil
	}
	return siteusage.Page{NextCursor: cursor}, nil
}
func (m *memSource) Shards(context.Context, siteusage.Binding) ([]int64, error) {
	return []int64{0, 1}, nil
}
func (m *memSource) CursorAt(_ context.Context, _ siteusage.Binding, unix int64) (string, error) {
	if unix == 1000 {
		return "start", nil
	}
	return "other", nil
}

type memCursor struct {
	state map[int64]*siteusage.CursorState
}

func (m *memCursor) Read(_ context.Context, b siteusage.Binding) (siteusage.CursorState, error) {
	if s, ok := m.state[b.ShardID]; ok {
		return *s, nil
	}
	return siteusage.CursorState{}, siteusage.ErrCheckpoint
}
func (m *memCursor) Seed(_ context.Context, b siteusage.Binding, c string) error {
	if _, ok := m.state[b.ShardID]; ok {
		return siteusage.ErrCheckpoint
	}
	m.state[b.ShardID] = &siteusage.CursorState{Cursor: c}
	return nil
}
func (m *memCursor) Advance(_ context.Context, b siteusage.Binding, gen uint64, from, to, _ string) error {
	s, ok := m.state[b.ShardID]
	if !ok || s.Cursor != from || s.Generation != gen {
		return siteusage.ErrCheckpoint
	}
	s.Cursor, s.Generation = to, gen+1
	return nil
}

type memArchive struct{ objects map[string][]byte }

func (m *memArchive) PutVerified(_ context.Context, key string, body []byte, digest string) error {
	h := sha256.Sum256(body)
	if hex.EncodeToString(h[:]) != digest {
		return siteusage.ErrBatch
	}
	m.objects[key] = body
	return nil
}
func (m *memArchive) FetchVerified(_ context.Context, key, _ string) ([]byte, error) {
	if b, ok := m.objects[key]; ok {
		return b, nil
	}
	return nil, errors.New("missing")
}

func usage(id int64, kind string) siteusage.Envelope {
	body, _ := json.Marshal(map[string]any{"schema_version": 1, "record_kind": kind, "site_id": siteusage.HongKongSite, "source_log_id": id,
		"created_at": 1796639660, "event_type": "consume", "user_id": 7, "token_id": 3, "channel_id": 4, "channel_name": "c", "group": "g",
		"model": "m", "request_id": "r", "quota": 8, "prompt_tokens": 8, "completion_tokens": 2, "cache_read_tokens": nil, "cache_write_tokens": nil})
	return siteusage.Envelope{Kind: kind, Body: body}
}

func fixture() (deps, *memSource, *memCursor, *memArchive) {
	src := &memSource{pages: map[string]siteusage.Page{
		"start": {NextCursor: "p2", Records: []siteusage.Envelope{usage(1, "usage"), usage(99, "smoke")}},
		"p2":    {NextCursor: "p3", Records: []siteusage.Envelope{usage(2, "usage"), {Kind: "usage", Body: []byte(`{"bad":1}`)}}},
	}}
	cur := &memCursor{state: map[int64]*siteusage.CursorState{}}
	arc := &memArchive{objects: map[string][]byte{}}
	now := time.Unix(2000, 0)
	return deps{project: "example-hk-project", source: src, cursor: cur, archive: arc, now: func() time.Time { return now }}, src, cur, arc
}

func TestReceiveStopsAtInvalidPageAndReportsUnseededShard(t *testing.T) {
	d, _, cur, arc := fixture()
	cur.state[0] = &siteusage.CursorState{Cursor: "start"}
	out, err := handle(t.Context(), json.RawMessage(`{"source":"aws.events","detail-type":"Scheduled Event"}`), d)
	if err == nil {
		t.Fatal("failures not surfaced")
	}
	res := out.([]ShardResult)
	if res[0].Pages != 1 || res[0].Records != 1 || res[0].Smoke != 1 || res[0].CaughtUp || res[0].Error == "" {
		t.Fatalf("shard 0: %+v", res[0])
	}
	if cur.state[0].Cursor != "p2" || len(arc.objects) != 1 {
		t.Fatalf("cursor %q objects %d", cur.state[0].Cursor, len(arc.objects))
	}
	if !strings.Contains(res[1].Error, "cursor") {
		t.Fatalf("unseeded shard 1 not reported: %+v", res[1])
	}
}

func TestReceiveCatchesUpAndRespectsDeadline(t *testing.T) {
	d, src, cur, _ := fixture()
	delete(src.pages, "p2")
	cur.state[0] = &siteusage.CursorState{Cursor: "start"}
	cur.state[1] = &siteusage.CursorState{Cursor: "x"}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if out, err := handle(ctx, nil, d); err != nil || out.([]ShardResult)[0].Pages != 0 || src.pulls != 0 {
		t.Fatalf("ran past the time reserve: %+v %v", out, err)
	}
	out, err := handle(t.Context(), nil, d)
	res := out.([]ShardResult)
	if err != nil || !res[0].CaughtUp || res[0].Pages != 1 || !res[1].CaughtUp || cur.state[0].Cursor != "p2" {
		t.Fatalf("catch-up failed: %+v %v", res, err)
	}
}

func TestSeedIsExplicitRecentAndOnce(t *testing.T) {
	d, _, cur, _ := fixture()
	for _, raw := range []string{`{"action":"seed","from":1000}`, `{"action":"seed","shard_id":0,"from":3000}`,
		`{"action":"seed","shard_id":-1,"from":1000}`, `{"action":"nope"}`, `not json`} {
		if _, err := handle(t.Context(), json.RawMessage(raw), d); !errors.Is(err, errEvent) {
			t.Fatalf("%s accepted: %v", raw, err)
		}
	}
	d.now = func() time.Time { return time.Unix(1000, 0).Add(maxSeedAge + time.Second) }
	if _, err := handle(t.Context(), json.RawMessage(`{"action":"seed","shard_id":0,"from":1000}`), d); !errors.Is(err, errEvent) {
		t.Fatal("stale seed accepted", err)
	}
	d.now = func() time.Time { return time.Unix(2000, 0) }
	if _, err := handle(t.Context(), json.RawMessage(`{"action":"seed","shard_id":0,"from":1000}`), d); err != nil || cur.state[0].Cursor != "start" {
		t.Fatal("seed failed", err)
	}
	if _, err := handle(t.Context(), json.RawMessage(`{"action":"seed","shard_id":0,"from":1500}`), d); err == nil || cur.state[0].Cursor != "start" {
		t.Fatal("seed replaced cursor", err)
	}
}

func TestProbeCountsWithoutWriting(t *testing.T) {
	d, _, cur, arc := fixture()
	out, err := handle(t.Context(), json.RawMessage(`{"action":"probe","shard_id":0,"from":1000,"expect_source_log_id":99}`), d)
	if err != nil {
		t.Fatal(err)
	}
	p := out.(ProbeResult)
	e := p.Expected
	if p.Pages != 2 || p.Usage != 2 || p.Smoke != 1 || p.Invalid != 1 || !p.CaughtUp || e == nil || !e.Found || e.Kind != "smoke" || e.Fields != 18 || !e.Accepted {
		t.Fatalf("probe result %+v %+v", p, e)
	}
	if len(cur.state) != 0 || len(arc.objects) != 0 {
		t.Fatal("probe wrote state")
	}
	line, _ := json.Marshal(p)
	if strings.Contains(string(line), `"m"`) || strings.Contains(string(line), "request") {
		t.Fatalf("probe leaked record content: %s", line)
	}
}

func TestLoadSettingsRequiresEveryValue(t *testing.T) {
	env := map[string]string{"SITE_USAGE_SLS_SECRET_ARN": "arn:aws:secretsmanager:us-west-2:000000000000:secret:x", "SITE_USAGE_SLS_ENDPOINT": "https://example.log.aliyuncs.com",
		"SITE_USAGE_SLS_PROJECT": "example-hk-project", "SITE_USAGE_BUCKET": "example-bucket", "SITE_USAGE_CURSOR_TABLE": "example-table"}
	if _, err := loadSettings(func(k string) string { return env[k] }); err != nil {
		t.Fatal(err)
	}
	for k := range env {
		saved := env[k]
		env[k] = ""
		if _, err := loadSettings(func(k string) string { return env[k] }); err == nil {
			t.Fatalf("missing %s accepted", k)
		}
		env[k] = saved
	}
	env["SITE_USAGE_SLS_PROJECT"] = "Bad_Project"
	if _, err := loadSettings(func(k string) string { return env[k] }); err == nil {
		t.Fatal("malformed project accepted")
	}
}

type memChannels struct {
	lists    []siteusage.ChannelSnapshot
	names    []siteusage.NameSnapshot
	hours    []siteusage.HourSnapshot
	accounts []siteusage.AccountSnapshot
	details  []siteusage.DetailSnapshot
}

func (m *memChannels) PutAccounts(_ context.Context, s siteusage.AccountSnapshot) error {
	m.accounts = append(m.accounts, s)
	return nil
}

func (m *memChannels) PutDetails(_ context.Context, s siteusage.DetailSnapshot) error {
	m.details = append(m.details, s)
	return nil
}

func (m *memChannels) PutHours(_ context.Context, s siteusage.HourSnapshot) error {
	m.hours = append(m.hours, s)
	return nil
}

func (m *memChannels) PutNames(_ context.Context, s siteusage.NameSnapshot) error {
	m.names = append(m.names, s)
	return nil
}

func (m *memChannels) PutChannels(_ context.Context, s siteusage.ChannelSnapshot) error {
	m.lists = append(m.lists, s)
	return nil
}

func TestChannelListsAreStoredAndCountedApartFromUsage(t *testing.T) {
	d, src, cur, arc := fixture()
	sink := &memChannels{}
	d.snapshots = sink
	names := siteusage.Envelope{Kind: "names", Body: []byte(`{"schema_version":1,"record_kind":"names","site_id":"aliyun-hk","captured_at":5,"users":[{"id":4,"name":"u"}],"tokens":[]}`)}
	list := siteusage.Envelope{Kind: "channels", Body: []byte(`{"schema_version":1,"record_kind":"channels","site_id":"aliyun-hk","captured_at":5,"channels":[{"id":1,"name":"a","status":1,"host":"api.example.com"}]}`)}
	src.pages = map[string]siteusage.Page{"start": {NextCursor: "p2", Records: []siteusage.Envelope{usage(1, "usage"), list, {Kind: "channels", Body: []byte(`{}`)}, names, {Kind: "names", Body: []byte(`{}`)}}}}
	cur.state[0], cur.state[1] = &siteusage.CursorState{Cursor: "start"}, &siteusage.CursorState{Cursor: "x"}
	out, err := handle(t.Context(), json.RawMessage(`{"action":"probe","shard_id":0,"from":1000}`), d)
	if res, ok := out.(ProbeResult); err != nil || !ok || res.Channels != 1 || res.Names != 1 || res.Invalid != 2 || res.Usage != 1 || len(sink.lists)+len(sink.names) != 0 {
		t.Fatalf("probe %+v %v", out, err)
	}
	out, err = handle(t.Context(), nil, d)
	if err != nil {
		t.Fatal(err)
	}
	if res := out.([]ShardResult)[0]; res.Records != 1 || res.Channels != 1 || res.BadLists != 1 || res.Names != 1 || res.BadNames != 1 || len(sink.names) != 1 || !res.CaughtUp || len(sink.lists) != 1 || len(arc.objects) != 1 {
		t.Fatalf("receive %+v", res)
	}
}

func TestHourChecksAreStoredAndCountedApartFromUsage(t *testing.T) {
	d, src, cur, arc := fixture()
	sink := &memChannels{}
	d.snapshots = sink
	hour := siteusage.Envelope{Kind: "hours", Body: []byte(`{"schema_version":1,"record_kind":"hours","site_id":"aliyun-hk","captured_at":7300,"hour_start":3600,"consume_count":0,"consume_quota":0,"refund_count":0,"refund_quota":0,"max_id":0,"pricing":[]}`)}
	src.pages = map[string]siteusage.Page{"start": {NextCursor: "p2", Records: []siteusage.Envelope{usage(1, "usage"), hour, {Kind: "hours", Body: []byte(`{}`)}}}}
	cur.state[0], cur.state[1] = &siteusage.CursorState{Cursor: "start"}, &siteusage.CursorState{Cursor: "x"}
	out, err := handle(t.Context(), json.RawMessage(`{"action":"probe","shard_id":0,"from":1000}`), d)
	if res, ok := out.(ProbeResult); err != nil || !ok || res.Hours != 1 || res.Invalid != 1 || res.Usage != 1 || len(sink.hours) != 0 {
		t.Fatalf("probe %+v %v", out, err)
	}
	out, err = handle(t.Context(), nil, d)
	if err != nil {
		t.Fatal(err)
	}
	if res := out.([]ShardResult)[0]; res.Records != 1 || res.Hours != 1 || res.BadHours != 1 || len(sink.hours) != 1 || !res.CaughtUp || len(arc.objects) != 1 {
		t.Fatalf("receive %+v", res)
	}
}

func TestAccountsAndDetailsAreStoredAndCountedApartFromUsage(t *testing.T) {
	d, src, cur, arc := fixture()
	sink := &memChannels{}
	d.snapshots = sink
	accounts := siteusage.Envelope{Kind: "accounts", Body: []byte(`{"schema_version":1,"record_kind":"accounts","site_id":"aliyun-hk","captured_at":7300,"users":[{"id":4,"quota":1,"used_quota":2,"created_at":3}],"tokens":[]}`)}
	details := siteusage.Envelope{Kind: "details", Body: []byte(`{"schema_version":1,"record_kind":"details","site_id":"aliyun-hk","captured_at":7300,"logs":[{"id":9,"created_at":5,"type":1,"user_id":4,"token_id":0,"group":"","model":"","request_id":"","quota":0,"prompt_tokens":0,"completion_tokens":0,"use_time":null,"is_stream":null,"content":"","other":""}]}`)}
	src.pages = map[string]siteusage.Page{"start": {NextCursor: "p2", Records: []siteusage.Envelope{usage(1, "usage"), accounts, details, {Kind: "accounts", Body: []byte(`{}`)}, {Kind: "details", Body: []byte(`{}`)}}}}
	cur.state[0], cur.state[1] = &siteusage.CursorState{Cursor: "start"}, &siteusage.CursorState{Cursor: "x"}
	out, err := handle(t.Context(), json.RawMessage(`{"action":"probe","shard_id":0,"from":1000}`), d)
	if res, ok := out.(ProbeResult); err != nil || !ok || res.Accounts != 1 || res.Details != 1 || res.Invalid != 2 || res.Usage != 1 || len(sink.accounts)+len(sink.details) != 0 {
		t.Fatalf("probe %+v %v", out, err)
	}
	if out, err = handle(t.Context(), nil, d); err != nil {
		t.Fatal(err)
	}
	if res := out.([]ShardResult)[0]; res.Records != 1 || res.Accounts != 1 || res.BadAccounts != 1 || res.Details != 1 || res.BadDetails != 1 ||
		len(sink.accounts) != 1 || len(sink.details) != 1 || !res.CaughtUp || len(arc.objects) != 1 {
		t.Fatalf("receive %+v", res)
	}
}
