package siteusage

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

const (
	goodAccounts = `{"schema_version":1,"record_kind":"accounts","site_id":"aliyun-hk","captured_at":7300,"users":[{"id":4,"quota":-5,"used_quota":7,"created_at":1}],` +
		`"tokens":[{"id":8,"user_id":4,"group":"g","used_quota":7,"deleted":false}]}`
	goodDetails = `{"schema_version":1,"record_kind":"details","site_id":"aliyun-hk","captured_at":7300,"logs":[{"id":9,"created_at":5,"type":2,"user_id":4,"token_id":8,` +
		`"group":"g","model":"m","request_id":"r","quota":7,"prompt_tokens":1,"completion_tokens":2,"use_time":3,"is_stream":null,"content":"a<b","other":"{\"frt\":9}"}]}`
)

func TestDecodeAccountsAndDetailsAreStrict(t *testing.T) {
	a, err := DecodeAccounts(HongKongSite, []byte(goodAccounts))
	if err != nil || a.Users[0].Quota != -5 || a.Tokens[0].Group != "g" {
		t.Fatalf("%+v %v", a, err)
	}
	d, err := DecodeDetails(HongKongSite, []byte(goodDetails))
	if err != nil || *d.Logs[0].UseTime != 3 || d.Logs[0].IsStream != nil || d.Logs[0].Other != `{"frt":9}` {
		t.Fatalf("%+v %v", d, err)
	}
	for _, x := range [][2]string{{`"users":[{"id":4,"quota":-5,"used_quota":7,"created_at":1}]`, `"users":[]`}, {`"quota":-5`, `"quota":null`}, {`"tokens":[`, `"keys":[`},
		{`"group":"g"`, `"group":"g","key":"sk"`}, {`aliyun-hk`, `main`}, {`"id":4`, `"id":0`}, {`"deleted":false`, `"deleted":null`}} {
		if _, err := DecodeAccounts(HongKongSite, []byte(strings.Replace(goodAccounts, x[0], x[1], 1))); !errors.Is(err, ErrRecord) {
			t.Fatalf("accounts accepted %v: %v", x, err)
		}
	}
	for _, x := range [][2]string{{`{\"frt\":9}`, `{\"admin_info\":{}}`}, {`{\"frt\":9}`, `{\"channel_name\":\"x\"}`}, {`{\"frt\":9}`, `[]`}, {`{\"frt\":9}`, `x`},
		{`"type":2`, `"type":7`}, {`"type":2`, `"type":null`}, {`"use_time":3,`, ``}, {`"use_time":3`, `"use_time":-1`}, {`"model":"m"`, `"model":"m","ip":"x"`}, {`"id":9`, `"id":0`}} {
		if _, err := DecodeDetails(HongKongSite, []byte(strings.Replace(goodDetails, x[0], x[1], 1))); !errors.Is(err, ErrRecord) {
			t.Fatalf("details accepted %v: %v", x, err)
		}
	}
}

func TestReceiverStoresAccountsAndDetailsBesideUsage(t *testing.T) {
	f := newReceiverFixture(t, map[string]Page{"start": {"next", []Envelope{event(nil), {AccountsKind, []byte(goodAccounts)}, {AccountsKind, []byte(`{}`)},
		{DetailsKind, []byte(goodDetails)}, {DetailsKind, []byte(`{}`)}}}})
	f.r.Snapshots = f.r.Archive.(*S3Archive)
	res, err := f.r.Step(t.Context(), binding())
	if err != nil || res.Records != 1 || res.Accounts != 1 || res.BadAccounts != 1 || res.Details != 1 || res.BadDetails != 1 || f.files.writes != 3 {
		t.Fatalf("%+v %v writes=%d", res, err, f.files.writes)
	}
	assertCursor(t, f.cursor, "next", 1)
}

func putAccounts(t *testing.T, b *fakeBucket, s AccountSnapshot) {
	t.Helper()
	s.SchemaVersion, s.Kind, s.Site = 1, AccountsKind, HongKongSite
	a, err := makeAccountsArchive(s)
	if err != nil {
		t.Fatal(err)
	}
	b.put(a.key, a.body)
}

func putDetails(t *testing.T, b *fakeBucket, at int64, logs ...LogDetail) string {
	t.Helper()
	a, err := makeDetailsArchive(DetailSnapshot{SchemaVersion: 1, Kind: DetailsKind, Site: HongKongSite, CapturedAt: at, Logs: logs})
	if err != nil {
		t.Fatal(err)
	}
	b.put(a.key, a.body)
	return a.key
}

func TestAccountsAreReplacedAndReadPerUser(t *testing.T) {
	b, s := newFakeBucket(), openTestStore(t, ":memory:")
	r, _ := NewArchiveReader(b, "fixture-bucket")
	sync := func() {
		t.Helper()
		if err := SyncAccounts(t.Context(), r, s); err != nil {
			t.Fatal(err)
		}
	}
	sync()
	putAccounts(t, b, AccountSnapshot{CapturedAt: 10, Users: []SiteAccount{{ID: 1, Quota: 5}, {ID: 2, Quota: 6}}, Tokens: []SiteToken{{ID: 8, UserID: 1}, {ID: 9, UserID: 2}}})
	sync()
	users, tokens, err := s.ReadAccounts(t.Context(), HongKongSite, []int64{1})
	if err != nil || len(users) != 1 || users[1].Quota != 5 || len(tokens) != 1 || tokens[8].UserID != 1 {
		t.Fatal(users, tokens, err)
	}
	if users, tokens, err := s.ReadAccounts(t.Context(), HongKongSite, nil); err != nil || len(users)+len(tokens) != 0 {
		t.Fatal("no users must read nothing", users, tokens, err)
	}
	putAccounts(t, b, AccountSnapshot{CapturedAt: 20, Users: []SiteAccount{{ID: 2, Quota: 7}}, Tokens: []SiteToken{}})
	sync()
	users, tokens, _ = s.ReadAccounts(t.Context(), HongKongSite, []int64{1, 2})
	at, err := s.AccountsAt(t.Context(), HongKongSite)
	if err != nil || at != 20 || len(users) != 1 || users[2].Quota != 7 || len(tokens) != 0 {
		t.Fatal(at, users, tokens, err)
	}
}

func TestMemberLogsJoinUsageAndDetails(t *testing.T) {
	b, s := newFakeBucket(), openTestStore(t, ":memory:")
	r, _ := NewArchiveReader(b, "fixture-bucket")
	a := archiveFor(t, "a", "b", event(map[string]any{"source_log_id": 1, "created_at": 100, "user_id": 4, "quota": 10}),
		event(map[string]any{"source_log_id": 2, "created_at": 100, "user_id": 4, "quota": 20}), event(map[string]any{"source_log_id": 3, "created_at": 300, "user_id": 5}))
	mustImport(t, s, a)
	sec, stream := int64(3), true
	// The detail of record 1 claims another amount: totals and rows keep the usage record's.
	putDetails(t, b, 400, LogDetail{ID: 1, CreatedAt: 100, Type: 2, UserID: 4, Quota: 999, UseTime: &sec, IsStream: &stream},
		LogDetail{ID: 4, CreatedAt: 200, Type: 1, UserID: 4, Content: "top-up"}, LogDetail{ID: 5, CreatedAt: 201, Type: 3, UserID: 4}, LogDetail{ID: 6, CreatedAt: 202, Type: 5, UserID: 4, UseTime: &sec},
		LogDetail{ID: 7, CreatedAt: 203, Type: 1, UserID: 5, Content: "stranger"}, LogDetail{ID: 8, CreatedAt: 204, Type: 2, UserID: 4, Quota: 1})
	bad := putDetails(t, b, 401, LogDetail{ID: 50, CreatedAt: 1, Type: 1, UserID: 4})
	b.put(bad, []byte(`{}`))
	for range 2 {
		if err := SyncDetails(t.Context(), r, s); !errors.Is(err, ErrBatch) {
			t.Fatal(err)
		}
	}
	mine := LogFilter{UserIDs: []int64{4}}
	var got []int64
	var after *LogCursor
	for {
		rows, more, err := s.ReadMemberLogs(t.Context(), HongKongSite, mine, 0, after, 1)
		if err != nil || len(rows) != 1 {
			t.Fatal(rows, err)
		}
		x := rows[0]
		if x.ID == 1 && (x.Quota != 10 || !x.Known || x.UseTime.Int64 != 3 || !x.IsStream.Bool) || x.ID == 2 && (x.Known || x.UseTime.Valid) {
			t.Fatalf("%+v", x)
		}
		got, after = append(got, x.ID), &LogCursor{x.CreatedAt, x.ID}
		if !more {
			break
		}
	}
	if len(got) != 4 || got[0] != 6 || got[1] != 4 || got[2] != 2 || got[3] != 1 {
		t.Fatal("wrong order or rows", got)
	}
	for kind, want := range map[int]int64{0: 4, 1: 1, 2: 2, 3: 0, 4: 0, 5: 1, 6: 0} {
		if n, newest, err := s.CountMemberLogs(t.Context(), HongKongSite, mine, kind); err != nil || n != want || kind == 0 && newest != 6 {
			t.Fatal(kind, n, newest, err)
		}
	}
	if _, _, err := s.ReadMemberLogs(t.Context(), HongKongSite, LogFilter{}, 0, nil, 1); err == nil {
		t.Fatal("no users must not read everyone")
	}
	if n, err := s.DetailsMissing(t.Context(), HongKongSite, 250); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

func TestOlderStoreStillShowsLogs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	s := openTestStore(t, path)
	mustImport(t, s, archiveFor(t, "a", "b", event(map[string]any{"user_id": 4})))
	for _, table := range []string{"site_accounts", "site_tokens", "site_account_state", "site_log_details", "site_log_detail_objects"} {
		if _, err := s.db.ExecContext(t.Context(), "DROP TABLE "+table); err != nil {
			t.Fatal(err)
		}
	}
	rows, _, err := s.ReadMemberLogs(t.Context(), HongKongSite, LogFilter{UserIDs: []int64{4}}, 0, nil, 10)
	if err != nil || len(rows) != 1 || rows[0].Known {
		t.Fatal(rows, err)
	}
	used, err := s.HasUsage(t.Context(), HongKongSite, []int64{4})
	idle, err2 := s.HasUsage(t.Context(), HongKongSite, []int64{77})
	at, err3 := s.AccountsAt(t.Context(), HongKongSite)
	missing, err4 := s.DetailsMissing(t.Context(), HongKongSite, 1<<40)
	if !used || idle || at != 0 || missing != 0 || errors.Join(err, err2, err3, err4) != nil {
		t.Fatal(used, idle, at, missing, err, err2, err3, err4)
	}
}

func TestHasUsageCountsTopUpsAndBalances(t *testing.T) {
	b, s := newFakeBucket(), openTestStore(t, ":memory:")
	r, _ := NewArchiveReader(b, "fixture-bucket")
	putDetails(t, b, 1, LogDetail{ID: 1, CreatedAt: 1, Type: 1, UserID: 4}, LogDetail{ID: 2, CreatedAt: 1, Type: 5, UserID: 5})
	putAccounts(t, b, AccountSnapshot{CapturedAt: 1, Users: []SiteAccount{{ID: 5}, {ID: 6, Quota: 1}}, Tokens: []SiteToken{}})
	if err := errors.Join(SyncDetails(t.Context(), r, s), SyncAccounts(t.Context(), r, s)); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[int64]bool{4: true, 5: false, 6: true} {
		if got, err := s.HasUsage(t.Context(), HongKongSite, []int64{id}); err != nil || got != want {
			t.Fatal(id, got, err)
		}
	}
}

func TestDetailsKeepTheirCanonicalForm(t *testing.T) {
	// The importer re-encodes an object and compares it with the stored bytes.
	for _, x := range []struct {
		good string
		fn   func() (any, error)
	}{{goodAccounts, func() (any, error) { return DecodeAccounts(HongKongSite, []byte(goodAccounts)) }},
		{goodDetails, func() (any, error) { return DecodeDetails(HongKongSite, []byte(goodDetails)) }}} {
		v, err := x.fn()
		body, _ := json.Marshal(v)
		if err != nil || string(body) != strings.Replace(x.good, "a<b", `a\u003cb`, 1) {
			t.Fatal(string(body), err)
		}
	}
}
