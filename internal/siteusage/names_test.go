package siteusage

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
)

func names(at int64, users, tokens []SiteName) NameSnapshot {
	return NameSnapshot{SchemaVersion: 1, Kind: NamesKind, Site: HongKongSite, CapturedAt: at, Users: users, Tokens: tokens}
}

func TestDecodeNamesIsStrict(t *testing.T) {
	good := `{"schema_version":1,"record_kind":"names","site_id":"aliyun-hk","captured_at":5,"users":[{"id":4,"name":"u"}],"tokens":[]}`
	if s, err := DecodeNames(HongKongSite, []byte(good)); err != nil || len(s.Users) != 1 || s.Users[0].Name != "u" {
		t.Fatalf("%+v %v", s, err)
	}
	for _, change := range [][2]string{
		{`"name":"u"`, `"name":"u","key":"x"`}, {`"name":"u"`, `"name":null`}, {`"id":4`, `"id":0`}, {`"tokens":[]`, `"tokens":null`},
		{`,"tokens":[]`, ``}, {`aliyun-hk`, `main`}, {`"captured_at":5`, `"captured_at":0`}, {`"name":"u"}`, `"name":"u"},{"id":4,"name":"v"}`},
	} {
		if _, err := DecodeNames(HongKongSite, []byte(strings.Replace(good, change[0], change[1], 1))); !errors.Is(err, ErrRecord) {
			t.Fatalf("accepted %v: %v", change, err)
		}
	}
}

func TestReceiverStoresNamesBesideUsage(t *testing.T) {
	body, _ := json.Marshal(names(1796639700, []SiteName{{4, "a<b"}}, []SiteName{}))
	f := newReceiverFixture(t, map[string]Page{"start": {"next", []Envelope{event(nil), {NamesKind, body}, {NamesKind, []byte(`{}`)}}}})
	if _, err := f.r.Step(t.Context(), binding()); !errors.Is(err, ErrBatch) {
		t.Fatal("a receiver without a sink must not drop the names", err)
	}
	f.r.Snapshots = f.r.Archive.(*S3Archive)
	res, err := f.r.Step(t.Context(), binding())
	if err != nil || res.Records != 1 || res.Names != 1 || res.BadNames != 1 || res.Channels != 0 || f.files.writes != 2 {
		t.Fatalf("%+v %v writes=%d", res, err, f.files.writes)
	}
	assertCursor(t, f.cursor, "next", 1)
}

func TestSyncNamesKeepsNamesOfRemovedUsers(t *testing.T) {
	bucket, r, s := syncFixture(t)
	if got, err := s.ReadNames(t.Context(), HongKongSite, NameUser); err != nil || len(got) != 0 {
		t.Fatalf("before any names: %v %v", got, err)
	}
	if ids, err := s.FindNames(t.Context(), HongKongSite, NameUser, "x", false); err != nil || ids != nil {
		t.Fatal(ids, err)
	}
	put := func(n NameSnapshot) string {
		a, err := makeNamesArchive(n)
		if err != nil {
			t.Fatal(err)
		}
		bucket.put(a.key, a.body)
		return a.key
	}
	apply := func(want bool) {
		t.Helper()
		if ok, err := SyncNames(t.Context(), r, s); err != nil || ok != want {
			t.Fatal(ok, err)
		}
	}
	put(names(100, []SiteName{{1, "gone"}, {4, "old"}}, []SiteName{{8, "key_one"}}))
	apply(true)
	apply(false)
	put(names(200, []SiteName{{4, "New"}, {6, ""}}, []SiteName{}))
	apply(true)
	users, _ := s.ReadNames(t.Context(), HongKongSite, NameUser)
	tokens, _ := s.ReadNames(t.Context(), HongKongSite, NameToken)
	if len(users) != 2 || users[1] != "gone" || users[4] != "New" || tokens[8] != "key_one" {
		t.Fatalf("%v %v", users, tokens)
	}
	for _, x := range []struct {
		kind, name string
		like       bool
		want       []int64
	}{{NameUser, "new", false, []int64{4}}, {NameUser, "%o%", true, []int64{1}}, {NameToken, "key!_%", true, []int64{8}}, {NameToken, "new", false, nil}} {
		if ids, err := s.FindNames(t.Context(), HongKongSite, x.kind, x.name, x.like); err != nil || !slices.Equal(ids, x.want) {
			t.Fatalf("%+v: %v %v", x, ids, err)
		}
	}
	bucket.put(put(names(300, []SiteName{{4, "bad"}}, []SiteName{})), []byte(`{}`))
	if _, err := SyncNames(t.Context(), r, s); !errors.Is(err, ErrBatch) {
		t.Fatal(err)
	}
	if at, err := s.NamesAt(t.Context(), HongKongSite); err != nil || at != 200 {
		t.Fatal("damaged names applied", at, err)
	}
	if rep, err := SyncFromArchive(t.Context(), r, s); err != nil || rep.Listed != 3 || rep.Foreign != 0 {
		t.Fatalf("%+v %v", rep, err)
	}
	if _, err := OpenReader(t.Context(), s.db); err != nil {
		t.Fatal(err)
	}
}
