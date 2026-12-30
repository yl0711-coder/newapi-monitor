package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

func hkUserFixture(t *testing.T, users ...siteusage.SiteName) (*Monitor, func(...siteusage.SiteName)) {
	t.Helper()
	m := newTestMonitor(t)
	m.hkUsageDB = filepath.Join(t.TempDir(), "hk.db")
	db, store, err := openHKUsageWriter(t.Context(), m.hkUsageDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	bucket := &hkFakeBucket{objects: map[string][]byte{}}
	sink, _ := siteusage.NewS3Archive(bucket, "example-bucket")
	reader, _ := siteusage.NewArchiveReader(bucket, "example-bucket")
	at := time.Now().Unix() - 100
	put := func(list ...siteusage.SiteName) {
		at++
		if err := sink.PutNames(t.Context(), siteusage.NameSnapshot{SchemaVersion: 1, Kind: siteusage.NamesKind,
			Site: siteusage.HongKongSite, CapturedAt: at, Users: list, Tokens: []siteusage.SiteName{}}); err != nil {
			t.Fatal(err)
		}
		if err := hkImportTurn(t.Context(), reader, store); err != nil {
			t.Fatal(err)
		}
	}
	if len(users) > 0 {
		put(users...)
	}
	return m, put
}

func hkUserCall(t *testing.T, m *Monitor, method, path, body string) (int, map[string]any) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	t.Setenv("MONITOR_HK_USAGE_DB", m.hkUsageDB)
	m.cfg.LocalAuthBypass = true
	m.registerHKUsageRoutes(r, r.Group("/"))
	req := httptest.NewRequest(method, "/usage/sites/hk/"+path, strings.NewReader(body))
	req.Header.Set("Accept", "application/json")
	req.RemoteAddr = "127.0.0.1:1"
	req.Host = "127.0.0.1"
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

func TestHKUserListIsSeparateFromTheMainList(t *testing.T) {
	m, _ := hkUserFixture(t, siteusage.SiteName{ID: 4, Name: "Alice"}, siteusage.SiteName{ID: 6, Name: "bob"}, siteusage.SiteName{ID: 9, Name: "4"})
	a, _ := createUsageMemberTestGroups(t, m)
	if err := m.storeDB.Create(&TrackedUser{UserID: 4, Username: "someone-else"}).Error; err != nil {
		t.Fatal(err)
	}
	u, err := m.addHKUser(t.Context(), " alice ", a.ID, "root")
	if err != nil || u.UserID != 4 || u.Username != "Alice" || u.GroupID != a.ID {
		t.Fatalf("%+v %v", u, err)
	}
	var main []TrackedUser
	if m.storeDB.Find(&main); len(main) != 1 || main[0].Username != "someone-else" {
		t.Fatalf("main list changed: %+v", main)
	}
	if u, err = m.addHKUser(t.Context(), "4", a.ID, "root"); err != nil || u.UserID != 4 {
		t.Fatal("a number is an ID first, and adding twice is harmless", u, err)
	}
	for _, x := range []struct {
		input string
		group int64
	}{{"alice", 0}, {"nobody", 0}, {"", 0}, {"bob", 9999}} {
		if _, err := m.addHKUser(t.Context(), x.input, x.group, "root"); err == nil {
			t.Fatalf("%+v accepted", x)
		}
	}
	code, body := hkUserCall(t, m, http.MethodGet, "users", "")
	list := body["users"].([]any)
	if row := list[0].(map[string]any); code != 200 || len(list) != 1 || row["username"] != "Alice" || row["group_name"] != a.Name || row["main_user_id"] != nil {
		t.Fatalf("%d %v", code, body)
	}
	// Before the directory is filled, the watch list already proves a namesake.
	if err := m.storeDB.Create(&TrackedUser{UserID: 77, Username: "Alice"}).Error; err != nil {
		t.Fatal(err)
	}
	_, body = hkUserCall(t, m, http.MethodGet, "users", "")
	if id := body["users"].([]any)[0].(map[string]any)["main_user_id"]; id != 77.0 {
		t.Fatalf("namesake in the watch list: %v", id)
	}
	if err := m.storeDB.Delete(&TrackedUser{}, "user_id = 77").Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&UserDirectoryEntry{UserID: 151, Username: "Alice"}).Error; err != nil {
		t.Fatal(err)
	}
	_, body = hkUserCall(t, m, http.MethodGet, "users", "")
	if id := body["users"].([]any)[0].(map[string]any)["main_user_id"]; id != 151.0 {
		t.Fatalf("same name at the main site: %v", id)
	}
	// A company with only Hong Kong members is not empty; dissolving it removes them.
	if _, err := m.removeCustomerGroup(context.Background(), a.ID, usageMemberMutationMeta{RequestID: "hk-delete"}); err == nil {
		t.Fatal("company with Hong Kong members deleted")
	}
	if _, err := m.dissolveCustomerGroup(context.Background(), a.ID, usageMemberMutationMeta{RequestID: "hk-dissolve"}); err != nil {
		t.Fatal(err)
	}
	var left HKTrackedUser
	if err := m.storeDB.First(&left, "user_id = 4").Error; err != nil || left.Active || left.GroupID != 0 {
		t.Fatalf("%+v %v", left, err)
	}
}

func TestHKUserSyncFollowsNamesAndRespectsManualChoices(t *testing.T) {
	m, put := hkUserFixture(t, siteusage.SiteName{ID: 1, Name: "new"}, siteusage.SiteName{ID: 2, Name: "removed"},
		siteusage.SiteName{ID: 3, Name: "nogroup"}, siteusage.SiteName{ID: 4, Name: "moved"}, siteusage.SiteName{ID: 5, Name: "Case"}, siteusage.SiteName{ID: 7, Name: "hk-only"})
	a, b := createUsageMemberTestGroups(t, m)
	for i, name := range []string{"new", "removed", "nogroup", "moved", "case", "later"} {
		if err := m.storeDB.Create(&TrackedUser{UserID: int64(100 + i), Username: name, GroupID: a.ID, AddedAt: int64(i)}).Error; err != nil {
			t.Fatal(err)
		}
	}
	for name, group := range map[string]int64{"removed": a.ID, "nogroup": 0, "moved": b.ID} {
		if _, err := m.addHKUser(t.Context(), name, group, "root"); err != nil {
			t.Fatal(err)
		}
	}
	if code, body := hkUserCall(t, m, http.MethodPost, "users/delete", `{"user_id":2}`); code != 200 || body["ok"] != true {
		t.Fatalf("%d %v", code, body)
	}
	run := func() hkUserSync {
		t.Helper()
		names, _, err := m.readHKNames(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		out, err := m.syncHKUsers(t.Context(), names, "root")
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	want := hkUserSync{Added: []string{"new"}, Company: []string{"nogroup"}, Different: []string{"moved"}, Removed: []string{"removed"}, NotFound: 2}
	if got := run(); !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v", got)
	}
	want = hkUserSync{Added: []string{}, Company: []string{}, Different: []string{"moved"}, Removed: []string{"removed"}, Listed: 2, NotFound: 2}
	if got := run(); !reflect.DeepEqual(got, want) {
		t.Fatalf("second run must change nothing: %+v", got)
	}
	// Registered at Hong Kong afterwards: the next sync finds the user.
	put(siteusage.SiteName{ID: 8, Name: "later"})
	if got := run(); !reflect.DeepEqual(got.Added, []string{"later"}) {
		t.Fatalf("%+v", got)
	}
	if u, err := m.addHKUser(t.Context(), "removed", b.ID, "root"); err != nil || !u.Active || u.GroupID != b.ID {
		t.Fatalf("adding by hand brings a removed user back: %+v %v", u, err)
	}
	var audits int64
	if m.storeDB.Model(&HKTrackedUserAudit{}).Count(&audits); audits != 8 {
		t.Fatalf("audits %d", audits)
	}
}

func TestHKUserSyncReadsTheSourceFirstAndSaysWhenItCannot(t *testing.T) {
	m, _ := hkUserFixture(t)
	if code, body := hkUserCall(t, m, http.MethodPost, "users/sync", ""); code != 400 || body["error"] == "" {
		t.Fatalf("no names yet: %d %v", code, body)
	}
	m, _ = hkUserFixture(t, siteusage.SiteName{ID: 1, Name: "a"})
	if code, body := hkUserCall(t, m, http.MethodPost, "users/sync", ""); code != 200 || body["latest"] != false {
		t.Fatalf("import not running: %d %v", code, body)
	}
	ctx, cancel := context.WithCancel(t.Context())
	m.hkImportNow = make(chan chan error)
	turns, done := 0, make(chan struct{})
	go func() {
		defer close(done)
		hkImportLoop(ctx, time.Hour, m.hkImportNow, func(context.Context) error { turns++; return nil })
	}()
	if code, body := hkUserCall(t, m, http.MethodPost, "users/sync", ""); code != 200 || body["latest"] != true {
		t.Fatalf("%d %v", code, body)
	}
	cancel()
	<-done
	if turns < 1 || turns > 2 {
		t.Fatalf("turns %d", turns)
	}
}

func TestHKUserChangesNeedTheRootRole(t *testing.T) {
	m, _ := hkUserFixture(t, siteusage.SiteName{ID: 1, Name: "a"})
	gin.SetMode(gin.TestMode)
	r := gin.New()
	t.Setenv("MONITOR_HK_USAGE_DB", m.hkUsageDB)
	m.registerHKUsageRoutes(r, r.Group("/"))
	for _, path := range []string{"users", "users/delete", "users/group", "users/note", "users/sync"} {
		req := httptest.NewRequest(http.MethodPost, "/usage/sites/hk/"+path, strings.NewReader(`{"input":"a","user_id":1}`))
		req.Header.Set("Accept", "application/json")
		w := httptest.NewRecorder()
		if r.ServeHTTP(w, req); w.Code != http.StatusUnauthorized {
			t.Fatalf("%s: %d", path, w.Code)
		}
	}
}

// Main-site renames reach the local directory, not the watch list, and a
// deleted Hong Kong account keeps its name beside the one registered later.
func TestHKUserSyncUsesCurrentNamesAndTheNewestAccount(t *testing.T) {
	m, _ := hkUserFixture(t, siteusage.SiteName{ID: 2, Name: "renamed"}, siteusage.SiteName{ID: 3, Name: "again"}, siteusage.SiteName{ID: 9, Name: "again"})
	for _, u := range []TrackedUser{{UserID: 101, Username: "before"}, {UserID: 102, Username: "again"}} {
		if err := m.storeDB.Create(&u).Error; err != nil {
			t.Fatal(err)
		}
	}
	for _, u := range []UserDirectoryEntry{{UserID: 101, Username: "renamed", SyncedAt: 2}, {UserID: 50, Username: "again", SyncedAt: 2}, {UserID: 60, Username: "again", SyncedAt: 1}} {
		if err := m.storeDB.Create(&u).Error; err != nil {
			t.Fatal(err)
		}
	}
	names, _, err := m.readHKNames(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for range 20 { // map order must not decide
		if id, _, err := resolveHKUser(names, "again"); err != nil || id != 9 {
			t.Fatalf("resolved %d %v", id, err)
		}
	}
	out, err := m.syncHKUsers(t.Context(), names, "root")
	if err != nil || !reflect.DeepEqual(out.Added, []string{"renamed", "again"}) {
		t.Fatalf("%+v %v", out, err)
	}
	var ids []int64
	if m.storeDB.Model(&HKTrackedUser{}).Order("user_id").Pluck("user_id", &ids); !reflect.DeepEqual(ids, []int64{2, 9}) {
		t.Fatalf("listed %v", ids)
	}
	same, _, err := m.mainUsersByName(t.Context(), []HKTrackedUser{{Username: "again"}})
	if err != nil || same["again"] != 50 {
		t.Fatalf("the entry seen last at the main site wins: %v %v", same, err)
	}
}

func TestCompanyWithOnlyHKMembersIsNotReportedEmpty(t *testing.T) {
	m, _ := hkUserFixture(t, siteusage.SiteName{ID: 1, Name: "a"})
	a, b := createUsageMemberTestGroups(t, m)
	if _, err := m.addHKUser(t.Context(), "a", a.ID, "root"); err != nil {
		t.Fatal(err)
	}
	ids, err := m.companiesWithoutMembers([]CustomerGroup{a, b})
	if err != nil || !reflect.DeepEqual(ids, []int64{b.ID}) {
		t.Fatalf("%v %v", ids, err)
	}
}

func TestHKNameFailureIsReportedWithoutSlowingUsage(t *testing.T) {
	db, store, err := openHKUsageWriter(t.Context(), filepath.Join(t.TempDir(), "hk.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	bucket := &hkFakeBucket{objects: map[string][]byte{"site-usage/v1/site=aliyun-hk/names/at=0000000001-x.json": []byte("{}")}}
	reader, _ := siteusage.NewArchiveReader(bucket, "example-bucket")
	if err := hkImportTurn(t.Context(), reader, store); !errors.Is(err, errHKNamesOnly) {
		t.Fatalf("a manual request must hear about it: %v", err)
	}
	st, err := store.ReadSync(t.Context(), siteusage.HongKongSite)
	if err != nil || st.LastError != "" || st.LastSuccessAt == 0 {
		t.Fatalf("usage itself was imported: %+v %v", st, err)
	}
	// Backing off would need 14 s for these turns.
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	turns := 0
	hkImportLoop(ctx, time.Second, nil, func(context.Context) error {
		if turns++; turns == 4 {
			cancel()
		}
		return errHKNamesOnly
	})
	if turns != 4 {
		t.Fatalf("turns %d", turns)
	}
}

func TestHKStatusSaysWhenOnlyNamesStopped(t *testing.T) {
	m, _ := hkUserFixture(t, siteusage.SiteName{ID: 1, Name: "a"})
	gin.SetMode(gin.TestMode)
	for _, x := range []struct {
		age   time.Duration
		level string
	}{{0, "ok"}, {3 * time.Hour, "warn"}} {
		age, level := x.age, x.level
		db, store, err := openHKUsageWriter(t.Context(), m.hkUsageDB)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now().Add(age)
		bucket := &hkFakeBucket{objects: map[string][]byte{}} // the hourly channel list still arrives
		sink, _ := siteusage.NewS3Archive(bucket, "example-bucket")
		reader, _ := siteusage.NewArchiveReader(bucket, "example-bucket")
		err = errors.Join(sink.PutChannels(t.Context(), siteusage.ChannelSnapshot{SchemaVersion: 1, Kind: siteusage.ChannelsKind,
			Site: siteusage.HongKongSite, CapturedAt: now.Unix() - 60, Channels: []siteusage.SiteChannel{{ID: 1, Name: "c", Status: 1, Host: "api.example.com"}}}),
			hkImportTurn(t.Context(), reader, store),
			store.RecordSync(t.Context(), siteusage.HongKongSite, now.Unix(), siteusage.SyncReport{}, nil))
		_ = db.Close()
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, "/", nil)
		serveHKUsageStatus(c, m.hkUsageDB, now)
		var got hkSync
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Level != level {
			t.Fatalf("%s: %d %+v %v", age, w.Code, got, err)
		}
	}
}

func TestHKUserCanTakeTheCompanyOfItsNamesake(t *testing.T) {
	m, _ := hkUserFixture(t, siteusage.SiteName{ID: 1, Name: "both"}, siteusage.SiteName{ID: 2, Name: "hk-only"})
	a, _ := createUsageMemberTestGroups(t, m)
	if err := m.storeDB.Create(&TrackedUser{UserID: 100, Username: "both", GroupID: a.ID}).Error; err != nil {
		t.Fatal(err)
	}
	for id, want := range map[int64]int64{1: a.ID, 2: 0} {
		code, body := hkUserCall(t, m, http.MethodPost, "users", fmt.Sprintf(`{"input":"%d","same_company":true}`, id))
		u, _ := body["user"].(map[string]any)
		if code != 200 || u["group_id"] != float64(want) {
			t.Fatalf("user %d: %d %v", id, code, body)
		}
	}
}
