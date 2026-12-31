package monitor

import (
	"encoding/csv"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestPortalCombinedExportAndLogPositions(t *testing.T) {
	m, r, login := portalHKFixture(t)
	db, _ := newCountingFakeProdDB(t)
	m.prodDB = db
	// User 7 exists on both domains; user 9 belongs to another company.
	for _, u := range []TrackedUser{{UserID: 7, GroupID: 1, Username: "alice"}, {UserID: 9, GroupID: 2, Username: "stranger"}} {
		if err := m.storeDB.Create(&u).Error; err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().Unix()
	for i, uid := range []int{7, 7, 9} {
		if _, err := db.Exec("INSERT INTO logs(id,user_id,created_at,type,model_name,prompt_tokens,completion_tokens,use_time,quota,is_stream) VALUES(?,?,?,2,'main-model',10,5,1,5000,0)",
			i+1, uid, now-int64(i*2)+1); err != nil {
			t.Fatal(err)
		}
	}
	day := time.Unix(now, 0).In(usageCST).Format("2006-01-02")
	scope := "from=" + day + "&to=" + day
	for q, want := range map[string]int{"": 2, "&domain=apibridge.link": 4} {
		_, body, raw := portalHKGet(t, r, login(1), "/api/logs?"+scope+q)
		if _, given := body["row_cursors"]; given {
			t.Fatalf("positions were sent unasked: %s", raw)
		}
		_, body, raw = portalHKGet(t, r, login(1), "/api/logs?row_cursors=1&"+scope+q)
		cursors, _ := body["row_cursors"].([]any)
		if len(cursors) != want || cursors[want-1] != body["next_cursor"] {
			t.Fatalf("%q positions: %s", q, raw)
		}
		_, body, raw = portalHKGet(t, r, login(1), "/api/logs?"+scope+q+"&cursor="+url.QueryEscape(cursors[0].(string)))
		if n := len(body["rows"].([]any)); n != want-1 {
			t.Fatalf("%q resumed with %d rows: %s", q, n, raw)
		}
	}
	prepare := func(q string) (string, float64) {
		t.Helper()
		m.exportLim = &exportLimiter{last: map[int64]int64{}}
		code, p, raw := portalHKGet(t, r, login(1), "/api/logs/export/prepare?domain=all&"+scope+q)
		ticket, _ := p["ticket"].(string)
		if code != http.StatusOK || ticket == "" {
			t.Fatalf("prepare%s %d %s", q, code, raw)
		}
		return "ticket=" + url.QueryEscape(ticket), p["total"].(float64)
	}
	t.Setenv("TMPDIR", t.TempDir())
	for q, want := range map[string][2]int{"": {2, 4}, "&member=7&member_hk=7": {2, 3}, "&member=7": {2, 0}, "&member_hk=8": {0, 1}, "&type=6": {0, 1}} {
		ticket, total := prepare(q)
		w := portalDo(r, http.MethodGet, "/api/logs/export/v1?domain=all&"+ticket, "", login(1))
		recs, err := csv.NewReader(strings.NewReader(strings.TrimPrefix(w.Body.String(), "\xEF\xBB\xBF"))).ReadAll()
		if err != nil || w.Code != http.StatusOK || recs[0][2] != "域名" || len(recs[0]) != len(portalCSVHeader())+1 {
			t.Fatalf("%q: %d %v %s", q, w.Code, err, w.Body.String())
		}
		got := [2]int{}
		for i, rec := range recs[1:] {
			got[slices.Index([]string{portalMainDomain, portalHKDomain}, rec[2])]++
			if i > 0 && rec[0] > recs[i][0] {
				t.Fatalf("%q is not newest first: %v", q, recs)
			}
		}
		if got != want || int(total) != want[0]+want[1] || strings.Contains(w.Body.String(), "stranger") {
			t.Fatalf("%q: %v total %v want %v", q, got, total, want)
		}
	}
	for _, q := range []string{"&member=9", "&member_hk=9", "&member=8"} { // not this company's accounts there
		if code, _, raw := portalHKGet(t, r, login(1), "/api/logs/export/prepare?domain=all&"+scope+q); code == http.StatusOK {
			t.Fatalf("%s was accepted: %s", q, raw)
		}
	}
	ticket, _ := prepare("")
	for _, path := range []string{"", "domain=apibridge.link&"} {
		if code, _, raw := portalHKGet(t, r, login(1), "/api/logs/export/v1?"+path+ticket); code != http.StatusBadRequest {
			t.Fatalf("a combined ticket opened %q: %d %s", path, code, raw)
		}
	}
	if code, _, raw := portalHKGet(t, r, login(2), "/api/logs/export/v1?domain=all&"+ticket); code != http.StatusBadRequest {
		t.Fatalf("another company used the ticket: %d %s", code, raw)
	}
	if code, _, _ := portalHKGet(t, r, login(1), "/api/overview?domain=all"); code != http.StatusNotFound {
		t.Fatalf("overview has no combined form: %d", code)
	}
	for _, table := range []any{&HKTrackedUser{}, &TrackedUser{}} { // each side is checked again on download
		if err := m.storeDB.Create(map[bool]any{true: &HKTrackedUser{UserID: 70, GroupID: 1, Active: true}, false: &TrackedUser{UserID: 70, GroupID: 1}}[fmt.Sprintf("%T", table) == "*monitor.HKTrackedUser"]).Error; err != nil {
			t.Fatal(err)
		}
		if code, _, raw := portalHKGet(t, r, login(1), "/api/logs/export/v1?domain=all&"+ticket); code != http.StatusConflict {
			t.Fatalf("a changed member list was served: %d %s", code, raw)
		}
		if err := m.storeDB.Where("user_id = ?", 70).Delete(table).Error; err != nil {
			t.Fatal(err)
		}
	}
}
