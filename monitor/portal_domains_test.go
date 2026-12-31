package monitor

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

type portalHKEvent struct {
	id, user, token, quota int64
	kind, model            string
}

// portalHKFixture has company 1 with Hong Kong users 7 and 8, and company 2
// with user 9. Record 5 is excluded.
func portalHKFixture(t *testing.T) (*Monitor, *gin.Engine, func(gid int64) *http.Cookie) {
	t.Helper()
	m, _, portal := newPortalTestMonitor(t)
	m.hkUsageDB = filepath.Join(t.TempDir(), "hk.db")
	db, store, err := openHKUsageWriter(t.Context(), m.hkUsageDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	bucket := &hkFakeBucket{objects: map[string][]byte{}}
	now := time.Now().Unix()
	var items []siteusage.Envelope
	for _, e := range []portalHKEvent{{1, 7, 3, 500000, "consume", "m-a"}, {2, 7, 4, 1000000, "consume", "m-b"}, {3, 8, 5, 250000, "consume", "m-a"},
		{4, 7, 3, 100000, "refund", "m-a"}, {5, 7, 3, 9000000, "consume", "m-a"}, {6, 9, 6, 7000000, "consume", "m-secret"}} {
		body, _ := json.Marshal(map[string]any{"schema_version": 1, "record_kind": "usage", "site_id": siteusage.HongKongSite, "source_log_id": e.id,
			"created_at": now, "event_type": e.kind, "user_id": e.user, "token_id": e.token, "channel_id": 4, "channel_name": "internal-channel",
			"group": "g", "model": e.model, "request_id": fmt.Sprintf("req-%d", e.id), "quota": e.quota, "prompt_tokens": 8, "completion_tokens": 2,
			"cache_read_tokens": 6, "cache_write_tokens": nil})
		items = append(items, siteusage.Envelope{Kind: "usage", Body: body})
	}
	batch, err := siteusage.Prepare(siteusage.Binding{Site: siteusage.HongKongSite, Project: "example-hk-project", Logstore: "hk-usage"}, "a", "b", items)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := siteusage.Receive(t.Context(), bucket, hkNoCursor{}, 0, batch); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Exclude(t.Context(), siteusage.Key{Site: siteusage.HongKongSite, SourceLogID: 5}, "test", 1); err != nil {
		t.Fatal(err)
	}
	sink, _ := siteusage.NewS3Archive(bucket, "example-bucket")
	if err := sink.PutNames(t.Context(), siteusage.NameSnapshot{SchemaVersion: 1, Kind: siteusage.NamesKind, Site: siteusage.HongKongSite, CapturedAt: now,
		Users:  []siteusage.SiteName{{ID: 7, Name: "alice"}, {ID: 8, Name: "bob"}, {ID: 9, Name: "stranger"}},
		Tokens: []siteusage.SiteName{{ID: 3, Name: "key-a"}, {ID: 6, Name: "secret-key"}}}); err != nil {
		t.Fatal(err)
	}
	reader, _ := siteusage.NewArchiveReader(bucket, "example-bucket")
	if err := hkImportTurn(t.Context(), reader, store); err != nil {
		t.Fatal(err)
	}
	for i, ids := range [][]int64{{7, 8}, {9}, {}} {
		g := CustomerGroup{Name: fmt.Sprintf("company-%d", i+1), Stage: "active", PortalEmail: fmt.Sprintf("c%d@example.com", i+1)}
		if err := m.storeDB.Create(&g).Error; err != nil {
			t.Fatal(err)
		}
		for _, id := range ids {
			if err := m.storeDB.Create(&HKTrackedUser{UserID: id, Username: "old", GroupID: g.ID, Active: true}).Error; err != nil {
				t.Fatal(err)
			}
		}
	}
	return m, portal, func(gid int64) *http.Cookie {
		return &http.Cookie{Name: portalSessionCookie, Value: m.signPortalSession(gid, 0, time.Now().Unix())}
	}
}

func portalHKGet(t *testing.T, r *gin.Engine, ck *http.Cookie, path string) (int, map[string]any, string) {
	t.Helper()
	w := portalDo(r, http.MethodGet, path, "", ck)
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out, w.Body.String()
}

const hkq = "domain=" + portalHKDomain

func TestPortalDomainShowsOnlyTheCompanysOwnHKUsage(t *testing.T) {
	_, r, login := portalHKFixture(t)
	code, body, raw := portalHKGet(t, r, login(1), "/api/overview?"+hkq)
	if code != 200 {
		t.Fatalf("overview %d %s", code, raw)
	}
	data := body["data"].(map[string]any)
	users := data["users"].([]any)
	first := users[0].(map[string]any)
	// 1.5M consumed; the refund and the excluded record are not consumption.
	if len(users) != 2 || first["username"] != "alice" || first["total_usd"] != 3.0 || users[1].(map[string]any)["total_usd"] != 0.5 {
		t.Fatalf("users %v", users)
	}
	if first["balance_usd"] != nil || first["total_used_usd"] != nil {
		t.Fatalf("uncollected balance must stay unknown: %v", first)
	}
	_, b, _ := portalHKGet(t, r, login(1), "/api/breakdown?"+hkq)
	if g := b["data"].(map[string]any)["by_group"].([]any); g[0].(map[string]any)["cost_usd"] != 3.5 {
		t.Fatalf("breakdown %v", g)
	}
	for _, path := range []string{"/api/overview?" + hkq, "/api/breakdown?" + hkq, "/api/user?uid=7&" + hkq, "/api/logs?" + hkq} {
		code, _, raw := portalHKGet(t, r, login(1), path)
		for _, leak := range []string{"stranger", "secret", "internal-channel", "香港", "主站", "aliyun"} {
			if code != 200 || strings.Contains(raw, leak) {
				t.Fatalf("%s: %d leaks %q: %s", path, code, leak, raw)
			}
		}
	}
	for _, path := range []string{"/api/user?uid=9&" + hkq, "/api/logs?member=9&" + hkq, "/api/logs/export/prepare?member=9&" + hkq, "/api/overview?domain=other.example"} {
		if code, _, raw := portalHKGet(t, r, login(1), path); code != http.StatusNotFound {
			t.Fatalf("%s: %d %s", path, code, raw)
		}
	}
	if _, _, raw := portalHKGet(t, r, login(1), "/api/user?uid=7&token_id=6&"+hkq); strings.Contains(raw, "secret") {
		t.Fatalf("another customer's token name leaked: %s", raw)
	}
	if _, body, raw := portalHKGet(t, r, login(3), "/api/logs?"+hkq); len(body["rows"].([]any)) != 0 {
		t.Fatalf("a company without members must see nothing: %s", raw)
	}
	if w := portalDo(r, http.MethodGet, "/api/overview?"+hkq, ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous %d", w.Code)
	}
}

func TestPortalDomainLogsAndExportAgree(t *testing.T) {
	m, r, login := portalHKFixture(t)
	_, body, raw := portalHKGet(t, r, login(1), "/api/logs?"+hkq)
	rows := body["rows"].([]any)
	if len(rows) != 4 {
		t.Fatalf("rows %s", raw)
	}
	for _, x := range rows {
		if row := x.(map[string]any); row["use_time"] != nil || row["is_stream"] != nil {
			t.Fatalf("uncollected timing must stay unknown: %v", row)
		}
	}
	for q, want := range map[string]int{"type=2": 3, "type=6": 1, "type=5": 0, "member=8": 1, "model=m-b": 1, "token=KEY-A": 2, "token=" + url.QueryEscape("令牌 #4"): 1, "token=secret-key": 0, "request_id=req-6": 0} {
		if _, body, raw := portalHKGet(t, r, login(1), "/api/logs?"+hkq+"&"+q); len(body["rows"].([]any)) != want {
			t.Fatalf("%s: want %d: %s", q, want, raw)
		}
	}
	_, p, raw := portalHKGet(t, r, login(1), "/api/logs/export/prepare?"+hkq)
	ticket, _ := p["ticket"].(string)
	if ticket == "" || p["total"] != 4.0 {
		t.Fatalf("prepare %s", raw)
	}
	q := "ticket=" + url.QueryEscape(ticket)
	if code, _, raw := portalHKGet(t, r, login(2), "/api/logs/export/v1?"+hkq+"&"+q); code != http.StatusBadRequest {
		t.Fatalf("another company used the ticket: %d %s", code, raw)
	}
	if code, _, raw := portalHKGet(t, r, login(1), "/api/logs/export/v1?"+q); code == http.StatusOK && !strings.Contains(raw, "error") {
		t.Fatalf("ticket crossed domains: %s", raw)
	}
	t.Setenv("TMPDIR", t.TempDir())
	w := portalDo(r, http.MethodGet, "/api/logs/export/v1?"+hkq+"&"+q, "", login(1))
	recs, err := csv.NewReader(strings.NewReader(strings.TrimPrefix(w.Body.String(), "\xEF\xBB\xBF"))).ReadAll()
	if w.Code != 200 || err != nil || len(recs) != 5 || recs[1][6] != "" || !strings.Contains(w.Header().Get("Content-Disposition"), portalHKDomain) {
		t.Fatalf("export %d %v %v %v", w.Code, err, recs, w.Header())
	}
	if err := m.storeDB.Model(&HKTrackedUser{}).Where("user_id = ?", 8).Update("active", false).Error; err != nil {
		t.Fatal(err)
	}
	if code, _, _ := portalHKGet(t, r, login(1), "/api/logs/export/v1?"+hkq+"&"+q); code != http.StatusConflict {
		t.Fatalf("a removed member's records were still served: %d", code)
	}
}

func TestPortalDomainsAppearOnlyWithUsage(t *testing.T) {
	m, r, login := portalHKFixture(t)
	page := func(gid int64) string { return portalDo(r, http.MethodGet, "/", "", login(gid)).Body.String() }
	if p := page(3); p != m.portalPageHTML(false, false, false, true) {
		t.Fatal("the page of a main-site customer changed")
	}
	if p := page(1); !strings.Contains(p, `DOMAINS=[{"name":"apibridge.link"`) || strings.Contains(p, "主站") || strings.Contains(p, "香港") {
		t.Fatal("a customer with only Hong Kong usage must get that domain alone")
	}
	m.hkUsageDB = ""
	if p := page(1); p != m.portalPageHTML(false, false, false, true) {
		t.Fatal("the page changed although Hong Kong import is off")
	}
	if code, _, _ := portalHKGet(t, r, login(1), "/api/overview?"+hkq); code != http.StatusNotFound {
		t.Fatalf("domain served while off: %d", code)
	}
}

func TestReadMembersRefusesAnEmptyList(t *testing.T) {
	m, _, _ := portalHKFixture(t)
	db, s, err := openHKUsageReader(t.Context(), m.hkUsageDB)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := s.ReadMembers(t.Context(), siteusage.HongKongSite, siteusage.MemberQuery{Start: 1, End: 1 << 40}, 0); err == nil {
		t.Fatal("an empty member list must not read everything")
	}
}

func TestPortalDomainExportReadsEveryPage(t *testing.T) {
	m, r, login := portalHKFixture(t)
	db, store, err := openHKUsageWriter(t.Context(), m.hkUsageDB)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	bucket := &hkFakeBucket{objects: map[string][]byte{}}
	ids := make([]int64, 250)
	for i := range ids {
		ids[i] = int64(100 + i)
	}
	hkReceive(t, bucket, "b", "c", time.Now().Unix(), ids...)
	reader, _ := siteusage.NewArchiveReader(bucket, "example-bucket")
	if err := hkImportTurn(t.Context(), reader, store); err != nil {
		t.Fatal(err)
	}
	_, p, _ := portalHKGet(t, r, login(1), "/api/logs/export/prepare?"+hkq)
	t.Setenv("TMPDIR", t.TempDir())
	w := portalDo(r, http.MethodGet, "/api/logs/export/v1?"+hkq+"&ticket="+url.QueryEscape(p["ticket"].(string)), "", login(1))
	recs, err := csv.NewReader(strings.NewReader(strings.TrimPrefix(w.Body.String(), "\xEF\xBB\xBF"))).ReadAll()
	if err != nil || p["total"] != 254.0 || len(recs) != 255 {
		t.Fatalf("rows %d total %v %v", len(recs), p["total"], err)
	}
}

// portalHKDetails adds balances and log details through the real import.
func portalHKDetails(t *testing.T, m *Monitor) {
	t.Helper()
	db, store, err := openHKUsageWriter(t.Context(), m.hkUsageDB)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	bucket := &hkFakeBucket{objects: map[string][]byte{}}
	sink, _ := siteusage.NewS3Archive(bucket, "example-bucket")
	now, sec, yes := time.Now().Unix(), int64(12), true
	if err := sink.PutAccounts(t.Context(), siteusage.AccountSnapshot{SchemaVersion: 1, Kind: siteusage.AccountsKind, Site: siteusage.HongKongSite, CapturedAt: now,
		Users: []siteusage.SiteAccount{{ID: 7, Quota: 5000000, UsedQuota: 2000000}, {ID: 9, Quota: 777500000, UsedQuota: 1}},
		Tokens: []siteusage.SiteToken{{ID: 3, UserID: 7, Group: "g", UsedQuota: 600000}, {ID: 4, UserID: 7, Deleted: true, UsedQuota: 1000000},
			{ID: 6, UserID: 9}, {ID: 10, UserID: 7}, {ID: 11, UserID: 7, Deleted: true}}}); err != nil {
		t.Fatal(err)
	}
	op := `{"op":{"action":"user.quota_override","params":{"from":0,"to":5000000,"target_user_id":7}}}`
	if err := sink.PutDetails(t.Context(), siteusage.DetailSnapshot{SchemaVersion: 1, Kind: siteusage.DetailsKind, Site: siteusage.HongKongSite, CapturedAt: now, Logs: []siteusage.LogDetail{
		{ID: 1, CreatedAt: now, Type: 2, UserID: 7, TokenID: 3, Quota: 500000, UseTime: &sec, IsStream: &yes, Other: `{"frt":1500,"model_ratio":1,"group_ratio":2,"completion_ratio":3}`},
		{ID: 20, CreatedAt: now, Type: 1, UserID: 7, Content: "Overrode user quota from 0 to 5000000", Other: op},
		{ID: 21, CreatedAt: now, Type: 4, UserID: 7, Content: "Something new in English"},
		{ID: 22, CreatedAt: now, Type: 5, UserID: 7, TokenID: 3, Model: "m-a", Content: "upstream busy", UseTime: &sec, IsStream: &yes},
		{ID: 23, CreatedAt: now, Type: 1, UserID: 9, Content: "stranger", Other: op}}}); err != nil {
		t.Fatal(err)
	}
	reader, _ := siteusage.NewArchiveReader(bucket, "example-bucket")
	if err := hkImportTurn(t.Context(), reader, store); err != nil {
		t.Fatal(err)
	}
}

func TestPortalDomainShowsBalancesTopUpsAndTiming(t *testing.T) {
	m, r, login := portalHKFixture(t)
	portalHKDetails(t, m)
	_, body, raw := portalHKGet(t, r, login(1), "/api/overview?"+hkq)
	users := body["data"].(map[string]any)["users"].([]any)
	a, b := users[0].(map[string]any), users[1].(map[string]any)
	if a["balance_usd"] != 10.0 || a["total_used_usd"] != 4.0 || b["balance_usd"] != nil || strings.Contains(raw, "777500000") {
		t.Fatalf("balances %s", raw)
	}
	_, body, raw = portalHKGet(t, r, login(1), "/api/user?uid=7&"+hkq)
	data := body["data"].(map[string]any)
	var ids []float64
	for _, x := range data["by_token"].([]any) {
		ids = append(ids, x.(map[string]any)["token_id"].(float64))
	}
	// Used, then live without usage, then deleted but used; 11 is deleted and unused.
	if data["balance_usd"] != 10.0 || fmt.Sprint(ids) != "[3 10 4]" || data["by_token"].([]any)[0].(map[string]any)["total_cost_usd"] != 1.2 {
		t.Fatalf("detail %v %s", ids, raw)
	}
	if _, _, raw := portalHKGet(t, r, login(1), "/api/user?uid=7&token_id=6&"+hkq); strings.Contains(raw, `"token":`) {
		t.Fatalf("another customer's token: %s", raw)
	}
	_, body, raw = portalHKGet(t, r, login(1), "/api/logs?"+hkq)
	rows := map[float64]map[string]any{}
	for _, x := range body["rows"].([]any) {
		rows[x.(map[string]any)["id"].(float64)] = x.(map[string]any)
	}
	if len(rows) != 7 || rows[1]["use_time"] != 12.0 || rows[1]["first_byte_ms"] != 1500.0 || rows[1]["cost_usd"] != 1.0 || rows[2]["use_time"] != nil ||
		rows[20]["detail"] != "覆盖用户额度，从 $0 改为 $10" || rows[21]["detail"] != "" || rows[22]["detail"] != "upstream busy" {
		t.Fatalf("logs %s", raw)
	}
	for _, leak := range []string{"stranger", "Overrode", "English", "5000000"} {
		if strings.Contains(raw, leak) {
			t.Fatalf("leaks %q: %s", leak, raw)
		}
	}
	for q, want := range map[string]int{"type=1": 1, "type=4": 1, "type=5": 1, "type=3": 0, "type=2": 3} {
		_, body, _ := portalHKGet(t, r, login(1), "/api/logs?"+hkq+"&"+q)
		_, p, raw := portalHKGet(t, r, login(1), "/api/logs/export/prepare?"+hkq+"&"+q)
		if len(body["rows"].([]any)) != want || (p["total"] != float64(want) && p["error"] == nil) {
			t.Fatalf("%s: %v %s", q, body["rows"], raw)
		}
	}
}

func TestPortalHKTextIsChinese(t *testing.T) {
	for _, x := range []struct {
		kind                 int
		content, other, want string
	}{
		{1, "x", `{"content_parts":[{"key":"Online top-up succeeded, amount added: {{quota}}, payment amount: {{amount}}","params":{"quota":"＄10.500000","amount":"73.500000"}}]}`, "在线充值成功，充值额度: $10.5，支付金额: 73.500000"},
		{1, "x", `{"op":{"action":"user.quota_add","params":{"quota":250000}}}`, "增加用户额度 $0.5"},
		{1, "x", `{"op":{"action":"user.quota_add","params":{}}}`, ""},
		{4, "x", `{"content_parts":[{"key":"Brand new {{a}}","params":{"a":1}}]}`, ""},
		{2, "raw", `{"content_parts":[{"key":"Model {{model}}","params":{"model":"{{model}}"}},{"key":"Upstream returned no usage"}]}`, "模型 {{model}}，上游无计费信息"},
		{5, "raw", ``, "raw"}, {2, "raw", `{"frt":1}`, "raw"},
	} {
		if got := portalHKText(siteusage.MemberLog{Type: x.kind, Content: x.content, Other: x.other}); got != x.want {
			t.Errorf("%s: %q", x.other, got)
		}
	}
}

func TestPortalHKLogExplainsOnlyMatchingCharges(t *testing.T) {
	log := siteusage.MemberLog{Type: 2, Known: true, Other: `{"model_ratio":1,"group_ratio":2,"completion_ratio":3,"model_price":-1,"billing_source":"wallet"}`}
	log.PromptTokens, log.CompletionTokens = 10, 5
	for quota, matched := range map[int64]bool{50: true, 51: false} {
		log.Quota = quota
		d := portalHKLog(log, nil, nil).UsageDetails
		if d == nil || d.Notice != "" || (d.Billing != nil) != matched || (matched && d.Billing.State != "matched") {
			t.Fatalf("quota %d: %+v", quota, d)
		}
	}
}

func TestPortalDomainNewTokenIsNotDeleted(t *testing.T) {
	d := portalHKData{accountsAt: 1, accounts: map[int64]siteusage.SiteAccount{7: {ID: 7}},
		tokenAccounts: map[int64]siteusage.SiteToken{4: {ID: 4, UserID: 7, Deleted: true}}}
	if x := d.token(99); x.Deleted || x.TotalCostUSD != nil {
		t.Fatalf("a token newer than the list: %+v", x)
	}
	if !d.token(4).Deleted {
		t.Fatal("deleted token")
	}
}
