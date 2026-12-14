package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// The worked example in Tencent Cloud's signature v3 document. Its masked
// secrets are literal asterisks and reproduce the published signature.
func TestTencentSignatureMatchesOfficialExample(t *testing.T) {
	mask := strings.Repeat("*", 32)
	payload := []byte(`{"Limit": 1, "Filters": [{"Values": ["\u672a\u547d\u540d"], "Name": "instance-name"}]}`)
	got := tencentAuthorization(tencentCredential{SecretID: "AKID" + mask, SecretKey: mask}, "cvm", "cvm.tencentcloudapi.com", "DescribeInstances", payload, time.Unix(1551113065, 0))
	want := "TC3-HMAC-SHA256 Credential=AKID" + mask + "/2019-02-25/cvm/tc3_request, SignedHeaders=content-type;host;x-tc-action, Signature=10b1a37a7301a02ca19a647ad722d5e43b4b3cff309d421d85b46093f6ab6c4f"
	if got != want {
		t.Fatalf("authorization mismatch\n got %s\nwant %s", got, want)
	}
}

var tencentFixtureCred = tencentCredential{SecretID: "AKIDfixture", SecretKey: "SKfixture"}

type tencentFixture struct {
	t       *testing.T
	ids     []string
	total   int
	raw     string // full response override
	status  int
	offsets []int
}

func (f *tencentFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.Header.Get("X-TC-Version") != tencentBillingVersion || r.Header.Get("X-TC-Timestamp") != "1796000000" ||
		!strings.HasPrefix(r.Header.Get("Authorization"), "TC3-HMAC-SHA256 Credential="+tencentFixtureCred.SecretID+"/") {
		f.t.Errorf("unsigned or malformed request: %v", r.Header)
	}
	if f.status != 0 {
		w.WriteHeader(f.status)
	}
	if f.raw != "" {
		_, _ = w.Write([]byte(f.raw))
		return
	}
	var in struct {
		Month, BusinessCode          string
		Offset, Limit, NeedRecordNum int
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Month != "2026-11" || in.BusinessCode != "p_fixture" || in.Limit != 300 || in.NeedRecordNum != 1 {
		f.t.Errorf("unexpected bill request %+v: %v", in, err)
	}
	f.offsets = append(f.offsets, in.Offset)
	rows := []map[string]any{}
	for i := in.Offset; i < min(in.Offset+in.Limit, len(f.ids)); i++ {
		rows = append(rows, map[string]any{"Id": f.ids[i], "ComponentSet": []map[string]string{{"RealCost": "0.00123456"}}})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"Response": map[string]any{"DetailSet": rows, "Total": f.total, "RequestId": "r"}})
}

func (f *tencentFixture) start(t *testing.T) *http.Client {
	server := httptest.NewServer(f)
	oldEndpoint, oldNow := tencentBillingEndpoint, tencentNow
	tencentBillingEndpoint, tencentNow = server.URL+"/", func() time.Time { return time.Unix(1796000000, 0) }
	t.Cleanup(func() { tencentBillingEndpoint, tencentNow = oldEndpoint, oldNow; server.Close() })
	return server.Client()
}

func tencentFixtureIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprint("row-", i)
	}
	return ids
}

func TestTencentBillMonthPaging(t *testing.T) {
	repeated := tencentFixtureIDs(301)
	repeated[300] = repeated[299]
	noID := tencentFixtureIDs(2)
	noID[1] = ""
	for _, tc := range []struct {
		name    string
		ids     []string
		total   int
		offsets string
		wantErr string
	}{
		{"empty month", nil, 0, "[0]", ""},
		{"exact page", tencentFixtureIDs(300), 300, "[0 300]", ""},
		// Total is cached by Tencent: rows beyond it must not be dropped.
		{"stale low total", tencentFixtureIDs(650), 300, "[0 300 600 650]", ""},
		{"rows missing", tencentFixtureIDs(299), 310, "[0 299]", "提前结束"},
		{"row repeated across pages", repeated, 301, "[0 300]", "重复"},
		{"row without id", noID, 2, "[0]", "缺少记录 ID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &tencentFixture{t: t, ids: tc.ids, total: tc.total}
			items, err := fetchTencentBillMonth(context.Background(), f.start(t), tencentFixtureCred, "2026-11", "p_fixture", nil)
			if got := fmt.Sprint(f.offsets); got != tc.offsets {
				t.Errorf("offsets = %s, want %s", got, tc.offsets)
			}
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || items != nil {
					t.Fatalf("items=%d err=%v, want %q", len(items), err, tc.wantErr)
				}
				return
			}
			if err != nil || len(items) != len(tc.ids) {
				t.Fatalf("items=%d err=%v", len(items), err)
			}
			if len(items) > 0 && items[0].Components[0].RealCost != "0.00123456" {
				t.Fatalf("amount changed: %+v", items[0])
			}
		})
	}
	if _, err := fetchTencentBillMonth(context.Background(), http.DefaultClient, tencentFixtureCred, "2026-13", "", nil); err == nil {
		t.Fatal("invalid month accepted")
	}
}

func TestTencentBalanceIsFen(t *testing.T) {
	for raw, want := range map[string]float64{"123456": 1234.56, "-50.0": -0.5, "0": 0} {
		f := &tencentFixture{t: t, raw: `{"Response":{"Uin":100001,"Balance":1,"RealBalance":` + raw + `}}`}
		got, uin, err := readTencentBalance(context.Background(), f.start(t), tencentFixtureCred)
		if err != nil || uin != 100001 || got.BalanceUSD != want || got.BalanceRaw != want || got.BalanceUnit != 1 {
			t.Fatalf("RealBalance %s: %+v uin=%d err=%v", raw, got, uin, err)
		}
	}
	f := &tencentFixture{t: t, raw: `{"Response":{"Uin":100001}}`}
	if _, _, err := readTencentBalance(context.Background(), f.start(t), tencentFixtureCred); err == nil {
		t.Fatal("missing balance accepted as zero")
	}
}

func TestTencentErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		code       string
		status     int
		auth       bool
		httpStatus int
	}{
		{"AuthFailure.SecretIdNotFound", 200, true, 0},
		{"UnauthorizedOperation.CamNoAuth", 200, true, 0},
		{"AuthFailure.SignatureExpire", 200, false, 0},
		{"RequestLimitExceeded.UinLimitExceeded", 200, false, 429},
		{"InternalError.GatewayError", 200, false, 503},
		{"InvalidParameter", 200, false, 0},
		{"", 502, false, 502},
		{"", 401, true, 401},
	} {
		f := &tencentFixture{t: t, status: tc.status, raw: "not json"}
		if tc.code != "" {
			f.raw = `{"Response":{"Error":{"Code":"` + tc.code + `","Message":"echo AKIDfixture SKfixture"}}}`
		}
		_, _, err := readTencentBalance(context.Background(), f.start(t), tencentFixtureCred)
		if err == nil || strings.Contains(err.Error(), "fixture") {
			t.Fatalf("%s/%d: err=%v", tc.code, tc.status, err)
		}
		var authErr *upstreamAuthError
		var httpErr *upstreamHTTPError
		status := 0
		if errors.As(err, &httpErr) {
			status = httpErr.Status
		}
		if errors.As(err, &authErr) != tc.auth || status != tc.httpStatus {
			t.Errorf("%s/%d classified as %T %v", tc.code, tc.status, err, err)
		}
	}
	f := &tencentFixture{t: t, raw: `{"Response":null}`}
	if _, _, err := readTencentBalance(context.Background(), f.start(t), tencentFixtureCred); err == nil {
		t.Fatal("null response accepted")
	}
}

func TestValidateTencentSecrets(t *testing.T) {
	if err := validateTencentSecrets("AKIDfixture", "SKfixture"); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{"", "x"}, {"x", ""}, {"a b", "x"}, {"x", strings.Repeat("k", 257)}} {
		if validateTencentSecrets(pair[0], pair[1]) == nil {
			t.Errorf("accepted %q", pair)
		}
	}
}

// tencentBillServer serves rows per bill month for the TokenHub product.
type tencentBillServer struct {
	t      *testing.T
	months map[string][]tencentBillItem
	calls  []string
}

func (f *tencentBillServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Month, BusinessCode string
		Offset              int
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.BusinessCode != tencentTokenHubProduct || r.Header.Get("X-TC-Action") != "DescribeBillDetail" {
		f.t.Errorf("unexpected request %+v: %v", in, err)
	}
	f.calls = append(f.calls, fmt.Sprintf("%s+%d", in.Month, in.Offset))
	rows := f.months[in.Month]
	page := append([]tencentBillItem{}, rows[min(in.Offset, len(rows)):min(in.Offset+tencentBillPageSize, len(rows))]...)
	_ = json.NewEncoder(w).Encode(map[string]any{"Response": map[string]any{"DetailSet": page, "Total": len(rows)}})
}

func startTencentBillServer(t *testing.T, now time.Time, months map[string][]tencentBillItem) (*tencentBillServer, *http.Client) {
	f := &tencentBillServer{t: t, months: months}
	server := httptest.NewServer(f)
	oldEndpoint, oldNow := tencentBillingEndpoint, tencentNow
	tencentBillingEndpoint, tencentNow = server.URL+"/", func() time.Time { return now }
	t.Cleanup(func() { tencentBillingEndpoint, tencentNow = oldEndpoint, oldNow; server.Close() })
	return f, server.Client()
}

func tencentRow(id, begin, cost, used string) tencentBillItem {
	start, _ := time.ParseInLocation("2006-01-02 15:04:05", begin, cstLocation)
	return tencentBillItem{ID: id, BusinessCode: tencentTokenHubProduct, FeeBeginTime: begin, FeeEndTime: start.Add(3599 * time.Second).Format("2006-01-02 15:04:05"),
		Components: []tencentBillComponent{{RealCost: cost, UsedAmount: used, UsedAmountUnit: "1000token"}}}
}

var tencentFixtureAccount = ChannelUpstreamAccount{Domain: "tencent.test", Provider: upstreamProviderTencent}

func TestTencentUsageWindowPublishesSettledHours(t *testing.T) {
	now := time.Date(2026, 12, 2, 10, 20, 0, 0, cstLocation)
	f, client := startTencentBillServer(t, now, map[string][]tencentBillItem{
		"2026-11": {
			tencentRow("a", "2026-11-30 21:00:00", "0.10000001", "45.984"),
			tencentRow("b", "2026-11-30 21:00:00", "0.20000002", "1"),
			tencentRow("old", "2026-11-29 23:00:00", "9", "9"), // before the window
		},
		// Accounts counting by charge time bill the last hours in the next month.
		"2026-12": {
			tencentRow("c", "2026-11-30 23:00:00", "1.5", "2"),
			tencentRow("d", "2026-12-02 03:00:00", "2.5", "3"),
			tencentRow("late", "2026-12-02 04:00:00", "7", "7"), // may still be charged
		},
	})
	from := time.Date(2026, 11, 30, 0, 0, 0, 0, cstLocation).Unix()
	result, err := fetchTencentUsageWindow(context.Background(), client, tencentFixtureAccount, tencentFixtureCred, from, now.Unix(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := "[2026-11+0 2026-11+3 2026-12+0 2026-12+3]"; fmt.Sprint(f.calls) != want {
		t.Errorf("calls = %v", f.calls)
	}
	// 10:20 minus the 6 h charge delay: the hour starting 04:00 is not settled.
	end := time.Date(2026, 12, 2, 4, 0, 0, 0, cstLocation).Unix()
	if result.DataUntil != end || int64(len(result.Hours)) != (end-from)/3600 || result.Adapter != upstreamUsageAdapterTencent {
		t.Fatalf("until=%d hours=%d", result.DataUntil, len(result.Hours))
	}
	want := map[int]struct {
		cost   float64
		tokens int64
	}{21: {0.30000003, 46984}, 23: {1.5, 2000}, 51: {2.5, 3000}}
	for i, hour := range result.Hours {
		w := want[i]
		provisional := hour.HourTs+3600+86400 > now.Unix()
		if hour.HourTs != from+int64(i)*3600 || hour.CostUSD != w.cost || hour.Quota != w.cost || hour.Tokens != w.tokens ||
			hour.BucketSeconds != 3600 || hour.UnitPerUSD != 1 || hour.Provisional != provisional || hour.SourceKind != upstreamUsageAdapterTencent {
			t.Fatalf("hour %d = %+v, want %+v provisional=%v", i, hour, w, provisional)
		}
	}
	if early, err := fetchTencentUsageWindow(context.Background(), client, tencentFixtureAccount, tencentFixtureCred, now.Unix()-now.Unix()%3600, now.Unix(), nil); err != nil || len(early.Hours) != 0 {
		t.Fatalf("unsettled window published: %+v %v", early, err)
	}
}

func TestTencentUsageWindowRejectsUnsafeRows(t *testing.T) {
	now := time.Date(2026, 11, 20, 12, 0, 0, 0, cstLocation)
	from := time.Date(2026, 11, 18, 0, 0, 0, 0, cstLocation).Unix()
	const begin = "2026-11-18 05:00:00"
	prepaid := tencentRow("x", begin, "1", "1")
	prepaid.FeeEndTime = "2026-12-18 04:59:59"
	other := tencentRow("x", begin, "1", "1")
	other.BusinessCode = "p_cvm"
	empty := tencentRow("x", begin, "1", "1")
	empty.Components = nil
	for name, row := range map[string]tencentBillItem{
		"prepaid span":     prepaid,
		"half past":        tencentRow("x", "2026-11-18 05:30:00", "1", "1"),
		"other product":    other,
		"no components":    empty,
		"blank amount":     tencentRow("x", begin, "", "1"),
		"bad amount":       tencentRow("x", begin, "NaN", "1"),
		"negative usage":   tencentRow("x", begin, "1", "-1"),
		"unparseable time": {ID: "x", BusinessCode: tencentTokenHubProduct},
	} {
		_, client := startTencentBillServer(t, now, map[string][]tencentBillItem{"2026-11": {tencentRow("ok", begin, "1", "1"), row}})
		if result, err := fetchTencentUsageWindow(context.Background(), client, tencentFixtureAccount, tencentFixtureCred, from, from+86400, nil); err == nil || result.Hours != nil {
			t.Errorf("%s published: %+v %v", name, result, err)
		}
	}
	_, client := startTencentBillServer(t, now, nil)
	for _, window := range [][2]int64{{0, 3600}, {from + 60, from + 3600}, {from, from}} {
		if _, err := fetchTencentUsageWindow(context.Background(), client, tencentFixtureAccount, tencentFixtureCred, window[0], window[1], nil); err == nil {
			t.Errorf("window %v accepted", window)
		}
	}
}

func TestTencentTokenUnits(t *testing.T) {
	for unit, want := range map[string]int64{"1000token": 1000, "1000 Tokens": 1000, "token": 1, "百万token": 1000000, "小时": 0, "": 0, "0token": 0, "-1token": 0} {
		if got := tencentTokenMultiplier(unit); got != want {
			t.Errorf("%q = %d, want %d", unit, got, want)
		}
	}
}

func TestTencentSyncPlan(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 17, 0, 0, cstLocation).Unix()
	today := cstDayStart(now)
	day := func(month time.Month, d int) int64 {
		return time.Date(2026, month, d, 0, 0, 0, 0, cstLocation).Unix()
	}
	row := ChannelUpstreamAccount{Domain: "tencent.test", Provider: upstreamProviderTencent, UsageDataUntil: now - 7*3600}
	for cursor, want := range map[int64]int64{day(10, 15): day(11, 1), day(11, 1): day(12, 1), day(12, 1): today} {
		row.UsageBackfillCursor = cursor
		plan := planUpstreamUsageSync(row, now, 90)
		if plan.tailFrom != today-2*86400 || plan.tailTo != now || plan.backfillFrom != cursor || plan.backfillTo != want {
			t.Errorf("cursor %d: %+v", cursor, plan)
		}
	}
	if upstreamUsageGranularity(upstreamProviderTencent, upstreamUsageAdapterTencent) != "hour" || !upstreamProviderUsesCNYLedger(upstreamProviderTencent) {
		t.Error("tencent bills are hourly CNY")
	}
	s := Settings{UpstreamUsageSyncMinutes: 20, UpstreamUsageSyncEnabled: true}
	if next := nextUpstreamUsageSyncAtForProvider(s, upstreamProviderTencent, row.Domain, now, 0); next < now+3600 {
		t.Errorf("synced again after %d s", next-now)
	}
	if upstreamUsageRequestBudget(upstreamProviderTencent, upstreamUsageLaneHistory) < tencentBillMaxPages {
		t.Error("history run cannot read a full bill month")
	}
	// The normal charge delay is not a stale watermark; a stopped sync is.
	view := ChannelUpstreamAccountView{}
	decorateUpstreamUsageHealth(&view, row, s, now)
	if !view.UsageFresh {
		t.Errorf("charge delay shown as stale: %+v", view)
	}
	row.UsageDataUntil = now - 12*3600
	decorateUpstreamUsageHealth(&view, row, s, now)
	if view.UsageFresh {
		t.Error("stopped sync shown as fresh")
	}
}

func TestTencentStuckProvisionalHourIsReread(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	now := time.Date(2026, 11, 9, 10, 17, 0, 0, cstLocation).Unix()
	stuck := cstDayStart(now) - 4*86400
	if err := m.storeDB.Create(&ChannelUpstreamUsageHour{Domain: "tencent.test", HourTs: stuck + 5*3600, BucketSeconds: 3600, Provider: upstreamProviderTencent, SourceKind: upstreamUsageAdapterTencent, Provisional: true}).Error; err != nil {
		t.Fatal(err)
	}
	row := ChannelUpstreamAccount{Domain: "tencent.test", Provider: upstreamProviderTencent, UsageDataUntil: now - 600, UsageBackfillDone: true}
	plan, err := m.prioritizeCloudBillSettlement(context.Background(), row, now, planUpstreamUsageSync(row, now, 30))
	if err != nil || plan.backfillFrom != stuck || plan.backfillTo != stuck+86400 || !plan.recentOnly {
		t.Fatalf("plan=%+v err=%v", plan, err)
	}
}

func TestTencentAccountInputAndProbe(t *testing.T) {
	if err := validateTencentInput(&channelUpstreamSaveInput{AccessKeyID: "AKIDfixture", SecretAccessKey: "SK"}); err != nil {
		t.Fatal(err)
	}
	for _, in := range []*channelUpstreamSaveInput{{AccessKeyID: "AK"}, {AccessKeyID: "AK", SecretAccessKey: "SK", APIKey: "sk-model"}, {AccessToken: "token"}} {
		if validateTencentInput(in) == nil {
			t.Errorf("input %+v accepted", in)
		}
	}
	if secrets := upstreamCredentialSecrets(tencentFixtureCred); fmt.Sprint(secrets) != "[AKIDfixture SKfixture]" {
		t.Errorf("secrets = %v", secrets)
	}
	for action, want := range map[string]bool{"DescribeBillDetail": true, "DescribeAccountBalance": true, "PayDeals": false, "": false} {
		r := httptest.NewRequest(http.MethodPost, tencentBillingEndpoint, nil)
		r.Header.Set("X-TC-Action", action)
		if upstreamProbeReadOnlyRequest(r) != want {
			t.Errorf("probe action %q allowed=%v", action, !want)
		}
	}
	if !upstreamRecoveryTaskAllowed(Settings{UpstreamUsageSyncEnabled: true}, ChannelUpstreamAccount{Provider: upstreamProviderTencent, Enabled: true, UsageSyncEnabled: true}, "usage") {
		t.Error("recovery probe does not support tencent")
	}
	f, client := startTencentBillServer(t, time.Now(), nil)
	day := time.Date(2026, 11, 30, 0, 0, 0, 0, cstLocation).Unix()
	if err := probeCloudBill(context.Background(), client, tencentFixtureCred, "usage", day, nil); err != nil || fmt.Sprint(f.calls) != "[2026-11+0]" {
		t.Errorf("probe err=%v calls=%v", err, f.calls)
	}
}

// Saving the account, the first sync with its month-sized backfill, a failed
// read and a later correction, through the real handler and sync path.
func TestTencentSaveSyncAndCorrection(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	now := time.Now()
	hourText := func(ts int64) string { return time.Unix(ts, 0).In(cstLocation).Format("2006-01-02 15:04:05") }
	recent := now.Unix() - 12*3600
	recent -= recent % 3600
	oldDay := cstDayStart(now.Unix()) - 3*86400
	months := map[string][]tencentBillItem{}
	add := func(id string, ts int64, cost string) {
		month := hourText(ts)[:7]
		months[month] = append(months[month], tencentRow(id, hourText(ts), cost, "2"))
	}
	add("recent", recent, "1.25")
	add("old", oldDay+5*3600, "0.5")
	bills := &tencentBillServer{t: t, months: months}
	fail := ""
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case fail != "":
			_, _ = w.Write([]byte(`{"Response":{"Error":{"Code":"` + fail + `","Message":"SKfixture"}}}`))
		case r.Header.Get("X-TC-Action") == "DescribeAccountBalance":
			_, _ = w.Write([]byte(`{"Response":{"Uin":100001,"RealBalance":12345}}`))
		default:
			bills.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(api.Close)
	oldEndpoint := tencentBillingEndpoint
	tencentBillingEndpoint = api.URL + "/"
	t.Cleanup(func() { tencentBillingEndpoint = oldEndpoint })

	domain := normalizeChannelBaseDomain(api.URL)
	if err := m.storeDB.Create(&ChannelSnap{ID: 1, Name: "fixture", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(api.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	yes := true
	input := channelUpstreamSaveInput{Domain: domain, Provider: upstreamProviderTencent, BaseURL: api.URL, AccessKeyID: "AKIDfixture", SecretAccessKey: "SKfixture", UsageSyncEnabled: &yes}
	fail = "AuthFailure.SecretIdNotFound"
	if res := upstreamRouteRequest(t, m, router, roleRoot, "POST", "/channels/upstream", input); res.Code != http.StatusBadRequest || strings.Contains(res.Body.String(), "SKfixture") {
		t.Fatalf("invalid key saved: %d %s", res.Code, res.Body.String())
	}
	fail = ""
	res := upstreamRouteRequest(t, m, router, roleRoot, "POST", "/channels/upstream", input)
	if res.Code != http.StatusOK || strings.Contains(res.Body.String(), "SKfixture") || strings.Contains(res.Body.String(), "AKIDfixture") {
		t.Fatalf("save: %d %s", res.Code, res.Body.String())
	}
	stored := loadBalanceAccount(t, m, domain)
	if stored.UserID != 100001 || stored.Account != "tencent:100001" || stored.BalanceUSD != 123.45 || strings.Contains(stored.Credential, "SKfixture") {
		t.Fatalf("account = %+v", stored)
	}
	due := func() {
		t.Helper()
		if err := m.storeDB.Model(&ChannelUpstreamAccount{}).Where("domain = ?", domain).Updates(map[string]any{"usage_next_sync_at": 0, "usage_backfill_next_sync_at": 0}).Error; err != nil {
			t.Fatal(err)
		}
	}
	for range 8 {
		due()
		row, err := m.syncStoredUpstreamUsage(t.Context(), domain)
		if err != nil {
			t.Fatal(err)
		}
		if row.UsageBackfillDone {
			break
		}
	}
	read := func() map[int64]ChannelUpstreamUsageHour {
		t.Helper()
		var rows []ChannelUpstreamUsageHour
		if err := m.storeDB.Where("domain = ?", domain).Find(&rows).Error; err != nil {
			t.Fatal(err)
		}
		hours := map[int64]ChannelUpstreamUsageHour{}
		for _, row := range rows {
			hours[row.HourTs] = row
		}
		return hours
	}
	hours := read()
	if got := hours[recent]; got.CostUSD != 1.25 || !got.Provisional || got.Tokens != 2000 {
		t.Fatalf("recent hour = %+v", got)
	}
	if got := hours[oldDay+5*3600]; got.CostUSD != 0.5 || got.Provisional {
		t.Fatalf("backfilled hour = %+v", got)
	}
	if got, ok := hours[oldDay+6*3600]; !ok || got.CostUSD != 0 {
		t.Fatalf("hour without usage = %+v %v", got, ok)
	}
	if row := loadBalanceAccount(t, m, domain); !row.UsageBackfillDone || row.UsageStatus != upstreamStatusOK || row.UsageAdapter != upstreamUsageAdapterTencent {
		t.Fatalf("sync state = %+v", row)
	}

	// A failed read keeps the stored bill; the next good one applies changes.
	fail = "InternalError"
	due()
	if _, err := m.syncStoredUpstreamUsage(t.Context(), domain); err == nil {
		t.Fatal("failed read reported success")
	}
	if got := read()[recent]; got.CostUSD != 1.25 {
		t.Fatalf("failed read changed the bill: %+v", got)
	}
	fail = ""
	add("recent-late", recent, "0.75")
	due()
	if _, err := m.syncStoredUpstreamUsage(t.Context(), domain); err != nil {
		t.Fatal(err)
	}
	if got := read()[recent]; got.CostUSD != 2 || len(read()) != len(hours) {
		t.Fatalf("late charge not applied: %+v", got)
	}
}
