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

func tencentMinuteRow(id, begin, cost, used string) tencentBillItem {
	row := tencentRow(id, begin, cost, used)
	start, _ := time.ParseInLocation("2006-01-02 15:04:05", begin, cstLocation)
	row.FeeEndTime = start.Add(59 * time.Second).Format("2006-01-02 15:04:05")
	row.PayModeName, row.ActionType = "按量计费", "按量计费实时结"
	return row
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
			tencentRow("d", "2026-12-02 01:00:00", "2.5", "3"),
			tencentRow("late", "2026-12-02 02:00:00", "7", "7"), // may still be charged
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
	// 10:20 minus the 8 h charge delay: the hour starting 02:00 is not settled.
	end := time.Date(2026, 12, 2, 2, 0, 0, 0, cstLocation).Unix()
	if result.DataUntil != end || int64(len(result.Hours)) != (end-from)/3600 || result.Adapter != upstreamUsageAdapterTencent {
		t.Fatalf("until=%d hours=%d", result.DataUntil, len(result.Hours))
	}
	want := map[int]struct {
		cost   float64
		tokens int64
	}{21: {0.30000003, 46984}, 23: {1.5, 2000}, 49: {2.5, 3000}}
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

func TestTencentUsageWindowAggregatesMinuteRowsAcrossPagesAndMonths(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, cstLocation)
	from := time.Date(2026, 11, 30, 22, 0, 0, 0, cstLocation).Unix()
	begin := "2026-11-30 23:59:00"
	edge := tencentMinuteRow("edge", begin, "0.10000001", "2.125")
	edge.FeeEndTime = "2026-12-01 00:00:00" // exclusive end, still belongs to November
	rows := []tencentBillItem{tencentMinuteRow("prior", "2026-11-30 23:00:00", "0.20000002", "3"), edge}
	// Several independent billing components can share the same usage minute.
	for i := range 301 {
		rows = append(rows, tencentMinuteRow(fmt.Sprintf("m-%d", i), "2026-12-01 00:07:00", "0.00000001", "0.001"))
	}
	f, client := startTencentBillServer(t, now, map[string][]tencentBillItem{
		"2026-11": {tencentRow("hour", "2026-11-30 22:00:00", "2", "1")},
		"2026-12": rows,
	})
	got, err := fetchTencentUsageWindow(t.Context(), client, tencentFixtureAccount, tencentFixtureCred, from, from+3*3600, nil)
	if err != nil || len(got.Hours) != 3 || got.DataUntil != from+3*3600 {
		t.Fatalf("result=%+v err=%v", got, err)
	}
	for i, want := range []struct {
		cost   float64
		tokens int64
	}{{2, 1000}, {0.30000003, 5125}, {0.00000301, 301}} {
		h := got.Hours[i]
		if h.HourTs != from+int64(i)*3600 || h.BucketSeconds != 3600 || h.CostUSD != want.cost || h.Tokens != want.tokens || h.Provisional {
			t.Errorf("hour %d = %+v, want %+v", i, h, want)
		}
	}
	if want := "[2026-11+0 2026-11+1 2026-12+0 2026-12+300 2026-12+303]"; fmt.Sprint(f.calls) != want {
		t.Errorf("calls = %v", f.calls)
	}
}

func TestTencentUsageWindowHoldsAndRereadsLateMinuteCharge(t *testing.T) {
	from := time.Date(2026, 12, 16, 17, 0, 0, 0, cstLocation)
	clock := from.Add(8*time.Hour + 10*time.Minute) // only 7h10 after the hour ends
	f, client := startTencentBillServer(t, clock, map[string][]tencentBillItem{})
	tencentNow = func() time.Time { return clock }
	read := func() upstreamUsageResult {
		t.Helper()
		got, err := fetchTencentUsageWindow(t.Context(), client, tencentFixtureAccount, tencentFixtureCred, from.Unix(), from.Add(time.Hour).Unix(), nil)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := read(); len(got.Hours) != 0 || got.DataUntil != from.Unix() || len(f.calls) != 0 {
		t.Fatalf("not-yet-due hour was published: %+v, calls=%v", got, f.calls)
	}
	f.months["2026-12"] = []tencentBillItem{tencentMinuteRow("first", "2026-12-16 17:50:00", "0.12", "2")}
	clock = from.Add(9 * time.Hour)
	if got := read(); len(got.Hours) != 1 || !got.Hours[0].Provisional || got.Hours[0].CostUSD != 0.12 {
		t.Fatalf("first read: %+v", got)
	}
	f.months["2026-12"] = append(f.months["2026-12"], tencentMinuteRow("late", "2026-12-16 17:59:00", "0.03", "1"))
	clock = from.Add(25 * time.Hour)
	if got := read(); len(got.Hours) != 1 || got.Hours[0].Provisional || got.Hours[0].CostUSD != 0.15 || got.Hours[0].Tokens != 3000 {
		t.Fatalf("late charge lost or counted twice: %+v", got)
	}
}

func TestTencentUsageWindowFindsLateChargeInNextBillMonth(t *testing.T) {
	from := time.Date(2026, 11, 30, 12, 0, 0, 0, cstLocation)
	now := time.Date(2026, 12, 1, 13, 0, 0, 0, cstLocation)
	f, client := startTencentBillServer(t, now, map[string][]tencentBillItem{
		"2026-12": {tencentMinuteRow("late", "2026-11-30 12:45:00", "0.5", "2")},
	})
	got, err := fetchTencentUsageWindow(t.Context(), client, tencentFixtureAccount, tencentFixtureCred, from.Unix(), from.Add(75*time.Minute).Unix(), nil)
	if err != nil || len(got.Hours) != 1 || got.DataUntil != from.Add(time.Hour).Unix() ||
		got.Hours[0].CostUSD != 0.5 || got.Hours[0].Tokens != 2000 || got.Hours[0].Provisional {
		t.Fatalf("last-day usage missed in the next bill month or partial hour published: %+v err=%v", got, err)
	}
	if want := "[2026-11+0 2026-12+0 2026-12+1]"; fmt.Sprint(f.calls) != want {
		t.Errorf("calls = %v", f.calls)
	}
}

func TestTencentUsageWindowRejectsOverlapAndDuplicateMinuteRows(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, cstLocation)
	from := time.Date(2026, 11, 30, 23, 0, 0, 0, cstLocation).Unix()
	minute := tencentMinuteRow("minute", "2026-11-30 23:30:00", "1", "1")
	hour := tencentRow("hour", "2026-11-30 23:00:00", "1", "1")
	for _, tc := range []struct {
		name string
		prev []tencentBillItem
		next []tencentBillItem
		want string
	}{
		{"hour then minute", []tencentBillItem{hour}, []tencentBillItem{minute}, "重叠"},
		{"minute then hour", []tencentBillItem{minute}, []tencentBillItem{hour}, "重叠"},
		{"same ID within month", []tencentBillItem{minute, minute}, nil, "重复"},
		{"same ID in both bill months", []tencentBillItem{minute}, []tencentBillItem{minute}, "跨月重复"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, client := startTencentBillServer(t, now, map[string][]tencentBillItem{"2026-11": tc.prev, "2026-12": tc.next})
			got, err := fetchTencentUsageWindow(t.Context(), client, tencentFixtureAccount, tencentFixtureCred, from, from+3600, nil)
			if err == nil || !strings.Contains(err.Error(), tc.want) || got.Hours != nil || got.DataUntil != 0 {
				t.Fatalf("unsafe rows published: %+v err=%v", got, err)
			}
		})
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
	unknownMinute := tencentMinuteRow("x", begin, "1", "1")
	unknownMinute.ActionType = ""
	prepaidMinute := tencentMinuteRow("x", begin, "1", "1")
	prepaidMinute.PayModeName = "包年包月"
	badMinute := tencentMinuteRow("x", "2026-11-18 05:00:01", "1", "1")
	for name, row := range map[string]tencentBillItem{
		"prepaid span":     prepaid,
		"half past":        tencentRow("x", "2026-11-18 05:30:00", "1", "1"),
		"other product":    other,
		"no components":    empty,
		"blank amount":     tencentRow("x", begin, "", "1"),
		"bad amount":       tencentRow("x", begin, "NaN", "1"),
		"negative usage":   tencentRow("x", begin, "1", "-1"),
		"unknown minute":   unknownMinute,
		"prepaid minute":   prepaidMinute,
		"unaligned minute": badMinute,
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
		if plan.tailFrom != day(12, 1) || plan.tailTo != now || plan.backfillFrom != cursor || plan.backfillTo != want {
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
	early := today + 2*3600
	row.UsageBackfillCursor = today - 86400
	plan := planUpstreamUsageSync(row, early, 90)
	if plan.backfillFrom != row.UsageBackfillCursor || plan.backfillTo != today-6*3600 {
		t.Errorf("history would skip hours still waiting for a charge: %+v", plan)
	}
	row.UsageBackfillCursor = plan.backfillTo
	resumed := planUpstreamUsageSync(row, today+8*3600, 90)
	if resumed.backfillFrom != plan.backfillTo || resumed.backfillTo != today {
		t.Errorf("history would not resume the previous day: %+v", resumed)
	}
}

// The history lane picks the account up after the day changes, and last month is
// only replaced once every page of it has been read.
func TestTencentMonthClosePublishesOnlyACompleteRead(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	now := time.Date(2026, 12, 2, 0, 5, 0, 0, cstLocation)
	dec := time.Date(2026, 12, 1, 0, 0, 0, 0, cstLocation).Unix()
	_, client := startTencentBillServer(t, now, map[string][]tencentBillItem{
		"2026-11": {tencentMinuteRow("nov", "2026-11-30 23:01:00", "1", "1")},
		"2026-12": {tencentMinuteRow("late", "2026-11-30 23:57:00", "2", "3")},
	})
	row := tencentFixtureAccount
	row.Enabled, row.UsageSyncEnabled, row.UsageStatus, row.UsageBackfillCursor = true, true, upstreamStatusOK, dec
	old := ChannelUpstreamUsageHour{Domain: row.Domain, HourTs: dec - 3600, BucketSeconds: 3600, Provider: upstreamProviderTencent, SourceKind: upstreamUsageAdapterTencent,
		Quota: 1, CostUSD: 1, UnitPerUSD: tokenForceLedgerUnit, Provisional: true}
	if err := errors.Join(m.storeDB.Create(&row).Error, m.storeDB.Create(&old).Error); err != nil {
		t.Fatal(err)
	}
	run := func(at int64, pages int) ChannelUpstreamUsageHour {
		t.Helper()
		due, err := m.loadDueUpstreamUsageAccountsForLane(t.Context(), at, 1, upstreamUsageLaneHistory)
		if err != nil || len(due) != 1 {
			t.Fatalf("history lane skipped the account: %d %v", len(due), err)
		}
		got := due[0]
		plan, err := m.prioritizeCloudBillSettlement(t.Context(), got, at, planUpstreamUsageSyncForLane(got, at, 90, upstreamUsageLaneHistory))
		if err != nil || !plan.recentOnly || plan.backfillTo != dec {
			t.Fatalf("plan %+v %v", plan, err)
		}
		fetch := func(ctx context.Context, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
			return m.fetchTencentUsageWindow(ctx, client, got, tencentFixtureCred, from, to, pacer)
		}
		var retryAt int64
		if err := m.syncUsageHistoryWindow(t.Context(), &got, plan, at, newUpstreamUsageRequestPacer(pages, 0), fetch, &retryAt); err != nil {
			t.Fatal(err)
		}
		if got.UsageBackfillCursor != dec {
			t.Fatalf("history cursor moved to %d", got.UsageBackfillCursor)
		}
		if err := m.storeDB.Save(&got).Error; err != nil {
			t.Fatal(err)
		}
		var hour ChannelUpstreamUsageHour
		if err := m.storeDB.First(&hour, "hour_ts = ?", dec-3600).Error; err != nil {
			t.Fatal(err)
		}
		return hour
	}
	if h := run(now.Unix(), 2); !h.Provisional || h.CostUSD != 1 {
		t.Fatalf("partial read published: %+v", h)
	}
	if h := run(now.Unix()+15, 60); h.Provisional || h.CostUSD != 3 {
		t.Fatalf("complete read not published: %+v", h)
	}
}

func TestTencentTailCoversTheBillMonth(t *testing.T) {
	at := func(month time.Month, d, h int) int64 {
		return time.Date(2026, month, d, h, 30, 0, 0, cstLocation).Unix()
	}
	first := func(month time.Month) int64 { return time.Date(2026, month, 1, 0, 0, 0, 0, cstLocation).Unix() }
	for now, want := range map[int64]int64{
		at(12, 30, 10): first(12), at(12, 2, 0): first(12), at(12, 1, 9): first(12),
		at(12, 1, 8): first(11), at(12, 1, 0): first(11), // nothing of December can be published yet
	} {
		if got := tencentTailFrom(now); got != want {
			t.Errorf("at %d: tail from %d, want %d", now, got, want)
		}
	}
}

// Last month is read once more after its last hour settled, by the history lane
// only, and its own cursor does not move.
func TestTencentClosesLastMonthOnce(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	nov, dec := time.Date(2026, 11, 1, 0, 0, 0, 0, cstLocation).Unix(), time.Date(2026, 12, 1, 0, 0, 0, 0, cstLocation).Unix()
	hour := ChannelUpstreamUsageHour{Domain: "tencent.test", HourTs: dec - 3600, BucketSeconds: 3600, Provider: upstreamProviderTencent, SourceKind: upstreamUsageAdapterTencent, Provisional: true}
	if err := m.storeDB.Create(&hour).Error; err != nil {
		t.Fatal(err)
	}
	row := ChannelUpstreamAccount{Domain: "tencent.test", Provider: upstreamProviderTencent, UsageBackfillCursor: dec}
	plan := func(now int64, lane upstreamUsageLane) upstreamUsageSyncPlan {
		t.Helper()
		p, err := m.prioritizeCloudBillSettlement(t.Context(), row, now, planUpstreamUsageSyncForLane(row, now, 90, lane))
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	if p := plan(dec+86400-60, upstreamUsageLaneHistory); p.recentOnly {
		t.Fatalf("closed before the last hour settled: %+v", p)
	}
	due := dec + 86400 + 60
	if p := plan(due, upstreamUsageLaneHistory); p.backfillFrom != nov || p.backfillTo != dec || !p.recentOnly || p.tailTo != 0 {
		t.Fatalf("last month not closed: %+v", p)
	}
	if p := plan(due, upstreamUsageLaneTail); p.tailFrom != dec || p.tailTo != due || p.backfillTo != 0 {
		t.Fatalf("tail must stay on this month: %+v", p)
	}
	row.UsageBackfillNextSyncAt = due + 60
	if p := plan(due, upstreamUsageLaneHistory); p.backfillTo != 0 {
		t.Fatalf("retry delay ignored: %+v", p)
	}
	row.UsageBackfillNextSyncAt = 0
	if err := m.storeDB.Model(&hour).Where("1=1").Update("provisional", false).Error; err != nil {
		t.Fatal(err)
	}
	if p := plan(due, upstreamUsageLaneHistory); p.recentOnly || p.backfillFrom != dec {
		t.Fatalf("settled month read again: %+v", p)
	}
}

// adjusted returns the two rows Tencent adds when it reprices one row.
func adjusted(old tencentBillItem, cost string) (reversal, reissue tencentBillItem) {
	part := old.Components[0]
	reversal, reissue = old, old
	reversal.ID, reversal.PayModeName, reversal.ActionType = old.ID+"-reversal", "按量计费", "调账补偿"
	reversal.Components = []tencentBillComponent{{RealCost: "-" + part.RealCost, UsedAmount: "-" + part.UsedAmount, UsedAmountUnit: part.UsedAmountUnit}}
	reissue.ID, reissue.PayModeName, reissue.ActionType = old.ID+"-reissue", "按量计费", "调账扣费"
	reissue.Components = []tencentBillComponent{{RealCost: cost, UsedAmount: part.UsedAmount, UsedAmountUnit: part.UsedAmountUnit}}
	return reversal, reissue
}

func TestTencentAdjustmentReplacesTheOldPrice(t *testing.T) {
	now := time.Date(2026, 11, 20, 12, 0, 0, 0, cstLocation)
	from := time.Date(2026, 11, 18, 5, 0, 0, 0, cstLocation).Unix()
	minute, hour := tencentMinuteRow("m", "2026-11-18 05:59:00", "7", "3"), tencentRow("h", "2026-11-18 06:00:00", "5", "2")
	untouched := tencentMinuteRow("n", "2026-11-18 05:10:00", "1", "1")
	mr, mi := adjusted(minute, "2.03")
	hr, hi := adjusted(hour, "4")
	positiveUsage := mr
	positiveUsage.Components = []tencentBillComponent{{RealCost: "-7", UsedAmount: "3", UsedAmountUnit: "1000token"}}
	run := func(items ...tencentBillItem) (upstreamUsageResult, error) {
		_, client := startTencentBillServer(t, now, map[string][]tencentBillItem{"2026-11": items})
		return fetchTencentUsageWindow(t.Context(), client, tencentFixtureAccount, tencentFixtureCred, from, from+7200, nil)
	}
	for name, items := range map[string][]tencentBillItem{
		"originals first":         {minute, untouched, hour, mr, mi, hr, hi},
		"adjustments first":       {hi, mi, hr, mr, hour, untouched, minute},
		"reversal without a sign": {minute, untouched, hour, positiveUsage, mi, hr, hi},
	} {
		got, err := run(items...)
		if err != nil || len(got.Hours) != 2 || got.Hours[0].CostUSD != 3.03 || got.Hours[0].Tokens != 4000 || got.Hours[1].CostUSD != 4 || got.Hours[1].Tokens != 2000 {
			t.Errorf("%s: %+v err=%v", name, got.Hours, err)
		}
	}
	wrongSign, prepaid, unaligned := mr, mi, mi
	wrongSign.Components = []tencentBillComponent{{RealCost: "7", UsedAmount: "-3", UsedAmountUnit: "1000token"}}
	prepaid.PayModeName = "包年包月"
	unaligned.FeeBeginTime = "2026-11-18 05:59:01"
	for name, items := range map[string][]tencentBillItem{
		"only the reversal":  {minute, hour, mr},
		"only the reissue":   {minute, hour, mi},
		"missing original":   {hour, mr, mi},
		"reversal is a cost": {minute, hour, wrongSign, mi},
		"other pay mode":     {minute, hour, mr, prepaid},
		"unaligned time":     {minute, hour, mr, unaligned},
	} {
		if got, err := run(items...); err == nil || got.Hours != nil || got.DataUntil != 0 {
			t.Errorf("%s published: %+v err=%v", name, got.Hours, err)
		}
	}
}

func TestTencentTailKeepsPreviouslyPublishedHoursBeyondNewCutoff(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	t.Cleanup(m.Close)
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, cstLocation).Unix()
	cutoff := tencentPublishThrough(now)
	old := ChannelUpstreamUsageHour{Domain: tencentFixtureAccount.Domain, Provider: upstreamProviderTencent,
		SourceKind: upstreamUsageAdapterTencent, HourTs: cutoff, BucketSeconds: 3600,
		CostUSD: 1.75, Quota: 1.75, FetchedAt: now - 3600, Provisional: true}
	if err := m.storeDB.Create(&old).Error; err != nil {
		t.Fatal(err)
	}
	plan := upstreamUsageSyncPlan{tailFrom: cutoff - 3600, tailTo: now}
	result := upstreamUsageResult{DataUntil: cutoff, Hours: []ChannelUpstreamUsageHour{{
		Domain: old.Domain, Provider: old.Provider, SourceKind: old.SourceKind, HourTs: cutoff - 3600,
		BucketSeconds: 3600, CostUSD: 0.35, Quota: 0.35, Provisional: true,
	}}}
	if err := m.persistUpstreamUsageTail(t.Context(), tencentFixtureAccount, plan, &result, now); err != nil {
		t.Fatal(err)
	}
	var rows []ChannelUpstreamUsageHour
	if err := m.storeDB.Where("domain=?", old.Domain).Order("hour_ts").Find(&rows).Error; err != nil ||
		len(rows) != 2 || rows[0].CostUSD != 0.35 || rows[1].CostUSD != old.CostUSD || rows[1].FetchedAt != old.FetchedAt {
		t.Fatalf("new cutoff erased or replaced existing data: %+v err=%v", rows, err)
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
		row := tencentRow(id, hourText(ts), cost, "2")
		if ts >= recent {
			row = tencentMinuteRow(id, hourText(ts+59*60), cost, "2")
		}
		months[month] = append(months[month], row)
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
	// Bills arrive hours late: early in the day history ends before midnight.
	published := tencentPublishThrough(now.Unix())
	if row := loadBalanceAccount(t, m, domain); (!row.UsageBackfillDone && (published >= cstDayStart(now.Unix()) || row.UsageBackfillCursor < published)) || row.UsageStatus != upstreamStatusOK || row.UsageAdapter != upstreamUsageAdapterTencent {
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

func TestTencentNonHourlyRowIsNamedInError(t *testing.T) {
	now := time.Date(2026, 11, 20, 12, 0, 0, 0, cstLocation)
	from := time.Date(2026, 11, 18, 0, 0, 0, 0, cstLocation).Unix()
	row := tencentRow("x", "2026-11-18 00:00:00", "1", "1")
	row.FeeEndTime = "2026-11-18 23:59:59"
	row.PayModeName, row.ActionType = "按量计费", "按量计费日结"
	row.Components[0].ItemCodeName = "联网搜索"
	_, client := startTencentBillServer(t, now, map[string][]tencentBillItem{"2026-11": {row}})
	_, err := fetchTencentUsageWindow(context.Background(), client, tencentFixtureAccount, tencentFixtureCred, from, from+86400, nil)
	want := "使用时间 2026-11-18 00:00:00 至 2026-11-18 23:59:59，计费模式 按量计费，交易类型 按量计费日结，计费项 联网搜索"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("err = %v", err)
	}
}
