package monitor

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestParseBillPeriod(t *testing.T) {
	now := time.Unix(simpleCST(2027, 1, 5, 12), 0)
	for key, want := range map[string][2]string{
		"day:2026-12-31":  {"2026-12-31", "2027-01-01"},
		"week:2026-12-28": {"2026-12-28", "2027-01-04"}, // crosses the year
		"quarter:2026-Q4": {"2026-10-01", "2027-01-01"},
		"half:2026-H2":    {"2026-07-01", "2027-01-01"},
		"half:2026-H1":    {"2026-01-01", "2026-07-01"},
		"year:2026":       {"2026-01-01", "2027-01-01"},
		"month:2026-12":   {"2026-12-01", "2027-01-01"},
	} {
		p, err := parseBillPeriod(key, now)
		if err != nil || p.key() != key || p.start.Format("2006-01-02") != want[0] || p.end.Format("2006-01-02") != want[1] {
			t.Errorf("%s: %+v %v", key, p, err)
		}
	}
	for _, key := range []string{"", "day", "day:", "day:2027-01-05", "day:2026-13-01", "day:2026-1-1", "week:2026-12-29", "week:2027-01-04",
		"quarter:2027-Q1", "quarter:2026-Q5", "quarter:2026-Q0", "quarter:2026-H1", "half:2026-H3", "year:2027", "year:2019", "month:2027-01", "month:2026-13", "month:2026-Q4", "year:2026-Q1", "day:2026"} {
		if _, err := parseBillPeriod(key, now); err == nil {
			t.Errorf("%q must be rejected", key)
		}
	}
	list := closedBillPeriods(billPeriodKinds[3], time.Unix(simpleCST(2026, 8, 5, 0), 0), now, 12)
	if len(list) != 2 || list[0].value != "2026-Q4" || list[1].value != "2026-Q3" {
		t.Errorf("quarters: %+v", list)
	}
}

func periodTestService(t *testing.T, now int64) (*Monitor, *SimpleMonthlyGeneration, *gin.Engine, *http.Cookie, *simpleFakeSource) {
	t.Helper()
	m, svc, r, cookie, _, src := simpleTestService(t)
	if err := m.storeDB.AutoMigrate(&PortalPeriodBill{}); err != nil {
		t.Fatal(err)
	}
	svc.now = func() time.Time { return time.Unix(now, 0) }
	// The fixture's clock is in November 2026: October and before split their
	// issued monthly bills, November on is built from its days.
	start := periodLedgerStart
	periodLedgerStart = "2026-11"
	t.Cleanup(func() { periodLedgerStart = start })
	return m, svc, r, cookie, src
}

func periodCall(r *gin.Engine, cookie *http.Cookie, path, body string) *httptest.ResponseRecorder {
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	req := httptest.NewRequest(method, "https://usage.example.invalid/api/period-bills"+path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Origin", "https://usage.example.invalid")
		req.Header.Set("X-Usage-Bill-Request", "1")
		req.Header.Set("Content-Type", "application/json")
	}
	if cookie != nil {
		req.AddCookie(cookie)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func periodMake(t *testing.T, svc *SimpleMonthlyGeneration, r *gin.Engine, cookie *http.Cookie, key string) monthlyStatement {
	t.Helper()
	if w := periodCall(r, cookie, "/generate", `{"period":"`+key+`"}`); w.Code != http.StatusAccepted && w.Code != http.StatusOK {
		t.Fatal(key, w.Code, w.Body)
	}
	periodRun(svc)
	return periodGet(t, r, cookie, key)
}

// periodRun lets both workers finish everything that is pending.
func periodRun(svc *SimpleMonthlyGeneration) {
	svc.periods.retry = 0
	for svc.runOne(context.Background()) || svc.runPeriod(context.Background()) {
	}
}

func periodGet(t *testing.T, r *gin.Engine, cookie *http.Cookie, key string) monthlyStatement {
	t.Helper()
	w := periodCall(r, cookie, "/statement?period="+url.QueryEscape(key), "")
	var body struct {
		Data monthlyStatement `json:"data"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &body) != nil {
		t.Fatal(key, w.Code, w.Body)
	}
	return body.Data
}

// member returns opening, closing, net consumption and credits in cents.
func periodMember(t *testing.T, p monthlyStatement, uid int64) [4]int64 {
	t.Helper()
	for _, m := range p.Members {
		if m.UserID == uid {
			c := func(v string) int64 {
				n, err := simpleBillCents(v)
				if err != nil {
					t.Fatal(err)
				}
				return n
			}
			return [4]int64{c(m.Opening), c(m.Closing), c(m.Consumption.Net), c(m.CreditTotal) + c(m.Adjustment)}
		}
	}
	t.Fatal("account missing", uid)
	return [4]int64{}
}

// The days of a month connect to each other and to the monthly bill, and add
// up to it exactly, whichever bill is generated first.
// October is tested both as a month that splits its issued bill (ledger from
// November) and as a month that is the sum of its days (ledger from October).
func TestPeriodDaysAddUpToMonth(t *testing.T) {
	for _, c := range []struct {
		monthFirst bool
		ledger     string
	}{{true, "2026-11"}, {false, "2026-11"}, {true, "2026-10"}, {false, "2026-10"}} {
		monthFirst := c.monthFirst
		_, svc, r, cookie, _ := periodTestService(t, simpleCST(2026, 11, 6, 12))
		periodLedgerStart = c.ledger
		ctx := context.Background()
		month := func() {
			if _, err := svc.SubmitMonthly(ctx, 1, 3, "2026-10"); err != nil {
				t.Fatal(err)
			}
			for svc.runOne(ctx) {
			}
		}
		if monthFirst {
			month()
		}
		days := map[string]monthlyStatement{}
		for d := time.Date(2026, 10, 1, 0, 0, 0, 0, usageCST); d.Month() == time.October; d = d.AddDate(0, 0, 1) {
			v := d.Format("2006-01-02")
			days[v] = periodMake(t, svc, r, cookie, "day:"+v)
		}
		if !monthFirst {
			month()
		}
		bill := simpleGetBill(t, r, cookie, "2026-10")
		want := map[int64][4]int64{}
		for _, m := range bill.Members {
			want[m.UserID] = [4]int64{simpleCents(t, m.Opening), simpleCents(t, m.Closing), simpleCents(t, m.Consumption.Amount) - simpleCents(t, m.Consumption.Refund), 0}
		}
		for _, uid := range []int64{201, 202} {
			var net int64
			prev := int64(0)
			for d := time.Date(2026, 10, 1, 0, 0, 0, 0, usageCST); d.Month() == time.October; d = d.AddDate(0, 0, 1) {
				got := periodMember(t, days[d.Format("2006-01-02")], uid)
				if d.Day() == 1 {
					if got[0] != want[uid][0] {
						t.Fatal("first opening", uid, got, want[uid])
					}
				} else if got[0] != prev {
					t.Fatal("days do not connect", uid, d)
				}
				prev = got[1]
				net += got[2]
			}
			if prev != want[uid][1] || net != want[uid][2] {
				t.Fatal("days differ from the month", monthFirst, uid, prev, net, want[uid])
			}
		}
		// A week equals its seven days.
		week := periodMake(t, svc, r, cookie, "week:2026-10-19")
		for _, uid := range []int64{201, 202} {
			got, net := periodMember(t, week, uid), int64(0)
			for d := 19; d <= 25; d++ {
				net += periodMember(t, days[time.Date(2026, 10, d, 0, 0, 0, 0, usageCST).Format("2006-01-02")], uid)[2]
			}
			if got[0] != periodMember(t, days["2026-10-19"], uid)[0] || got[1] != periodMember(t, days["2026-10-25"], uid)[1] || got[2] != net {
				t.Fatal("week differs from its days", uid, got, net)
			}
		}
	}
}

// A long period generates its missing months and equals their sum.
func TestPeriodLongBillsAddUpMonths(t *testing.T) {
	m, svc, r, cookie, _ := periodTestService(t, simpleCST(2026, 11, 6, 12))
	const key = "quarter:2026-Q3" // registered in August
	if w := periodCall(r, cookie, "/statement?period="+key, ""); w.Code != http.StatusNotFound {
		t.Fatal("not generated yet", w.Code, w.Body)
	}
	if w := periodCall(r, cookie, "/status?period="+key, ""); !strings.Contains(w.Body.String(), `"months":2`) || !strings.Contains(w.Body.String(), "not_requested") {
		t.Fatal(w.Body)
	}
	quarter := periodMake(t, svc, r, cookie, key)
	periodCheckSum(t, r, cookie, quarter, []string{"2026-08", "2026-09"})
	w := periodCall(r, cookie, "/download?"+url.Values{"period": {key}, "publication": {quarter.Publication}}.Encode(), "")
	if w.Code != http.StatusOK {
		t.Fatal(w.Code, w.Body)
	}
	if name, _ := url.PathUnescape(w.Header().Get("Content-Disposition")); !strings.Contains(name, "季度账单-2026-Q3.xlsx") {
		t.Fatal(name)
	}
	periodCheckWorkbook(t, quarter, w.Body.Bytes())
	if w := periodCall(r, cookie, "/download?period="+key+"&publication=old", ""); w.Code != http.StatusConflict {
		t.Fatal(w.Code)
	}
	// Half-year and year use the same addition over more months.
	ctx := context.Background()
	if _, err := svc.SubmitMonthly(ctx, 1, 3, "2026-10"); err != nil || !svc.runOne(ctx) {
		t.Fatal(err)
	}
	var records []PortalMonthlyBill
	if err := m.storeDB.Order("month").Find(&records).Error; err != nil || len(records) != 3 {
		t.Fatal(len(records), err)
	}
	var bills []monthlyCustomerBill
	for _, rec := range records {
		b, err := monthlyReadCustomerBill(rec)
		if err == nil {
			err = m.loadSimpleBillExtras(ctx, rec, &b)
		}
		if err != nil {
			t.Fatal(err)
		}
		bills = append(bills, b)
	}
	for _, i := range []int{4, 5} {
		p := billPeriodAt(billPeriodKinds[i], time.Unix(simpleCST(2026, 10, 1, 0), 0))
		long, sub, err := mergeMonthlyBills(p, bills)
		if err != nil || sub != nil {
			t.Fatal(err, sub)
		}
		periodCheckSum(t, r, cookie, long, []string{"2026-08", "2026-09", "2026-10"})
		raw, err := simpleStatementXLSX(long, sub)
		if err != nil {
			t.Fatal(err)
		}
		periodCheckWorkbook(t, long, raw)
	}
	// A month missing in between breaks the balances and must not be hidden.
	if _, _, err := mergeMonthlyBills(billPeriodAt(billPeriodKinds[5], time.Unix(simpleCST(2026, 10, 1, 0), 0)), []monthlyCustomerBill{bills[0], bills[2]}); err == nil {
		t.Fatal("a gap between months was accepted")
	}
}

// Monthly bills share the list and generation; reading them stays as before.
func TestPeriodMonthList(t *testing.T) {
	_, svc, r, cookie, src := periodTestService(t, simpleCST(2026, 11, 6, 12))
	type item struct {
		Period, State, Publication string
		Recharge                   *string `json:"recharge_total"`
		Consumption                *monthlyConsumption
	}
	list := func(kind string) map[string]item {
		w := periodCall(r, cookie, "?type="+kind, "")
		var data struct{ Items []item }
		if err := json.Unmarshal(w.Body.Bytes(), &data); err != nil || w.Code != http.StatusOK {
			t.Fatal(w.Code, w.Body)
		}
		out := map[string]item{}
		for _, it := range data.Items {
			out[it.Period] = it
		}
		return out
	}
	if got := list("month"); len(got) != 3 || got["month:2026-08"].State != "not_requested" || got["month:2026-08"].Consumption != nil {
		t.Fatalf("%+v", got)
	}
	if w := periodCall(r, cookie, "/generate", `{"period":"month:2026-08"}`); w.Code != http.StatusAccepted || !strings.Contains(w.Body.String(), "queued") {
		t.Fatal(w.Code, w.Body)
	}
	if got := list("month"); got["month:2026-08"].State != "queued" {
		t.Fatalf("%+v", got)
	}
	if !svc.runOne(context.Background()) {
		t.Fatal("no monthly job")
	}
	if w := periodCall(r, cookie, "/status?period=month:2026-08", ""); !strings.Contains(w.Body.String(), `"available"`) {
		t.Fatal(w.Body)
	}
	got := list("month")["month:2026-08"]
	bill, err := svc.issuedMonth(context.Background(), 1, "2026-08")
	if err != nil {
		t.Fatal(err)
	}
	row, err := bill.summary()
	if err != nil || got.State != "available" || got.Publication != bill.statement.Publication || *got.Recharge != *row.RechargeTotal || got.Consumption.Amount != row.Consumption.Amount {
		t.Fatalf("%+v %+v %v", got, row, err)
	}
	if w := periodCall(r, cookie, "/statement?period=month:2026-08", ""); w.Code != http.StatusBadRequest {
		t.Fatal("monthly bills are read through their own API", w.Code)
	}
	// Totals of the other types come from the bill itself.
	day := periodMake(t, svc, r, cookie, "day:2026-11-01")
	if it := list("day")["day:2026-11-01"]; it.State != "available" || it.Publication != day.Publication || it.Consumption.Amount != day.Consumption.Amount {
		t.Fatalf("%+v", it)
	}
	// Issued months stay listed while the registration times cannot be read.
	svc.regCache, src.reg = map[int64]int64{}, nil
	if got := list("month"); len(got) != 2 || // October was issued for the day bill
		got["month:2026-08"].State != "available" {
		t.Fatalf("%+v", got)
	}
}

func periodCheckSum(t *testing.T, r *gin.Engine, cookie *http.Cookie, p monthlyStatement, months []string) {
	t.Helper()
	var amount, refund, credit int64
	for i, month := range months {
		b := simpleGetBill(t, r, cookie, month)
		amount += simpleCents(t, b.Consumption.Amount)
		refund += simpleCents(t, b.Consumption.Refund)
		credit += simpleCents(t, b.Credits.KnownTotal)
		if i == 0 && simpleCents(t, *b.MonthOpeningBalance) != simpleCents(t, *p.MonthOpeningBalance) {
			t.Fatal(p.Period, "opening")
		}
		if i == len(months)-1 && simpleCents(t, *b.MonthEndBalance) != simpleCents(t, *p.MonthEndBalance) {
			t.Fatal(p.Period, "closing")
		}
	}
	if simpleCents(t, p.Consumption.Amount) != amount || simpleCents(t, p.Consumption.Refund) != refund || simpleCents(t, p.Credits.KnownTotal) != credit {
		t.Fatal(p.Period, "totals differ from the monthly bills")
	}
}

func periodCheckWorkbook(t *testing.T, p monthlyStatement, raw []byte) {
	t.Helper()
	text := periodWorkbookText(t, raw)
	for _, want := range []string{"期初余额（元）", "期末余额（元）", "本期支付账单", p.PeriodLabel, billTerms(p).title} {
		if !strings.Contains(text, want) {
			t.Fatal(p.Period, "workbook lacks", want)
		}
	}
	for _, bad := range []string{"月初", "月末", "本月", "月度"} {
		if strings.Contains(text, bad) {
			t.Fatal(p.Period, "workbook still says", bad)
		}
	}
}

// An account that joins inside the period counts from its own first opening.
func TestPeriodMergeMemberJoins(t *testing.T) {
	sum := map[int64]*periodUser{}
	for _, month := range [][]periodUser{
		{{id: 1, opening: 100, consume: 40, closing: 60, tokenRows: []periodToken{{1, "a", 40, 0}}}},
		{{id: 1, opening: 60, consume: 10, closing: 50, tokenRows: []periodToken{{2, "b", 10, 0}}}, {id: 2, opening: 500, consume: 5, closing: 495, tokenRows: []periodToken{{3, "c", 5, 0}}}},
	} {
		if err := addPeriodMonth(sum, month); err != nil {
			t.Fatal(err)
		}
	}
	p, err := buildPeriodStatement("org", billPeriodAt(billPeriodKinds[5], time.Unix(simpleCST(2026, 5, 1, 0), 0)), []periodUser{*sum[1], *sum[2]}, 1)
	if err != nil || *p.MonthOpeningBalance != "6.000000" || *p.MonthEndBalance != "5.450000" || p.Consumption.Amount != "0.550000" {
		t.Fatalf("%v %+v", err, p)
	}
	if _, err := simpleStatementXLSX(p, nil); err != nil {
		t.Fatal(err)
	}
}

func periodWorkbookText(t *testing.T, raw []byte) string {
	t.Helper()
	z, err := zip.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	for _, f := range z.File {
		if strings.HasSuffix(f.Name, ".xml") {
			rc, err := f.Open()
			if err != nil {
				t.Fatal(err)
			}
			b, _ := io.ReadAll(rc)
			rc.Close()
			out.Write(b)
		}
	}
	return out.String()
}

func TestPeriodStatesAndAccess(t *testing.T) {
	m, svc, r, cookie, src := periodTestService(t, simpleCST(2026, 11, 8, 12))
	if w := periodCall(r, nil, "?type=day", ""); w.Code != http.StatusUnauthorized {
		t.Fatal(w.Code)
	}
	// 11-07 ended, but the facts are verified only up to 11-06.
	if w := periodCall(r, cookie, "/generate", `{"period":"day:2026-11-07"}`); w.Code != http.StatusAccepted {
		t.Fatal(w.Code, w.Body)
	}
	svc.runPeriod(context.Background())
	if w := periodCall(r, cookie, "/status?period=day:2026-11-07", ""); !strings.Contains(w.Body.String(), periodNotReady) {
		t.Fatal(w.Body)
	}
	if src.calls != 0 {
		t.Fatal("an unfinished day must not read the replica")
	}
	for _, key := range []string{"day:2026-08-01", "day:2026-11-08", "week:2026-11-02", "month:2026-11", "month:2026-13", "year:2026"} {
		if w := periodCall(r, cookie, "/generate", `{"period":"`+key+`"}`); w.Code != http.StatusBadRequest {
			t.Fatal(key, w.Code, w.Body)
		}
	}
	// Without the page's own header the request is refused.
	req := httptest.NewRequest(http.MethodPost, "https://usage.example.invalid/api/period-bills/generate", strings.NewReader(`{"period":"day:2026-11-01"}`))
	req.AddCookie(cookie)
	w := httptest.NewRecorder()
	if r.ServeHTTP(w, req); w.Code != http.StatusForbidden {
		t.Fatal(w.Code)
	}
	// Money outside the logs holds the bill, as it does for a month.
	quota := src.snap.Quota[201]
	if _, err := svc.SubmitMonthly(context.Background(), 1, 3, "2026-10"); err != nil || !svc.runOne(context.Background()) {
		t.Fatal(err)
	}
	src.snap.Quota[201] += 50 * 500000
	periodCall(r, cookie, "/generate", `{"period":"day:2026-11-01"}`)
	svc.runPeriod(context.Background())
	if w := periodCall(r, cookie, "/status?period=day:2026-11-01", ""); !strings.Contains(w.Body.String(), "needs_review") {
		t.Fatal(w.Body)
	}
	src.snap.Quota[201] = quota
	first := periodMake(t, svc, r, cookie, "day:2026-11-01")
	// An issued bill never changes and is not computed again.
	calls := src.calls
	if again := periodMake(t, svc, r, cookie, "day:2026-11-01"); again.Publication != first.Publication || src.calls != calls {
		t.Fatal("issued bill was regenerated")
	}
	// Another organization sees nothing of it.
	other := CustomerGroup{Name: "其他组织", PortalEmail: "other@example.invalid", PortalAuthVer: 1}
	if err := m.storeDB.Create(&other).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&TrackedUser{UserID: 301, GroupID: other.ID, Username: "other"}).Error; err != nil {
		t.Fatal(err)
	}
	otherCookie := &http.Cookie{Name: portalSessionCookie, Value: m.signPortalSession(other.ID, 1, time.Now().Unix())}
	if w := periodCall(r, otherCookie, "/statement?period=day:2026-11-01", ""); w.Code != http.StatusNotFound {
		t.Fatal(w.Code, w.Body)
	}
}

func TestPeriodQueueLimitsAndRetries(t *testing.T) {
	b, now := newPeriodBills(), time.Unix(simpleCST(2026, 11, 8, 12), 0)
	day := func(n int) billPeriod { return billPeriodAt(billPeriodKinds[0], now.AddDate(0, 0, -n)) }
	for i := 1; i <= periodQueuePerOrg; i++ {
		if _, err := b.submit(1, 1, day(i), now); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.submit(1, 1, day(20), now); err == nil {
		t.Fatal("one organization filled the queue")
	}
	if s, err := b.submit(1, 1, day(1), now); err != nil || s != "queued" {
		t.Fatal("a repeated click must join the pending request", s, err)
	}
	if _, err := b.submit(2, 1, day(1), now); err != nil {
		t.Fatal(err)
	}
	k, _, _ := b.claim(now)
	b.finish(k, 1, errSimpleRetry("busy"), now)
	if k2, _, ok := b.claim(now); !ok || k2 == k {
		t.Fatal("a waiting retry must not block the next request")
	}
	for i := 1; i < periodAttempts; i++ {
		now = now.Add(time.Minute)
		b.mu.Lock()
		b.jobs[k].state = "processing"
		b.mu.Unlock()
		b.finish(k, 1, errSimpleRetry("busy"), now)
	}
	if s := b.state(k, now); s != "temporarily_unavailable" {
		t.Fatal(s)
	}
	if s := b.state(k, now.Add(time.Hour)); s != "not_requested" {
		t.Fatal(s)
	}
}

// True zeros stay zero and every amount stays close to its logged value even
// when a frozen month boundary was rounded away from the nearest cent.
func periodRemoveMember(t *testing.T, m *Monitor, uid int64) {
	t.Helper()
	for _, table := range []string{"usage_member_controls", "tracked_users"} {
		if err := m.storeDB.Exec("DELETE FROM "+table+" WHERE user_id = ?", uid).Error; err != nil {
			t.Fatal(err)
		}
	}
}

func periodItem(t *testing.T, r *gin.Engine, cookie *http.Cookie, key string) periodListItem {
	t.Helper()
	kind, _, _ := strings.Cut(key, ":")
	w := periodCall(r, cookie, "?type="+kind, "")
	var data struct{ Items []periodListItem }
	if err := json.Unmarshal(w.Body.Bytes(), &data); err != nil || w.Code != http.StatusOK {
		t.Fatal(w.Code, w.Body)
	}
	for _, it := range data.Items {
		if it.Period == key {
			return it
		}
	}
	return periodListItem{State: "unlisted"}
}

// Issued bills keep their amounts and stay listed after an account has left.
func TestPeriodMemberLeaves(t *testing.T) {
	m, svc, r, cookie, _ := periodTestService(t, simpleCST(2026, 11, 6, 12))
	const key = "quarter:2026-Q3"
	before := periodMake(t, svc, r, cookie, key)
	day := periodMake(t, svc, r, cookie, "day:2026-08-20")
	periodRemoveMember(t, m, 201) // the only account registered in August
	after := periodGet(t, r, cookie, key)
	if after.Consumption.Amount != before.Consumption.Amount || after.Credits.KnownTotal != before.Credits.KnownTotal || *after.MonthEndBalance != *before.MonthEndBalance {
		t.Fatal("the issued quarter changed", before.Consumption, after.Consumption)
	}
	// The old day bills can still be picked by date and opened: the finished
	// days of August were issued with the requested one, from the
	// registration on.
	if w := periodCall(r, cookie, "?type=day", ""); !strings.Contains(w.Body.String(), `"first":"2026-08-05"`) {
		t.Fatal(w.Body)
	}
	if periodGet(t, r, cookie, "day:2026-08-20").Publication != day.Publication {
		t.Fatal("issued day changed")
	}
	if w := periodCall(r, cookie, "/status?period=day:2026-08-20", ""); !strings.Contains(w.Body.String(), `"available"`) {
		t.Fatal(w.Body)
	}
	// Without any account the issued bills are still there and nothing breaks.
	periodRemoveMember(t, m, 202)
	for key, want := range map[string]string{key: "available", "month:2026-08": "available", "day:2026-08-20": "available", "week:2026-08-17": "available", "week:2026-11-02": "unlisted"} {
		if it := periodItem(t, r, cookie, key); it.State != want {
			t.Fatalf("%s: %+v", key, it)
		}
	}
}

// An older account that joins later must not take an issued quarter away.
func TestPeriodOlderAccountJoins(t *testing.T) {
	m, svc, r, cookie, src := periodTestService(t, simpleCST(2026, 11, 6, 12))
	periodRemoveMember(t, m, 201)
	before := periodMake(t, svc, r, cookie, "quarter:2026-Q3")
	if err := m.storeDB.Create(&TrackedUser{UserID: 201, GroupID: 1, Username: "older"}).Error; err != nil {
		t.Fatal(err)
	}
	after := periodGet(t, r, cookie, "quarter:2026-Q3")
	if after.Publication != before.Publication || len(after.Members) != 1 || src.calls == 0 {
		t.Fatal("the issued quarter changed", len(after.Members))
	}
	if it := periodItem(t, r, cookie, "quarter:2026-Q3"); it.State != "available" {
		t.Fatalf("%+v", it)
	}
}

// A month still missing before the first issued one is asked for, not skipped.
func TestPeriodLongStartsAtRegistration(t *testing.T) {
	_, svc, r, cookie, _ := periodTestService(t, simpleCST(2026, 11, 6, 12))
	if _, err := svc.SubmitMonthly(context.Background(), 1, 3, "2026-09"); err != nil || !svc.runOne(context.Background()) {
		t.Fatal(err)
	}
	const key = "quarter:2026-Q3"
	if it := periodItem(t, r, cookie, key); it.State != "not_requested" {
		t.Fatalf("August is missing: %+v", it)
	}
	// The list shows the same progress as the status after a page reload.
	periodCall(r, cookie, "/generate", `{"period":"`+key+`"}`)
	if it := periodItem(t, r, cookie, key); it.State != "queued" {
		t.Fatalf("%+v", it)
	}
}

// Issuing a month may move single accounts by a cent so that the organization
// adds up. Days asked for before the monthly bill must still connect to it.
func TestPeriodDaysConnectWithManyAccounts(t *testing.T) {
	for seed := int64(0); seed < 6; seed++ {
		m, svc, r, cookie, src := periodTestService(t, simpleCST(2026, 11, 6, 12))
		rng := rand.New(rand.NewSource(seed))
		facts := svc.facts.(*simpleFakeFacts)
		src.reg, src.snap.Events, facts.days = map[int64]int64{}, nil, nil
		src.snap.Quota, src.snap.TailNet, src.snap.Registered = map[int64]int64{}, map[int64]int64{}, src.reg
		for uid := int64(201); uid < 221; uid++ {
			if uid > 202 {
				if err := m.storeDB.Create(&TrackedUser{UserID: uid, GroupID: 1, Username: "u"}).Error; err != nil {
					t.Fatal(err)
				}
			}
			src.reg[uid] = simpleCST(2026, 10, 2, 10)
			left := int64(1000 * 500000)
			src.snap.Events = append(src.snap.Events, simpleEvent{ID: 5000 + uid, UserID: uid, At: src.reg[uid] + 60, Delta: left, Kind: "recharge", Method: "后台充值"})
			for day := simpleCST(2026, 10, 2, 0); day < facts.through; day += 86400 {
				use := rng.Int63n(5_000_000)
				left -= use
				facts.days = append(facts.days, simpleFactDay{UserID: uid, TokenID: uid * 10, TokenName: "k", DateTS: day, Requests: 1, Tokens: 1, Consume: use})
			}
			src.snap.Quota[uid] = left
		}
		var bills []monthlyStatement
		for _, key := range []string{"day:2026-10-30", "day:2026-10-31", "day:2026-11-01", "day:2026-11-02"} {
			bills = append(bills, periodMake(t, svc, r, cookie, key))
		}
		month := simpleGetBill(t, r, cookie, "2026-10") // issued on the way
		week := periodMake(t, svc, r, cookie, "week:2026-10-26")
		for i := range month.Members {
			for n := 1; n < len(bills); n++ {
				if bills[n-1].Members[i].Closing != bills[n].Members[i].Opening {
					t.Fatal("days do not connect", seed, n, bills[n].Members[i])
				}
			}
			if bills[1].Members[i].Closing != month.Members[i].Closing || week.Members[i].Closing != bills[2].Members[i].Closing {
				t.Fatal("day, week and month differ", seed, month.Members[i], bills[1].Members[i], week.Members[i])
			}
		}
	}
}

// A month that cannot be issued holds its days with a final state.
func TestPeriodWaitsForMonth(t *testing.T) {
	_, svc, r, cookie, src := periodTestService(t, simpleCST(2026, 11, 6, 12))
	ctx := context.Background()
	if w := periodCall(r, cookie, "/generate", `{"period":"day:2026-11-01"}`); w.Code != http.StatusAccepted {
		t.Fatal(w.Code, w.Body)
	}
	for range 3 * periodAttempts { // waiting is not a failed attempt
		svc.periods.retry = 0
		svc.runPeriod(ctx)
	}
	if it := periodItem(t, r, cookie, "day:2026-11-01"); it.State != "processing" || src.calls != 0 {
		t.Fatalf("%+v %d", it, src.calls)
	}
	src.snap.Quota[201] += 50 * 500000 // money outside the logs
	for range 60 {
		svc.runOne(ctx)
		svc.runPeriod(ctx)
	}
	if it := periodItem(t, r, cookie, "month:2026-10"); it.State != "needs_review" {
		t.Fatalf("%+v", it)
	}
	if it := periodItem(t, r, cookie, "day:2026-11-01"); it.State != "needs_review" {
		t.Fatalf("%+v", it)
	}
}

// A password change while a bill is computed only repeats the computation.
func TestPeriodQueueNewAuthorization(t *testing.T) {
	b, now := newPeriodBills(), time.Unix(simpleCST(2026, 11, 8, 12), 0)
	p := billPeriodAt(billPeriodKinds[0], now.AddDate(0, 0, -1))
	if _, err := b.submit(1, 1, p, now); err != nil {
		t.Fatal(err)
	}
	k, job, _ := b.claim(now)
	if _, err := b.submit(1, 2, p, now); err != nil {
		t.Fatal(err)
	}
	if s := b.finish(k, job.version, errSimpleReview("organization authorization changed since the request"), now); s != "processing" {
		t.Fatal(s)
	}
	if _, job, ok := b.claim(now); !ok || job.version != 2 {
		t.Fatal("not run again with the new authorization")
	}
}

// A day bill never changes: a week or month built later that would not find
// the issued day exactly is held for review, not issued with other amounts.
func TestPeriodChangedDayIsHeld(t *testing.T) {
	m, svc, r, cookie, _ := periodTestService(t, simpleCST(2026, 11, 6, 12))
	periodLedgerStart = "2026-10"
	ctx := context.Background()
	day := periodMake(t, svc, r, cookie, "day:2026-10-20")
	if len(day.Members) == 0 {
		t.Fatal("no account")
	}
	var row PortalPeriodBill
	if err := m.storeDB.First(&row, "group_id = ? AND period = ?", 1, "day:2026-10-20").Error; err != nil {
		t.Fatal(err)
	}
	var payload periodBillPayload
	if err := json.Unmarshal([]byte(row.Payload), &payload); err != nil {
		t.Fatal(err)
	}
	// The week was issued with the day (one read of the logs); a week issued
	// later must find the day exactly.
	if it := periodItem(t, r, cookie, "week:2026-10-19"); it.State != "available" {
		t.Fatalf("week not issued with its days: %+v", it)
	}
	if err := m.storeDB.Delete(&PortalPeriodBill{}, "group_id = ? AND period = ?", 1, "week:2026-10-19").Error; err != nil {
		t.Fatal(err)
	}
	payload.Statement.Members[0].Consumption.Requests++ // as if the usage had changed since
	raw, _ := json.Marshal(payload)
	if err := m.storeDB.Model(&row).Where("group_id = ? AND period = ?", 1, row.Period).
		Updates(map[string]any{"payload": string(raw), "payload_hash": monthlyDigest(raw)}).Error; err != nil {
		t.Fatal(err)
	}
	if w := periodCall(r, cookie, "/generate", `{"period":"week:2026-10-19"}`); w.Code != http.StatusAccepted {
		t.Fatal(w.Code, w.Body)
	}
	periodRun(svc)
	if it := periodItem(t, r, cookie, "week:2026-10-19"); it.State != "needs_review" {
		t.Fatalf("week: %+v", it)
	}
	if _, err := svc.SubmitMonthly(ctx, 1, 3, "2026-10"); err != nil {
		t.Fatal(err)
	}
	periodRun(svc)
	if view, err := svc.ReadMonthly(ctx, 1, 3, "2026-10"); err != nil || view.State != "needs_review" {
		t.Fatalf("month: %+v %v", view, err)
	}
}

// One read of the logs issues the other finished days and weeks of the
// month, from the days before and after the requested one. Opening them reads
// nothing again, and each is exactly the bill its own request issues.
func TestPeriodDaysIssuedTogether(t *testing.T) {
	for _, tc := range []struct{ day, other, week, open string }{
		{"day:2026-11-03", "day:2026-11-05", "day:2026-11-01", "week:2026-11-02"},  // a day-ledger month
		{"day:2026-10-20", "day:2026-10-02", "week:2026-10-12", "week:2026-10-26"}, // split from its monthly bill
	} {
		m, svc, r, cookie, src := periodTestService(t, simpleCST(2026, 11, 6, 12))
		periodMake(t, svc, r, cookie, tc.day)
		calls := src.calls
		for key, want := range map[string]bool{tc.other: true, tc.week: true, tc.open: false, "day:2026-11-06": false} {
			w := periodCall(r, cookie, "/status?period="+url.QueryEscape(key), "")
			if got := strings.Contains(w.Body.String(), `"available"`); got != want {
				t.Fatalf("%s after %s: %s", key, tc.day, w.Body)
			}
		}
		together := periodGet(t, r, cookie, tc.other)
		if src.calls != calls {
			t.Fatal("an issued bill read the logs again")
		}
		if err := m.storeDB.Delete(&PortalPeriodBill{}, "group_id = ? AND period = ?", 1, tc.other).Error; err != nil {
			t.Fatal(err)
		}
		own := periodMake(t, svc, r, cookie, tc.other)
		if src.calls == calls || periodAmounts(own, nil) != periodAmounts(together, nil) || len(own.Members) == 0 {
			t.Fatalf("%s issued alone differs from the one issued with %s", tc.other, tc.day)
		}
	}
}
