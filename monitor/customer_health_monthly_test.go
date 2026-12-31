package monitor

import (
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func monthlyAPI(m *Monitor) *gin.Engine {
	r := gin.New()
	r.Use(noStoreSensitive)
	r.POST("/customer-health/groups", m.createCustomerHealthGroup)
	r.POST("/customer-health/groups/update", m.updateCustomerHealthGroup)
	r.GET("/customer-health/groups", m.listCustomerHealthGroups)
	return r
}
func TestCustomerHealthMonthlyCard(t *testing.T) {
	t.Run("Persistence", checkMonthlyPersistence)
	t.Run("PartialUpdate", checkMonthlyPartialUpdate)
	t.Run("ReLogin", checkMonthlyReLogin)
	t.Run("Queue", checkMonthlyDeliveries)
	t.Run("SpendReplaceWindow", checkSpendReplaceWindow)
	t.Run("ActivityThreshold", checkCompanyThreshold)
	t.Run("CorrectedRecovery", checkSpendCorrectedRecovery)
	t.Run("Legacy", checkMonthlyLegacy)
}

func checkMonthlyPersistence(t *testing.T) {
	m, _ := wbFixture(t)
	r := monthlyAPI(m)
	const path = "/customer-health/groups"
	var result struct{ Group CustomerHealthGroup }
	wbCall(t, m, r, path, gin.H{"name": "墨迹天气", "note": "合同", "monthly_card": true}, &result, 200)
	id := result.Group.ID
	if id <= 0 || !result.Group.MonthlyCard {
		t.Fatal(result)
	}
	rvCheck(t, m.storeDB.Create(&CustomerHealthMember{UserID: 17, GroupID: id}).Error)
	wbCall(t, m, r, path+"/update", gin.H{"id": id, "name": "墨迹天气"}, nil, 200)
	var file string
	rvCheck(t, m.storeDB.Raw("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&file).Error)
	again := &Monitor{cfg: m.cfg}
	rvCheck(t, again.openStore(file))
	defer again.Close()
	var saved CustomerHealthGroup
	rvCheck(t, again.storeDB.First(&saved, id).Error)
	if !saved.MonthlyCard || saved.Note != "合同" {
		t.Fatal(saved)
	}
	companies, err := again.customerHealthCompanies(t.Context())
	rvCheck(t, err)
	if len(companies) != 1 || !companies[0].monthlyCard {
		t.Fatal("page lost flag")
	}
	now := time.Now().Truncate(15 * time.Minute)
	rows, _, err := again.acMoneyRows(t.Context(), now)
	rvCheck(t, err)
	if len(rows) != 1 || !rows[0].MonthlyCard || rows[0].CompanyBalance.State != "monthly_card" {
		t.Fatal("source lost flag")
	}
	row := acLoadSamples(now.Unix()).Money[0]
	row.GroupID = id
	row.MonthlyCard = true
	quota := int64(334 * quotaPerUSD)
	row.Members[0].Balance.Quota = &quota
	row.SpendPattern.Weekday.Full.medianQuota = big.NewRat(500*quotaPerUSD, 1)
	row.CompanyBalance = customerCompanyBalance(row.Members)
	row.CompanyBalance.compareDailySpend(row.SpendPattern)
	row.compareToday(now.Unix()-36000, now.Unix(), now.Unix())
	if row.CompanyBalance.State != "monthly_card" || row.CompanyBalance.TodayComparison != "not_applicable" || row.CompanyBalance.quota.Int64() != quota || *row.Members[0].Balance.Quota != quota {
		t.Fatal(row.CompanyBalance)
	}
	for _, kind := range []string{"spend", "balance"} {
		rule := acTestRule()
		rule.Kind = kind
		batch := again.evaluateRule(t.Context(), rule, acCursor{}, now, &acInputs{MoneyRead: true, Money: []CustomerHealthRow{row}, Target: now.Unix()}, true)
		if kind == "spend" && (len(batch.Facts) != 1 || !batch.Facts[0].Hit) || kind == "balance" && len(batch.Facts) != 0 {
			t.Fatal(kind, batch)
		}
	}
	wbCall(t, m, r, path, gin.H{"name": "legacy"}, &result, 200)
	if result.Group.MonthlyCard {
		t.Fatal("default changed")
	}
}

func checkMonthlyDeliveries(t *testing.T) {
	for _, mode := range []string{"pending", "retry", "leased", "sending", "unknown"} {
		t.Run(mode, func(t *testing.T) { checkMonthlyQueue(t, mode) })
	}
}

func checkMonthlyQueue(t *testing.T, mode string) {
	m, _ := wbFixture(t)
	api := monthlyAPI(m)
	ts := time.Now().Truncate(15 * time.Minute).Unix()
	a, b := chSeedCompany(t, m, "card", 17), chSeedCompany(t, m, "other", 22)
	edit := func(card bool) {
		wbCall(t, m, api, "/customer-health/groups/update", gin.H{"id": a, "monthly_card": card}, nil, 200)
	}
	r := rvMail(t, m, "balance", ts, 465)
	r.Aggregate = 30
	r.Recovery = true
	r = rvSave(t, m, r, ts-120)
	spend := acTestRule()
	spend.Kind = "spend"
	spend = rvSave(t, m, spend, ts-120)
	first := acLoadSamples(ts).Money[0]
	first.GroupID = a
	next := rvCustomer(ts)
	next.GroupID = b
	stale := acMoney(r, []CustomerHealthRow{first}, ts)
	rvPub(t, m, spend, acMoney(spend, []CustomerHealthRow{first}, ts), ts)
	rvPub(t, m, r, stale, ts)
	now := ts + 31
	var d acDelivery
	if mode != "pending" {
		var err error
		d, err = m.claimDelivery(t.Context(), now)
		rvCheck(t, err)
		if d.ID == "" {
			t.Fatal("no lease")
		}
		if mode != "leased" {
			var batch acEnvelope
			rvCheck(t, m.wbWrite(t.Context(), func(tx *gorm.DB) error { var e error; batch, e = m.acPrepareBatch(tx, d, now); return e }))
			if len(batch.rows) != 1 {
				t.Fatal("unexpected batch")
			}
			if mode == "retry" {
				rvCheck(t, m.acFinishBatch(batch.rows, errACBeforeSend, now))
			}
			if mode == "unknown" {
				rvCheck(t, m.acFinishBatch(batch.rows, fmt.Errorf("lost ack"), now))
			}
		}
	}
	rvPub(t, m, r, acMoney(r, []CustomerHealthRow{next}, ts), ts+1)
	if mode == "leased" {
		// Simulate an already aggregated lease. The edit must remove just A.
		rvCheck(t, m.storeDB.Exec("UPDATE ac_delivery SET state='leased',lease=?,next_at=? WHERE rule=? AND state='pending'", d.Lease, now+60, r.ID).Error)
	}
	edit(true)
	if mode == "sending" {
		rvCheck(t, m.acFinishBatch([]acDelivery{d}, errACRetryRejected, now))
	}
	if rvActive(t, m, r) != 1 || rvActive(t, m, spend) != 1 {
		t.Fatal("wrong active object")
	}
	var q acDelivery
	rvCheck(t, m.storeDB.Table("ac_delivery d").Select("d.*").Joins("JOIN ac_event e ON e.id=d.event").Where("e.kind='balance' AND e.subject=?", fmt.Sprint("公司 ", a)).Take(&q).Error)
	if mode == "unknown" && q.State != "unknown" || mode != "unknown" && q.State != "suppressed" {
		t.Fatal(q.State)
	}
	checkMonthlyRemainder(t, m, r, d, mode, now, a, b)
	edit(false)
	rvPub(t, m, r, stale, now+3)
	if rvActive(t, m, r) != 1 {
		t.Fatal("pre-change snapshot crossed two toggles")
	}
	fresh := rvCustomer(ts + 60)
	fresh.GroupID = a
	fresh.BalanceRevision = 2
	rvPub(t, m, r, acMoney(r, []CustomerHealthRow{fresh}, ts+60), ts+60)
	if rvActive(t, m, r) != 2 {
		t.Fatal("fresh balance not reactivated")
	}
	var recovery int64
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("kind='recovery'").Count(&recovery).Error)
	if recovery != 0 {
		t.Fatal("false recovery")
	}
}
func checkMonthlyRemainder(t *testing.T, m *Monitor, r acRule, d acDelivery, mode string, now, a, b int64) {
	if mode != "leased" {
		var err error
		d, err = m.claimDelivery(t.Context(), now+1)
		rvCheck(t, err)
	}
	if d.Rule != r.ID {
		t.Fatal("other company lost")
	}
	var env acEnvelope
	rvCheck(t, m.wbWrite(t.Context(), func(tx *gorm.DB) error { var err error; env, err = m.acPrepareBatch(tx, d, now+1); return err }))
	if len(env.events) != 1 || env.events[0].Subject != fmt.Sprint("公司 ", b) || strings.Contains(acMailBody(env.events), wbDigest("ac", fmt.Sprint("公司 ", a))[:12]) {
		t.Fatal("mixed company content", env.events)
	}
	rvCheck(t, m.acFinishBatch(env.rows, nil, now+1))
}

func checkSpendReplaceWindow(t *testing.T) {
	m, _ := wbFixture(t)
	ts := time.Now().Truncate(15 * time.Minute).Unix()
	r := acTestRule()
	r.Kind = "spend"
	r.Confirm = 2
	r = rvSave(t, m, r, ts-900)
	for i, v := range []struct {
		stamp              int64
		hit                bool
		hits, miss, active int64
	}{
		{0, true, 1, 0, 0}, {0, false, 0, 1, 0}, {0, true, 1, 0, 0}, {900, true, 2, 0, 1},
		{1800, false, 0, 1, 1}, {1800, false, 0, 1, 1}, {1800, true, 3, 0, 1}, {1800, false, 0, 1, 1}, {2700, false, 0, 0, 0},
		{2700, true, 1, 0, 1}, {3600, false, 0, 1, 1}, {4500, false, 0, 0, 0},
	} {
		at := ts + v.stamp
		f := acFact{Subject: "公司 1", Membership: "fixed", Evidence: fmt.Sprint(i), Hit: v.hit, Stamp: at, Through: at}
		rvPub(t, m, r, acBatch{Through: at, Status: "ok", Facts: []acFact{f}}, at+int64(i))
		var state acState
		rvCheck(t, m.storeDB.Table("ac_subject_state").Where("rule=?", r.ID).Take(&state).Error)
		if state.Cycle > 1 || state.Hits != v.hits || state.Misses != v.miss || rvActive(t, m, r) != v.active {
			t.Fatal(i, state)
		}
	}

}

func checkCompanyThreshold(t *testing.T) {
	// Boundary replay on ten comparable workdays. A zero-use day can be
	// planned downtime or a real interruption. Neither label is inferred.
	const cutoff = 36000
	now := time.Date(2026, 12, 17, 0, 0, 0, 0, cstLocation).Unix()
	for _, tc := range []struct {
		charged int
		today   int64
		want    string
	}{{7, 0, "unknown"}, {8, 0, "hit"}, {8, 100, "normal"}, {10, 100, "normal"}} {
		p := CustomerHealthSpendPattern{DayType: "weekday", CutoffTs: now + cutoff, TodayUSD: customerMoneyUSD(tc.today * quotaPerUSD), Decision: "normal"}
		if tc.today == 0 {
			p.Decision = "hit"
			p.Low = true
		}
		for i, day := 0, now-86400; i < 10; day -= 86400 {
			if customerMoneyClass(day) != "weekday" {
				continue
			}
			amount := int64(0)
			if i < tc.charged {
				amount = 100 * quotaPerUSD
			}
			p.Days = append(p.Days, CustomerHealthMoneyDate{DayTs: day, Charged: amount > 0, State: "complete", NetUSD: customerMoneyUSD(amount), SameTimeNetUSD: customerMoneyUSD(amount)})
			i++
		}
		p.Days = append(p.Days, CustomerHealthMoneyDate{DayTs: now})
		p.LastWeek.NetUSD = customerMoneyUSD(100 * quotaPerUSD)
		p.classifyHistory(customerMoneyAggregate{}, now+cutoff)
		t.Logf("charged=%d/10 today=%d profile=%s decision=%s", tc.charged, tc.today, p.Profile, p.Decision)
		if p.Decision != tc.want || p.ActiveDays != tc.charged {
			t.Fatal(p.Decision, p.ActiveDays)
		}
	}
}

func checkSpendCorrectedRecovery(t *testing.T) {
	m, _ := wbFixture(t)
	ts := time.Now().Truncate(15 * time.Minute).Unix()
	r := rvMail(t, m, "spend", ts, 465)
	r.Confirm = 2
	r.Recovery = true
	r.Aggregate = 30
	r = rvSave(t, m, r, ts-120)
	mail := decMail(t, m)
	for _, v := range []struct {
		offset int64
		hit    bool
	}{{0, true}, {900, true}, {1800, false}, {2700, false}, {2700, true}} {
		at := ts + v.offset
		f := acFact{Subject: "公司 1", Membership: "fixed", Hit: v.hit, Stamp: at, Through: at}
		rvPub(t, m, r, acBatch{Status: "ok", Through: at, Facts: []acFact{f}}, at)
		if at == ts+900 {
			m.sendDelivery(t.Context(), at+31)
		}
	}
	m.sendDelivery(t.Context(), ts+2731)
	var delivery acDelivery
	rvCheck(t, m.storeDB.Table("ac_delivery").Where("kind='recovery'").Take(&delivery).Error)
	if delivery.State != "suppressed" || rvActive(t, m, r) != 1 || len(*mail) != 1 {
		t.Fatal(delivery.State, rvActive(t, m, r), *mail)
	}
}
func checkMonthlyLegacy(t *testing.T) {
	m, _ := wbFixture(t)
	raw, err := m.storeDB.DB()
	rvCheck(t, err)
	var file string
	rvCheck(t, raw.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&file))
	rvCheck(t, m.storeDB.Exec("ALTER TABLE customer_health_groups DROP COLUMN monthly_card").Error)
	rvCheck(t, m.storeDB.Exec("ALTER TABLE customer_health_groups DROP COLUMN balance_revision").Error)
	rvCheck(t, m.storeDB.Exec("INSERT INTO customer_health_groups(id,name,note,created_at) VALUES (7,'old','legacy',123)").Error)
	rvCheck(t, m.storeDB.Exec("DROP TABLE sd_probe_lookup").Error)
	rvCheck(t, raw.Close())
	reopened := &Monitor{cfg: m.cfg}
	rvCheck(t, reopened.openStore(file))
	defer reopened.Close()
	var g CustomerHealthGroup
	rvCheck(t, reopened.storeDB.First(&g, 7).Error)
	if g.MonthlyCard || g.BalanceRevision != 0 || g.Note != "legacy" || !reopened.storeDB.Migrator().HasTable("sd_probe_lookup") {
		t.Fatal("pre-card store lost data")
	}
}

func checkMonthlyPartialUpdate(t *testing.T) {
	m, _ := wbFixture(t)
	api := monthlyAPI(m)
	const path = "/customer-health/groups"
	var result struct{ Group CustomerHealthGroup }
	wbCall(t, m, api, path, gin.H{"name": "new", "note": "keep"}, &result, 200)
	id := result.Group.ID
	if id <= 0 || result.Group.MonthlyCard {
		t.Fatal(result)
	}
	rvCheck(t, m.storeDB.Create(&CustomerHealthMember{GroupID: id, UserID: 17}).Error)
	update := func(body gin.H, want int) { body["id"] = id; wbCall(t, m, api, path+"/update", body, nil, want) }
	update(gin.H{}, 400)
	update(gin.H{"name": " ", "monthly_card": true}, 400)
	update(gin.H{"note": "unexpected", "monthly_card": true}, 400)
	update(gin.H{"name": "renamed"}, 200)
	update(gin.H{"monthly_card": true}, 200)
	update(gin.H{"monthly_card": true}, 200)
	var file string
	rvCheck(t, m.storeDB.Raw("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&file).Error)
	check := func(want bool, revision int64) {
		reopened := &Monitor{cfg: m.cfg}
		rvCheck(t, reopened.openStore(file))
		defer reopened.Close()
		var group CustomerHealthGroup
		rvCheck(t, reopened.storeDB.First(&group, id).Error)
		if group.MonthlyCard != want || group.BalanceRevision != revision || group.Name != "renamed" || group.Note != "keep" {
			t.Fatal(group)
		}
		var member CustomerHealthMember
		rvCheck(t, reopened.storeDB.Where("group_id=?", id).First(&member).Error)
		if member.UserID != 17 {
			t.Fatal(member)
		}
	}
	check(true, result.Group.BalanceRevision+1)
	update(gin.H{"monthly_card": false}, 200)
	check(false, result.Group.BalanceRevision+2)
}

func checkMonthlyReLogin(t *testing.T) {
	m := newTestMonitor(t)
	upstream := mockNewAPI()
	defer upstream.Close()
	m.cfg.NewAPIBaseURL = upstream.URL
	m.cfg.SessionSecret = randomSecret()
	r := gin.New()
	m.RegisterRoutes(r)
	request := func(path string, payload any, cookie *http.Cookie, want int) *httptest.ResponseRecorder {
		t.Helper()
		method := http.MethodGet
		if payload != nil {
			method = http.MethodPost
		}
		req := httptest.NewRequest(method, path, strings.NewReader(wbJSON(payload)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		if cookie != nil {
			req.AddCookie(cookie)
		}
		result := httptest.NewRecorder()
		r.ServeHTTP(result, req)
		if result.Code != want {
			t.Fatalf("%s: got %d, want %d", path, result.Code, want)
		}
		return result
	}
	login := func(user string) *http.Cookie {
		resp := request("/login", gin.H{"username": user, "password": "good"}, nil, http.StatusOK).Result()
		defer resp.Body.Close()
		for _, cookie := range resp.Cookies() {
			if cookie.Name == sessionCookie {
				return cookie
			}
		}
		t.Fatal("missing test session")
		return nil
	}
	root := login("root")
	const add = "/customer-health/customers"
	const update = "/customer-health/groups/update"
	const list = "/customer-health/groups"
	rsp := request(add, gin.H{"company": "regular", "input": "41"}, root, 200)
	var result struct{ Group CustomerHealthGroup }
	rvCheck(t, json.Unmarshal(rsp.Body.Bytes(), &result))
	id := result.Group.ID
	if id <= 0 || result.Group.MonthlyCard {
		t.Fatal("new company must be regular")
	}
	request(update, gin.H{"id": id, "monthly_card": true}, root, 200)
	request(add, gin.H{"company": "regular", "input": "42"}, root, 200)
	request(update, gin.H{"id": id, "monthly_card": false}, login("admin"), 403)
	request(update, gin.H{"id": id, "monthly_card": false}, nil, 401)
	for _, want := range []bool{true, false} {
		root = login("root")
		var got struct {
			Groups []struct {
				CustomerHealthGroup
				Members int
			}
		}
		rvCheck(t, json.Unmarshal(request(list, nil, root, 200).Body.Bytes(), &got))
		if len(got.Groups) != 1 || got.Groups[0].ID != id || got.Groups[0].MonthlyCard != want || got.Groups[0].Members != 2 {
			t.Fatalf("unexpected company after login %+v", got)
		}
		if want {
			request(update, gin.H{"id": id, "monthly_card": false}, root, 200)
		}
	}
}
