package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

func customerMoneyTestSource(t *testing.T, m *Monitor) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "source.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range []string{"CREATE TABLE users(id INTEGER PRIMARY KEY,quota INTEGER,deleted_at TIMESTAMP)", "CREATE TABLE logs(created_at INTEGER,user_id INTEGER,type INTEGER,quota INTEGER,token_name TEXT,content TEXT,token_id INTEGER,request_id TEXT)", "CREATE INDEX idx_money_fixture ON logs(user_id,created_at)"} {
		if _, err = db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	m.prodDB = db
	return db
}
func customerMoneyTestMember(t *testing.T, m *Monitor, name string, ids ...int64) int64 {
	t.Helper()
	g := CustomerHealthGroup{Name: name, CreatedAt: 1}
	if err := m.storeDB.Create(&g).Error; err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if err := m.storeDB.Create(&CustomerHealthMember{UserID: id, GroupID: g.ID, Username: fmt.Sprintf("member-%d", id)}).Error; err != nil {
			t.Fatal(err)
		}
	}
	return g.ID
}
func customerMoneyTestReport(t *testing.T, m *Monitor, measured ...*time.Duration) func(string, int) CustomerHealthReport {
	t.Helper()
	m.cfg.SessionSecret = strings.Repeat("local-fixture-", 4)
	r := gin.New()
	m.RegisterRoutes(r)
	return func(label string, code int) CustomerHealthReport {
		t.Helper()
		req := httptest.NewRequest("GET", "/customer-health/report", nil)
		req.Header.Set("Accept", "application/json")
		if code != http.StatusUnauthorized {
			req.AddCookie(&http.Cookie{Name: sessionCookie, Value: m.signSession("local-admin", roleAdmin, time.Now().Unix())})
		}
		w := httptest.NewRecorder()
		start := time.Now()
		r.ServeHTTP(w, req)
		if len(measured) != 0 {
			*measured[0] = time.Since(start)
		}
		if w.Code != code {
			t.Fatalf("handler status %d want %d", w.Code, code)
		}
		if code != 200 {
			return CustomerHealthReport{}
		}
		if !strings.Contains(w.Header().Get("Cache-Control"), "no-store") {
			t.Fatal("sensitive report cacheable")
		}
		var out CustomerHealthReport
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if dir := os.Getenv("CUSTOMER_HEALTH_PATTERN_EVIDENCE"); dir != "" && label != "" {
			if err := os.WriteFile(filepath.Join(dir, label+".json"), w.Body.Bytes(), 0600); err != nil {
				t.Fatal(err)
			}
		}
		return out
	}
}
func customerMoneyTestAmount(t *testing.T, v *float64, want float64) {
	t.Helper()
	if v == nil || *v != want {
		t.Fatalf("amount got %v want %v", v, want)
	}
}

func TestCustomerHealthMoneyBalanceSource(t *testing.T) {
	m := newTestMonitor(t)
	source := customerMoneyTestSource(t, m)
	a := customerMoneyTestMember(t, m, "Alpha", 11, 12, 13, 14, 15, 17)
	b := customerMoneyTestMember(t, m, "Beta", 16)
	now := time.Now()
	if _, err := source.Exec("INSERT INTO users(id,quota) VALUES(11,1500000),(12,0),(13,-125000),(14,NULL),(16,500000),(17,1500000)"); err != nil {
		t.Fatal(err)
	}
	read := customerMoneyTestReport(t, m)
	read("", 401)
	var unrelated int64
	if err := m.storeDB.Model(&TrackedUser{}).Count(&unrelated).Error; err != nil || unrelated != 0 {
		t.Fatal("unexpected usage membership", err)
	}
	collect := func(at time.Time, wantErr bool) {
		t.Helper()
		err := m.runCustomerHealthBalanceTurn(context.Background(), at)
		if (err != nil) != wantErr {
			t.Fatalf("balance turn err=%v wantError=%t", err, wantErr)
		}
	}
	view := func() (map[int64]CustomerHealthMemberBalance, map[int64]int64) {
		got := map[int64]CustomerHealthMemberBalance{}
		groups := map[int64]int64{}
		for _, row := range read("", 200).Rows {
			for _, u := range row.Members {
				got[u.UserID] = u.Balance
				groups[u.UserID] = row.GroupID
			}
		}
		return got, groups
	}
	// A recently cached balance from the old unfiltered query needs a new
	// account check even inside the normal five-minute polling interval.
	oldCheck := now.Unix() - 10
	if err := m.storeDB.Exec("INSERT INTO customer_health_balances(user_id,quota,state,captured_at,attempted_at) VALUES(11,1500000,'current',?,?),(15,1500000,'current',?,?)", oldCheck, oldCheck, oldCheck, oldCheck).Error; err != nil {
		t.Fatal(err)
	}
	legacy, _ := view()
	if legacy[11].State != "stale" || legacy[15].State != "stale" || legacy[15].CapturedAt != oldCheck {
		t.Fatal("balance collected without a deletion check is not current", legacy)
	}
	collect(now, false)
	got, groups := view()
	for id, q := range map[int64]float64{11: 3, 12: 0, 13: -.25, 16: 1, 17: 3} {
		v := got[id]
		customerMoneyTestAmount(t, v.USD, q)
		if v.State != "current" || v.Unit != "USD" || v.CapturedAt != now.Unix() {
			t.Fatalf("account %d lost verified balance %+v", id, v)
		}
	}
	if got[14].State != "missing" || got[15].State != "not_found" || got[14].Quota != nil || got[15].USD != nil || groups[11] != a {
		t.Fatal("missing states or membership")
	}
	if _, err := source.Exec("UPDATE users SET quota=2500000 WHERE id=11"); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Exec("UPDATE users SET deleted_at=? WHERE id=17", now.Unix()); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Model(&CustomerHealthMember{}).Where("user_id=11").Update("group_id", b).Error; err != nil {
		t.Fatal(err)
	}
	now = now.Add(6 * time.Minute)
	collect(now, false)
	got, groups = view()
	customerMoneyTestAmount(t, got[11].USD, 5)
	if deleted := got[17]; deleted.State != "not_found" || deleted.Quota != nil || deleted.USD != nil || deleted.CapturedAt != now.Unix() {
		t.Fatalf("soft-deleted account retained an available balance: %+v", deleted)
	}
	if groups[11] != b {
		t.Fatal("transferred account leaked to old group")
	}
	if _, err := source.Exec("DROP TABLE users"); err != nil {
		t.Fatal(err)
	}
	collect(now.Add(6*time.Minute), true)
	got, _ = view()
	if got[11].State != "stale" || got[11].CapturedAt != now.Unix() || got[14].State != "failed" || got[14].USD != nil {
		t.Fatal("failed refresh pretended to verify current balance", got)
	}
	customerMoneyTestAmount(t, got[11].USD, 5)
	if got[17].USD != nil || got[17].Quota != nil {
		t.Fatal("source failure restored a deleted account's balance")
	}
}

func TestCustomerHealthMoneyPatternSourceReport(t *testing.T) {
	ctx := context.Background()
	m := newTestMonitor(t)
	source := customerMoneyTestSource(t, m)
	// A frozen Wednesday makes the weekday/weekend and yesterday comparisons deterministic.
	day := time.Date(2026, 2, 11, 0, 0, 0, 0, cstLocation).Unix()
	now := time.Unix(day+12*3600+2*60, 0)
	groupA := customerMoneyTestMember(t, m, "Alpha", 11, 12)
	groupB := customerMoneyTestMember(t, m, "Beta", 21)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := source.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO users(id,quota) VALUES(11,1500000),(12,0),(21,-125000)")
	if err := m.runCustomerHealthBalanceTurn(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	charge := func(ts, id, kind, q int64) {
		exec("INSERT INTO logs(created_at,user_id,type,quota) VALUES(?,?,?,?)", ts, id, kind, q*quotaPerUSD)
	}
	for age := int64(0); age < customerMoneyDays; age++ {
		d := day - age*86400
		net := int64(100)
		if customerMoneyClass(d) == "weekend" {
			net = 25
		}
		switch age {
		case 0:
			net = 180
		case 1:
			net = 105
		case 7:
			net = 98
		}
		charge(d+9*3600, 11, 2, net-9)
		charge(d+4*3600, 12, 2, 10)
		charge(d+6*3600, 12, 6, 1)
		charge(d+12*3600, 11, 2, 70)
		charge(d+9*3600, 21, 2, net*10)
		charge(d+16*3600, 21, 2, 350)
		charge(d+7*3600, 11, 1, 1000)
		exec("INSERT INTO logs(created_at,user_id,type,quota,token_name,content) VALUES(?,?,2,?,'模型测试','模型测试')", d+8*3600, 11, 1000*quotaPerUSD)
	}
	ids := []int64{11, 12, 21}
	readSource := func(slice customerMoneySlice) {
		t.Helper()
		rows, err := m.readCustomerMoneySource(ctx, slice)
		if err != nil {
			t.Fatal(err)
		}
		if err = m.storeDB.Transaction(func(tx *gorm.DB) error { return publishCustomerMoney(tx, slice, rows, now.Unix()) }); err != nil {
			t.Fatal(err)
		}
	}
	// First interval uses the scheduler and shared source admission as in service.
	worked, err := m.runCustomerHealthMoneyTurn(ctx, now)
	if err != nil || !worked {
		t.Fatal("first scheduled money slice", worked, err)
	}
	for d := day - 13*86400; d <= day; d += 86400 {
		limit := d + 86400
		if d == day {
			limit = d + 12*3600
		}
		for start := d; start < limit; start += 3600 {
			if d == day && start == d {
				continue
			}
			readSource(customerMoneySlice{day: d, from: start, to: start + 3600, ids: ids})
		}
	}
	if err := m.saveCustomerHealthSourceCursor(day, day+12*3600); err != nil {
		t.Fatal(err)
	}
	m.cfg.LocalSnapshotOnly = true
	read := customerMoneyTestReport(t, m)
	read("", 401)
	lookup := func(label string) (CustomerHealthRow, CustomerHealthRow) {
		t.Helper()
		report := read(label, 200)
		if len(report.Rows) != 2 {
			t.Fatal("two-company report missing")
		}
		var a, b CustomerHealthRow
		for _, r := range report.Rows {
			if r.GroupID == groupA {
				a = r
			}
			if r.GroupID == groupB {
				b = r
			}
		}
		return a, b
	}
	a, b := lookup("growth")
	customerMoneyTestAmount(t, a.SpendPattern.TypicalUSD, 100)
	customerMoneyTestAmount(t, a.SpendPattern.LowerUSD, 70)
	customerMoneyTestAmount(t, a.SpendPattern.TodayUSD, 180)
	customerMoneyTestAmount(t, a.TodaySpendUSD, 180)
	customerMoneyTestAmount(t, a.SpendPattern.Yesterday.NetUSD, 105)
	customerMoneyTestAmount(t, a.SpendPattern.LastWeek.NetUSD, 98)
	customerMoneyTestAmount(t, b.SpendPattern.TypicalUSD, 1000)
	customerMoneyTestAmount(t, b.SpendPattern.Weekday.Full.MedianUSD, 1350)
	customerMoneyTestAmount(t, a.SpendPattern.Weekend.SameTime.MedianUSD, 25)
	customerMoneyTestAmount(t, a.SpendPattern.Weekend.Full.MedianUSD, 95)
	if a.SpendPattern.Low || b.SpendPattern.Low || a.SpendPattern.Weekday.SameTime.N != 9 || a.SpendPattern.Weekend.SameTime.N != 4 || len(a.SpendPattern.Days) != 14 {
		t.Fatalf("growth or sample counts %+v", a.SpendPattern)
	}
	// Independent raw source reconciliation deliberately does not use either
	// collector SQL or the report aggregation. The fixture marks excluded rows.
	for _, r := range []CustomerHealthRow{a, b} {
		for _, d := range r.SpendPattern.Days {
			var gross, refund int64
			var lo, hi int64 = 11, 12
			if r.GroupID == groupB {
				lo, hi = 21, 21
			}
			err := source.QueryRow(`SELECT SUM(CASE WHEN type=2 THEN quota ELSE 0 END),SUM(CASE WHEN type=6 THEN quota ELSE 0 END)
   FROM logs WHERE created_at>=? AND created_at<? AND user_id BETWEEN ? AND ? AND token_name IS NULL`, d.DayTs, d.ThroughTs, lo, hi).Scan(&gross, &refund)
			if err != nil {
				t.Fatal(err)
			}
			customerMoneyTestAmount(t, d.SpendUSD, float64(gross)/quotaPerUSD)
			customerMoneyTestAmount(t, d.RefundUSD, float64(refund)/quotaPerUSD)
			customerMoneyTestAmount(t, d.NetUSD, float64(gross-refund)/quotaPerUSD)
		}
	}
	change := func(d, net int64) {
		exec("UPDATE logs SET quota=? WHERE user_id=11 AND type=2 AND created_at=?", (net-9)*quotaPerUSD, d+9*3600)
		readSource(customerMoneySlice{day: d, from: d + 9*3600, to: d + 10*3600, ids: ids, repair: true})
	}
	change(day, 102)
	a, _ = lookup("")
	if a.SpendPattern.Low {
		t.Fatal("normal decline alerted")
	}
	change(day, 40)
	a, _ = lookup("low")
	if !a.SpendPattern.Low || len(a.SpendPattern.ReferenceDates) != 9 {
		t.Fatal("significant decline lost", a.SpendPattern)
	}
	change(day-7*86400, 42)
	a, _ = lookup("")
	if a.SpendPattern.Low || a.SpendPattern.Reason != "与上周同期接近" {
		t.Fatal("single comparable low day", a.SpendPattern)
	}
	change(day-7*86400, 98)
	change(day, 100)
	charge(day+9*3600+2, 11, 6, 60)
	readSource(customerMoneySlice{day: day, from: day + 9*3600, to: day + 10*3600, ids: ids, repair: true})
	a, _ = lookup("")
	if a.SpendPattern.Low || a.SpendPattern.Reason != "退款主导净消耗下降" {
		t.Fatal("refund alone alerted", a.SpendPattern)
	}
	exec("DELETE FROM logs WHERE created_at=? AND type=6", day+9*3600+2)
	change(day, 40)
	if err = m.storeDB.Model(&CustomerHealthMoneyDay{}).Where("user_id=? AND day_ts=?", 12, day).Update("through_ts", day+10*3600).Error; err != nil {
		t.Fatal(err)
	}
	a, _ = lookup("")
	if a.SpendPattern.Low || a.SpendPattern.Reason != "今日金额覆盖落后" {
		t.Fatal("uncovered tail considered current", a.SpendPattern)
	}
	for from := day + 10*3600; from < day+12*3600; from += 3600 {
		readSource(customerMoneySlice{day: day, from: from, to: from + 3600, ids: []int64{12}})
	}
	change(day, 95)
	a, _ = lookup("corrected")
	if a.SpendPattern.Low || a.SpendPattern.Reason != "净消耗达到本公司预警下限" || *a.SpendPattern.TodayUSD >= *a.SpendPattern.Weekday.SameTime.P25USD {
		t.Fatal("corrected amount below the usual range should clear the alert", a.SpendPattern)
	}
	customerMoneyTestAmount(t, a.SpendPattern.TodayUSD, 95)
	// Cold means a new SQLite connection to the sealed fixture, not evicted OS cache.
	if dir := os.Getenv("CUSTOMER_HEALTH_PATTERN_EVIDENCE"); dir != "" {
		durations := map[string][]float64{"cold": {}, "hot": {}}
		for i := 0; i < 12; i++ {
			r := &Monitor{cfg: m.cfg}
			reopened, err := gorm.Open(sqlite.Open(sqliteReadOnlyDSN(m.cfg.StorePath)), &gorm.Config{})
			if err != nil {
				t.Fatal(err)
			}
			r.storeDB = reopened
			var elapsed time.Duration
			fetch := customerMoneyTestReport(t, r, &elapsed)
			for _, mode := range []string{"cold", "hot"} {
				res := fetch("", 200)
				durations[mode] = append(durations[mode], float64(elapsed.Microseconds())/1000)
				if len(res.Rows) != 2 {
					t.Fatal("cold/warm parity")
				}
			}
			dbc, _ := reopened.DB()
			if err = dbc.Close(); err != nil {
				t.Fatal(err)
			}
		}
		bytes, err := json.Marshal(durations)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "handler-times.json"), bytes, 0600); err != nil {
			t.Fatal(err)
		}
		for _, mode := range []string{"cold", "hot"} {
			t.Logf("%s n=%d p50_ms=%.3f p95_ms=%.3f", mode, len(durations[mode]), *ggQuantile(durations[mode], .5), *ggQuantile(durations[mode], .95))
		}
	}
	path := m.cfg.StorePath
	db, err := m.storeDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	m.closeLocalWriteScheduler()
	m.closeQueuedWriteStore()
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	original := m
	m = &Monitor{cfg: original.cfg}
	m.cfg.StoreBackupDir = t.TempDir()
	m.cfg.UsageFactsStorePath = path
	if _, err = PrepareCompressedMigrationSnapshot(ctx, path, path, m.cfg.StoreBackupDir, path, path); err != nil {
		t.Fatal(err)
	}
	if err = VerifyStoreIntegrityForMaintenance(ctx, path); err != nil {
		t.Fatal(err)
	}
	if err = m.openStore(path); err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	read = customerMoneyTestReport(t, m)
	a, b = lookup("")
	customerMoneyTestAmount(t, a.SpendPattern.TodayUSD, 95)
	customerMoneyTestAmount(t, a.Members[0].Balance.USD, 3)
	prevA, prevB := a.SpendPattern.MembershipFingerprint, b.SpendPattern.MembershipFingerprint
	if err = m.storeDB.Model(&CustomerHealthMember{}).Where("user_id=12").Update("group_id", groupB).Error; err != nil {
		t.Fatal(err)
	}
	a, b = lookup("")
	customerMoneyTestAmount(t, a.SpendPattern.TodayUSD, 86)
	customerMoneyTestAmount(t, b.SpendPattern.TodayUSD, 1809)
	if a.SpendPattern.MembershipFingerprint == prevA || b.SpendPattern.MembershipFingerprint == prevB {
		t.Fatal("stale memberships")
	}
	if err = m.storeDB.Create(&CustomerHealthMember{UserID: 31, GroupID: groupA}).Error; err != nil {
		t.Fatal(err)
	}
	a, b = lookup("")
	if a.SpendPattern.TodayUSD != nil || a.SpendPattern.Low || b.SpendPattern.TodayUSD == nil {
		t.Fatal("unproven member treated as zero")
	}
	// With only yesterday certified, the report still has actual amounts for
	// Beta and its users. Neither the full day nor the noon result is a baseline.
	if err = m.storeDB.Where("day_ts < ?", day-86400).Delete(&CustomerHealthMoneyDay{}).Error; err != nil {
		t.Fatal(err)
	}
	_, b = lookup("sparse")
	p := b.SpendPattern
	if p.Low || p.TypicalUSD != nil || p.LowerUSD != nil || p.Reason != "可比日期不足" {
		t.Fatalf("one comparable day produced a conclusion: %+v", p)
	}
	for _, stats := range []CustomerHealthMoneyStats{p.Weekday.Full, p.Weekday.SameTime} {
		if stats.N != 1 || stats.MedianUSD != nil || stats.P25USD != nil || stats.P75USD != nil {
			t.Fatalf("one observed amount counted as a distribution: %+v", stats)
		}
	}
	customerMoneyTestAmount(t, p.Yesterday.NetUSD, 1059)
	customerMoneyTestAmount(t, p.Days[customerMoneyDays-2].NetUSD, 1409)
	if !strings.Contains(p.Summary, "昨天截至 12:00 实测 1059.00 美元") || !strings.Contains(p.Summary, "昨天全天 1409.00 美元") || strings.Contains(p.Summary, "通常") {
		t.Fatalf("sparse summary: %s", p.Summary)
	}
}
