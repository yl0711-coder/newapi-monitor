package monitor

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

func customerMoneyTestMinuteSource(t *testing.T, m *Monitor) *sql.DB {
	t.Helper()
	src := newFakeProdDB(t)
	var seq int
	var name, file string
	if err := src.QueryRow("PRAGMA database_list").Scan(&seq, &name, &file); err != nil {
		t.Fatal(err)
	}
	driverName := fmt.Sprintf("quota-witness-%d", usageCountingDriverID.Add(1))
	sql.Register(driverName, modelFRTSQLDriver{src.Driver()})
	db, err := sql.Open(driverName, file)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	m.prodDB = db
	return src
}

func TestCustomerHealthMoneyQuotaCompleteness(t *testing.T) {
	for _, path := range []string{"direct", "minute"} {
		t.Run(path, func(t *testing.T) {
			m := newTestMonitor(t)
			m.cfg.CustomerHealthSourceEnabled = true
			src := customerMoneyTestMinuteSource(t, m)
			var err error
			day := time.Date(2026, 12, 7, 0, 0, 0, 0, cstLocation).Unix()
			end := day + 900
			now := time.Unix(end+120, 0)
			slice := customerMoneySlice{day: day, from: day, to: end}
			// Single NULL, explicit zero, mixed deduction, known deduction,
			// mixed refund, and a NULL-only refund that the old sampler omitted.
			for i := int64(1); i <= 6; i++ {
				slice.ids = append(slice.ids, i)
			}
			add := func(id, kind int64, amount any) {
				t.Helper()
				if _, err := src.Exec("INSERT INTO logs(user_id,created_at,type,model_name,quota,prompt_tokens,completion_tokens) VALUES(?,?,?,'m',?,4,1)", id, day+65, kind, amount); err != nil {
					t.Fatal(err)
				}
			}
			add(1, 2, nil)
			add(2, 2, 0)
			add(3, 2, 40*quotaPerUSD)
			add(4, 2, 40*quotaPerUSD)
			add(5, 2, 40*quotaPerUSD)
			add(6, 6, nil)
			for age := 1; age <= 13; age++ {
				d := day - int64(age)*86400
				var buckets []CustomerHealthMoneyBucket
				for _, id := range slice.ids {
					buckets = append(buckets, CustomerHealthMoneyBucket{UserID: id, BucketTs: d, SpendQuota: 100 * quotaPerUSD})
				}
				if err := publishCustomerMoney(m.storeDB, customerMoneySlice{day: d, from: d, to: d + 86400, ids: slice.ids}, buckets, d+86400); err != nil {
					t.Fatal(err)
				}
			}
			if err := m.saveCustomerHealthSourceCursor(day, end); err != nil {
				t.Fatal(err)
			}
			if _, ok, err := customerMoneyLocalRows(m.storeDB, slice); err != nil || ok {
				t.Fatal("old certificate silently certified NULL-only refund", ok, err)
			}
			publish := func() {
				t.Helper()
				var rows []CustomerHealthMoneyBucket
				var err error
				if path == "direct" {
					rows, err = m.readCustomerMoneySource(t.Context(), slice)
				} else {
					if _, err = m.sampleCustomerHealthRangeLow(t.Context(), day, end); err != nil {
						t.Fatal(err)
					}
					var ok bool
					rows, ok, err = customerMoneyLocalRows(m.storeDB, slice)
					if !ok {
						t.Fatal("local minute coverage missing", err)
					}
				}
				if err != nil {
					t.Fatal(err)
				}
				if err = m.storeDB.Transaction(func(tx *gorm.DB) error { return publishCustomerMoney(tx, slice, rows, now.Unix()) }); err != nil {
					t.Fatal(err)
				}
				slice.repair = true
			}
			verify := func(unknown map[int64]bool) {
				t.Helper()
				var view []CustomerHealthRow
				for _, id := range slice.ids {
					view = append(view, CustomerHealthRow{GroupID: id, Members: []CustomerHealthMember{{UserID: id}}})
				}
				m.attachCustomerHealthSpendBatch(t.Context(), view, day, end, now)
				if path == "minute" {
					for _, r := range view {
						if (r.TodaySpendUSD == nil) != unknown[r.GroupID] {
							t.Fatalf("minute subtotal for user %d, missing=%v", r.GroupID, r.TodaySpendUSD == nil)
						}
					}
				}
				m.attachCustomerHealthMoney(t.Context(), view, day, end, now)
				for _, r := range view {
					p := r.SpendPattern
					if unknown[r.GroupID] {
						if p.Low || r.TodaySpendUSD != nil || r.Members[0].TodaySpendUSD != nil || p.TodayUSD != nil || p.Days[13].NetUSD != nil || p.Reason != "同期扣费或退款额度缺失" || r.SpendState != customerHealthSpendPartial {
							t.Fatalf("user %d published incomplete amount: row=%+v pattern=%+v", r.GroupID, r, p)
						}
						continue
					}
					want := float64(40)
					if r.GroupID == 1 || r.GroupID == 2 || r.GroupID == 6 {
						want = 0
					}
					customerMoneyTestAmount(t, r.TodaySpendUSD, want)
					customerMoneyTestAmount(t, r.Members[0].TodaySpendUSD, want)
					customerMoneyTestAmount(t, p.TodayUSD, want)
					if !p.Low {
						t.Fatalf("known low net was hidden for user %d", r.GroupID)
					}
				}
			}
			publish()
			verify(map[int64]bool{1: true, 6: true})
			add(3, 2, nil)
			add(5, 6, nil)
			publish()
			verify(map[int64]bool{1: true, 3: true, 5: true, 6: true})
			if _, err = src.Exec("UPDATE logs SET quota=0 WHERE quota IS NULL"); err != nil {
				t.Fatal(err)
			}
			publish()
			verify(nil)
			t.Log("NULL-only charge/refund and mixed $40+NULL withheld; explicit zero and known $40 scored; late NULL withdrew both totals and alert, source correction restored them")
		})
	}
}

func TestCustomerHealthMoneyHistoricalMinuteRevision(t *testing.T) {
	m := newTestMonitor(t)
	src := customerMoneyTestMinuteSource(t, m)
	m.cfg.CustomerHealthSourceEnabled = true
	gid := customerMoneyTestMember(t, m, "history", 101)
	day := time.Date(2026, 12, 7, 0, 0, 0, 0, cstLocation).Unix()
	last := day - 7*86400
	bucket := last + 10*3600
	end := day + 12*3600
	now := time.Unix(end+120, 0)
	for age := 0; age < 14; age++ {
		d := day - int64(age)*86400
		amount := int64(100)
		through := d + 86400
		if age == 0 {
			amount, through = 40, end
		}
		if age == 7 {
			amount = 98
		}
		rows := []CustomerHealthMoneyBucket{{UserID: 101, BucketTs: d + 10*3600, SpendQuota: amount * quotaPerUSD}}
		if age == 7 {
			rows = append(rows, CustomerHealthMoneyBucket{UserID: 101, BucketTs: d + 14*3600, SpendQuota: 12 * quotaPerUSD})
		}
		if err := publishCustomerMoney(m.storeDB, customerMoneySlice{day: d, from: d, to: through, ids: []int64{101}}, rows, d+86400); err != nil {
			t.Fatal(err)
		}
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := src.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO logs(user_id,created_at,type,model_name,quota,prompt_tokens,completion_tokens) VALUES(101,?,2,'m',?,4,1)", bucket+1, 98*quotaPerUSD)
	check := func(want *int64) {
		t.Helper()
		report, err := m.buildCustomerHealthReport(t.Context(), now)
		if err != nil || len(report.Rows) != 1 || report.Rows[0].GroupID != gid || len(report.Rows[0].Members) != 1 {
			t.Fatal("expected current member in refreshed report", err)
		}
		p := report.Rows[0].SpendPattern
		if want == nil {
			if p.Low || p.LastWeek.NetUSD != nil || p.Days[6].NetUSD != nil {
				t.Fatalf("stale historical reference remained visible: %+v", p.LastWeek)
			}
		} else {
			customerMoneyTestAmount(t, p.LastWeek.NetUSD, float64(*want))
			customerMoneyTestAmount(t, p.Days[6].NetUSD, float64(*want+12))
			if !p.Low {
				t.Fatal("verified historical control was not used", p.Reason)
			}
		}
	}
	replay := func(width int64) {
		t.Helper()
		if _, err := m.sampleCustomerHealthRangeLow(t.Context(), bucket, bucket+width); err != nil {
			t.Fatal(err)
		}
	}
	reopen := func() {
		t.Helper()
		pool, err := m.storeDB.DB()
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.Close(); err != nil {
			t.Fatal(err)
		}
		db, err := gorm.Open(sqlite.Open(m.cfg.StorePath), &gorm.Config{})
		if err != nil {
			t.Fatal(err)
		}
		m = &Monitor{cfg: m.cfg, storeDB: db, prodDB: m.prodDB}
		pool, err = db.DB()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pool.Close() })
	}
	check(ptrInt64(98))
	exec("INSERT INTO logs(user_id,created_at,type,model_name,quota,prompt_tokens,completion_tokens) VALUES(101,?,6,'m',NULL,0,0)", bucket+2)
	replay(60)
	check(nil)
	// Verify the invalidation survives closing the main file and a new Monitor.
	reopen()
	check(nil)
	exec("UPDATE logs SET quota=? WHERE type=6", 3*quotaPerUSD)
	next, err := m.nextCustomerMoneySlice(t.Context(), now)
	if err != nil || !next.repair || next.from != bucket || next.to != bucket+900 {
		t.Fatal("wrong pending slice", next, err)
	}
	if ok, err := m.runCustomerHealthMoneyTurn(t.Context(), now); err != nil || !ok {
		t.Fatal("exact bucket reread failed", ok, err)
	}
	check(ptrInt64(95)) // a stale NULL in the minute DB cannot mask this independent correction
	replay(900)
	check(ptrInt64(95))
	exec("UPDATE logs SET quota=NULL WHERE type=6")
	replay(60)
	check(nil)
	exec("UPDATE logs SET quota=? WHERE type=6", 4*quotaPerUSD)
	replay(60)
	check(ptrInt64(94))
	t.Log("last week's 10:00 bucket: $98 -> missing -> SQLite restart -> $95 after targeted source reread -> missing -> $94 after minute replay; untouched archived $12 stayed in full-day total")

	member := func(path string, handler gin.HandlerFunc) {
		t.Helper()
		r := gin.New()
		r.POST(path, handler)
		body := fmt.Sprintf(`{"group_id":%d,"user_id":101}`, gid)
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatal("membership update", path, w.Code, w.Body.String())
		}
	}
	member("/customer-health/members/delete", m.removeCustomerHealthMember)
	if report, err := m.buildCustomerHealthReport(t.Context(), now); err != nil || len(report.Rows) != 0 {
		t.Fatal("removed member remained in the report", err)
	}
	exec("INSERT INTO logs(user_id,created_at,type,model_name,quota) VALUES(101,?,6,'m',NULL)", bucket+3)
	replay(60)
	member("/customer-health/members", m.addCustomerHealthMember)
	check(nil)
	reopen()
	check(nil)
	exec("UPDATE logs SET quota=? WHERE type=6 AND quota IS NULL", 2*quotaPerUSD)
	replay(60)
	check(ptrInt64(92))
	reopen()
	check(ptrInt64(92))
	t.Log("roster removal at $94; unknown refund while absent; rejoin and restart: last week incomplete, low=false; corrected $2 refund: $92 and low=true before and after restart")
}

func TestCustomerHealthMoneyMidnightFinalization(t *testing.T) {
	m := newTestMonitor(t)
	src := customerMoneyTestSource(t, m)
	customerMoneyTestMember(t, m, "midnight", 1)
	midnight := time.Date(2026, 12, 7, 0, 0, 0, 0, cstLocation).Unix()
	previous := midnight - 86400
	d := CustomerHealthMoneyDay{UserID: 1, DayTs: previous, Version: customerMoneyVersion, ThroughTs: midnight - 1800}
	if err := m.storeDB.Create(&d).Error; err != nil {
		t.Fatal(err)
	}
	turn := func(at int64) {
		t.Helper()
		ok, err := m.runCustomerHealthMoneyTurn(t.Context(), time.Unix(at, 0))
		if !ok || err != nil {
			t.Fatal("scheduler did not advance", ok, err)
		}
	}
	turn(midnight + 30)
	var published CustomerHealthMoneyDay
	if err := m.storeDB.Where("user_id=1 AND day_ts=?", previous).Take(&published).Error; err != nil || published.ThroughTs != midnight-900 {
		t.Fatal("premature yesterday tail", published.ThroughTs, err)
	}
	// Both rows arrive after the first read; their event times are in the tail.
	if _, err := src.Exec("INSERT INTO logs(created_at,type,user_id,quota) VALUES(?,2,1,?),(?,6,1,?)", midnight-80, 45*quotaPerUSD, midnight-1, 5*quotaPerUSD); err != nil {
		t.Fatal(err)
	}
	if s, err := m.nextCustomerMoneySlice(t.Context(), time.Unix(midnight+60, 0)); err != nil || s.to > midnight-900 {
		t.Fatal("tail scheduled before source finalization", s, err)
	}
	turn(midnight + 120)
	if err := m.storeDB.Where("user_id=1 AND day_ts=?", previous).Take(&published).Error; err != nil || published.ThroughTs != midnight {
		t.Fatal("yesterday tail not sealed", published.ThroughTs, err)
	}
	var b CustomerHealthMoneyBucket
	if err := m.storeDB.Where("bucket_ts=? AND user_id=1", midnight-900).Take(&b).Error; err != nil || b.SpendQuota != 45*quotaPerUSD || b.RefundQuota != 5*quotaPerUSD || b.UnknownQuota != 0 {
		t.Fatal("late source money", b, err)
	}
	t.Log("00:00:30 CST source through 23:58; stored through 23:45. At 00:02 sealed midnight: $45 charge - $5 refund = $40")
}

func TestCustomerHealthMoneySourceReadInterleavedMinute(t *testing.T) {
	m := newTestMonitor(t)
	// A deferred fallback allows a second writer between BEGIN and the
	// first proof read. A replay cannot recursively use the same scheduler.
	m.queuedWriteRetryAt = time.Now().Add(time.Minute)
	src := customerMoneyTestMinuteSource(t, m)
	customerMoneyTestMember(t, m, "interleave", 1)
	day := customerHealthDayStart(time.Now().Unix())
	now := time.Unix(day+3600+120, 0)
	slice := customerMoneySlice{ids: []int64{1}, day: day, from: day, to: day + customerMoneyStep}
	if _, err := src.Exec("INSERT INTO logs(user_id,created_at,type,model_name,quota) VALUES(1,?,2,'m',?)", day+1, 40*quotaPerUSD); err != nil {
		t.Fatal(err)
	}
	if err := publishCustomerMoney(m.storeDB, slice, []CustomerHealthMoneyBucket{{UserID: 1, BucketTs: day, NeedsCheck: true}}, now.Unix()-1); err != nil {
		t.Fatal(err)
	}
	if _, err := m.sampleCustomerHealthRangeLow(t.Context(), day, day+60); err != nil {
		t.Fatal(err)
	}
	// After the direct read, replay the very same minute, changing its money
	// but retaining its coverage mask, before the outer publisher reads SQLite.
	peer := &Monitor{cfg: m.cfg, storeDB: m.storeDB, prodDB: m.prodDB}
	defer peer.closeQueuedWriteStore()
	defer peer.closeLocalWriteScheduler()
	var proofReads int
	if err := m.storeDB.Callback().Query().Before("gorm:query").Register("test:replay_newer_minute", func(tx *gorm.DB) {
		if tx.Statement.Table != "customer_health_money_minute_coverages" {
			return
		}
		proofReads++
		if proofReads != 2 {
			return
		}
		if _, err := src.Exec("INSERT INTO logs(user_id,created_at,type,model_name,quota) VALUES(1,?,6,'m',NULL)", day+2); err != nil {
			t.Error(err)
			return
		}
		if _, err := peer.sampleCustomerHealthRangeLow(t.Context(), day, day+60); err != nil {
			t.Error(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if ok, err := m.runCustomerHealthMoneyTurn(t.Context(), now); err != nil || ok || proofReads != 2 {
		t.Fatal("stale direct read was accepted", ok, proofReads, err)
	}
	var b CustomerHealthMoneyBucket
	if err := m.storeDB.Where("user_id=1 AND bucket_ts=?", day).Take(&b).Error; err != nil || !b.NeedsCheck {
		t.Fatal("newer invalidation was overwritten", b, err)
	}
	if ok, err := m.runCustomerHealthMoneyTurn(t.Context(), now.Add(time.Second)); err != nil || !ok {
		t.Fatal("fresh source turn failed", ok, err)
	}
	if err := m.storeDB.Where("user_id=1 AND bucket_ts=?", day).Take(&b).Error; err != nil || b.NeedsCheck || b.UnknownQuota != 1 || b.SpendQuota != 40*quotaPerUSD {
		t.Fatal("fresh result lost unknown refund", b, err)
	}
	t.Log("same minute/mask replay between source read and save: stale $40 withheld, new turn preserved unknown refund")
}

func TestCustomerHealthMoneyReconcileNullableMinute(t *testing.T) {
	m := newTestMonitor(t)
	day := customerHealthDayStart(time.Now().Unix())
	slice := customerMoneySlice{ids: []int64{1}, day: day, from: day, to: day + customerMoneyStep}
	customerMoneyTestMember(t, m, "nullable", 1)
	if err := publishCustomerMoney(m.storeDB, slice, []CustomerHealthMoneyBucket{{UserID: 1, BucketTs: day, FromMinutes: true}}, day+customerMoneyStep); err != nil {
		t.Fatal(err)
	}
	if err := publishCustomerMoneyMinutes(m.storeDB, day, slice.to); err != nil {
		t.Fatal(err)
	}
	s := CapacityUserMinuteSample{BucketTs: day, UserID: 1, ChannelID: 1, TrafficClassVersion: stabilityTrafficClassificationVersion}
	if err := m.storeDB.Create(&s).Error; err != nil {
		t.Fatal(err)
	}
	for _, column := range []string{"quota", "refund_quota", "money_unknown_quota"} {
		t.Run(column, func(t *testing.T) {
			set := func(q string, args ...any) {
				t.Helper()
				if err := m.storeDB.Exec(q, args...).Error; err != nil {
					t.Fatal(err)
				}
			}
			set("UPDATE capacity_user_minute_samples SET quota=0,refund_quota=0,money_unknown_quota=0," + column + "=NULL")
			set("UPDATE customer_health_money_buckets SET from_minutes=1")
			var b CustomerHealthMoneyBucket
			read := func() CustomerHealthMoneyBucket {
				t.Helper()
				if err := m.storeDB.Where("user_id=1 AND bucket_ts=?", day).Take(&b).Error; err != nil {
					t.Fatal(err)
				}
				return b
			}
			if err := reconcileCustomerMoneyMinutes(m.storeDB, day+60, day+120, nil); err != nil || read().UnknownQuota != 1 {
				t.Fatal("partial replay certified NULL outside the replay", b, err)
			}
			set("UPDATE customer_health_money_buckets SET from_minutes=0,unknown_quota=0,needs_check=0,seen_minutes=0")
			if err := reconcileCustomerMoneyMinutes(m.storeDB, day, day+60, []CapacityUserMinuteSample{s}); err != nil || !read().NeedsCheck {
				t.Fatal("NULL inside replay was equated to known zero", b, err)
			}
		})
	}
}
