package monitor

import (
	"math"
	"testing"
	"time"
)

func TestCustomerHealthCompanyBalanceReport(t *testing.T) {
	// Report day is frozen; freshness of the balance cache follows the request clock.
	for _, reportDay := range []int{11, 14} {
		m := newTestMonitor(t)
		src := customerMoneyTestSource(t, m)
		alphaGroup := customerMoneyTestMember(t, m, "Alpha", 11, 12)
		betaGroup := customerMoneyTestMember(t, m, "Beta", 21)
		execSource := func(q string, args ...any) {
			t.Helper()
			if _, err := src.Exec(q, args...); err != nil {
				t.Fatal(err)
			}
		}
		local := func(q string, args ...any) {
			t.Helper()
			if err := m.storeDB.Exec(q, args...).Error; err != nil {
				t.Fatal(err)
			}
		}
		execSource("INSERT INTO users(id,quota) VALUES(11,?),(12,?),(21,?)", 59*quotaPerUSD, 40*quotaPerUSD, 100*quotaPerUSD)
		day := time.Date(2026, 2, reportDay, 0, 0, 0, 0, cstLocation).Unix()
		var days []CustomerHealthMoneyDay
		var buckets []CustomerHealthMoneyBucket
		for age := int64(0); age < customerMoneyDays; age++ {
			d := day - age*86400
			end := d + 86400
			if age == 0 {
				end = d + 43200
			}
			for _, id := range []int64{11, 12, 21} {
				days = append(days, CustomerHealthMoneyDay{UserID: id, DayTs: d, Version: customerMoneyVersion, ThroughTs: end})
			}
			daily, morning := int64(100), int64(40)
			if customerMoneyClass(d) == "weekend" {
				daily, morning = 10, 4
			}
			if age == 0 {
				morning = 1
			}
			// Alpha's noon baseline differs from its full day. Refunds belong to the second member.
			buckets = append(buckets, CustomerHealthMoneyBucket{UserID: 11, BucketTs: d + 3600, SpendQuota: morning * quotaPerUSD},
				CustomerHealthMoneyBucket{UserID: 21, BucketTs: d + 3600, SpendQuota: 2 * quotaPerUSD})
			if age != 0 {
				buckets = append(buckets, CustomerHealthMoneyBucket{UserID: 11, BucketTs: d + 13*3600, SpendQuota: (daily - morning + 2) * quotaPerUSD},
					CustomerHealthMoneyBucket{UserID: 12, BucketTs: d + 13*3600, RefundQuota: 2 * quotaPerUSD},
					CustomerHealthMoneyBucket{UserID: 21, BucketTs: d + 13*3600, SpendQuota: 18 * quotaPerUSD})
			}
		}
		if err := m.storeDB.CreateInBatches(days, 50).Error; err != nil {
			t.Fatal(err)
		}
		if err := m.storeDB.CreateInBatches(buckets, 50).Error; err != nil {
			t.Fatal(err)
		}
		minute := CapacityUserMinuteSample{BucketTs: day + 3600, UserID: 11, ChannelID: 1, ModelName: "balance-fixture",
			TrafficClassVersion: stabilityTrafficClassificationVersion, CustomerHealthVersion: customerHealthStabilityPolicyVersion,
			Success: 8, Failed: 2, CustomerHealthFailed: 2, Quota: quotaPerUSD}
		if err := m.storeDB.Create(&minute).Error; err != nil {
			t.Fatal(err)
		}
		if err := m.saveCustomerHealthSourceCursor(day, day+43200); err != nil {
			t.Fatal(err)
		}
		m.cfg.LocalSnapshotOnly = true
		read := customerMoneyTestReport(t, m)
		collect := func() {
			t.Helper()
			local("UPDATE customer_health_balances SET attempted_at=0 WHERE user_id IN (11,12,21)")
			if err := m.runCustomerHealthBalanceTurn(t.Context(), time.Now()); err != nil {
				t.Fatal(err)
			}
		}
		check := func(label, state string, verified int, usd float64) CustomerHealthRow {
			t.Helper()
			report := read("balance-"+label, 200)
			if len(report.Rows) != 2 {
				t.Fatalf("%s: wrong company count %d", label, len(report.Rows))
			}
			var alpha, beta CustomerHealthRow
			for _, r := range report.Rows {
				if r.Company == "Alpha" {
					alpha = r
				}
				if r.Company == "Beta" {
					beta = r
				}
			}
			b := alpha.CompanyBalance
			if b.State != state || b.VerifiedMembers != verified || b.Members != 2 {
				t.Fatalf("%s: Alpha %+v", label, b)
			}
			customerMoneyTestAmount(t, b.VerifiedUSD, usd)
			if beta.CompanyBalance.State != "sufficient" || beta.CompanyBalance.VerifiedMembers != 1 {
				t.Fatalf("%s: Beta %+v", label, beta.CompanyBalance)
			}
			customerMoneyTestAmount(t, beta.CompanyBalance.VerifiedUSD, 100)
			return alpha
		}
		setAlpha := func(totalQuota int64) {
			t.Helper()
			execSource("UPDATE users SET quota=? WHERE id=11", totalQuota-40*quotaPerUSD)
			collect()
		}
		setAlpha(100 * quotaPerUSD)
		if reportDay == 14 {
			a := check("weekend", "sufficient", 2, 100)
			if a.SpendPattern.DayType != "weekend" {
				t.Fatal(a.SpendPattern.DayType)
			}
			customerMoneyTestAmount(t, a.SpendPattern.Weekend.Full.MedianUSD, 10)
			continue
		}
		a := check("100", "sufficient", 2, 100)
		customerMoneyTestAmount(t, a.SpendPattern.Weekday.Full.MedianUSD, 100)
		customerMoneyTestAmount(t, a.SpendPattern.TypicalUSD, 40)
		if !a.SpendPattern.Low || a.StabilityPct == nil || *a.StabilityPct != 80 {
			t.Fatal("independent low usage or stability flag missing", a.SpendPattern.Reason, a.StabilityPct)
		}
		for _, tc := range []struct {
			label, state string
			q            int64
		}{
			{"120", "sufficient", 120 * quotaPerUSD}, {"80", "sufficient", 80 * quotaPerUSD},
			{"50", "sufficient", 50 * quotaPerUSD}, {"49999", "low", 50*quotaPerUSD - quotaPerUSD/1000},
			{"4999", "low", 50*quotaPerUSD - quotaPerUSD/100}, {"huge", "sufficient", 1234567890 * quotaPerUSD},
		} {
			setAlpha(tc.q)
			check(tc.label, tc.state, 2, float64(tc.q)/quotaPerUSD)
		}
		setAlpha(99 * quotaPerUSD)
		check("99", "sufficient", 2, 99)
		setAlpha(100 * quotaPerUSD)
		check("100", "sufficient", 2, 100)
		setAlpha(100*quotaPerUSD + quotaPerUSD/1000)
		check("100001", "sufficient", 2, 100.001)
		setAlpha(100*quotaPerUSD + quotaPerUSD/100)
		check("10001", "sufficient", 2, 100.01)
		setAlpha(0)
		check("zero", "low", 2, 0)
		setAlpha(-quotaPerUSD)
		check("negative", "low", 2, -1)
		execSource("UPDATE users SET quota=0 WHERE id=11")
		execSource("UPDATE users SET quota=? WHERE id=12", 1234*quotaPerUSD+quotaPerUSD/2)
		collect()
		check("grouped", "sufficient", 2, 1234.5)
		execSource("UPDATE users SET quota=NULL WHERE id=11")
		collect()
		check("grouped-partial", "partial", 1, 1234.5)
		execSource("UPDATE users SET quota=? WHERE id=12", 40*quotaPerUSD)
		collect()
		check("missing", "partial", 1, 40)
		setAlpha(100 * quotaPerUSD)
		local("UPDATE customer_health_balances SET captured_at=? WHERE user_id=11", time.Now().Unix()-4*customerBalanceInterval)
		check("stale", "partial", 1, 40)
		execSource("UPDATE users SET deleted_at=CURRENT_TIMESTAMP WHERE id=11")
		collect()
		check("deleted", "partial", 1, 40)
		execSource("UPDATE users SET deleted_at=NULL WHERE id=11")
		collect()
		t.Run("history-and-membership-refresh", func(t *testing.T) {
			local("UPDATE customer_health_money_buckets SET refund_quota=? WHERE user_id=12 AND bucket_ts<?", 3*quotaPerUSD, day)
			revised := check("revised-refund", "sufficient", 2, 100)
			customerMoneyTestAmount(t, revised.SpendPattern.Weekday.Full.MedianUSD, 99)
			local("UPDATE customer_health_members SET group_id=? WHERE user_id=12", betaGroup)
			next := read("balance-member-moved", 200)
			if len(next.Rows) != 2 {
				t.Fatal("expected both companies")
			}
			for _, row := range next.Rows {
				b := row.CompanyBalance
				switch row.GroupID {
				case alphaGroup:
					if b.Members != 1 || b.VerifiedMembers != 1 || b.State != "sufficient" {
						t.Fatal(b)
					}
					customerMoneyTestAmount(t, b.VerifiedUSD, 60)
					customerMoneyTestAmount(t, row.SpendPattern.Weekday.Full.MedianUSD, 102)
				case betaGroup:
					if b.Members != 2 || b.VerifiedMembers != 2 || b.State != "sufficient" {
						t.Fatal(b)
					}
					customerMoneyTestAmount(t, b.VerifiedUSD, 140)
					customerMoneyTestAmount(t, row.SpendPattern.Weekday.Full.MedianUSD, 17)
				default:
					t.Fatal("unexpected company")
				}
			}
			local("UPDATE customer_health_members SET group_id=? WHERE user_id=12", alphaGroup)
		})
		local("UPDATE customer_health_money_buckets SET spend_quota=0, refund_quota=0 WHERE user_id IN (11,12) AND bucket_ts<?", day)
		check("zero-baseline", "daily_spend_unknown", 2, 100)
		local("DELETE FROM customer_health_money_days WHERE user_id=12 AND day_ts<?", day-86400)
		check("sparse", "daily_spend_unknown", 2, 100)
	}
}

func TestCustomerHealthCompanyBalanceQuotaPrecision(t *testing.T) {
	member := func(id, q int64, state string) CustomerHealthMember {
		m := CustomerHealthMember{UserID: id}
		m.Balance = CustomerHealthMemberBalance{State: state, Quota: &q, CapturedAt: 1}
		return m
	}
	large := int64(1<<53) + 3
	p := CustomerHealthSpendPattern{DayType: "weekday"}
	p.Weekday.Full = customerFullDayMoneyStats([]int64{large - 3, large - 2, large, large + 1, large + 2, large + 4}, 5)
	for _, tc := range []struct {
		q    int64
		want string
	}{{large / 2, "low"}, {large/2 + 1, "sufficient"}, {large, "sufficient"}, {math.MinInt64, "low"}, {math.MaxInt64, "sufficient"}} {
		b := customerCompanyBalance([]CustomerHealthMember{member(1, tc.q, "current"), member(1, tc.q, "current"), member(0, 0, "missing")})
		b.compareDailySpend(p)
		if b.Members != 1 || b.VerifiedMembers != 1 || b.State != tc.want {
			t.Fatal(b)
		}
	}
	b := customerCompanyBalance([]CustomerHealthMember{member(1, math.MaxInt64, "current"), member(2, math.MaxInt64, "current")})
	b.compareDailySpend(p)
	if b.State != "sufficient" || *b.VerifiedUSD < 0 {
		t.Fatal(b)
	}
	for _, members := range [][]CustomerHealthMember{nil, {member(1, 3*quotaPerUSD, "not_found")}} {
		b := customerCompanyBalance(members)
		if b.State != "no_members" || b.VerifiedUSD != nil {
			t.Fatal(b)
		}
	}
	b = customerCompanyBalance([]CustomerHealthMember{member(1, 3*quotaPerUSD, "failed")})
	if b.State != "partial" || b.VerifiedUSD != nil || b.VerifiedMembers != 0 {
		t.Fatal(b)
	}
}

func TestCustomerHealthCompanyBalanceRequiresFreshAccountCheck(t *testing.T) {
	const now = int64(10000)
	quota := int64(3 * quotaPerUSD)
	for _, tc := range []struct {
		activeChecked bool
		at            int64
		want          string
	}{{true, now, "no_members"}, {true, now - 3*customerBalanceInterval - 1, "partial"}, {false, now, "partial"}} {
		for _, residue := range []*int64{nil, &quota} {
			member := CustomerHealthMember{UserID: 1}
			member.Balance = customerBalanceView(CustomerHealthBalance{State: "not_found", CapturedAt: tc.at, ActiveChecked: tc.activeChecked, Quota: residue}, now)
			if b := customerCompanyBalance([]CustomerHealthMember{member}); b.State != tc.want || b.VerifiedUSD != nil || member.Balance.USD != nil {
				t.Fatal(tc, b, member.Balance)
			}
		}
	}
}

func checkCustomerHealthHalfDayIndependentOfAlert(t *testing.T) {
	const now = 1800000000
	for _, q := range []int64{-1, 0, 49, 50, 80, 100, 120} {
		row := rvCustomer(now)
		row.Members[0].Balance.Quota = &q
		row.CompanyBalance = customerCompanyBalance(row.Members)
		row.CompanyBalance.compareDailySpend(row.SpendPattern)
		if (row.CompanyBalance.State == "low") != (q < 50) || row.CompanyBalance.quota.Int64() != q {
			t.Fatalf("quota %d: %v", q, row.CompanyBalance)
		}
		for _, inclusive := range []bool{false, true} {
			rule := acTestRule()
			rule.Kind, rule.Inclusive = "balance", inclusive
			f := acMoneyFact(rule, row, now)
			if f.Unknown || f.Hit != (q < 100 || inclusive && q == 100) {
				t.Fatalf("alarm %d %t: %+v", q, inclusive, f)
			}
		}
	}
}
