package monitor

import (
	"math/rand/v2"
	"testing"
)

// ledgerTestAccount is a month of fictional activity: several API tokens used
// on some days only, amounts in fractions of a cent, wallet movements (also
// fractional and negative), refunds and subscription-paid usage.
func ledgerTestAccount(seed uint64, n int) ledgerAccount {
	rnd := rand.New(rand.NewPCG(seed, seed*7+1))
	a := ledgerAccount{month: "test", uid: 7, openRaw: 123456789, tokenNames: map[int64]string{}}
	a.openCents = simpleHalfUpCents(a.openRaw)
	a.weekOff = int(seed % 7)
	tokens := 1 + rnd.IntN(6)
	for d := range n {
		day := newLedgerRawDay()
		for id := int64(1); id <= int64(tokens); id++ {
			if rnd.IntN(3) == 0 {
				continue // not used that day
			}
			c := rnd.Int64N(40 * simpleCent)
			if rnd.IntN(4) == 0 {
				c = rnd.Int64N(simpleCent) // less than a cent
			}
			day.tokC[id] += c
			day.consume += c
			day.requests += 1 + rnd.Int64N(9)
			if rnd.IntN(8) == 0 {
				r := rnd.Int64N(c + 1)
				day.tokR[id] += r
				day.refund += r
			}
			if id == 1 && rnd.IntN(3) == 0 {
				day.subC[id] += rnd.Int64N(10 * simpleCent)
			}
		}
		if rnd.IntN(6) == 0 {
			delta := rnd.Int64N(500*simpleCent) - 50*simpleCent
			if rnd.IntN(2) == 0 {
				delta = delta / simpleCent * simpleCent // most top-ups are whole cents
			}
			day.events = append(day.events, simpleEvent{ID: int64(d*10 + 1), UserID: 7, At: int64(d * 86400), Delta: delta, Kind: "recharge"})
		}
		a.days = append(a.days, day)
	}
	return a
}

// ledgerCheckDays checks what every day bill must satisfy.
func ledgerCheckDays(t *testing.T, a ledgerAccount, days []ledgerDay) {
	t.Helper()
	open := a.openCents
	for d, day := range days {
		u := day.user
		var credit, tc, tr int64
		for _, c := range u.credits {
			credit += c.cents
		}
		for _, row := range u.tokenRows {
			if row.consume < 0 || row.refund < 0 {
				t.Fatalf("day %d negative token amount %+v", d+1, row)
			}
			if row.consume != 0 && a.days[d].tokC[row.id] == 0 || row.refund != 0 && a.days[d].tokR[row.id] == 0 {
				t.Fatalf("day %d token %d shows an amount without usage", d+1, row.id)
			}
			tc += row.consume
			tr += row.refund
		}
		for _, tok := range day.sub.Tokens {
			if tok.ConsumeCents < 0 || tok.ConsumeCents != 0 && a.days[d].subC[tok.TokenID] == 0 {
				t.Fatalf("day %d subscription token %+v", d+1, tok)
			}
		}
		if u.opening != open || u.closing != u.opening+credit-u.consume+u.refund || tc != u.consume || tr != u.refund || u.consume < 0 || u.refund < 0 {
			t.Fatalf("day %d does not reconcile: %+v", d+1, u)
		}
		open = u.closing
	}
}

// Day bills are issued once: computing more days never changes earlier ones,
// every day reconciles, and every amount stays within a cent of its exact
// value (balances, running totals of the month and day amounts).
func TestLedgerOnline(t *testing.T) {
	var wide, total int
	var maxDev int64
	var notes []string
	for seed := range uint64(300) {
		a := ledgerTestAccount(seed, 31)
		var st ledgerStats
		full, err := ledgerBuild(a, &st)
		if err != nil {
			t.Fatal(seed, err)
		}
		ledgerCheckDays(t, a, full)
		ex := ledgerExactOf(a)
		for d, day := range full {
			if !simpleWithinCent(day.user.closing, ex.b[d]) {
				t.Fatalf("seed %d day %d balance %d vs exact %d", seed, d+1, day.user.closing, ex.b[d])
			}
		}
		for _, n := range []int{1, 9, 30} {
			b := a
			b.days = a.days[:n]
			part, err := ledgerBuild(b, &ledgerStats{})
			if err != nil {
				t.Fatal(seed, err)
			}
			for d := range part {
				if periodAmountsOfDay(part[d]) != periodAmountsOfDay(full[d]) {
					t.Fatalf("seed %d day %d changes when later days are added", seed, d+1)
				}
			}
		}
		notes = append(notes, st.Notes...)
		wide += st.Wide
		total += st.Days
		maxDev = max(maxDev, st.MaxDev)
	}
	// Balances are always within a cent (checked above). A day, week or month
	// amount more than a cent away is possible (days are issued before later
	// days are known); on these deliberately harsh accounts (many amounts
	// under a cent) it must stay rare and under two cents.
	if wide*50 > total || maxDev >= 2*simpleCent {
		t.Fatalf("%d amounts over a cent in %d account-days, largest %d quota", wide, total, maxDev)
	}
	t.Logf("%d amounts over a cent in %d account-days, largest %d quota %v", wide, total, maxDev, notes)
}

func periodAmountsOfDay(d ledgerDay) string {
	u := d.user
	return periodAmounts(monthlyStatement{Members: []monthlyMemberStatement{ledgerMemberForTest(u)}}, &simpleSubscriptionBill{Users: []simpleSubscriptionUser{d.sub}})
}

func ledgerMemberForTest(u periodUser) monthlyMemberStatement {
	money := func(c int64) string { return monthlyQuotaMoney(c * simpleCent) }
	m := monthlyMemberStatement{UserID: u.id, Opening: money(u.opening), Closing: money(u.closing),
		Consumption: monthlyConsumption{Amount: money(u.consume), Refund: money(u.refund), Requests: u.requests}}
	for _, t := range u.tokenRows {
		m.TokenConsumption = append(m.TokenConsumption, monthlyTokenConsumption{TokenID: t.id, Amount: money(t.consume), Refund: money(t.refund)})
	}
	return m
}

// An issued monthly bill is split into days that add up to it exactly.
func TestLedgerIssuedSplit(t *testing.T) {
	var st ledgerStats
	defer func() {
		if st.Wide*100 > st.Days || st.MaxDev >= 2*simpleCent {
			t.Errorf("%d amounts over a cent in %d account-days, largest %d quota", st.Wide, st.Days, st.MaxDev)
		}
		t.Logf("%d amounts over a cent in %d account-days, largest %d quota %v", st.Wide, st.Days, st.MaxDev, st.Notes[:min(5, len(st.Notes))])
	}()
	for seed := range uint64(200) {
		a := ledgerTestAccount(seed+1000, 30)
		online, err := ledgerBuild(a, &ledgerStats{})
		if err != nil {
			t.Fatal(err)
		}
		// The issued bill: the month's totals, with the tokens rounded on their
		// own (as an older monthly bill did) and one cent moved between them.
		is := &ledgerIssued{credits: make([][]periodCredit, len(a.days)), tokC: map[int64]int64{}, tokR: map[int64]int64{}, subC: map[int64]int64{}, subR: map[int64]int64{}}
		exactC, exactS := map[int64]int64{}, map[int64]int64{}
		for d, day := range online {
			is.consume += day.user.consume
			is.refund += day.user.refund
			is.closing = day.user.closing
			is.credits[d] = day.user.credits
			for _, r := range day.user.tokenRows {
				is.tokR[r.id] += r.refund
			}
			for id, v := range a.days[d].tokC {
				exactC[id] += v
			}
			for id, v := range a.days[d].subC {
				exactS[id] += v
			}
		}
		ids := ledgerSortedIDs(exactC)
		parts := make([]int64, len(ids))
		for i, id := range ids {
			parts[i] = exactC[id]
		}
		cents := periodAllocate(is.consume, parts)
		for i, id := range ids {
			is.tokC[id] = cents[i]
		}
		for id, v := range exactS {
			is.subC[id] = simpleHalfUpCents(v)
		}
		a.issued = is
		days, err := ledgerBuild(a, &st)
		if err != nil {
			t.Fatal(seed, err)
		}
		ledgerCheckDays(t, a, days)
		sumC, sumS := map[int64]int64{}, map[int64]int64{}
		var consume int64
		for _, d := range days {
			consume += d.user.consume
			for _, r := range d.user.tokenRows {
				sumC[r.id] += r.consume
			}
			for _, tok := range d.sub.Tokens {
				sumS[tok.TokenID] += tok.ConsumeCents
			}
		}
		ex := ledgerExactOf(a)
		for d, day := range days {
			if !simpleWithinCent(day.user.closing, ex.b[d]) {
				t.Fatalf("seed %d day %d balance %d vs exact %d", seed, d+1, day.user.closing, ex.b[d])
			}
		}
		if consume != is.consume || days[len(days)-1].user.closing != is.closing {
			t.Fatalf("seed %d days do not add up to the month", seed)
		}
		for id, v := range is.tokC {
			if sumC[id] != v {
				t.Fatalf("seed %d token %d days %d month %d", seed, id, sumC[id], v)
			}
		}
		for id, v := range is.subC {
			if sumS[id] != v {
				t.Fatalf("seed %d subscription token %d days %d month %d", seed, id, sumS[id], v)
			}
		}
	}
}

func TestLedgerSplit(t *testing.T) {
	x, err := ledgerSplit(5, []int64{2 * simpleCent, 2*simpleCent + 2600, 0}, []int64{2 * simpleCent, 2*simpleCent + 2600, 100}, []int64{2 * simpleCent, 2*simpleCent + 2600, 0})
	if err != nil || x[0]+x[1]+x[2] != 5 || x[0] != 2 || x[1] != 3 || x[2] != 0 {
		t.Fatal(x, err)
	}
	if _, err := ledgerSplit(1, nil, nil, nil); err == nil {
		t.Fatal("an amount without token usage must be rejected")
	}
	if x, err := ledgerSplit(0, []int64{simpleCent}, []int64{simpleCent}, []int64{simpleCent}); err != nil || x[0] != 0 {
		t.Fatal(x, err)
	}
	if lo, hi := centRange(-7500, 1); lo != -2 || hi != -1 {
		t.Fatal(lo, hi)
	}
}
