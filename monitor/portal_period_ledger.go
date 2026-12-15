package monitor

import (
	"fmt"
	"sort"
)

// Day ledger: the day bills of one account in one calendar month, in cents.
//
// From periodLedgerStart on, the monthly bill is the sum of its day bills; a
// day bill can be issued the day after and never changes. Before that, the
// day bills split the issued monthly bill exactly.
//
// Every amount is kept within one cent of its exact value where possible (a
// rare wider deviation is counted in ledgerStats, never hidden):
//   - balances: the exact balance carried forward from the logs;
//   - credits, consumption and refunds: cumulative from the 1st of the month,
//     so the days add up to the month without drift;
//   - API tokens: cumulative per token; a token without usage that day shows
//     0, and no amount is negative;
//   - the bills customers see: each day, each week (Monday to Sunday) and the
//     month are kept near their exact amounts, not only the running totals.
//
// opening + credits - consumption + refund = closing holds exactly every day.

// periodLedgerStart is a variable only so tests can move it.
var periodLedgerStart = "2026-12"

// ledgerRawDay is one account's exact activity on one CST day (quota).
type ledgerRawDay struct {
	consume, refund  int64 // paid by / returned to the wallet
	requests, tokens int64
	tokC, tokR       map[int64]int64 // wallet usage per API token
	subC, subR       map[int64]int64 // subscription-paid usage per API token
	events           []simpleEvent
}

// ledgerIssued is an issued monthly bill of one account (cents).
type ledgerIssued struct {
	closing, consume, refund int64
	credits                  [][]periodCredit // per day of the month
	tokC, tokR               map[int64]int64
	subC, subR               map[int64]int64
}

type ledgerAccount struct {
	month              string // for messages
	uid                int64
	name               string
	openRaw, openCents int64
	days               []ledgerRawDay // from the 1st of the month
	weekOff            int            // weekday of the 1st, Monday = 0
	tokenNames         map[int64]string
	issued             *ledgerIssued // nil: a month built from its days
}

// weekStart reports whether day d (0 = the 1st) starts a week within the month.
func (a ledgerAccount) weekStart(d int) bool { return d == 0 || (a.weekOff+d)%7 == 0 }

// weekEnd reports whether day d ends a week or the month.
func (a ledgerAccount) weekEnd(d int) bool { return d == len(a.days)-1 || (a.weekOff+d+1)%7 == 0 }

// ledgerDay is one account's day bill.
type ledgerDay struct {
	user periodUser
	sub  simpleSubscriptionUser
}

// ledgerStats counts amounts more than one cent from their exact value.
type ledgerStats struct {
	Days, Wide int
	MaxDev     int64 // quota
	Notes      []string
}

func (s *ledgerStats) dev(where string, cents, exact int64) {
	d := simpleAbs(cents*simpleCent - exact)
	s.MaxDev = max(s.MaxDev, d)
	if d > simpleCent {
		s.Wide++
		if len(s.Notes) < 50 {
			s.Notes = append(s.Notes, fmt.Sprintf("%s: %.4f", where, float64(cents*simpleCent-exact)/float64(simpleCent)))
		}
	}
}

// ledgerCum is a cumulative position from the 1st of the month.
type ledgerCum struct{ cr, k, r int64 }

// floorDiv rounds toward negative infinity.
func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// centWindow lists the cents within tol cents of q, nearest first.
func centWindow(q, tol int64) []int64 {
	lo := -floorDiv(-(q - tol*simpleCent), simpleCent)
	hi := floorDiv(q+tol*simpleCent, simpleCent)
	out := make([]int64, 0, hi-lo+1)
	for c := lo; c <= hi; c++ {
		out = append(out, c)
	}
	sort.SliceStable(out, func(i, j int) bool { return simpleAbs(out[i]*simpleCent-q) < simpleAbs(out[j]*simpleCent-q) })
	return out
}

// ledgerExact holds the exact cumulative amounts after each day.
type ledgerExact struct {
	cr, k, r, b []int64
}

func ledgerExactOf(a ledgerAccount) ledgerExact {
	n := len(a.days)
	e := ledgerExact{make([]int64, n), make([]int64, n), make([]int64, n), make([]int64, n)}
	var cr, k, r int64
	for d, day := range a.days {
		cr += simpleSumEvents(day.events)
		k += day.consume
		r += day.refund
		e.cr[d], e.k[d], e.r[d], e.b[d] = cr, k, r, a.openRaw+cr-k+r
	}
	return e
}

// ledgerCost compares roundings: first how far the balance terms go beyond a
// cent (the balance must stay within a cent), then how far the other amounts
// do (added up), then all deviations.
type ledgerCost struct{ safe, worst, sum int64 }

func (c ledgerCost) less(o ledgerCost) bool {
	if c.safe != o.safe {
		return c.safe < o.safe
	}
	return c.worst < o.worst || (c.worst == o.worst && c.sum < o.sum)
}

// balance adds terms that keep the balance within a cent.
func (c ledgerCost) balance(devs ...int64) ledgerCost {
	for _, d := range devs {
		c.safe = max(c.safe, simpleAbs(d)-simpleCent)
	}
	return c.add(devs...)
}

func (c ledgerCost) add(devs ...int64) ledgerCost {
	for _, d := range devs {
		d = simpleAbs(d)
		c.worst += max(0, d-simpleCent)
		c.sum += d
	}
	return c
}

// ledgerOptions lists the cumulative cents allowed after day d: an amount
// that did not move that day keeps its position, consumption and refunds
// never go back.
func ledgerOptions(exact int64, prev int64, moved, monotone bool, tol int64) []int64 {
	if !moved {
		return []int64{prev}
	}
	var out []int64
	for _, c := range centWindow(exact, tol) {
		if !monotone || c >= prev {
			out = append(out, c)
		}
	}
	return out
}

// ledgerTrack follows the running totals of the tokens of one amount
// (consumption, refunds, ...) through the days of a month.
// week holds the same since the start of the week.
type ledgerTrack struct{ exact, shown, weekExact, weekShown map[int64]int64 }

func newLedgerTrack() *ledgerTrack {
	return &ledgerTrack{exact: map[int64]int64{}, shown: map[int64]int64{}, weekExact: map[int64]int64{}, weekShown: map[int64]int64{}}
}

func (t *ledgerTrack) newWeek() { t.weekExact, t.weekShown = map[int64]int64{}, map[int64]int64{} }

// split shares total over the tokens used that day (already in exact) and
// returns the worst running-total deviation among them.
func (t *ledgerTrack) split(m map[int64]int64, total int64) ([]int64, []int64, int64, error) {
	ids := ledgerSortedIDs(m)
	var active, owe, day, week []int64
	for _, id := range ids {
		if m[id] != 0 {
			active = append(active, id)
			owe = append(owe, t.exact[id]-t.shown[id]*simpleCent)
			day = append(day, m[id])
			week = append(week, t.weekExact[id]-t.weekShown[id]*simpleCent)
		}
	}
	x, err := ledgerSplit(total, owe, day, week)
	if err != nil {
		return nil, nil, 0, err
	}
	var worst int64
	for i := range active {
		worst = max(worst, ledgerSplitDev(owe[i], day[i], week[i], x[i]))
	}
	return active, x, worst, nil
}

func (t *ledgerTrack) commit(ids, x []int64) map[int64]int64 {
	out := map[int64]int64{}
	for i, id := range ids {
		t.shown[id] += x[i]
		t.weekShown[id] += x[i]
		if x[i] != 0 {
			out[id] = x[i]
		}
	}
	return out
}

func (t *ledgerTrack) add(m map[int64]int64) {
	for id, v := range m {
		t.exact[id] += v
		t.weekExact[id] += v
	}
}

// tokenWorst is the worst token deviation a day total leads to (memoized).
func tokenWorst(t *ledgerTrack, m map[int64]int64, memo map[int64]int64, total int64) int64 {
	if w, ok := memo[total]; ok {
		return w
	}
	_, _, w, err := t.split(m, total)
	if err != nil {
		w = 1 << 40
	}
	memo[total] = w
	return w
}

// ledgerOnline chooses each day from the previous days only, so a day never
// depends on later days: the cumulative credits, consumption and refund
// nearest to their exact values that keep the balance within a cent, and
// that the tokens of the day can share without moving away from theirs.
func ledgerOnline(a ledgerAccount, ex ledgerExact) ([]ledgerCum, []map[int64]int64, []map[int64]int64, error) {
	out := make([]ledgerCum, len(a.days))
	tc, tr := make([]map[int64]int64, len(a.days)), make([]map[int64]int64, len(a.days))
	kt, rt := newLedgerTrack(), newLedgerTrack()
	prev, week, exWeek := ledgerCum{}, ledgerCum{}, ledgerCum{}
	for d, day := range a.days {
		if a.weekStart(d) {
			kt.newWeek()
			rt.newWeek()
			week = prev
			if d > 0 {
				exWeek = ledgerCum{ex.cr[d-1], ex.k[d-1], ex.r[d-1]}
			}
		}
		kt.add(day.tokC)
		rt.add(day.tokR)
		km, rm := map[int64]int64{}, map[int64]int64{}
		found := false
		// The amounts may move up to three cents away before the balance may
		// move more than one.
		for step := int64(1); step <= 5 && !found; step++ {
			tol, btol := min(step, 3), max(1, step-2)
			var best ledgerCum
			var bestCost ledgerCost
			for _, cr := range ledgerOptions(ex.cr[d], prev.cr, len(day.events) > 0, false, tol) {
				for _, k := range ledgerOptions(ex.k[d], prev.k, day.consume != 0, true, tol) {
					for _, r := range ledgerOptions(ex.r[d], prev.r, day.refund != 0, true, tol) {
						eb := (a.openCents+cr-k+r)*simpleCent - ex.b[d]
						if simpleAbs(eb) > btol*simpleCent {
							continue
						}
						ecr, ek, er := cr*simpleCent-ex.cr[d], k*simpleCent-ex.k[d], r*simpleCent-ex.r[d]
						// eb+ek, eb-ecr and eb-er are what the balance would be off if
						// only one amount moved on a later day: keeping them within a
						// cent keeps the balance within a cent on every later day.
						// The day and the week so far, as their bills show them.
						cost := ledgerCost{}.balance(eb, eb+ek, eb-ecr, eb-er).add(ecr, ek, er,
							(k-prev.k)*simpleCent-day.consume, (r-prev.r)*simpleCent-day.refund,
							(cr-week.cr)*simpleCent-(ex.cr[d]-exWeek.cr), (k-week.k)*simpleCent-(ex.k[d]-exWeek.k), (r-week.r)*simpleCent-(ex.r[d]-exWeek.r),
							tokenWorst(kt, day.tokC, km, k-prev.k), tokenWorst(rt, day.tokR, rm, r-prev.r))
						if !found || cost.less(bestCost) {
							best, bestCost, found = ledgerCum{cr, k, r}, cost, true
						}
					}
				}
			}
			if found {
				out[d] = best
			}
		}
		if !found {
			return nil, nil, nil, errSimpleReview(fmt.Sprintf("account %d day %d has no cent rounding", a.uid, d+1))
		}
		var err error
		if tc[d], err = ledgerTake(kt, day.tokC, out[d].k-prev.k); err == nil {
			tr[d], err = ledgerTake(rt, day.tokR, out[d].r-prev.r)
		}
		if err != nil {
			return nil, nil, nil, errSimpleReview(fmt.Sprintf("account %d day %d: %v", a.uid, d+1, err))
		}
		prev = out[d]
	}
	return out, tc, tr, nil
}

func ledgerTake(t *ledgerTrack, m map[int64]int64, total int64) (map[int64]int64, error) {
	ids, x, _, err := t.split(m, total)
	if err != nil {
		return nil, err
	}
	return t.commit(ids, x), nil
}

// ledgerSubOnline is the subscription-paid part, day by day: the account's
// running total within a cent of its exact value, chosen so the tokens stay
// near theirs.
func ledgerSubOnline(a ledgerAccount, pick func(ledgerRawDay) map[int64]int64) ([]map[int64]int64, error) {
	out := make([]map[int64]int64, len(a.days))
	t := newLedgerTrack()
	var exact, prev, week, exWeek int64
	for d, day := range a.days {
		if a.weekStart(d) {
			t.newWeek()
			week, exWeek = prev, exact
		}
		m := pick(day)
		t.add(m)
		var moved int64
		for _, v := range m {
			exact += v
			moved |= v
		}
		memo := map[int64]int64{}
		best, bestCost, found := prev, ledgerCost{}, false
		for tol := int64(1); tol <= 3 && !found; tol++ {
			for _, c := range ledgerOptions(exact, prev, moved != 0, true, tol) {
				var day int64
				for _, v := range m {
					day += v
				}
				cost := ledgerCost{}.add(c*simpleCent-exact, (c-prev)*simpleCent-day, (c-week)*simpleCent-(exact-exWeek), tokenWorst(t, m, memo, c-prev))
				if !found || cost.less(bestCost) {
					best, bestCost, found = c, cost, true
				}
			}
		}
		x, err := ledgerTake(t, m, best-prev)
		if !found || err != nil {
			return nil, errSimpleReview(fmt.Sprintf("account %d day %d subscription has no cent rounding", a.uid, d+1))
		}
		out[d], prev = x, best
	}
	return out, nil
}

// ledgerSplitDev is how far a share is from the token's targets.
func ledgerSplitDev(owe, day, week, x int64) int64 {
	x *= simpleCent
	return max(simpleAbs(owe-x), simpleAbs(day-x), simpleAbs(week-x))
}

// ledgerSplit shares total cents over the tokens used that day. owe is what
// each still owes for the month (exact running total minus cents shown so
// far), week the same for the week, and day its exact amount of the day: each
// share stays as close as possible to all three. Tokens without usage get
// nothing; no share is negative.
func ledgerSplit(total int64, owe, day, week []int64) ([]int64, error) {
	x := make([]int64, len(owe))
	if total == 0 {
		return x, nil
	}
	if len(owe) == 0 || total < 0 {
		return nil, errSimpleReview("day amount without token usage")
	}
	dev := func(i int, v int64) int64 { return ledgerSplitDev(owe[i], day[i], week[i], v) }
	var sum int64
	for i := range owe {
		mid := owe[i] + day[i] + week[i] - min(owe[i], day[i], week[i]) - max(owe[i], day[i], week[i])
		x[i] = max(0, simpleHalfUpCents(mid))
		sum += x[i]
	}
	pick := func(step int64) int {
		best := -1
		for i := range owe {
			if x[i]+step < 0 {
				continue
			}
			if best < 0 || dev(i, x[i]+step) < dev(best, x[best]+step) ||
				(dev(i, x[i]+step) == dev(best, x[best]+step) && step*(owe[i]-x[i]*simpleCent) > step*(owe[best]-x[best]*simpleCent)) {
				best = i
			}
		}
		return best
	}
	for ; sum < total; sum++ {
		x[pick(1)]++
	}
	for ; sum > total; sum-- {
		x[pick(-1)]--
	}
	return x, nil
}

// ledgerColumns lists the token IDs of a per-day map, sorted.
func ledgerColumns(days []ledgerRawDay, pick func(ledgerRawDay) map[int64]int64, extra map[int64]int64) []int64 {
	seen := map[int64]bool{}
	for _, d := range days {
		for id, v := range pick(d) {
			if v != 0 {
				seen[id] = true
			}
		}
	}
	for id, v := range extra {
		if v != 0 {
			seen[id] = true
		}
	}
	ids := make([]int64, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func pickTokC(d ledgerRawDay) map[int64]int64 { return d.tokC }
func pickTokR(d ledgerRawDay) map[int64]int64 { return d.tokR }
func pickSubC(d ledgerRawDay) map[int64]int64 { return d.subC }
func pickSubR(d ledgerRawDay) map[int64]int64 { return d.subR }

// ledgerCredits gives each wallet movement of the day its cents; the day's
// total is the change of the cumulative credits.
func ledgerCredits(a ledgerAccount, cum []ledgerCum) [][]periodCredit {
	out := make([][]periodCredit, len(a.days))
	var prev int64
	for d, day := range a.days {
		if a.issued != nil {
			out[d] = a.issued.credits[d]
			continue
		}
		parts := make([]int64, len(day.events))
		for i, e := range day.events {
			parts[i] = e.Delta
		}
		cents := periodAllocate(cum[d].cr-prev, parts)
		prev = cum[d].cr
		for i, e := range day.events {
			if cents[i] != 0 {
				out[d] = append(out[d], periodCredit{id: e.ID, at: e.At, cents: cents[i], kind: e.Kind, method: e.Method})
			}
		}
		sort.SliceStable(out[d], func(i, j int) bool {
			return out[d][i].at < out[d][j].at || (out[d][i].at == out[d][j].at && out[d][i].id < out[d][j].id)
		})
	}
	return out
}

// ledgerTokenStats records how far each token's amounts are from exact, as
// the bills show them: each day, each week (or its part in the month) and the
// month.
func ledgerTokenStats(a ledgerAccount, shown []map[int64]int64, pick func(ledgerRawDay) map[int64]int64, st *ledgerStats, what string) {
	weekExact, weekSum, exact, sum := map[int64]int64{}, map[int64]int64{}, map[int64]int64{}, map[int64]int64{}
	for d, day := range a.days {
		if a.weekStart(d) {
			weekExact, weekSum = map[int64]int64{}, map[int64]int64{}
		}
		at := fmt.Sprintf("%s account %d day %d %s token", a.month, a.uid, d+1, what)
		for _, id := range ledgerSortedIDs(pick(day), shown[d]) {
			st.dev(fmt.Sprintf("%s %d", at, id), shown[d][id], pick(day)[id])
			weekExact[id] += pick(day)[id]
			weekSum[id] += shown[d][id]
			exact[id] += pick(day)[id]
			sum[id] += shown[d][id]
		}
		if a.weekEnd(d) {
			for _, id := range ledgerSortedIDs(weekExact, weekSum) {
				st.dev(fmt.Sprintf("%s %d week", at, id), weekSum[id], weekExact[id])
			}
		}
	}
	for _, id := range ledgerSortedIDs(exact, sum) {
		st.dev(fmt.Sprintf("%s account %d %s token %d month", a.month, a.uid, what, id), sum[id], exact[id])
	}
}

type ledgerParts struct {
	cum            []ledgerCum
	tc, tr, sc, sr []map[int64]int64
}

func ledgerPartsOnline(a ledgerAccount, ex ledgerExact) (ledgerParts, error) {
	var p ledgerParts
	var err error
	if p.cum, p.tc, p.tr, err = ledgerOnline(a, ex); err != nil {
		return p, err
	}
	if p.sc, err = ledgerSubOnline(a, pickSubC); err != nil {
		return p, err
	}
	p.sr, err = ledgerSubOnline(a, pickSubR)
	return p, err
}

func ledgerPartsIssued(a ledgerAccount, ex ledgerExact) (ledgerParts, error) {
	var p ledgerParts
	is, n := a.issued, len(a.days)
	cr := make([]int64, n)
	var sum int64
	for d := range n {
		for _, c := range is.credits[d] {
			sum += c.cents
		}
		cr[d] = sum
	}
	if n == 0 || a.openCents+sum-is.consume+is.refund != is.closing {
		return p, errSimpleReview(fmt.Sprintf("account %d issued month does not reconcile", a.uid))
	}
	fixed := func(d int, total int64, lo, hi int64) (int64, int64) {
		if d == n-1 {
			return total, total
		}
		return max(lo, 0), hi
	}
	var err error
	var rRows, kRows []int64
	ids, spec := ledgerChainOf(a, pickTokR, is.tokR)
	if p.tr, rRows, err = ledgerChainSolve(a, "refund", ids, spec, func(d int, step int64) (int64, int64) {
		lo, hi := centRange(ex.r[d], min(step, 3))
		return fixed(d, is.refund, lo, hi)
	}, func(d int, cum int64) int64 { return ledgerPen(cum*simpleCent - ex.r[d]) }); err != nil {
		return p, err
	}
	rCum := make([]int64, n)
	for d := range n {
		rCum[d] = rRows[d]
		if d > 0 {
			rCum[d] += rCum[d-1]
		}
	}
	// The balance a+cr-k+r must stay within the window too: the consumption
	// window widens first (to three cents), the balance one only after.
	ids, spec = ledgerChainOf(a, pickTokC, is.tokC)
	if p.tc, kRows, err = ledgerChainSolve(a, "consumption", ids, spec, func(d int, step int64) (int64, int64) {
		lo, hi := centRange(ex.k[d], min(step, 3))
		blo, bhi := centRange((a.openCents+cr[d]+rCum[d])*simpleCent-ex.b[d], max(1, step-2))
		return fixed(d, is.consume, max(lo, blo), min(hi, bhi))
	}, func(d int, cum int64) int64 {
		return ledgerPen(cum*simpleCent-ex.k[d]) + ledgerPen((a.openCents+cr[d]+rCum[d]-cum)*simpleCent-ex.b[d])
	}); err != nil {
		return p, err
	}
	p.cum = make([]ledgerCum, n)
	var k int64
	for d := range n {
		k += kRows[d]
		p.cum[d] = ledgerCum{cr[d], k, rCum[d]}
	}
	sub := func(pick func(ledgerRawDay) map[int64]int64, issued map[int64]int64, what string) ([]map[int64]int64, error) {
		ids, spec := ledgerChainOf(a, pick, issued)
		var total int64
		for _, v := range issued {
			total += v
		}
		out, _, err := ledgerChainSolve(a, what, ids, spec, func(d int, step int64) (int64, int64) {
			lo, hi := centRange(spec.target[d], min(step, 3))
			return fixed(d, total, lo, hi)
		}, func(d int, cum int64) int64 { return ledgerPen(cum*simpleCent - spec.target[d]) })
		return out, err
	}
	if p.sc, err = sub(pickSubC, is.subC, "subscription"); err != nil {
		return p, err
	}
	p.sr, err = sub(pickSubR, is.subR, "subscription refund")
	return p, err
}

// ledgerAccountStats records how far the account's amounts are from exact:
// balances and running totals every day, and the day and week amounts.
func ledgerAccountStats(a ledgerAccount, ex ledgerExact, p ledgerParts, st *ledgerStats) {
	var week, exWeek, prev, exPrev ledgerCum
	for d := range a.days {
		st.Days++
		at := fmt.Sprintf("%s account %d day %d", a.month, a.uid, d+1)
		c, e := p.cum[d], ledgerCum{ex.cr[d], ex.k[d], ex.r[d]}
		if a.weekStart(d) {
			week, exWeek = prev, exPrev
		}
		st.dev(at+" balance", a.openCents+c.cr-c.k+c.r, ex.b[d])
		st.dev(at+" credits", c.cr, e.cr)
		st.dev(at+" consumption", c.k, e.k)
		st.dev(at+" refund", c.r, e.r)
		st.dev(at+" day consumption", c.k-prev.k, e.k-exPrev.k)
		st.dev(at+" day refund", c.r-prev.r, e.r-exPrev.r)
		if a.weekEnd(d) {
			st.dev(at+" week credits", c.cr-week.cr, e.cr-exWeek.cr)
			st.dev(at+" week consumption", c.k-week.k, e.k-exWeek.k)
			st.dev(at+" week refund", c.r-week.r, e.r-exWeek.r)
		}
		prev, exPrev = c, e
	}
}

// ledgerBuild computes the day bills of one account in one month.
func ledgerBuild(a ledgerAccount, st *ledgerStats) ([]ledgerDay, error) {
	ex := ledgerExactOf(a)
	partsOf := ledgerPartsOnline
	if a.issued != nil {
		partsOf = ledgerPartsIssued
	}
	p, err := partsOf(a, ex)
	if err != nil {
		return nil, err
	}
	ledgerAccountStats(a, ex, p, st)
	ledgerTokenStats(a, p.tc, pickTokC, st, "consumption")
	ledgerTokenStats(a, p.tr, pickTokR, st, "refund")
	ledgerTokenStats(a, p.sc, pickSubC, st, "subscription")
	ledgerTokenStats(a, p.sr, pickSubR, st, "subscription refund")
	credits := ledgerCredits(a, p.cum)
	out := make([]ledgerDay, len(a.days))
	open := a.openCents
	prev := ledgerCum{}
	for d, day := range a.days {
		u := periodUser{id: a.uid, name: a.name, opening: open, consume: p.cum[d].k - prev.k, refund: p.cum[d].r - prev.r,
			requests: day.requests, tokens: day.tokens, credits: credits[d]}
		var credit int64
		for _, c := range credits[d] {
			credit += c.cents
		}
		u.closing = open + credit - u.consume + u.refund
		u.tokenRows = ledgerTokenRows(a, p.tc[d], p.tr[d])
		out[d] = ledgerDay{user: u, sub: ledgerSubUser(a, p.sc[d], p.sr[d])}
		open, prev = u.closing, p.cum[d]
	}
	return out, nil
}

func ledgerSortedIDs(ms ...map[int64]int64) []int64 {
	seen := map[int64]bool{}
	for _, m := range ms {
		for id := range m {
			seen[id] = true
		}
	}
	ids := make([]int64, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func ledgerTokenRows(a ledgerAccount, c, r map[int64]int64) []periodToken {
	var rows []periodToken
	for _, id := range ledgerSortedIDs(c, r) {
		rows = append(rows, periodToken{id, a.tokenNames[id], c[id], r[id]})
	}
	return rows
}

func ledgerSubUser(a ledgerAccount, c, r map[int64]int64) simpleSubscriptionUser {
	u := simpleSubscriptionUser{UserID: a.uid, Tokens: []simpleSubscriptionToken{}}
	for _, id := range ledgerSortedIDs(c, r) {
		u.Tokens = append(u.Tokens, simpleSubscriptionToken{TokenID: id, Name: a.tokenNames[id], ConsumeCents: c[id], RefundCents: r[id]})
		u.ConsumeCents += c[id]
		u.RefundCents += r[id]
	}
	return u
}
