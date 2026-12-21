package monitor

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"sort"
	"time"
)

// The day ledger of an organization: inputs from the wallet logs and usage
// facts (simpleOrgInput), outputs as day, week and month bills.

// ledgerRawAt is the exact wallet balance at t carried forward from the
// latest frozen month boundary (or the registration). Subscription-paid usage
// never touches the wallet.
func ledgerRawAt(in simpleOrgInput, uid int64, t time.Time) int64 {
	from, raw := periodAnchor(in, uid, t)
	to := t.Unix()
	for _, d := range in.Days {
		if d.UserID == uid && d.DateTS >= from && d.DateTS < to {
			raw += d.Refund - d.Consume
		}
	}
	for _, d := range in.Snapshot.SubDays {
		if d.UserID == uid && d.DateTS >= from && d.DateTS < to {
			raw += d.Consume - d.Refund
		}
	}
	for _, e := range in.Snapshot.Events {
		if e.UserID == uid && e.At >= from && e.At < to {
			raw += e.Delta
		}
	}
	return raw
}

func newLedgerRawDay() ledgerRawDay {
	return ledgerRawDay{tokC: map[int64]int64{}, tokR: map[int64]int64{}, subC: map[int64]int64{}, subR: map[int64]int64{}}
}

// ledgerCollect gathers n days of one account from start.
func ledgerCollect(in simpleOrgInput, uid int64, start time.Time, n int) ([]ledgerRawDay, map[int64]string, error) {
	days := make([]ledgerRawDay, n)
	for d := range days {
		days[d] = newLedgerRawDay()
	}
	names := map[int64]string{}
	index := func(at int64) int {
		if at < start.Unix() {
			return -1
		}
		d := int((at - start.Unix()) / 86400)
		if d >= n {
			return -1
		}
		return d
	}
	for _, f := range in.Days {
		if d := index(f.DateTS); f.UserID == uid && d >= 0 {
			day := &days[d]
			day.consume += f.Consume
			day.refund += f.Refund
			day.requests += f.Requests
			day.tokens += f.Tokens
			day.tokC[f.TokenID] += f.Consume
			day.tokR[f.TokenID] += f.Refund
			if f.TokenName != "" {
				names[f.TokenID] = f.TokenName
			}
		}
	}
	for _, s := range in.Snapshot.SubDays {
		if d := index(s.DateTS); s.UserID == uid && d >= 0 {
			day := &days[d]
			if s.Consume > day.tokC[s.TokenID] || s.Refund > day.tokR[s.TokenID] {
				return nil, nil, errSimpleRetry(fmt.Sprintf("account %d subscription usage not in the daily facts yet", uid))
			}
			day.consume -= s.Consume
			day.refund -= s.Refund
			day.tokC[s.TokenID] -= s.Consume
			day.tokR[s.TokenID] -= s.Refund
			day.subC[s.TokenID] += s.Consume
			day.subR[s.TokenID] += s.Refund
		}
	}
	for _, e := range in.Snapshot.Events {
		if d := index(e.At); e.UserID == uid && d >= 0 {
			days[d].events = append(days[d].events, e)
		}
	}
	return days, names, nil
}

func monthDays(start time.Time) int { return int(start.AddDate(0, 1, 0).Sub(start).Hours() / 24) }

// ledgerBuilder computes and caches day ledgers of one organization.
type ledgerBuilder struct {
	in     simpleOrgInput
	names  map[int64]string
	issued map[string]map[int64]periodUser             // month -> account -> issued bill
	subs   map[string]map[int64]simpleSubscriptionUser // month -> account -> issued subscription usage
	cache  map[string]map[int64][]ledgerDay
	Freeze map[simpleBoundaryKey]simpleFrozen // month openings decided here
	Stats  ledgerStats
}

func newLedgerBuilder(in simpleOrgInput, names map[int64]string) *ledgerBuilder {
	return &ledgerBuilder{in: in, names: names, issued: map[string]map[int64]periodUser{}, subs: map[string]map[int64]simpleSubscriptionUser{},
		cache: map[string]map[int64][]ledgerDay{}, Freeze: map[simpleBoundaryKey]simpleFrozen{}}
}

// addIssued registers an issued monthly bill to split.
func (lb *ledgerBuilder) addIssued(month string, bill monthlyCustomerBill) error {
	users, err := periodUsersOfMonth(bill)
	if err != nil {
		return err
	}
	lb.issued[month] = map[int64]periodUser{}
	for _, u := range users {
		lb.issued[month][u.id] = u
	}
	lb.subs[month] = map[int64]simpleSubscriptionUser{}
	if bill.sub != nil {
		for _, u := range bill.sub.Users {
			lb.subs[month][u.UserID] = u
		}
	}
	return nil
}

// opening is an account's displayed balance at the start of a ledger month.
func (lb *ledgerBuilder) opening(uid int64, start time.Time, raw int64) (int64, error) {
	month := start.Format("2006-01")
	key := simpleBoundaryKey{uid, month}
	if f, ok := lb.in.Frozen[key]; ok {
		if f.Raw != raw {
			return 0, errSimpleReview(fmt.Sprintf("account %d logs differ from its monthly balance %s", uid, month))
		}
		return f.Cents, nil
	}
	if f, ok := lb.Freeze[key]; ok {
		return f.Cents, nil
	}
	cents := simpleHalfUpCents(raw)
	if reg := lb.in.Snapshot.Registered[uid]; reg >= start.Unix() {
		if raw != 0 {
			return 0, errSimpleReview(fmt.Sprintf("account %d balance before registration", uid))
		}
		cents = 0
	} else if prev := start.AddDate(0, -1, 0); prev.Format("2006-01") >= periodLedgerStart {
		days, err := lb.month(uid, prev, monthDays(prev))
		if err != nil {
			return 0, err
		}
		cents = days[len(days)-1].user.closing
	}
	lb.Freeze[key] = simpleFrozen{Raw: raw, Cents: cents}
	return cents, nil
}

// month returns n days (from the 1st) of one account's ledger month.
func (lb *ledgerBuilder) month(uid int64, start time.Time, n int) ([]ledgerDay, error) {
	month := start.Format("2006-01")
	issued, isIssued := lb.issued[month][uid]
	if month < periodLedgerStart {
		if !isIssued {
			return nil, nil // not on the issued monthly bill
		}
		n = monthDays(start)
	}
	if c, ok := lb.cache[month][uid]; ok && len(c) >= n {
		return c[:n], nil
	}
	days, names, err := ledgerCollect(lb.in, uid, start, n)
	if err != nil {
		return nil, err
	}
	raw := ledgerRawAt(lb.in, uid, start)
	a := ledgerAccount{month: month, uid: uid, name: lb.names[uid], openRaw: raw, days: days, tokenNames: names,
		weekOff: (int(start.Weekday()) + 6) % 7}
	if month < periodLedgerStart {
		a.openCents = issued.opening
		a.issued = ledgerIssuedOf(issued, lb.subs[month][uid], start, n)
		for _, t := range issued.tokenRows { // names as issued
			if t.name != "" {
				a.tokenNames[t.id] = t.name
			}
		}
	} else if a.openCents, err = lb.opening(uid, start, raw); err != nil {
		return nil, err
	}
	out, err := ledgerBuild(a, &lb.Stats)
	if err != nil {
		return nil, err
	}
	if lb.cache[month] == nil {
		lb.cache[month] = map[int64][]ledgerDay{}
	}
	lb.cache[month][uid] = out
	return out, nil
}

func ledgerIssuedOf(u periodUser, sub simpleSubscriptionUser, start time.Time, n int) *ledgerIssued {
	is := &ledgerIssued{closing: u.closing, consume: u.consume, refund: u.refund, credits: make([][]periodCredit, n),
		tokC: map[int64]int64{}, tokR: map[int64]int64{}, subC: map[int64]int64{}, subR: map[int64]int64{}}
	for _, c := range u.credits {
		d := min(max(int((c.at-start.Unix())/86400), 0), n-1)
		is.credits[d] = append(is.credits[d], c)
	}
	for _, t := range u.tokenRows {
		is.tokC[t.id] += t.consume
		is.tokR[t.id] += t.refund
	}
	for _, t := range sub.Tokens {
		is.subC[t.TokenID] += t.ConsumeCents
		is.subR[t.TokenID] += t.RefundCents
	}
	return is
}

// period returns each account's day bills inside p, oldest first.
func (lb *ledgerBuilder) period(p billPeriod) (map[int64][]ledgerDay, error) {
	out := map[int64][]ledgerDay{}
	for m := time.Date(p.start.Year(), p.start.Month(), 1, 0, 0, 0, 0, usageCST); m.Before(p.end); m = m.AddDate(0, 1, 0) {
		end := m.AddDate(0, 1, 0)
		if p.end.Before(end) {
			end = p.end
		}
		n := int(end.Sub(m).Hours() / 24)
		first := 0
		if p.start.After(m) {
			first = int(p.start.Sub(m).Hours() / 24)
		}
		for _, uid := range lb.in.Members {
			days, err := lb.month(uid, m, n)
			if err != nil {
				return nil, err
			}
			if len(days) > 0 {
				out[uid] = append(out[uid], days[first:n]...)
			}
		}
	}
	return out, nil
}

// ledgerSum adds an account's consecutive day bills.
func ledgerSum(days []ledgerDay) (periodUser, simpleSubscriptionUser, error) {
	sum := map[int64]*periodUser{}
	subs := make([]*simpleSubscriptionBill, 0, len(days))
	for _, d := range days {
		if err := addPeriodMonth(sum, []periodUser{d.user}); err != nil {
			return periodUser{}, simpleSubscriptionUser{}, err
		}
		if len(d.sub.Tokens) > 0 {
			subs = append(subs, &simpleSubscriptionBill{Users: []simpleSubscriptionUser{d.sub}})
		}
	}
	var u periodUser
	for _, v := range sum {
		u = *v
	}
	sort.SliceStable(u.tokenRows, func(i, j int) bool { return u.tokenRows[i].id < u.tokenRows[j].id })
	var su simpleSubscriptionUser
	if m := mergePeriodSubscriptions(subs, time.Time{}); m != nil && len(m.Users) > 0 {
		su = m.Users[0]
	}
	return u, su, nil
}

// ledgerShortBill builds a day or week bill from the ledger.
func ledgerShortBill(in simpleOrgInput, lb *ledgerBuilder, p billPeriod, account string) (monthlyStatement, *simpleSubscriptionBill, error) {
	byUser, err := lb.period(p)
	if err != nil {
		return monthlyStatement{}, nil, err
	}
	users := make([]periodUser, 0, len(byUser))
	sub := &simpleSubscriptionBill{Version: 1, Orders: []simpleSubscriptionOrder{}, Users: []simpleSubscriptionUser{}}
	var ids []int64
	for uid := range byUser {
		ids = append(ids, uid)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, uid := range ids {
		u, su, err := ledgerSum(byUser[uid])
		if err != nil {
			return monthlyStatement{}, nil, err
		}
		users = append(users, u)
		if len(su.Tokens) > 0 {
			sub.Users = append(sub.Users, su)
		}
	}
	if len(users) == 0 {
		return monthlyStatement{}, nil, errSimpleReview("no account on the bill")
	}
	statement, err := buildPeriodStatement(account, p, users, in.Now.Unix())
	if err != nil {
		return monthlyStatement{}, nil, err
	}
	orders, err := simpleBuildSubscriptionBill(in, ids, func(int64) simpleUserMonth { return simpleUserMonth{} }, p.start, p.end)
	if err != nil {
		return monthlyStatement{}, nil, err
	}
	if orders != nil {
		sub.Orders = orders.Orders
	}
	if len(sub.Orders) == 0 && len(sub.Users) == 0 {
		sub = nil
	}
	return statement, sub, nil
}

// checkWallet compares every account's wallet with the balance its logs imply
// (the same internal check as the monthly bill). Less than the logs imply is
// normally a request not logged yet.
func (lb *ledgerBuilder) checkWallet() error {
	in := lb.in
	if len(in.Snapshot.Review) > 0 {
		return errSimpleReview(fmt.Sprintf("unrecognized funding rows %v", in.Snapshot.Review))
	}
	tail := time.Unix(in.Snapshot.TailFrom, 0).In(usageCST)
	for _, uid := range in.Members {
		reg := in.Snapshot.Registered[uid]
		if reg <= 0 {
			return errSimpleReview("registration time missing")
		}
		if floor := in.SourceFloor[uid]; floor > 0 && reg < floor-86400 {
			return errSimpleReview("account registered before the retained log history")
		}
		residual := in.Snapshot.BalanceAtTail(uid) - ledgerRawAt(in, uid, tail)
		if residual < -in.ResidualLimit {
			return errSimpleRetry(fmt.Sprintf("account %d balance below its logs", uid))
		}
		if residual > in.ResidualLimit {
			return errSimpleReview(fmt.Sprintf("account %d balance/log difference over limit", uid))
		}
	}
	return nil
}

// ledgerMonthOutput is a monthly bill from periodLedgerStart on: the sum of
// its day bills, in the monthly bill's evidence format.
func ledgerMonthOutput(in simpleOrgInput, lb *ledgerBuilder) (simpleOrgOutput, map[int64][]ledgerDay, error) {
	var out simpleOrgOutput
	start, err := simpleMonthStart(in.Month)
	if err != nil || len(in.Members) == 0 || in.Month < periodLedgerStart {
		return out, nil, errSimpleReview("invalid request")
	}
	end := start.AddDate(0, 1, 0)
	if end.Unix() > in.Snapshot.TailFrom {
		return out, nil, errSimpleRetry("usage facts do not cover the month yet")
	}
	if err := lb.checkWallet(); err != nil {
		return out, nil, err
	}
	p := billPeriodAt(monthlyBillTerms, start)
	byUser, err := lb.period(p)
	if err != nil {
		return out, nil, err
	}
	out.Freeze = map[simpleBoundaryKey]simpleFrozen{}
	e := MonthlyBillEvidence{Version: 5, GroupID: in.GroupID, Month: in.Month, ReviewedBy: simpleBillReviewer, ReviewedAt: in.Now.Unix(), SourceReference: in.SourceRef}
	sub := &simpleSubscriptionBill{Version: 1, Orders: []simpleSubscriptionOrder{}, Users: []simpleSubscriptionUser{}}
	for _, uid := range in.Members {
		u, su, err := ledgerSum(byUser[uid])
		if err != nil {
			return out, nil, err
		}
		closeRaw := ledgerRawAt(in, uid, end)
		k := simpleBoundaryKey{uid, end.Format("2006-01")}
		if f, ok := in.Frozen[k]; !ok {
			out.Freeze[k] = simpleFrozen{Raw: closeRaw, Cents: u.closing}
		} else if f.Raw != closeRaw || f.Cents != u.closing {
			return out, nil, errSimpleReview(fmt.Sprintf("account %d closing differs from its frozen balance", uid))
		}
		e.Users = append(e.Users, ledgerUserEvidence(in.Month, start, end, u))
		openRaw := ledgerRawAt(in, uid, start)
		var credit, creditRaw int64
		for _, c := range u.credits {
			credit += c.cents
		}
		days, _, _ := ledgerCollect(in, uid, start, monthDays(start))
		var consume, refund int64
		for _, d := range days {
			creditRaw += simpleSumEvents(d.events)
			consume += d.consume
			refund += d.refund
		}
		out.Audit = append(out.Audit, simpleAuditRow{UserID: uid, OpeningRaw: openRaw, ClosingRaw: closeRaw, CreditRaw: creditRaw,
			LogConsume: consume, LogRefund: refund, Consume: consume, WalletResidual: in.Snapshot.BalanceAtTail(uid) - ledgerRawAt(in, uid, time.Unix(in.Snapshot.TailFrom, 0)),
			OpeningCents: u.opening, ClosingCents: u.closing, ConsumeCents: u.consume, RefundCents: u.refund, CreditCents: credit})
		if len(su.Tokens) > 0 {
			sub.Users = append(sub.Users, su)
		}
	}
	for k, v := range lb.Freeze {
		if _, ok := in.Frozen[k]; !ok {
			out.Freeze[k] = v
		}
	}
	out.Evidence = e
	orders, err := simpleBuildSubscriptionBill(in, in.Members, func(int64) simpleUserMonth { return simpleUserMonth{} }, start, end)
	if err != nil {
		return out, nil, err
	}
	if orders != nil {
		sub.Orders = orders.Orders
	}
	if len(sub.Orders) > 0 || len(sub.Users) > 0 {
		out.Sub = sub
	}
	return out, byUser, nil
}

func ledgerUserEvidence(month string, start, end time.Time, u periodUser) MonthlyBillUserEvidence {
	events := make([]MonthlyBillCreditEvidence, 0, len(u.credits))
	for _, c := range u.credits {
		events = append(events, MonthlyBillCreditEvidence{ID: c.id, At: c.at, DeltaQuota: c.cents * simpleCent, Kind: c.kind, Method: c.method})
	}
	rows := make([]MonthlyBillTokenEvidence, 0, len(u.tokenRows))
	for _, t := range u.tokenRows {
		if t.consume != 0 || t.refund != 0 {
			rows = append(rows, MonthlyBillTokenEvidence{TokenID: t.id, Name: t.name, ConsumeQuota: t.consume * simpleCent, RefundQuota: t.refund * simpleCent})
		}
	}
	consume, refund := u.consume*simpleCent, u.refund*simpleCent
	return MonthlyBillUserEvidence{
		UserID: u.id, Complete: true, WalletOnly: true, Through: end.Unix(), ExpectedCreditEvents: len(events),
		OpeningQuota: u.opening * simpleCent, ClosingQuota: u.closing * simpleCent, ReverseClosingQuota: u.closing * simpleCent,
		ConsumeQuota: consume, RefundQuota: refund,
		Accounting: &MonthlyBillAccountingEvidence{Basis: "independent_wallet_reconciliation",
			OpeningSource: "simple-boundary:" + month, ClosingSource: "simple-boundary:" + end.Format("2006-01"),
			MovementSource: "newapi-funding-logs", RefundSource: "usage-daily-facts", ReconciliationSource: "simple-day-ledger-v1",
			LogConsumeQuota: consume, LogRefundQuota: refund},
		Requests: u.requests, Tokens: u.tokens,
		TokenUsage: &MonthlyBillTokenUsage{UserID: u.id, Month: month, Source: "usage-daily-facts", Rows: rows},
		Events:     events, Reversals: []MonthlyBillReversal{},
	}
}

// ledgerMonth builds a monthly bill from periodLedgerStart on. The balances
// at the start of periodLedgerStart come from the organization's monthly
// chain before it; when that month has no bill yet they are decided here the
// same way and frozen with this bill.
func (g *SimpleMonthlyGeneration) ledgerMonth(ctx context.Context, in simpleOrgInput) (simpleOrgOutput, error) {
	seed := map[simpleBoundaryKey]simpleFrozen{}
	start, _ := simpleMonthStart(periodLedgerStart)
	for _, uid := range in.Members {
		if _, ok := in.Frozen[simpleBoundaryKey{uid, periodLedgerStart}]; !ok && in.Snapshot.Registered[uid] < start.Unix() && in.Snapshot.Registered[uid] > 0 {
			before := in
			before.Month = start.AddDate(0, -1, 0).Format("2006-01")
			chain, err := simpleBuildOrgMonth(before)
			if err != nil {
				return simpleOrgOutput{}, err
			}
			seed = chain.Freeze
			break
		}
	}
	frozen := maps.Clone(in.Frozen)
	maps.Copy(frozen, seed)
	in.Frozen = frozen
	lb := newLedgerBuilder(in, nil)
	out, _, err := ledgerMonthOutput(in, lb)
	if err != nil {
		return out, err
	}
	for k, v := range seed {
		out.Freeze[k] = v
	}
	month, _ := simpleMonthStart(in.Month)
	if err := g.checkStoredDays(ctx, in.GroupID, lb, billPeriodAt(monthlyBillTerms, month)); err != nil {
		return out, err
	}
	if lb.Stats.Wide > 0 {
		slog.Info("月度账单(按天汇总)个别金额与精确值相差超过1分", "group", in.GroupID, "month", in.Month, "count", lb.Stats.Wide, "max_quota", lb.Stats.MaxDev, "first", lb.Stats.Notes[0])
	}
	return out, nil
}
