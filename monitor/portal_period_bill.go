package monitor

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Customer bills for periods other than the calendar month.
//
//   - Quarter, half-year and year bills add up the issued monthly bills, cent
//     by cent, so they always equal the bills the customer already has.
//   - Day and week bills are computed from the same daily usage facts and
//     wallet logs as the monthly bill (portal_period_bill_build.go). Every
//     boundary balance depends only on its instant, so adjacent bills connect
//     and the net consumption of the days adds up to the month.
//
// All periods are Beijing time, closed periods only, weeks start on Monday.

type billPeriodKind struct {
	id, name              string // "day", "日账单"
	title                 string // workbook and page title suffix
	opening, closing, now string // 期初 / 期末 / 本期
	listed                int    // newest periods returned by the list API
}

var billPeriodKinds = []billPeriodKind{
	{"day", "日账单", "日消费账单", "期初", "期末", "本期", 31},
	{"week", "周账单", "周消费账单", "期初", "期末", "本期", 26},
	monthlyBillTerms, // listed and generated here; read and downloaded as before
	{"quarter", "季度账单", "季度消费账单", "期初", "期末", "本期", 12},
	{"half", "半年账单", "半年消费账单", "期初", "期末", "本期", 8},
	{"year", "年度账单", "年度消费账单", "期初", "期末", "本期", 6},
}

var monthlyBillTerms = billPeriodKind{"month", "月度账单", "月度消费账单", "月初", "月末", "本月", 60}

func billPeriodKindOf(id string) (billPeriodKind, bool) {
	for _, k := range billPeriodKinds {
		if k.id == id {
			return k, true
		}
	}
	return billPeriodKind{}, false
}

// billTerms returns the wording of one bill; monthly bills carry no period.
func billTerms(p monthlyStatement) billPeriodKind {
	id, _, _ := strings.Cut(p.Period, ":")
	if k, ok := billPeriodKindOf(id); ok {
		return k
	}
	return monthlyBillTerms
}

func billTitleText(p monthlyStatement) string {
	if p.PeriodLabel != "" {
		return p.PeriodLabel
	}
	return p.Month
}

type billPeriod struct {
	kind       billPeriodKind
	value      string // 2026-12-13, 2026-12-07 (Monday), 2026-Q4, 2026-H2, 2026
	start, end time.Time
}

func (p billPeriod) key() string { return p.kind.id + ":" + p.value }

func (p billPeriod) month() bool { return p.kind.id == "month" }

// short periods are computed from logs; long ones add up monthly bills.
func (p billPeriod) short() bool { return p.kind.id == "day" || p.kind.id == "week" }

func (p billPeriod) label() string {
	y := p.start.Year()
	switch p.kind.id {
	case "week":
		return p.value + " 至 " + p.end.AddDate(0, 0, -1).Format("2006-01-02")
	case "quarter":
		return fmt.Sprintf("%d年第%s季度", y, []string{"一", "二", "三", "四"}[(int(p.start.Month())-1)/3])
	case "half":
		if p.start.Month() == time.January {
			return fmt.Sprintf("%d年上半年", y)
		}
		return fmt.Sprintf("%d年下半年", y)
	case "year":
		return fmt.Sprintf("%d年", y)
	}
	return p.value
}

// billPeriodAt returns the period of one kind that contains t.
func billPeriodAt(kind billPeriodKind, t time.Time) billPeriod {
	t = t.In(usageCST)
	y, m, d := t.Date()
	date := func(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, usageCST) }
	p := billPeriod{kind: kind}
	switch kind.id {
	case "day":
		p.start = date(y, m, d)
		p.end, p.value = p.start.AddDate(0, 0, 1), p.start.Format("2006-01-02")
	case "week":
		p.start = date(y, m, d-(int(t.Weekday())+6)%7)
		p.end, p.value = p.start.AddDate(0, 0, 7), p.start.Format("2006-01-02")
	case "month":
		p.start = date(y, m, 1)
		p.end, p.value = p.start.AddDate(0, 1, 0), p.start.Format("2006-01")
	case "quarter":
		q := (int(m) - 1) / 3
		p.start = date(y, time.Month(q*3+1), 1)
		p.end, p.value = p.start.AddDate(0, 3, 0), fmt.Sprintf("%d-Q%d", y, q+1)
	case "half":
		h := (int(m) - 1) / 6
		p.start = date(y, time.Month(h*6+1), 1)
		p.end, p.value = p.start.AddDate(0, 6, 0), fmt.Sprintf("%d-H%d", y, h+1)
	default:
		p.start = date(y, time.January, 1)
		p.end, p.value = p.start.AddDate(1, 0, 0), strconv.Itoa(y)
	}
	return p
}

// parseBillPeriod accepts only the canonical key of a closed period.
func parseBillPeriod(key string, now time.Time) (billPeriod, error) {
	invalid := errors.New("invalid bill period")
	id, value, _ := strings.Cut(key, ":")
	kind, ok := billPeriodKindOf(id)
	if !ok || len(value) < 4 || len(value) > 10 {
		return billPeriod{}, invalid
	}
	at, err := time.ParseInLocation("2006", value[:4], usageCST)
	if len(value) == 10 {
		at, err = time.ParseInLocation("2006-01-02", value, usageCST)
	} else if id == "month" {
		at, err = time.ParseInLocation("2006-01", value, usageCST)
	} else if len(value) == 7 {
		n := int(value[6] - '0')
		at = at.AddDate(0, (n-1)*map[byte]int{'Q': 3, 'H': 6}[value[5]], 0)
	}
	if err != nil {
		return billPeriod{}, invalid
	}
	p := billPeriodAt(kind, at)
	if p.value != value || p.start.Year() < 2020 || p.end.After(now) {
		return billPeriod{}, invalid
	}
	return p, nil
}

// closedBillPeriods lists closed periods overlapping the time since first,
// newest first.
func closedBillPeriods(kind billPeriodKind, first, now time.Time, limit int) []billPeriod {
	out := []billPeriod{}
	p := billPeriodAt(kind, billPeriodAt(kind, now).start.AddDate(0, 0, -1))
	for ; len(out) < limit && p.end.After(first); p = billPeriodAt(kind, p.start.AddDate(0, 0, -1)) {
		out = append(out, p)
	}
	return out
}

// months lists the calendar months of a long period, not before firstMonth.
func (p billPeriod) months(firstMonth string) []string {
	var out []string
	for t := p.start; t.Before(p.end); t = t.AddDate(0, 1, 0) {
		if m := t.Format("2006-01"); m >= firstMonth {
			out = append(out, m)
		}
	}
	return out
}

// ---- one account's period, in whole cents ----

type periodToken struct {
	id              int64
	name            string
	consume, refund int64
}

type periodCredit struct {
	id, at, cents int64
	kind, method  string
}

type periodUser struct {
	id                                int64
	name                              string
	opening, closing, consume, refund int64
	requests, tokens                  int64
	requestsUnknown, tokensUnknown    bool
	tokenRows                         []periodToken
	credits                           []periodCredit
}

const periodCreditLimit = 20000

// buildPeriodStatement assembles the customer statement and re-checks that
// every account and token total adds up exactly.
func buildPeriodStatement(account string, p billPeriod, users []periodUser, asOf int64) (monthlyStatement, error) {
	money := func(cents int64) string { return monthlyQuotaMoney(cents * simpleCent) }
	out := monthlyStatement{Account: account, Published: true, Period: p.key(), PeriodLabel: p.label(), Month: p.value,
		From: p.start.Format("2006-01-02"), To: p.end.AddDate(0, 0, -1).Format("2006-01-02"), AsOf: asOf,
		ConsumptionThrough: p.end.Unix(), MemberDetailsVersion: 1, TokenDetailsVersion: 1}
	users = append([]periodUser(nil), users...)
	sort.Slice(users, func(i, j int) bool { return users[i].id < users[j].id })
	var recharge, gift, adjust, opening, closing int64
	count := 0
	total := monthlyConsumption{}
	var consume, refund int64
	rows := []monthlyCredit{}
	for _, u := range users {
		var credit, adjustment, tokConsume, tokRefund int64
		for _, c := range u.credits {
			switch c.kind {
			case "adjustment":
				adjustment += c.cents
			case "gift":
				gift += c.cents
				credit += c.cents
			default:
				recharge += c.cents
				credit += c.cents
				count++
			}
			rows = append(rows, monthlyCredit{UserID: u.id, Username: u.name, At: c.at, Amount: money(c.cents), Kind: c.kind, Method: c.method})
		}
		m := monthlyMemberStatement{UserID: u.id, Username: u.name, Opening: money(u.opening), Closing: money(u.closing),
			CreditTotal: money(credit), Adjustment: money(adjustment), Consumption: monthlyConsumption{Requests: u.requests, Tokens: u.tokens,
				Amount: money(u.consume), Refund: money(u.refund), Net: money(u.consume - u.refund), RequestsUnknown: u.requestsUnknown, TokensUnknown: u.tokensUnknown}}
		for _, t := range u.tokenRows {
			tokConsume += t.consume
			tokRefund += t.refund
			m.TokenConsumption = append(m.TokenConsumption, monthlyTokenConsumption{TokenID: t.id, Name: t.name, Amount: money(t.consume), Refund: money(t.refund), Net: money(t.consume - t.refund)})
		}
		if tokConsume != u.consume || tokRefund != u.refund || u.consume < 0 || u.refund < 0 || u.opening+credit+adjustment-u.consume+u.refund != u.closing {
			return out, errSimpleReview(fmt.Sprintf("account %d period does not reconcile", u.id))
		}
		adjust += adjustment
		opening += u.opening
		closing += u.closing
		consume += u.consume
		refund += u.refund
		total.Requests += u.requests
		total.Tokens += u.tokens
		total.RequestsUnknown = total.RequestsUnknown || u.requestsUnknown
		total.TokensUnknown = total.TokensUnknown || u.tokensUnknown
		out.Members = append(out.Members, m)
	}
	if len(rows) > periodCreditLimit {
		return out, errSimpleReview("too many credit rows")
	}
	if total.RequestsUnknown {
		total.Requests = 0
	}
	if total.TokensUnknown {
		total.Tokens = 0
	}
	if total.RequestsUnknown || total.TokensUnknown {
		out.MemberDetailsVersion = 2
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].At < rows[j].At })
	total.Amount, total.Refund, total.Net = money(consume), money(refund), money(consume-refund)
	out.Consumption = &total
	rechargeText, giftText, openingText, closingText := money(recharge), money(gift), money(opening), money(closing)
	out.Credits = monthlyCredits{Available: true, Rows: rows, RechargeCount: &count, RechargeTotal: &rechargeText, GiftTotal: &giftText,
		KnownTotal: money(recharge + gift), Adjustment: money(adjust)}
	out.MonthOpeningBalance, out.MonthEndBalance = &openingText, &closingText
	return out, nil
}

// ---- long periods: add up monthly bills ----

// periodUsersOfMonth reads one monthly bill back into cents per account.
func periodUsersOfMonth(bill monthlyCustomerBill) ([]periodUser, error) {
	p := bill.statement
	if bill.simple {
		p = bill.source
	}
	var err error
	cent := func(v string) int64 {
		c, e := simpleBillCents(v)
		if e != nil && err == nil {
			err = e
		}
		return c
	}
	if p.TokenDetailsVersion != 1 || len(p.Members) == 0 || p.Credits.BalanceCorrection != "" {
		return nil, errSimpleReview("monthly bill " + p.Month + " has no cent-exact details")
	}
	display := map[int64][2]int64{}
	if p.DisplayBalances != nil {
		for _, m := range p.DisplayBalances.Members {
			display[m.UserID] = [2]int64{cent(m.Opening), cent(m.Closing)}
		}
	}
	index := map[int64]int{}
	users := make([]periodUser, 0, len(p.Members))
	for _, m := range p.Members {
		u := periodUser{id: m.UserID, name: m.Username, opening: cent(m.Opening), closing: cent(m.Closing),
			consume: cent(m.Consumption.Amount), refund: cent(m.Consumption.Refund), requests: m.Consumption.Requests, tokens: m.Consumption.Tokens,
			requestsUnknown: m.Consumption.RequestsUnknown, tokensUnknown: m.Consumption.TokensUnknown}
		if d, ok := display[m.UserID]; ok {
			u.opening, u.closing = d[0], d[1]
		}
		for _, t := range m.TokenConsumption {
			u.tokenRows = append(u.tokenRows, periodToken{t.TokenID, t.Name, cent(t.Amount), cent(t.Refund)})
		}
		index[m.UserID] = len(users)
		users = append(users, u)
	}
	for _, r := range p.Credits.Rows {
		i, ok := index[r.UserID]
		if !ok {
			return nil, errSimpleReview("monthly bill " + p.Month + " has a credit without an account")
		}
		users[i].credits = append(users[i].credits, periodCredit{at: r.At, cents: cent(r.Amount), kind: r.Kind, method: r.Method})
	}
	if err != nil {
		return nil, errSimpleReview("monthly bill " + p.Month + " is not cent-exact")
	}
	return users, nil
}

// addPeriodMonth appends the next month. An account that joined (or left) the
// organization inside the period keeps its own first opening and last closing.
func addPeriodMonth(sum map[int64]*periodUser, month []periodUser) error {
	for _, u := range month {
		s := sum[u.id]
		if s == nil {
			c := u
			c.tokenRows = append([]periodToken(nil), u.tokenRows...)
			c.credits = append([]periodCredit(nil), u.credits...)
			sum[u.id] = &c
			continue
		}
		if s.closing != u.opening {
			return errSimpleReview(fmt.Sprintf("account %d monthly balances are not continuous", u.id))
		}
		s.name, s.closing = u.name, u.closing
		s.consume += u.consume
		s.refund += u.refund
		s.requests += u.requests
		s.tokens += u.tokens
		s.requestsUnknown = s.requestsUnknown || u.requestsUnknown
		s.tokensUnknown = s.tokensUnknown || u.tokensUnknown
		s.credits = append(s.credits, u.credits...)
		at := map[int64]int{}
		for i, t := range s.tokenRows {
			at[t.id] = i
		}
		for _, t := range u.tokenRows {
			if i, ok := at[t.id]; ok {
				s.tokenRows[i].consume += t.consume
				s.tokenRows[i].refund += t.refund
				if t.name != "" {
					s.tokenRows[i].name = t.name
				}
			} else {
				s.tokenRows = append(s.tokenRows, t)
			}
		}
	}
	return nil
}

func mergePeriodSubscriptions(parts []*simpleSubscriptionBill, end time.Time) *simpleSubscriptionBill {
	out := &simpleSubscriptionBill{Version: 1, Orders: []simpleSubscriptionOrder{}, Users: []simpleSubscriptionUser{}}
	users := map[int64]int{}
	tokens := map[[2]int64]int{}
	for _, part := range parts {
		if part == nil {
			continue
		}
		for _, o := range part.Orders {
			o.Active = o.End > end.Unix()
			out.Orders = append(out.Orders, o)
		}
		for _, u := range part.Users {
			ui, ok := users[u.UserID]
			if !ok {
				ui = len(out.Users)
				users[u.UserID] = ui
				out.Users = append(out.Users, simpleSubscriptionUser{UserID: u.UserID, Tokens: []simpleSubscriptionToken{}})
			}
			s := &out.Users[ui]
			s.ConsumeCents += u.ConsumeCents
			s.RefundCents += u.RefundCents
			for _, t := range u.Tokens {
				k := [2]int64{u.UserID, t.TokenID}
				if ti, ok := tokens[k]; ok {
					s.Tokens[ti].ConsumeCents += t.ConsumeCents
					s.Tokens[ti].RefundCents += t.RefundCents
				} else {
					tokens[k] = len(s.Tokens)
					s.Tokens = append(s.Tokens, t)
				}
			}
		}
	}
	if len(out.Orders) == 0 && len(out.Users) == 0 {
		return nil
	}
	return out
}

// mergeMonthlyBills builds a long period from its monthly bills, oldest first.
func mergeMonthlyBills(p billPeriod, bills []monthlyCustomerBill) (monthlyStatement, *simpleSubscriptionBill, error) {
	if len(bills) == 0 {
		return monthlyStatement{}, nil, errSimpleReview("no monthly bills")
	}
	sum := map[int64]*periodUser{}
	subs := make([]*simpleSubscriptionBill, 0, len(bills))
	var asOf int64
	for _, b := range bills {
		users, err := periodUsersOfMonth(b)
		if err == nil {
			err = addPeriodMonth(sum, users)
		}
		if err != nil {
			return monthlyStatement{}, nil, err
		}
		subs = append(subs, b.sub)
		asOf = max(asOf, b.source.AsOf)
	}
	users := make([]periodUser, 0, len(sum))
	for _, u := range sum {
		if u.requestsUnknown {
			u.requests = 0
		}
		if u.tokensUnknown {
			u.tokens = 0
		}
		users = append(users, *u)
	}
	out, err := buildPeriodStatement(bills[len(bills)-1].source.Account, p, users, asOf)
	return out, mergePeriodSubscriptions(subs, p.end), err
}
