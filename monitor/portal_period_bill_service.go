package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// PortalPeriodBill is an issued day or week bill. It is written once and then
// always read back, so a customer downloads the same bill every time. Longer
// periods are not stored: they are added up from the monthly bills on reading.
type PortalPeriodBill struct {
	GroupID           int64  `gorm:"primaryKey;autoIncrement:false"`
	Period            string `gorm:"primaryKey;size:20"` // day:2026-12-13, week:2026-12-07
	MemberFingerprint string
	Payload           string
	PayloadHash       string
	PublishedAt       int64
}

type periodBillPayload struct {
	Statement    monthlyStatement        `json:"statement"`
	Subscription *simpleSubscriptionBill `json:"subscription,omitempty"`
}

// errPeriodNotReady: the usage facts of the period are still being verified.
var errPeriodNotReady = errors.New("period usage is not verified yet")

// errPeriodWaitMonth: the monthly bill before the period is being generated.
var errPeriodWaitMonth = errors.New("waiting for the preceding monthly bill")

// Customer-visible states, besides those of the monthly bill.
const periodNotReady = "not_ready"

const (
	periodQueuePerOrg = 8
	periodQueueTotal  = 200
	periodAttempts    = 6
	periodDoneKept    = 10 * time.Minute // how long a failure stays visible
)

type periodJobKey struct {
	gid int64
	key string
}

type periodJob struct {
	period    billPeriod
	version   int64
	state     string // queued, processing, not_ready, needs_review, temporarily_unavailable
	attempts  int
	next      time.Time
	updatedAt time.Time
}

// periodBills is the in-memory queue of day/week requests. A restart drops
// pending requests (the page then offers to generate again); issued bills are
// in the store.
type periodBills struct {
	mu    sync.Mutex
	jobs  map[periodJobKey]*periodJob
	order []periodJobKey // pending, oldest first
	wake  chan struct{}
	retry time.Duration
}

func newPeriodBills() *periodBills {
	return &periodBills{jobs: map[periodJobKey]*periodJob{}, wake: make(chan struct{}, 1), retry: 20 * time.Second}
}

func periodPending(state string) bool { return state == "queued" || state == "processing" }

func (b *periodBills) state(k periodJobKey, now time.Time) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	j := b.jobs[k]
	if j == nil || (!periodPending(j.state) && now.Sub(j.updatedAt) > periodDoneKept) {
		return "not_requested"
	}
	return j.state
}

func (b *periodBills) submit(gid, version int64, p billPeriod, now time.Time) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := periodJobKey{gid, p.key()}
	if j := b.jobs[k]; j != nil && periodPending(j.state) {
		j.version = version
		return j.state, nil
	}
	mine := 0
	for _, o := range b.order {
		if o.gid == gid {
			mine++
		}
	}
	if mine >= periodQueuePerOrg || len(b.order) >= periodQueueTotal {
		return "", MonthlyGenerationFailure("temporarily_busy")
	}
	for old, j := range b.jobs { // forget finished requests
		if !periodPending(j.state) && now.Sub(j.updatedAt) > periodDoneKept {
			delete(b.jobs, old)
		}
	}
	b.jobs[k] = &periodJob{period: p, version: version, state: "queued", updatedAt: now}
	b.order = append(b.order, k)
	select {
	case b.wake <- struct{}{}:
	default:
	}
	return "queued", nil
}

// claim takes the oldest due request.
func (b *periodBills) claim(now time.Time) (periodJobKey, periodJob, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, k := range b.order {
		if j := b.jobs[k]; !j.next.After(now) {
			j.state, j.updatedAt = "processing", now
			return k, *j, true
		}
	}
	return periodJobKey{}, periodJob{}, false
}

func (b *periodBills) finish(k periodJobKey, ran int64, err error, now time.Time) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	j := b.jobs[k]
	j.updatedAt = now
	if errors.Is(err, errPeriodWaitMonth) {
		j.next = now.Add(b.retry / 4) // not a failure; the monthly job has its own limits
		return j.state
	}
	j.attempts++
	switch {
	case err != nil && j.version != ran && j.attempts < periodAttempts:
		j.next = now // requested again after a password change: run with the new authorization
		return j.state
	case err == nil:
		j.state = "done"
	case errors.Is(err, errPeriodNotReady):
		j.state = periodNotReady
	case errors.As(err, new(errSimpleReview)):
		j.state = "needs_review"
	case j.attempts < periodAttempts:
		j.next = now.Add(b.retry) // stays pending, shown as processing
		return j.state
	default:
		j.state = "temporarily_unavailable"
	}
	for i, o := range b.order {
		if o == k {
			b.order = append(b.order[:i], b.order[i+1:]...)
			break
		}
	}
	if j.state == "done" {
		delete(b.jobs, k)
		return "done"
	}
	return j.state
}

func (g *SimpleMonthlyGeneration) periodLoop(ctx context.Context) {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		for ctx.Err() == nil && g.runPeriod(ctx) {
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-g.periods.wake:
		}
	}
}

// runPeriod handles at most one request and reports whether one ran.
func (g *SimpleMonthlyGeneration) runPeriod(ctx context.Context) bool {
	k, job, ok := g.periods.claim(g.now())
	if !ok {
		return false
	}
	// A failure of any kind, including a panic, must release the request.
	err := errors.New("interrupted")
	started := time.Now()
	defer func() {
		state := g.periods.finish(k, job.version, err, g.now())
		if errors.Is(err, errPeriodWaitMonth) {
			return
		}
		if err != nil {
			slog.Warn("周期账单生成未完成", "group", k.gid, "period", k.key, "state", state, "err", simpleTrim(err.Error()))
			return
		}
		slog.Info("周期账单已生成", "group", k.gid, "period", k.key, "seconds", time.Since(started).Round(100*time.Millisecond).Seconds())
	}()
	g.readMu.Lock()
	defer g.readMu.Unlock()
	runCtx, cancel := context.WithTimeout(ctx, simpleJobTimeout)
	defer cancel()
	err = g.generatePeriod(runCtx, k.gid, job.version, job.period)
	return true
}

func (g *SimpleMonthlyGeneration) generatePeriod(ctx context.Context, gid, version int64, p billPeriod) error {
	scope, err := LoadMonthlyGenerationScope(ctx, g.m.storeDB, gid, version)
	if errors.Is(err, ErrMonthlyGenerationUnauthorized) {
		return errSimpleReview("organization authorization changed since the request")
	}
	if err != nil {
		return err
	}
	if saved, err := g.savedPeriod(ctx, gid, p); err != nil || saved != nil {
		return err
	}
	if _, _, err := g.periodVerified(ctx, scope.UserIDs, p); err != nil {
		return err // tell the customer at once, before a monthly bill is made
	}
	months, err := g.requireMonths(ctx, scope, p)
	if err != nil {
		return err
	}
	in, err := g.periodInputs(ctx, scope, p)
	if err != nil {
		return err
	}
	var group CustomerGroup
	var members []TrackedUser
	if err := g.m.storeDB.WithContext(ctx).First(&group, gid).Error; err != nil {
		return err
	}
	if err := g.m.storeDB.WithContext(ctx).Where("user_id IN ?", scope.UserIDs).Find(&members).Error; err != nil {
		return err
	}
	names := map[int64]string{}
	for _, u := range members {
		names[u.UserID] = u.Username
	}
	lb := newLedgerBuilder(in, names)
	for _, month := range months {
		bill, err := g.issuedMonthWithExtras(ctx, gid, month)
		if err == nil {
			err = lb.addIssued(month, bill)
		}
		if err != nil {
			return err
		}
	}
	if err := lb.checkWallet(); err != nil {
		return err
	}
	statement, sub, err := ledgerShortBill(in, lb, p, group.Name)
	if err != nil {
		return err
	}
	if err := g.checkStoredDays(ctx, gid, lb, p); err != nil {
		return err
	}
	if err := g.freeze(ctx, gid, simpleOrgOutput{Freeze: lb.Freeze}); err != nil {
		return errSimpleRetry("freeze: " + err.Error())
	}
	raw, err := json.Marshal(periodBillPayload{statement, sub})
	if err != nil {
		return err
	}
	// The organization must not have changed while the bill was computed.
	after, err := LoadMonthlyGenerationScope(ctx, g.m.storeDB, gid, version)
	if err != nil || after.MemberManifest != scope.MemberManifest {
		return errSimpleRetry("organization changed while generating")
	}
	row := PortalPeriodBill{GroupID: gid, Period: p.key(), MemberFingerprint: scope.MemberFingerprint,
		Payload: string(raw), PayloadHash: monthlyDigest(raw), PublishedAt: g.now().Unix()}
	if err := g.m.queuedWriteStore().WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&row).Error; err != nil {
		return err
	}
	g.issueMonths(ctx, gid, scope.MemberFingerprint, lb, p, group.Name)
	if lb.Stats.Wide > 0 {
		slog.Info("周期账单个别金额与精确值相差超过1分", "group", gid, "period", p.key(), "count", lb.Stats.Wide, "max_quota", lb.Stats.MaxDev, "first", lb.Stats.Notes[0])
	}
	return nil
}

// issueMonths also stores the other finished day and week bills of the months
// p lies in, from the logs just read: a customer opening one day after
// another then downloads stored bills instead of waiting for another read of
// the logs. They are the same bills their own requests would issue (a day
// depends only on the days before it). A bill that cannot be built here is
// left to its own request.
func (g *SimpleMonthlyGeneration) issueMonths(ctx context.Context, gid int64, fingerprint string, lb *ledgerBuilder, p billPeriod, account string) {
	from := time.Date(p.start.Year(), p.start.Month(), 1, 0, 0, 0, 0, usageCST)
	last := p.end.Add(-time.Second)
	to := time.Date(last.Year(), last.Month(), 1, 0, 0, 0, 0, usageCST).AddDate(0, 1, 0)
	if tail := time.Unix(lb.in.Snapshot.TailFrom, 0).In(usageCST); tail.Before(to) {
		to = tail
	}
	// The same periods a request may ask for: ending after the first account
	// registered (shortStatus).
	var first int64
	for _, at := range lb.in.Snapshot.Registered {
		if first == 0 || at < first {
			first = at
		}
	}
	if first <= 0 {
		return
	}
	dayKind, _ := billPeriodKindOf("day")
	weekKind, _ := billPeriodKindOf("week")
	var want []billPeriod
	keys := []string{}
	for t := from; !t.AddDate(0, 0, 1).After(to); t = t.AddDate(0, 0, 1) {
		want = append(want, billPeriodAt(dayKind, t))
		// Only weeks inside these months: their monthly bills are loaded.
		if w := billPeriodAt(weekKind, t); w.start.Equal(t) && !w.end.After(to) {
			want = append(want, w)
		}
	}
	for _, c := range want {
		keys = append(keys, c.key())
	}
	var have []string
	if err := g.m.storeDB.WithContext(ctx).Model(&PortalPeriodBill{}).Where("group_id = ? AND period IN ?", gid, keys).Pluck("period", &have).Error; err != nil {
		return
	}
	frozen := len(lb.Freeze)
	var rows []PortalPeriodBill
	for _, c := range want {
		if c.key() == p.key() || slices.Contains(have, c.key()) || c.end.Unix() <= first {
			continue
		}
		statement, sub, err := ledgerShortBill(lb.in, lb, c, account)
		if err == nil && c.kind.id == "week" {
			err = g.checkStoredDays(ctx, gid, lb, c) // as its own request would
		}
		if err != nil {
			continue // for example a day before the first account
		}
		raw, err := json.Marshal(periodBillPayload{statement, sub})
		if err != nil {
			continue
		}
		rows = append(rows, PortalPeriodBill{GroupID: gid, Period: c.key(), MemberFingerprint: fingerprint,
			Payload: string(raw), PayloadHash: monthlyDigest(raw), PublishedAt: g.now().Unix()})
	}
	if len(rows) == 0 || len(lb.Freeze) != frozen && g.freeze(ctx, gid, simpleOrgOutput{Freeze: lb.Freeze}) != nil {
		return
	}
	if err := g.m.queuedWriteStore().WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(rows, 20).Error; err != nil {
		slog.Warn("周期账单一并生成未保存", "group", gid, "period", p.key(), "err", simpleTrim(err.Error()))
		return
	}
	slog.Info("周期账单已一并生成", "group", gid, "period", p.key(), "bills", len(rows))
}

// requireMonths makes sure the monthly bills a day or week bill depends on
// are issued, and returns the issued months the period lies in.
//   - Before periodLedgerStart a day bill splits its issued monthly bill.
//   - From periodLedgerStart on, day bills start from the balances of the
//     last month before it (its monthly bill decides them for the whole
//     organization), and the monthly bill is the sum of the days.
func (g *SimpleMonthlyGeneration) requireMonths(ctx context.Context, scope MonthlyGenerationScope, p billPeriod) ([]string, error) {
	first, err := g.firstMonth(ctx, scope)
	if err != nil {
		return nil, err
	}
	ledgerStart, _ := simpleMonthStart(periodLedgerStart)
	var need, split []string
	for m := time.Date(p.start.Year(), p.start.Month(), 1, 0, 0, 0, 0, usageCST); m.Before(p.end); m = m.AddDate(0, 1, 0) {
		month := m.Format("2006-01")
		switch {
		case month < first:
		case month < periodLedgerStart:
			need = append(need, month)
			split = append(split, month)
		default:
			if before := ledgerStart.AddDate(0, -1, 0).Format("2006-01"); before >= first && !slices.Contains(need, before) {
				need = append(need, before)
			}
		}
	}
	issued, err := g.issuedKeys(ctx, scope.GroupID, false)
	if err != nil {
		return nil, err
	}
	waiting := false
	for _, month := range need {
		if issued[month] {
			continue
		}
		view, err := g.ReadMonthly(ctx, scope.GroupID, scope.AuthVersion, month)
		if err == nil && !periodPending(view.State) {
			view, err = g.SubmitMonthly(ctx, scope.GroupID, scope.AuthVersion, month)
		}
		if err != nil {
			return nil, err
		}
		if !periodPending(view.State) {
			return nil, errSimpleReview("monthly bill " + month + " is " + view.State)
		}
		waiting = true
	}
	if waiting {
		return nil, errPeriodWaitMonth
	}
	return split, nil
}

func (g *SimpleMonthlyGeneration) issuedMonthWithExtras(ctx context.Context, gid int64, month string) (monthlyCustomerBill, error) {
	var record PortalMonthlyBill
	if err := g.m.storeDB.WithContext(ctx).Select(issuedMonthColumns).First(&record, "group_id = ? AND month = ? AND member_fingerprint <> '' AND member_manifest <> ''", gid, month).Error; err != nil {
		return monthlyCustomerBill{}, err
	}
	bill, err := monthlyReadCustomerBill(record)
	if err == nil {
		err = g.m.loadSimpleBillExtras(ctx, record, &bill)
	}
	return bill, err
}

// checkStoredDays recomputes the issued day bills inside p: a day bill never
// changes, so a bill built from the days must find exactly the same days.
func (g *SimpleMonthlyGeneration) checkStoredDays(ctx context.Context, gid int64, lb *ledgerBuilder, p billPeriod) error {
	var keys []string
	if err := g.m.storeDB.WithContext(ctx).Model(&PortalPeriodBill{}).Where("group_id = ? AND period >= ? AND period < ?", gid,
		"day:"+p.start.Format("2006-01-02"), "day:"+p.end.Format("2006-01-02")).Pluck("period", &keys).Error; err != nil {
		return err
	}
	dayKind, _ := billPeriodKindOf("day")
	for _, key := range keys {
		day, err := parseBillPeriod(key, p.end)
		if err != nil || day.kind.id != "day" {
			continue
		}
		saved, err := g.savedPeriod(ctx, gid, day)
		if err != nil {
			return err
		}
		again, sub, err := ledgerShortBill(lb.in, lb, billPeriodAt(dayKind, day.start), saved.statement.Account)
		if err != nil {
			return err
		}
		if periodAmounts(saved.statement, saved.sub) != periodAmounts(again, sub) {
			return errSimpleReview("issued day bill " + day.value + " differs from its recomputation")
		}
	}
	return nil
}

// periodAmounts is every amount of a bill, without names and times of issue.
func periodAmounts(s monthlyStatement, sub *simpleSubscriptionBill) string {
	type token struct {
		ID             int64
		Amount, Refund string
	}
	type member struct {
		ID                               int64
		Opening, Closing, Credit, Adjust string
		Consume, Refund                  string
		Requests, Tokens                 int64
		Rows                             []token
	}
	var ms []member
	for _, m := range s.Members {
		x := member{m.UserID, m.Opening, m.Closing, m.CreditTotal, m.Adjustment, m.Consumption.Amount, m.Consumption.Refund, m.Consumption.Requests, m.Consumption.Tokens, nil}
		for _, t := range m.TokenConsumption {
			x.Rows = append(x.Rows, token{t.TokenID, t.Amount, t.Refund})
		}
		ms = append(ms, x)
	}
	type credit struct {
		UserID, At   int64
		Amount, Kind string
	}
	var cs []credit
	for _, c := range s.Credits.Rows {
		cs = append(cs, credit{c.UserID, c.At, c.Amount, c.Kind})
	}
	var users []simpleSubscriptionUser
	if sub != nil {
		for _, u := range sub.Users {
			u.Tokens = slices.Clone(u.Tokens)
			for j := range u.Tokens {
				u.Tokens[j].Name = ""
			}
			users = append(users, u)
		}
	}
	raw, _ := json.Marshal([]any{ms, cs, users})
	return string(raw)
}

// periodVerified returns the last verified midnight, at or after the period.
func (g *SimpleMonthlyGeneration) periodVerified(ctx context.Context, ids []int64, p billPeriod) (int64, map[int64]int64, error) {
	through, floors, err := g.facts.VerifiedThrough(ctx, ids)
	if errors.As(err, new(errSimpleRetry)) {
		return 0, nil, errPeriodNotReady
	}
	if err != nil {
		return 0, nil, err
	}
	t := time.Unix(through, 0).In(usageCST)
	tail := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, usageCST).Unix()
	if tail < p.end.Unix() {
		return 0, nil, errPeriodNotReady
	}
	return tail, floors, nil
}

// periodInputs reads what one day/week bill needs: local usage facts and the
// wallet logs since the latest frozen month boundary (or registration).
func (g *SimpleMonthlyGeneration) periodInputs(ctx context.Context, scope MonthlyGenerationScope, p billPeriod) (simpleOrgInput, error) {
	ids := scope.UserIDs
	in := simpleOrgInput{GroupID: scope.GroupID, Members: ids, ResidualLimit: g.residualLimit, Now: g.now(),
		Plans: g.plans, SubOverrides: g.subOverrides, Frozen: map[simpleBoundaryKey]simpleFrozen{}}
	if len(ids) == 0 {
		return in, errSimpleReview("organization without accounts")
	}
	tail, floors, err := g.periodVerified(ctx, ids, p)
	if err != nil {
		return in, err
	}
	in.SourceFloor = floors
	reg, err := g.registrations(ctx, scope.GroupID, ids)
	if err != nil {
		return in, fmt.Errorf("registrations: %w", err)
	}
	var rows []PortalMonthlySimpleBoundary
	if err := g.m.storeDB.WithContext(ctx).Where("user_id IN ?", ids).Find(&rows).Error; err != nil {
		return in, err
	}
	for _, b := range rows {
		in.Frozen[simpleBoundaryKey{b.UserID, b.Month}] = simpleFrozen{Raw: b.Raw, Cents: b.Cents}
	}
	in.Snapshot.Registered = reg
	from := int64(0)
	for _, uid := range ids {
		if at, _ := periodAnchor(in, uid, p.start); from == 0 || at < from {
			from = at
		}
	}
	// An account registered after the period has its own later anchor.
	from = min(from, p.start.Unix())
	snap, err := g.source.Snapshot(ctx, ids, from, tail)
	if err != nil {
		return in, fmt.Errorf("snapshot: %w", err)
	}
	in.Snapshot = snap
	if in.Days, err = g.facts.Days(ctx, ids, from, tail); err != nil {
		return in, fmt.Errorf("usage facts: %w", err)
	}
	return in, nil
}

// ---- reading ----

type periodBill struct {
	statement monthlyStatement
	sub       *simpleSubscriptionBill
}

func (g *SimpleMonthlyGeneration) savedPeriod(ctx context.Context, gid int64, p billPeriod) (*periodBill, error) {
	var row PortalPeriodBill
	err := g.m.storeDB.WithContext(ctx).First(&row, "group_id = ? AND period = ?", gid, p.key()).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var payload periodBillPayload
	if monthlyDigest([]byte(row.Payload)) != row.PayloadHash {
		return nil, errors.New("period bill checksum mismatch")
	}
	if err := json.Unmarshal([]byte(row.Payload), &payload); err != nil || payload.Statement.Period != row.Period {
		return nil, errors.New("invalid period bill")
	}
	payload.Statement.Publication = monthlyDigest(fmt.Appendf(nil, "%d|%s|%s|%d", gid, row.Period, row.PayloadHash, row.PublishedAt))
	return &periodBill{payload.Statement, payload.Subscription}, nil
}

// periodFloor is where the long bills of an organization start.
type periodFloor struct {
	first    string // first month that belongs to them
	generate string // first month that can still be generated (current accounts)
}

// longFloor starts at the first issued monthly bill, or earlier when an account
// on that bill registered before it. It does not move when an account leaves or
// an older account joins later.
func (g *SimpleMonthlyGeneration) longFloor(ctx context.Context, scope MonthlyGenerationScope) (periodFloor, error) {
	f := periodFloor{generate: "9999-12"} // without accounts nothing can be generated
	if len(scope.UserIDs) > 0 {
		var err error
		if f.generate, err = g.firstMonth(ctx, scope); err != nil {
			return f, err
		}
	}
	f.first = f.generate
	issued, err := g.issuedKeys(ctx, scope.GroupID, false)
	if err != nil || len(issued) == 0 {
		return f, err
	}
	f.first = slices.Min(slices.Collect(maps.Keys(issued)))
	bill, err := g.issuedMonth(ctx, scope.GroupID, f.first)
	if err != nil {
		return f, err
	}
	var ids []int64
	for _, m := range bill.statement.Members {
		if slices.Contains(scope.UserIDs, m.UserID) {
			ids = append(ids, m.UserID)
		}
	}
	if len(ids) == 0 {
		return f, nil
	}
	reg, err := g.registrations(ctx, scope.GroupID, ids)
	if err != nil {
		return f, MonthlyGenerationFailure("temporarily_unavailable")
	}
	for _, at := range reg {
		f.first = min(f.first, simpleMonthOf(at))
	}
	return f, nil
}

// longPeriod adds up the monthly bills; missing lists months without a bill.
func (g *SimpleMonthlyGeneration) longPeriod(ctx context.Context, gid int64, p billPeriod, floor periodFloor) (*periodBill, []string, error) {
	months := p.months(floor.first)
	var records []PortalMonthlyBill
	if err := g.m.storeDB.WithContext(ctx).Select(issuedMonthColumns).
		Where("group_id = ? AND month IN ? AND member_fingerprint <> '' AND member_manifest <> ''", gid, months).Order("month").Find(&records).Error; err != nil {
		return nil, nil, err
	}
	have := map[string]bool{}
	for _, r := range records {
		have[r.Month] = true
	}
	var missing []string
	for _, month := range months {
		if !have[month] && month >= floor.generate {
			missing = append(missing, month)
		}
	}
	if len(missing) > 0 {
		return nil, missing, nil
	}
	if len(records) == 0 {
		return nil, nil, MonthlyGenerationFailure("invalid_request")
	}
	version := p.key()
	bills := make([]monthlyCustomerBill, 0, len(records))
	for _, r := range records {
		bill, err := monthlyReadCustomerBill(r)
		if err == nil {
			err = g.m.loadSimpleBillExtras(ctx, r, &bill)
		}
		if err != nil {
			return nil, nil, err
		}
		version += "|" + monthlyBillVersion(r)
		bills = append(bills, bill)
	}
	statement, sub, err := mergeMonthlyBills(p, bills)
	if err != nil {
		return nil, nil, err
	}
	statement.Publication = monthlyDigest([]byte(version))
	return &periodBill{statement, sub}, nil, nil
}

func (g *SimpleMonthlyGeneration) readPeriod(ctx context.Context, scope MonthlyGenerationScope, p billPeriod) (*periodBill, []string, error) {
	if p.short() {
		bill, err := g.savedPeriod(ctx, scope.GroupID, p)
		return bill, nil, err
	}
	floor, err := g.longFloor(ctx, scope)
	if err != nil {
		return nil, nil, err
	}
	return g.longPeriod(ctx, scope.GroupID, p, floor)
}

type periodView struct {
	Period  string `json:"period"`
	State   string `json:"state"`
	Message string `json:"message"`
	Months  int    `json:"months,omitempty"` // long periods: monthly bills needed
	Done    int    `json:"months_done,omitempty"`
}

// periodStatus reports (and with submit, requests) the generation of one bill.
func (g *SimpleMonthlyGeneration) periodStatus(ctx context.Context, scope MonthlyGenerationScope, p billPeriod, submit bool) (periodView, error) {
	v := periodView{Period: p.key(), State: "available"}
	var err error
	switch {
	case p.short():
		v.State, err = g.shortStatus(ctx, scope, p, submit)
	case p.month():
		var issued map[string]bool
		if issued, err = g.issuedKeys(ctx, scope.GroupID, false); err == nil && !issued[p.value] {
			v.State, err = g.monthsStatus(ctx, scope, []string{p.value}, submit)
		}
	default:
		var floor periodFloor
		if floor, err = g.longFloor(ctx, scope); err != nil {
			return v, err
		}
		var missing []string
		_, missing, v.State, err = g.longStatus(ctx, scope, p, floor, submit)
		if len(missing) > 0 {
			v.Months = len(p.months(floor.first))
			v.Done = v.Months - len(missing)
		}
	}
	v.Message = periodStateMessage(v)
	return v, err
}

func (g *SimpleMonthlyGeneration) shortStatus(ctx context.Context, scope MonthlyGenerationScope, p billPeriod, submit bool) (string, error) {
	// The job state is read before the bill: a job that finishes in between
	// then shows as available, not as never requested.
	state := g.periods.state(periodJobKey{scope.GroupID, p.key()}, g.now())
	if bill, err := g.savedPeriod(ctx, scope.GroupID, p); err != nil || bill != nil {
		return "available", err
	}
	first, err := g.firstDay(ctx, scope)
	if err != nil {
		return "", err
	}
	if !p.end.After(first) {
		return "", MonthlyGenerationFailure("invalid_request")
	}
	if submit {
		return g.periods.submit(scope.GroupID, scope.AuthVersion, p, g.now())
	}
	return state, nil
}

// longStatus reads a long bill, or reports the state of its missing months.
func (g *SimpleMonthlyGeneration) longStatus(ctx context.Context, scope MonthlyGenerationScope, p billPeriod, floor periodFloor, submit bool) (*periodBill, []string, string, error) {
	bill, missing, err := g.longPeriod(ctx, scope.GroupID, p, floor)
	if errors.As(err, new(errSimpleReview)) {
		slog.Warn("周期账单无法由月度账单汇总", "group", scope.GroupID, "period", p.key(), "err", simpleTrim(err.Error()))
		return nil, nil, "needs_review", nil
	}
	if err != nil || bill != nil {
		return bill, nil, "available", err
	}
	state, err := g.monthsStatus(ctx, scope, missing, submit)
	return nil, missing, state, err
}

// monthsStatus combines the states of the missing monthly bills, requesting
// them first when submit is set.
func (g *SimpleMonthlyGeneration) monthsStatus(ctx context.Context, scope MonthlyGenerationScope, missing []string, submit bool) (string, error) {
	seen := map[string]bool{}
	for _, month := range missing {
		call := g.ReadMonthly
		if submit {
			call = g.SubmitMonthly
		}
		view, err := call(ctx, scope.GroupID, scope.AuthVersion, month)
		if err != nil {
			return "", err
		}
		seen[view.State] = true
	}
	switch {
	case seen["needs_review"]:
		return "needs_review", nil
	case seen["not_requested"]:
		return "not_requested", nil
	case seen["processing"]:
		return "processing", nil
	}
	return "queued", nil
}

func (g *SimpleMonthlyGeneration) firstDay(ctx context.Context, scope MonthlyGenerationScope) (time.Time, error) {
	if len(scope.UserIDs) == 0 {
		return time.Time{}, MonthlyGenerationFailure("invalid_request")
	}
	reg, err := g.registrations(ctx, scope.GroupID, scope.UserIDs)
	if err != nil {
		return time.Time{}, MonthlyGenerationFailure("temporarily_unavailable")
	}
	first := int64(0)
	for _, at := range reg {
		if first == 0 || at < first {
			first = at
		}
	}
	return time.Unix(first, 0).In(usageCST), nil
}

func periodStateMessage(v periodView) string {
	switch v.State {
	case "available":
		return "账单已生成，可查看和下载。"
	case "not_requested":
		if v.Months > 0 {
			return fmt.Sprintf("该账单由 %d 个月的月度账单汇总，点击生成后会自动补齐尚未生成的月份。", v.Months)
		}
		return "该账单尚未生成。"
	case "queued", "processing":
		if v.Months > 0 {
			return fmt.Sprintf("正在生成月度账单，已完成 %d / %d 个月。", v.Done, v.Months)
		}
		return "账单正在生成，通常几分钟内完成，可以先离开本页。"
	case periodNotReady:
		return "该期间的用量还在核对，通常次日 0:30 后可以生成。"
	case "needs_review":
		return "该账单暂未生成，请联系客服协助处理。"
	}
	return "账单暂时未能生成，请稍后重试。"
}
