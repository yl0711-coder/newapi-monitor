package referral

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

const (
	earningsInterval = 30 * time.Minute
	earningsRetry    = 5 * time.Minute
	earningsMonths   = 12
)

// Recon restarts together with Monitor and needs a little longer.
var earningsOutageRetry = []time.Duration{15 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute}

// earningsWait returns the time to the next check after failures consecutive
// failed ones, including the one that returned e.
func earningsWait(e error, failures int) time.Duration {
	switch {
	case e == nil:
		return earningsInterval
	case errors.Is(e, recon.ErrUnavailable) && failures <= len(earningsOutageRetry):
		return earningsOutageRetry[failures-1]
	}
	return earningsRetry
}

// closeSource provides finalized months and, separately, the running calculation
// of a month that is still open. An open month answers Latest with
// recon.ErrNoClose; its Current amounts are never stored as a close.
type closeSource interface {
	Latest(context.Context, string) (int64, string, error)
	Fetch(context.Context, recon.Permit) (recon.Receipt, error)
	Current(context.Context, recon.Permit) (recon.Batch, error)
	Archive() *recon.Archive
}

// EarningsStatus is operational state for Monitor managers only.
type EarningsStatus struct {
	Enabled   bool
	CheckedAt int64
	Problem   string // "" when the last complete check succeeded.
}
type earningsService struct {
	cancel context.CancelFunc
	done   chan struct{}

	mu       sync.Mutex
	status   EarningsStatus
	problems map[store.EarningsWork]string
}

// ConfigureEarnings is a startup-only port, like ConfigureDirectory. It prepares
// the private archive of finalized originals. The worker starts once Monitor's
// customer directory is connected too, because it needs names and accounts.
func (r *Runtime) ConfigureEarnings(origin, archive string) error {
	if r == nil || r.contracts == nil || r.closes != nil {
		return store.ErrInvalid
	}
	a := r.ownedArchive // A lock allows only one owner per archive directory.
	if a == nil {
		if e := os.Mkdir(archive, 0700); e != nil && !errors.Is(e, os.ErrExist) {
			return e
		}
		var e error
		if a, e = recon.OpenArchive(archive); e != nil {
			return e
		}
		r.ownedArchive = a
	}
	client, e := recon.NewCloseClient(a, origin)
	if e != nil {
		return e
	}
	r.closes = client
	r.startEarnings()
	return nil
}
func (r *Runtime) startEarnings() {
	if r.closes == nil || r.directory == nil || r.earnings != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &earningsService{cancel: cancel, done: make(chan struct{}), status: EarningsStatus{Enabled: true}, problems: map[store.EarningsWork]string{}}
	r.earnings = s
	go func() {
		defer close(s.done)
		timer := time.NewTimer(time.Second)
		defer timer.Stop()
		failures := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			e := r.updateEarnings(ctx, time.Now())
			if failures++; e == nil {
				failures = 0
			}
			timer.Reset(earningsWait(e, failures))
		}
	}()
}
func (r *Runtime) stopEarnings() {
	if r.earnings != nil {
		r.earnings.cancel()
		<-r.earnings.done
	}
}

func earningsProblem(e error) string {
	switch {
	case e == nil:
		return ""
	case errors.Is(e, store.ErrEarningsOverlap):
		return "OVERLAP"
	case errors.Is(e, store.ErrEarningsUnready):
		return "NOT_READY"
	case errors.Is(e, ident.ErrForbidden) || errors.Is(e, store.ErrIdentity):
		return "SOURCE_NOT_REGISTERED"
	case errors.Is(e, recon.ErrUnavailable):
		return "RECON_UNAVAILABLE"
	case errors.Is(e, recon.ErrInvalid):
		return "RECON_INVALID"
	case errors.Is(e, ident.ErrBackendUnavailable):
		return "DIRECTORY_UNAVAILABLE"
	default:
		return "RETRYING"
	}
}

// updateEarnings performs one complete, repeatable check: adopt new finalized
// versions, then generate or refresh the affected agency months. One agency's
// problem never blocks another agency.
func (r *Runtime) updateEarnings(ctx context.Context, now time.Time) error {
	first := r.adoptCloses(ctx, now)
	if e := r.updateOpenMonths(ctx, now); first == nil {
		first = e
	}
	work, e := r.contracts.EarningsPending(ctx)
	if first == nil {
		first = e
	}
	problems := map[store.EarningsWork]string{}
	for _, w := range work {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if w.First {
			e = r.generateEarnings(ctx, w)
		} else {
			e = r.contracts.RefreshEarnings(ctx, w.AgencyID, w.Month)
		}
		if e != nil {
			problems[store.EarningsWork{AgencyID: w.AgencyID, Month: w.Month}] = earningsProblem(e)
			slog.Warn("代理商月度收益待处理", "month", w.Month, "reason", earningsProblem(e))
			// An overlap waits for a manager; checking Recon more often cannot help.
			if first == nil && !errors.Is(e, store.ErrEarningsOverlap) {
				first = e
			}
		}
	}
	if ctx.Err() == nil && r.earnings != nil {
		r.earnings.mu.Lock()
		r.earnings.status = EarningsStatus{Enabled: true, CheckedAt: now.Unix(), Problem: earningsProblem(first)}
		r.earnings.problems = problems
		r.earnings.mu.Unlock()
	}
	return first
}
func (r *Runtime) adoptCloses(ctx context.Context, now time.Time) error {
	local := now.In(time.FixedZone("CST", 8*3600))
	current := time.Date(local.Year(), local.Month(), 1, 0, 0, 0, 0, local.Location())
	var first error
	for i := 1; i <= earningsMonths; i++ {
		month := current.AddDate(0, -i, 0).Format("2006-01")
		e := r.adoptClose(ctx, month)
		if e == nil || errors.Is(e, recon.ErrNoClose) {
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// The registered source can start later than the twelve checked months.
		if errors.Is(e, store.ErrIdentity) && i > 1 {
			continue
		}
		slog.Warn("对账定稿尚未采用，稍后自动重试", "month", month, "reason", earningsProblem(e))
		if first == nil {
			first = e
		}
		if errors.Is(e, recon.ErrUnavailable) || errors.Is(e, ident.ErrForbidden) {
			break // The same outage applies to every month.
		}
	}
	return first
}

// updateOpenMonths refreshes the running amounts of this month, and of last
// month until its close is adopted. An outage keeps the previous amounts, which
// carry their own time; a revoked or unregistered source removes them.
func (r *Runtime) updateOpenMonths(ctx context.Context, now time.Time) error {
	local := now.In(time.FixedZone("CST", 8*3600))
	current := time.Date(local.Year(), local.Month(), 1, 0, 0, 0, 0, local.Location())
	months := []string{current.Format("2006-01"), current.AddDate(0, -1, 0).Format("2006-01")}
	r.contracts.KeepOpenMonths(months)
	var first error
	for i, month := range months {
		e := r.updateOpenMonth(ctx, month)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if e == nil || i > 0 && errors.Is(e, store.ErrIdentity) { // Before the registered history.
			continue
		}
		slog.Warn("未定稿月份的金额尚未更新，稍后自动重试", "month", month, "reason", earningsProblem(e))
		if first == nil {
			first = e
		}
	}
	return first
}
func (r *Runtime) updateOpenMonth(ctx context.Context, month string) error {
	permit, e := r.contracts.EarningsPermit(ctx, month)
	if e != nil {
		r.contracts.DropOpenMonth(month)
		return e
	}
	adopted, e := r.contracts.AdoptedClose(ctx, month)
	if e != nil {
		return e
	}
	if adopted > 0 {
		r.contracts.DropOpenMonth(month)
		return nil
	}
	batch, e := r.closes.Current(ctx, permit)
	if e != nil {
		return e
	}
	return r.contracts.SetOpenMonth(r.directoryEpoch, batch)
}
func (r *Runtime) adoptClose(ctx context.Context, month string) error {
	permit, e := r.contracts.EarningsPermit(ctx, month)
	if e != nil {
		return e
	}
	seq, facts, e := r.closes.Latest(ctx, month)
	if e != nil {
		return e
	}
	adopted, e := r.contracts.AdoptedClose(ctx, month)
	if e != nil || seq <= adopted {
		return e
	}
	if done, e := r.contracts.AdoptImportedClose(ctx, month, seq, facts); e != nil || done {
		return e
	}
	permit.Sequence, permit.FactsSHA256 = seq, facts
	receipt, e := r.closes.Fetch(ctx, permit)
	if e != nil {
		return e
	}
	return r.contracts.ImportClose(ctx, r.closes.Archive(), receipt)
}

// earningsCustomers resolves the linked customers from Monitor's directory. A
// deleted customer group is left out; a directory
// failure stops the calculation instead of dropping a customer.
func (r *Runtime) earningsCustomers(ctx context.Context, plan store.EarningsPlan) ([]store.EarningsCustomer, error) {
	out := []store.EarningsCustomer{}
	for _, g := range plan.Groups {
		s, _, e := r.managementSnapshot(ctx, g.GroupID)
		if errors.Is(e, store.ErrNotFound) {
			continue
		}
		if e != nil {
			return nil, e
		}
		if s.DirectoryEpoch != g.DirectoryEpoch {
			continue // This link belongs to an earlier directory, as on the list.
		}
		out = append(out, store.EarningsCustomer{DirectoryEpoch: s.DirectoryEpoch, GroupID: g.GroupID, Name: s.Name})
	}
	return out, nil
}
func (r *Runtime) generateEarnings(ctx context.Context, w store.EarningsWork) error {
	plan, e := r.contracts.FirstEarningsPlan(ctx, w.AgencyID, w.Month)
	if e != nil {
		return e
	}
	customers, e := r.earningsCustomers(ctx, plan)
	if e != nil {
		return e
	}
	return r.contracts.GenerateEarnings(ctx, w.Month, plan, customers)
}

func (r *Runtime) EarningsStatus() EarningsStatus {
	if r == nil || r.earnings == nil {
		return EarningsStatus{}
	}
	r.earnings.mu.Lock()
	defer r.earnings.mu.Unlock()
	return r.earnings.status
}
func (r *Runtime) earningsProblemFor(agency, month string) string {
	if r.earnings == nil {
		return ""
	}
	r.earnings.mu.Lock()
	defer r.earnings.mu.Unlock()
	return r.earnings.problems[store.EarningsWork{AgencyID: agency, Month: month}]
}

func (r *Runtime) EarningsDetail(ctx context.Context, token, monitor, agency, month string) (store.EarningsMonth, string, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.EarningsMonth{}, "", e
	}
	out, e := r.contracts.EarningsDetail(ctx, token, p, agency, month)
	if e != nil {
		return store.EarningsMonth{}, "", hideAccountObject(e)
	}
	return out, r.earningsProblemFor(agency, month), nil
}

// ManagementMonths lists every month of every agency this manager can see.
func (r *Runtime) ManagementMonths(ctx context.Context, token, monitor string) ([]string, map[string][]store.EarningsMonth, error) {
	catalog, e := r.ManagementCatalog(ctx, token, monitor)
	if e != nil {
		return nil, nil, e
	}
	agencies := []string{}
	for _, agency := range catalog.Agencies {
		agencies = append(agencies, agency.ID)
	}
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return nil, nil, e
	}
	months, out, e := r.contracts.EarningsMonths(ctx, token, p, agencies)
	return months, out, hideAccountObject(e)
}
func (r *Runtime) RecalculateEarnings(ctx context.Context, token, monitor, csrf, key, agency, month string, version int64) (store.Outcome, error) {
	if _, e := r.commandProof(ctx, token, monitor, csrf, ident.Manage); e != nil {
		return store.Outcome{}, e
	}
	// Check visibility before reading the rule or the customer directory.
	// A proof is valid for one capability only, so this read needs its own.
	if _, _, e := r.EarningsDetail(ctx, token, monitor, agency, month); e != nil {
		return store.Outcome{}, e
	}
	plan, e := r.contracts.EarningsPlan(ctx, agency)
	if e != nil {
		return store.Outcome{}, e
	}
	customers, e := r.earningsCustomers(ctx, plan)
	if e != nil {
		return store.Outcome{}, e
	}
	p, e := r.CheckStaff(ctx, token, monitor, ident.Manage)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.contracts.RecalculateEarnings(ctx, token, p, key, month, version, plan, customers)
	return out, hideAccountObject(e)
}
func (r *Runtime) PauseEarnings(ctx context.Context, token, monitor, csrf, key, agency, month string, paused bool) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Manage)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.contracts.PauseEarnings(ctx, token, p, key, agency, month, paused)
	return out, hideAccountObject(e)
}
