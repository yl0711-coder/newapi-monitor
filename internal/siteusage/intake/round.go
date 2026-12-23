// Package intake connects explicit read-only archive and fenced storage calls.
// It opens no default clients, pools, timers or background goroutines.
package intake

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/archiveio"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/pgstore"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

var (
	ErrConfig     = errors.New("invalid bounded intake configuration")
	ErrBusy       = errors.New("usage intake round already running")
	ErrIncomplete = errors.New("usage intake round has unresolved work")
)

type Store interface {
	ScanPosition(context.Context, pgstore.Lease, wirev1.Trust) (pgstore.ScanPosition, error)
	Discover(context.Context, pgstore.Lease, wirev1.Trust, pgstore.ScanPosition, su.ArchivePage) (pgstore.ScanReceipt, error)
	RestartScan(context.Context, pgstore.Lease, wirev1.Trust, pgstore.ScanPosition) (pgstore.ScanReceipt, error)
	ClaimNextImport(context.Context, pgstore.Lease, wirev1.Trust, bool, time.Duration) (pgstore.ImportClaim, error)
	RetryImport(context.Context, pgstore.Lease, pgstore.ImportClaim, time.Duration) error
	RejectImport(context.Context, pgstore.Lease, pgstore.ImportClaim) error
	Import(context.Context, pgstore.Lease, pgstore.ImportClaim, pgstore.ImportEvidence) (pgstore.ImportResult, error)
}

type Archive interface {
	Trust() wirev1.Trust
	ListPage(context.Context, string, int32) (su.ArchivePage, error)
	Fetch(context.Context, archiveio.ObjectRef) (archiveio.Evidence, error)
}

// Each lane has reserved time and count budgets. A round never scans an entire
// prefix implicitly. One listing page per round guarantees discovery a slot;
// audits and pending jobs use independent lanes. No sleeping/backoff loop.
type Budget struct {
	Round, Discovery, Pending, Audit   time.Duration
	Fetch, Finalize                    time.Duration
	PendingJobs, AuditJobs             int
	PageSize                           int32
	AuditInterval, RetryBase, RetryMax time.Duration
}

func (b Budget) valid() bool {
	return b.Round >= 3*time.Millisecond && b.Round <= 2*time.Minute &&
		b.Discovery >= time.Millisecond && b.Pending >= time.Millisecond && b.Audit >= time.Millisecond &&
		b.Discovery <= b.Round && b.Pending <= b.Round-b.Discovery && b.Audit <= b.Round-b.Discovery-b.Pending &&
		b.Fetch >= time.Millisecond && b.Fetch <= 30*time.Second && b.Finalize >= time.Millisecond && b.Finalize < b.Pending && b.Finalize < b.Audit &&
		b.PendingJobs >= 1 && b.PendingJobs <= 500 && b.AuditJobs >= 1 && b.AuditJobs <= 500 &&
		b.PageSize >= 1 && b.PageSize <= 500 && b.AuditInterval >= time.Minute && b.AuditInterval <= 7*24*time.Hour && b.AuditInterval%time.Second == 0 &&
		b.RetryBase >= time.Second && b.RetryMax >= b.RetryBase && b.RetryMax <= 30*time.Minute && b.RetryBase%time.Second == 0 && b.RetryMax%time.Second == 0
}

type Runner struct {
	store   Store
	archive Archive
	trust   wirev1.Trust
	budget  Budget
	busy    atomic.Bool
}

func New(s Store, a Archive, t wirev1.Trust, b Budget) (*Runner, error) {
	if s == nil || a == nil || t.Validate() != nil || a.Trust() != t || !b.valid() {
		return nil, ErrConfig
	}
	return &Runner{store: s, archive: a, trust: t, budget: b}, nil
}

// Result is transport/intake progress only, never source coverage, freshness
// proof, a deletion acknowledgement or permission to show raw facts in pages.
type Result struct {
	PageCommitted, Restarted                          bool
	Imported, Replayed, Retried, Quarantined, Audited int
	Inserted                                          int64
}

type operationError struct{ cause error }

func (e operationError) Error() string { return "usage intake operation unavailable" }
func (e operationError) Unwrap() error { return e.cause }

// Terminal storage/authority outcomes always outrank retryable classifications,
// including when an error wraps both a commit failure and a timeout.
func mustStop(e error) bool {
	return errors.Is(e, pgstore.ErrCommitUnknown) || errors.Is(e, pgstore.ErrLeaseLost) ||
		errors.Is(e, pgstore.ErrSourceInactive) || errors.Is(e, context.Canceled)
}

// Run performs one bounded round, serialized per runner. Caller supplies a
// live lease and must use a unique holder per process incarnation. If a lease
// expires, storage rejects further work; Run neither steals nor renews it.
func (r *Runner) Run(ctx context.Context, lease pgstore.Lease) (Result, error) {
	var out Result
	if r == nil || lease.Scope != r.trust.Scope {
		return out, ErrConfig
	}
	if !r.busy.CompareAndSwap(false, true) {
		return out, ErrBusy
	}
	defer r.busy.Store(false)
	ctx, cancel := context.WithTimeout(ctx, r.budget.Round)
	defer cancel()
	if e := ctx.Err(); e != nil {
		return out, e
	}
	var problems []error
	if e := r.discover(ctx, lease, &out); e != nil {
		if mustStop(e) {
			return out, operationError{e}
		}
		// A transport outage must not starve the previously committed queue.
		if !errors.Is(e, archiveio.ErrFetch) && !errors.Is(e, archiveio.ErrListing) && !errors.Is(e, context.DeadlineExceeded) && !errors.Is(e, ErrIncomplete) {
			return out, operationError{e}
		}
		problems = append(problems, e)
	}
	for _, audit := range []bool{false, true} {
		if e := r.lane(ctx, lease, audit, &out); e != nil {
			if mustStop(e) {
				return out, operationError{e}
			}
			if !errors.Is(e, ErrIncomplete) && !errors.Is(e, context.DeadlineExceeded) {
				return out, operationError{e}
			}
			problems = append(problems, e)
		}
	}
	if len(problems) > 0 {
		return out, operationError{errors.Join(append([]error{ErrIncomplete}, problems...)...)}
	}
	return out, nil
}

func (r *Runner) discover(ctx context.Context, l pgstore.Lease, out *Result) error {
	ctx, cancel := context.WithTimeout(ctx, r.budget.Discovery)
	defer cancel()
	p, e := r.store.ScanPosition(ctx, l, r.trust)
	if e != nil {
		return e
	}
	page, e := r.archive.ListPage(ctx, p.Continuation, r.budget.PageSize)
	if errors.Is(e, archiveio.ErrContinuationExpired) && p.Continuation != "" {
		_, e = r.store.RestartScan(ctx, l, r.trust, p)
		out.Restarted = e == nil
		return e
	}
	if e != nil {
		return e
	}
	_, e = r.store.Discover(ctx, l, r.trust, p, page)
	out.PageCommitted = e == nil
	if e == nil {
		unexpected := false
		for _, o := range page.Objects {
			if o.Unexpected {
				out.Quarantined++
				unexpected = true
			}
		}
		if unexpected {
			return ErrIncomplete
		}
	}
	return e
}

func (r *Runner) lane(ctx context.Context, l pgstore.Lease, audit bool, out *Result) error {
	limit, timeout := r.budget.PendingJobs, r.budget.Pending
	if audit {
		limit, timeout = r.budget.AuditJobs, r.budget.Audit
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	incomplete := false
	for i := 0; i < limit; i++ {
		if e := ctx.Err(); e != nil {
			return e
		}
		if until, ok := ctx.Deadline(); ok && time.Until(until) <= r.budget.Finalize {
			return ErrIncomplete
		}
		c, e := r.store.ClaimNextImport(ctx, l, r.trust, audit, r.budget.AuditInterval)
		if mustStop(e) {
			return e
		}
		if errors.Is(e, pgstore.ErrNoImportWork) {
			break
		}
		if e != nil {
			return e
		}
		if e = r.importOne(ctx, l, c, out); e != nil {
			if mustStop(e) || !errors.Is(e, ErrIncomplete) {
				return e
			}
			incomplete = true
		}
		if audit {
			out.Audited++
		}
	}
	if incomplete {
		return ErrIncomplete
	}
	return nil
}

func (r *Runner) importOne(ctx context.Context, l pgstore.Lease, c pgstore.ImportClaim, out *Result) error {
	// Stop network I/O before the lane ends, reserving time to persist retry
	// or rejection with the still-live lane context. No detached writes.
	until, _ := ctx.Deadline()
	deadline := time.Now().Add(r.budget.Fetch)
	if latest := until.Add(-r.budget.Finalize); latest.Before(deadline) {
		deadline = latest
	}
	fetchCtx, cancel := context.WithDeadline(ctx, deadline)
	ev, e := r.archive.Fetch(fetchCtx, archiveio.ObjectRef{Key: c.Key, ETag: c.ETag, Size: c.Size, ModifiedAt: c.ModifiedAt})
	cancel()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(e, pgstore.ErrCommitUnknown) {
		return e
	}
	// A child verification timeout/cancellation is not evidence of corruption.
	// Keep the outer context live for bounded retry persistence.
	if errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) {
		e = archiveio.ErrFetch
	}
	if errors.Is(e, archiveio.ErrObject) {
		if e = r.store.RejectImport(ctx, l, c); e != nil {
			return e
		}
		out.Quarantined++
		return ErrIncomplete
	}
	if e == nil && (ev.Size != c.Size || c.ETag != "" && ev.ETag != c.ETag || !ev.ModifiedAt.Equal(c.ModifiedAt)) {
		e = archiveio.ErrChanged
	}
	if e != nil {
		if !errors.Is(e, archiveio.ErrFetch) && !errors.Is(e, archiveio.ErrChanged) && !(errors.Is(e, context.DeadlineExceeded) && ctx.Err() == nil) {
			return e
		}
		if e = r.store.RetryImport(ctx, l, c, r.retryDelay(c.Attempt)); e != nil {
			return e
		}
		out.Retried++
		return ErrIncomplete
	}
	result, e := r.store.Import(ctx, l, c, pgstore.ImportEvidence{Archive: ev.Archive, ETag: ev.ETag, ObjectVersion: ev.VersionID, ModifiedAt: ev.ModifiedAt})
	if mustStop(e) {
		return e
	}
	if errors.Is(e, pgstore.ErrImportConflict) {
		out.Quarantined++
		return ErrIncomplete
	}
	// A commit-unknown outcome stops the round; never count it as success or
	// guess rollback. Reclaimed work re-reads the receipt in Import's transaction.
	if e != nil {
		return e
	}
	if result.Replay {
		out.Replayed++
	} else {
		out.Imported++
	}
	out.Inserted += result.Inserted
	return nil
}

func (r *Runner) retryDelay(attempt int64) time.Duration {
	d := r.budget.RetryBase
	for attempt > 1 && d < r.budget.RetryMax {
		if d > r.budget.RetryMax/2 {
			return r.budget.RetryMax
		}
		d *= 2
		attempt--
	}
	return d
}
