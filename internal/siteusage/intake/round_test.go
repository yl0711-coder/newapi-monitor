package intake

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/archiveio"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/pgstore"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

type storeStub struct {
	position                                              pgstore.ScanPosition
	queues                                                [2][]pgstore.ImportClaim
	called                                                []string
	discoverErr, claimErr, retryErr, rejectErr, importErr error
	result                                                pgstore.ImportResult
	delay                                                 time.Duration
	importCalls                                           int
	positionErr                                           error
}

func (s *storeStub) ScanPosition(context.Context, pgstore.Lease, wirev1.Trust) (pgstore.ScanPosition, error) {
	s.called = append(s.called, "position")
	return s.position, s.positionErr
}
func (s *storeStub) Discover(context.Context, pgstore.Lease, wirev1.Trust, pgstore.ScanPosition, su.ArchivePage) (pgstore.ScanReceipt, error) {
	s.called = append(s.called, "discover")
	return pgstore.ScanReceipt{}, s.discoverErr
}
func (s *storeStub) RestartScan(context.Context, pgstore.Lease, wirev1.Trust, pgstore.ScanPosition) (pgstore.ScanReceipt, error) {
	s.called = append(s.called, "restart")
	return pgstore.ScanReceipt{}, s.discoverErr
}
func (s *storeStub) ClaimNextImport(_ context.Context, _ pgstore.Lease, _ wirev1.Trust, audit bool, _ time.Duration) (pgstore.ImportClaim, error) {
	i := 0
	if audit {
		i = 1
	}
	s.called = append(s.called, []string{"pending", "audit"}[i])
	if s.claimErr != nil {
		return pgstore.ImportClaim{}, s.claimErr
	}
	if len(s.queues[i]) == 0 {
		return pgstore.ImportClaim{}, pgstore.ErrNoImportWork
	}
	c := s.queues[i][0]
	s.queues[i] = s.queues[i][1:]
	return c, nil
}
func (s *storeStub) RetryImport(ctx context.Context, _ pgstore.Lease, _ pgstore.ImportClaim, d time.Duration) error {
	s.called = append(s.called, "retry")
	s.delay = d
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return s.retryErr
}
func (s *storeStub) RejectImport(context.Context, pgstore.Lease, pgstore.ImportClaim) error {
	s.called = append(s.called, "reject")
	return s.rejectErr
}
func (s *storeStub) Import(context.Context, pgstore.Lease, pgstore.ImportClaim, pgstore.ImportEvidence) (pgstore.ImportResult, error) {
	s.called = append(s.called, "import")
	s.importCalls++
	return s.result, s.importErr
}

type archiveStub struct {
	t                 wirev1.Trust
	page              su.ArchivePage
	listErr, fetchErr error
	ev                archiveio.Evidence
	calls             []string
	fetch             func(context.Context) error
	list              func(context.Context) error
}

func (a *archiveStub) Trust() wirev1.Trust { return a.t }
func (a *archiveStub) ListPage(ctx context.Context, _ string, _ int32) (su.ArchivePage, error) {
	a.calls = append(a.calls, "list")
	if a.list != nil {
		return su.ArchivePage{}, a.list(ctx)
	}
	return a.page, a.listErr
}
func (a *archiveStub) Fetch(ctx context.Context, ref archiveio.ObjectRef) (archiveio.Evidence, error) {
	a.calls = append(a.calls, "fetch")
	if ref.Key != "key" || ref.ETag != "tag" || ref.VersionID != "" {
		return archiveio.Evidence{}, errors.New("pin lost")
	}
	if a.fetch != nil {
		return archiveio.Evidence{}, a.fetch(ctx)
	}
	return a.ev, a.fetchErr
}
func testTrust() wirev1.Trust {
	return wirev1.Trust{Scope: su.Scope{SiteID: su.HongKongSite, SourceEpoch: 1}, BindingID: "synthetic", Bucket: "synthetic", Prefix: wirev1.NamespacePrefix, Binding: wirev1.Binding{Site: su.HongKongSite, Project: "synthetic", Logstore: "hk-usage"}}
}
func budget() Budget {
	return Budget{Round: time.Second, Discovery: 100 * time.Millisecond, Pending: 400 * time.Millisecond, Audit: 400 * time.Millisecond, Fetch: 100 * time.Millisecond, Finalize: 20 * time.Millisecond, PendingJobs: 2, AuditJobs: 1, PageSize: 10, AuditInterval: time.Hour, RetryBase: time.Second, RetryMax: 30 * time.Minute}
}
func fixture(t *testing.T) (*Runner, *storeStub, *archiveStub, pgstore.Lease) {
	t.Helper()
	tr := testTrust()
	at := time.Unix(1797732000, 0)
	c := pgstore.ImportClaim{Trust: tr, Key: "key", ETag: "tag", Size: 1, Observation: 1, Revision: 1, Term: 1, ModifiedAt: at, Attempt: 2}
	s := &storeStub{position: pgstore.ScanPosition{Revision: 1, Round: 1}, result: pgstore.ImportResult{Inserted: 5}}
	s.queues[0] = []pgstore.ImportClaim{c}
	a := &archiveStub{t: tr, page: su.ArchivePage{Complete: true}, ev: archiveio.Evidence{ETag: "tag", Size: 1, ModifiedAt: at}}
	r, e := New(s, a, tr, budget())
	if e != nil {
		t.Fatal(e)
	}
	return r, s, a, pgstore.Lease{Scope: tr.Scope, Holder: "synthetic", Term: 1}
}
func TestRoundFailureClassificationAndNoFalseSuccess(t *testing.T) {
	for _, mode := range []string{"success", "replay", "fetch", "changed", "invalid", "conflict", "storage", "unknown_commit", "reject_commit_unknown", "retry_failed", "claim_failed", "discovery_failed", "list_failed", "unexpected", "expired", "bad_metadata", "wrong_size"} {
		t.Run(mode, func(t *testing.T) {
			r, s, a, l := fixture(t)
			switch mode {
			case "replay":
				s.result = pgstore.ImportResult{Replay: true}
			case "fetch":
				a.fetchErr = archiveio.ErrFetch
			case "changed":
				a.fetchErr = archiveio.ErrChanged
			case "invalid":
				a.fetchErr = errors.Join(archiveio.ErrObject, wirev1.ErrTrust)
			case "conflict":
				s.importErr = pgstore.ErrImportConflict
			case "storage":
				s.importErr = errors.New("private SQL row")
			case "unknown_commit":
				s.importErr = pgstore.ErrCommitUnknown
			case "reject_commit_unknown":
				a.fetchErr = archiveio.ErrObject
				s.rejectErr = pgstore.ErrCommitUnknown
			case "retry_failed":
				a.fetchErr = archiveio.ErrFetch
				s.retryErr = errors.New("private SQL row")
			case "claim_failed":
				s.claimErr = pgstore.ErrLeaseLost
			case "discovery_failed":
				s.discoverErr = pgstore.ErrScanConflict
			case "list_failed":
				a.listErr = archiveio.ErrFetch
			case "unexpected":
				a.page.Objects = []su.ArchiveCandidate{{Unexpected: true}}
			case "expired":
				s.position.Continuation = "old"
				a.listErr = archiveio.ErrContinuationExpired
			case "bad_metadata":
				a.ev.ModifiedAt = a.ev.ModifiedAt.Add(time.Second)
			case "wrong_size":
				a.ev.Size++
			}
			out, e := r.Run(t.Context(), l)
			success := mode == "success" || mode == "replay" || mode == "expired"
			if (e == nil) != success || e != nil && strings.Contains(e.Error(), "private") {
				t.Fatal(out, e)
			}
			if mode == "success" || mode == "expired" || mode == "list_failed" || mode == "unexpected" {
				if out.Imported != 1 || out.Inserted != 5 || s.importCalls != 1 {
					t.Fatal(out, s.called)
				}
			} else if out.Inserted != 0 {
				t.Fatal("false insert", out)
			}
			if mode == "fetch" || mode == "changed" || mode == "bad_metadata" || mode == "wrong_size" {
				if out.Retried != 1 || s.delay != 2*time.Second || s.importCalls != 0 {
					t.Fatal(out, s.called)
				}
			}
			if mode == "invalid" || mode == "conflict" {
				if out.Quarantined != 1 || out.Imported != 0 {
					t.Fatal(out)
				}
			}
			if mode == "unknown_commit" || mode == "reject_commit_unknown" {
				if !errors.Is(e, pgstore.ErrCommitUnknown) || out.Quarantined != 0 {
					t.Fatal(out, e)
				}
			}
			if mode == "discovery_failed" && len(a.calls) != 1 {
				t.Fatal("continued after transaction failure")
			}
			if mode == "expired" && !out.Restarted {
				t.Fatal(out)
			}
		})
	}
}
func TestRoundReservesAuditCountAndHonorsRetryCap(t *testing.T) {
	r, s, a, l := fixture(t)
	c := s.queues[0][0]
	s.queues[0] = []pgstore.ImportClaim{c, c, c, c}
	s.queues[1] = []pgstore.ImportClaim{c, c}
	out, e := r.Run(t.Context(), l)
	if e != nil || out.Imported != 3 || out.Audited != 1 || len(s.queues[0]) != 2 || len(s.queues[1]) != 1 || len(a.calls) != 4 {
		t.Fatal(out, e, s.called, a.calls)
	}
	for attempt, want := range map[int64]time.Duration{0: time.Second, 1: time.Second, 2: 2 * time.Second, 10: 512 * time.Second, 12: 30 * time.Minute, math.MaxInt64: 30 * time.Minute} {
		if got := r.retryDelay(attempt); got != want {
			t.Fatal(attempt, got, want)
		}
	}
}
func TestRoundFetchTimeoutPersistsBackoffWithLiveContext(t *testing.T) {
	r, s, a, l := fixture(t)
	r.budget.Fetch = 5 * time.Millisecond
	a.fetch = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	out, e := r.Run(t.Context(), l)
	if !errors.Is(e, ErrIncomplete) || out.Retried != 1 || s.delay != 2*time.Second {
		t.Fatal(out, e, s.called)
	}
}
func TestRoundCancellationAndOverlap(t *testing.T) {
	r, s, a, l := fixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := r.Run(ctx, l); !errors.Is(e, context.Canceled) || len(s.called) != 0 {
		t.Fatal(e, s.called)
	}
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	a.list = func(ctx context.Context) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	go func() { _, e := r.Run(t.Context(), l); done <- e }()
	<-entered
	if _, e := r.Run(t.Context(), l); !errors.Is(e, ErrBusy) {
		t.Fatal(e)
	}
	close(release)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
}
func TestRoundRejectsUnboundedConfiguration(t *testing.T) {
	for _, mode := range []string{"round", "sum", "count", "page", "audit", "retry", "finalize", "fetch", "trust", "nil_store", "nil_archive"} {
		t.Run(mode, func(t *testing.T) {
			_, s, a, _ := fixture(t)
			b := budget()
			tr := testTrust()
			var st Store = s
			var ar Archive = a
			switch mode {
			case "round":
				b.Round = 3 * time.Minute
			case "sum":
				b.Audit = time.Second
			case "count":
				b.PendingJobs = 501
			case "page":
				b.PageSize = 501
			case "audit":
				b.AuditInterval = 0
			case "retry":
				b.RetryMax = time.Hour
			case "finalize":
				b.Finalize = b.Pending
			case "fetch":
				b.Fetch = 0
			case "trust":
				tr.BindingID = "other"
			case "nil_store":
				st = nil
			case "nil_archive":
				ar = nil
			}
			if _, e := New(st, ar, tr, b); !errors.Is(e, ErrConfig) {
				t.Fatal(e)
			}
		})
	}
}
