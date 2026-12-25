//go:build unix

package referral

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

// ReconImportSource is a startup-only approved synthetic catalog entry. It is
// never decoded from an HTTP request and never confers portal disclosure.
type ReconImportSource struct {
	Ref, PersonID, AgencyID, ApprovalRef, ReceiptID string
	ValidUntil                                      int64
	Permit                                          recon.Permit
	ExpectedRevision                                int64
	Daily                                           bool
	AdmissionID                                     string
}
type reconImportWork struct {
	job, token, monitor string
	source              ReconImportSource
	trial               *store.TrialRequest
	daily               *store.DailyOrganizationRequest
}
type reconImportService struct {
	archive *recon.Archive
	sources []ReconImportSource
	queue   chan reconImportWork
	cancel  context.CancelFunc
	done    chan struct{}
	mu      sync.Mutex
	pending map[string]bool
	real    bool
}

func (r *Runtime) ConfigureReconImports(a *recon.Archive, sources []ReconImportSource) error {
	return r.configureReconImports(a, sources, false)
}

// ConfigureApprovedReconImports is startup-only and requires already installed
// real source/adoption evidence. It cannot turn the old synthetic entry point
// into a real importer, or authorize history, commissions or publication.
func (r *Runtime) ConfigureApprovedReconImports(a *recon.Archive, sources []ReconImportSource) error {
	return r.configureReconImports(a, sources, true)
}
func (r *Runtime) configureReconImports(a *recon.Archive, sources []ReconImportSource, real bool) error {
	env := "synthetic"
	if real {
		env = "real"
	}
	if r == nil || r.imports != nil || r.contracts == nil || a == nil || r.store.Identity().Environment != env || len(sources) == 0 || len(sources) > 32 {
		return store.ErrInvalid
	}
	refs := map[string]bool{}
	for _, s := range sources {
		if s.Ref == "" || len(s.Ref) > 80 || s.PersonID == "" || s.ApprovalRef == "" || s.ValidUntil <= time.Now().Unix() || s.Permit.SiteID != r.site || s.Permit.SourceEpoch != r.epoch || s.ExpectedRevision < 0 || refs[s.Ref] {
			return store.ErrInvalid
		}
		if real {
			in, e := r.store.ImportAdmission(context.Background(), s.AdmissionID)
			if e != nil || !sourceAdmissionMatches(s, in) {
				return store.ErrInvalid
			}
		} else if s.AdmissionID != "" {
			return store.ErrInvalid
		}
		var rr recon.Receipt
		var e error
		if s.Daily {
			rr, _, e = a.ReadDaily(context.Background(), s.ReceiptID)
		} else {
			rr, _, e = a.Read(context.Background(), s.ReceiptID)
		}
		if e != nil || rr.Permit != s.Permit {
			return store.ErrInvalid
		}
		refs[s.Ref] = true
	}
	ctx, cancel := context.WithCancel(context.Background())
	svc := &reconImportService{archive: a, sources: append([]ReconImportSource(nil), sources...), queue: make(chan reconImportWork, 32), cancel: cancel, done: make(chan struct{}), pending: make(map[string]bool), real: real}
	r.imports = svc
	go func() {
		defer close(svc.done)
		for {
			select {
			case <-ctx.Done():
				return
			case w := <-svc.queue:
				if w.daily != nil {
					r.executeDailyOrganizationWork(ctx, w)
				} else if w.trial != nil {
					r.executeTrialWork(ctx, w)
				} else {
					r.executeReconWork(ctx, w)
				}
				svc.mu.Lock()
				delete(svc.pending, w.job)
				svc.mu.Unlock()
			}
		}
	}()
	return nil
}

// ReconSourceSummary exposes only approved admission references, never permits.
type ReconSourceSummary struct {
	Ref, Month, Basis             string
	AgencyID, AgencyName, Version string
	CanImport                     bool
	Daily                         bool
}

func (r *Runtime) ReconImportSources(ctx context.Context, token, monitor string) ([]ReconSourceSummary, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return nil, e
	}
	out := []ReconSourceSummary{}
	prepare, e := r.CheckStaff(ctx, token, monitor, ident.Prepare)
	canPrepare := e == nil
	if e != nil && !errors.Is(e, ident.ErrForbidden) {
		return nil, e
	}
	if r.imports == nil {
		return out, nil
	}
	e = r.store.Read(ctx, func(tx *sql.Tx) error {
		for _, s := range r.imports.sources {
			if _, err := r.importSource(s.Ref, p); err != nil {
				continue
			}
			err := r.contracts.RequireAgency(ctx, tx, token, p, ident.Read, s.AgencyID, false)
			if errors.Is(err, ident.ErrForbidden) || errors.Is(err, store.ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			basis := "current-calculation"
			if s.Permit.Sequence > 0 {
				basis = "fixed-close"
			}
			canImport := false
			if canPrepare {
				err = r.requireImportAgency(ctx, tx, token, prepare, s)
				if err == nil {
					canImport = true
				} else if !errors.Is(err, ident.ErrForbidden) {
					return err
				}
			}
			var name string
			if err = tx.QueryRowContext(ctx, "SELECT name FROM ref_agency WHERE id=?", s.AgencyID).Scan(&name); err != nil {
				return err
			}
			version := "当前试算"
			if s.Daily {
				version = "组织日报 · 当前试算"
			}
			if s.Permit.Sequence > 0 {
				version = fmt.Sprintf("定稿第%d版", s.Permit.Sequence)
			}
			// A display-only opaque revision, not the receipt or a permission.
			h := sha256.Sum256([]byte(s.ReceiptID))
			version += fmt.Sprintf(" · 批次%x", h[:6])
			out = append(out, ReconSourceSummary{Ref: s.Ref, Month: s.Permit.Month, Basis: basis, AgencyID: s.AgencyID, AgencyName: name, Version: version, CanImport: canImport, Daily: s.Daily})
		}
		return nil
	})
	if e != nil {
		return nil, e
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return nil, e
	}
	return out, nil
}

func (r *Runtime) importSource(ref string, p ident.Proof) (ReconImportSource, error) {
	if r.imports == nil {
		return ReconImportSource{}, store.ErrNotFound
	}
	for _, s := range r.imports.sources {
		if s.Ref == ref && s.PersonID == p.Person() && s.ValidUntil > time.Now().Unix() {
			return s, nil
		}
	}
	return ReconImportSource{}, store.ErrNotFound
}

func sourceAdmissionMatches(s ReconImportSource, in store.ImportAdmission) bool {
	return s.Daily == (in.Kind != "monthly") && s.Permit == in.Permit && s.ReceiptID == in.ReceiptID && s.PersonID == in.PersonID &&
		s.AgencyID == in.AgencyID && s.ApprovalRef == in.ApprovalRef && s.ExpectedRevision == in.ExpectedRevision && s.ValidUntil <= in.ValidUntil
}
func (r *Runtime) requireImportAgency(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, token string, p ident.Proof, s ReconImportSource) error {
	if !r.imports.real {
		return r.contracts.RequireAgency(ctx, q, token, p, ident.Prepare, s.AgencyID, true)
	}
	if err := r.contracts.RequireAgency(ctx, q, token, p, ident.Prepare, s.AgencyID, false); err != nil {
		return err
	}
	var enabled bool
	if err := q.QueryRowContext(ctx, "SELECT enabled FROM ref_agency WHERE id=?", s.AgencyID).Scan(&enabled); err != nil {
		return err
	}
	if !enabled || p.Person() != s.PersonID {
		return ident.ErrForbidden
	}
	in, err := r.store.ImportAdmissionInSnapshot(ctx, q, s.AdmissionID)
	if err != nil {
		return err
	}
	if !sourceAdmissionMatches(s, in) {
		return ident.ErrForbidden
	}
	return nil
}
func (r *Runtime) approvedImportAuthorization(token, monitor string, s ReconImportSource) store.ImportAuthorization {
	return func(ctx context.Context) (func(*sql.Conn) error, error) {
		p, err := r.CheckStaff(ctx, token, monitor, ident.Prepare)
		if err != nil {
			return nil, err
		}
		current, err := r.importSource(s.Ref, p)
		if err != nil {
			return nil, err
		}
		if current != s {
			return nil, store.ErrConflict
		}
		in, err := r.store.ImportAdmission(ctx, s.AdmissionID)
		if err != nil {
			return nil, err
		}
		if !sourceAdmissionMatches(s, in) {
			return nil, store.ErrConflict
		}
		return func(c *sql.Conn) error {
			if s.ValidUntil <= time.Now().Unix() {
				return ident.ErrForbidden
			}
			return r.requireImportAgency(ctx, c, token, p, s)
		}, nil
	}
}

func (r *Runtime) SubmitReconImport(ctx context.Context, token, monitor, csrf, key, reason, ref string) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Prepare)
	if e != nil {
		return store.Outcome{}, e
	}
	source, e := r.importSource(ref, p)
	if e != nil {
		return store.Outcome{}, e
	}
	var out store.Outcome
	if r.imports.real {
		if source.Daily {
			out, e = r.store.EnqueueApprovedDaily(ctx, p.Person(), key, reason, source.AdmissionID, r.approvedImportAuthorization(token, monitor, source))
		} else {
			out, e = r.store.EnqueueApprovedMonthly(ctx, p.Person(), key, reason, source.AdmissionID, r.approvedImportAuthorization(token, monitor, source))
		}
	} else if source.Daily {
		out, e = r.contracts.EnqueueDaily(ctx, token, p, source.AgencyID, key, reason, source.Permit, source.ReceiptID, source.ExpectedRevision)
	} else {
		out, e = r.contracts.EnqueueRecon(ctx, token, p, source.AgencyID, key, reason, source.Permit, source.ReceiptID, source.ExpectedRevision)
	}
	if e != nil {
		return store.Outcome{}, hideAccountObject(e)
	}
	// Durable admission precedes the in-memory signal. A full signal queue is
	// not a failed admission: resubmit the SAME key to signal again after restart.
	svc := r.imports
	svc.mu.Lock()
	if !svc.pending[out.Resource] {
		select {
		case svc.queue <- reconImportWork{job: out.Resource, token: token, monitor: monitor, source: source}:
			svc.pending[out.Resource] = true
		default:
		}
	}
	svc.mu.Unlock()
	return out, nil
}
func (r *Runtime) ReconImportJob(ctx context.Context, token, monitor, ref, id string) (store.ReconJobState, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.ReconJobState{}, e
	}
	source, e := r.importSource(ref, p)
	if e != nil {
		return store.ReconJobState{}, e
	}
	expected := store.ReconJobInput(source.Permit, source.ReceiptID)
	if source.Daily {
		expected = store.DailyJobInput(source.Permit, source.ReceiptID)
	}
	out, e := r.contracts.ReconJob(ctx, token, p, source.AgencyID, id, expected)
	if e != nil {
		return store.ReconJobState{}, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.ReconJobState{}, e
	}
	if _, e = r.importSource(ref, p); e != nil {
		return store.ReconJobState{}, e
	}
	return out, nil
}
func (r *Runtime) executeReconWork(parent context.Context, w reconImportWork) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Minute)
	defer cancel()
	authorize := func(ctx context.Context) (func(*sql.Conn) error, error) {
		if r.imports.real {
			return r.approvedImportAuthorization(w.token, w.monitor, w.source)(ctx)
		}
		p, e := r.CheckStaff(ctx, w.token, w.monitor, ident.Prepare)
		if e != nil {
			return nil, e
		}
		source, e := r.importSource(w.source.Ref, p)
		if e != nil || source != w.source {
			return nil, store.ErrNotFound
		}
		return func(c *sql.Conn) error {
			if source.ValidUntil <= time.Now().Unix() {
				return ident.ErrForbidden
			}
			return r.contracts.RequireAgency(ctx, c, w.token, p, ident.Prepare, source.AgencyID, true)
		}, nil
	}
	if _, e := authorize(ctx); e != nil {
		return
	}
	expected := store.ReconJobInput(w.source.Permit, w.source.ReceiptID)
	if w.source.Daily {
		expected = store.DailyJobInput(w.source.Permit, w.source.ReceiptID)
	}
	l, e := r.store.ClaimRecon(ctx, w.job, "recon-executor", expected)
	if e != nil {
		return
	}
	if r.imports.real {
		if w.source.Daily {
			_, e = r.store.ImportDailyApproved(ctx, r.imports.archive, w.source.AdmissionID, l, authorize)
		} else {
			_, e = r.store.ImportMonthlyApproved(ctx, r.imports.archive, w.source.AdmissionID, l, authorize)
		}
	} else if w.source.Daily {
		_, e = r.store.ImportDailySynthetic(ctx, r.imports.archive, w.source.Permit, w.source.ReceiptID, l, w.source.ExpectedRevision, authorize)
	} else {
		_, e = r.store.ImportReconGuardedSynthetic(ctx, r.imports.archive, w.source.Permit, w.source.ReceiptID, l, w.source.ExpectedRevision, authorize)
	}
	if e == nil {
		return
	}
	// Unknown COMMIT must never be retried as if no import happened.
	state := "reconcile"
	if errors.Is(e, ident.ErrForbidden) || errors.Is(e, ident.ErrUnauthenticated) || errors.Is(e, store.ErrNotFound) {
		state = "cancelled"
	}
	cleanup, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if !errors.Is(e, store.ErrCommitUnknown) && (ctx.Err() != nil || errors.Is(e, store.ErrBusy) || errors.Is(e, ident.ErrAuthorityUnavailable) || errors.Is(e, ident.ErrBackendUnavailable)) {
		_ = r.store.FailTransient(cleanup, l)
		return
	}
	_ = r.store.StopRecon(cleanup, l, state)
}
