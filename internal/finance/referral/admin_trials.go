//go:build unix

package referral

import (
	"context"
	"errors"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

// SubmitTrial authorizes and queues a comparison using a trusted source catalog.
func (r *Runtime) SubmitTrial(ctx context.Context, token, monitor, csrf, sourceRef string, in store.TrialRequest) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Prepare)
	if e != nil {
		return store.Outcome{}, e
	}
	source, e := r.importSource(sourceRef, p)
	if e != nil {
		return store.Outcome{}, e
	}
	if source.Daily {
		return store.Outcome{}, store.ErrInvalid
	}
	in.AgencyID = source.AgencyID
	out, e := r.contracts.EnqueueTrial(ctx, token, p, in, source.ReceiptID)
	if e != nil {
		return store.Outcome{}, hideAccountObject(e)
	}
	svc := r.imports
	svc.mu.Lock()
	if !svc.pending[out.Resource] {
		select {
		case svc.queue <- reconImportWork{job: out.Resource, token: token, monitor: monitor, source: source, trial: &in}:
			svc.pending[out.Resource] = true
		default:
		}
	}
	svc.mu.Unlock()
	return out, nil
}

// ReadTrial checks current identity and catalog access without starting work.
func (r *Runtime) ReadTrial(ctx context.Context, token, monitor, sourceRef, agency, org, jobID string) (store.TrialJobState, *store.TrialView, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.TrialJobState{}, nil, e
	}
	source, e := r.importSource(sourceRef, p)
	if e != nil || source.AgencyID != agency || source.Daily {
		return store.TrialJobState{}, nil, store.ErrNotFound
	}
	job, e := r.contracts.TrialJob(ctx, token, p, agency, org, source.ReceiptID, jobID)
	if e != nil {
		return store.TrialJobState{}, nil, hideAccountObject(e)
	}
	var view *store.TrialView
	if job.State == "accepted" {
		out, err := r.contracts.ReadTrial(ctx, token, p, job.Result, source.ReceiptID, agency)
		if err != nil {
			return store.TrialJobState{}, nil, hideAccountObject(err)
		}
		view = &out
	}
	p, e = r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.TrialJobState{}, nil, e
	}
	if _, e = r.importSource(sourceRef, p); e != nil {
		return store.TrialJobState{}, nil, e
	}
	return job, view, nil
}
func (r *Runtime) executeTrialWork(parent context.Context, w reconImportWork) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Minute)
	defer cancel()
	authorize := func(ctx context.Context) (ident.Proof, error) {
		p, e := r.CheckStaff(ctx, w.token, w.monitor, ident.Prepare)
		if e != nil {
			return p, e
		}
		source, e := r.importSource(w.source.Ref, p)
		if e != nil || source != w.source {
			return ident.Proof{}, store.ErrNotFound
		}
		return p, nil
	}
	p, e := authorize(ctx)
	if e != nil {
		return
	}
	l, e := r.store.ClaimRecon(ctx, w.job, "trial-executor", store.TrialJobInput(p.Principal(), *w.trial, w.source.ReceiptID))
	if e != nil {
		return
	}
	if r.store.Identity().Environment == "real" {
		_, e = r.contracts.CalculateTrialApproved(ctx, w.token, p, *w.trial, w.source.ReceiptID, l, w.source.ValidUntil, authorize)
	} else {
		_, e = r.contracts.CalculateTrialSynthetic(ctx, w.token, p, *w.trial, w.source.ReceiptID, l, w.source.ValidUntil, authorize)
	}
	if e == nil {
		return
	}
	cleanup, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if !errors.Is(e, store.ErrCommitUnknown) && (ctx.Err() != nil || errors.Is(e, store.ErrBusy) || errors.Is(e, ident.ErrAuthorityUnavailable) || errors.Is(e, ident.ErrBackendUnavailable)) {
		_ = r.store.FailTransient(cleanup, l)
		return
	}
	state := "reconcile"
	if errors.Is(e, ident.ErrForbidden) || errors.Is(e, ident.ErrUnauthenticated) || errors.Is(e, store.ErrNotFound) {
		state = "cancelled"
	}
	_ = r.store.StopRecon(cleanup, l, state)
}
