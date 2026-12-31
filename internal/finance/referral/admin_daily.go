//go:build unix

package referral

import (
	"context"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"time"
)

// SubmitDailyOrganization is an internal explicit command, never a portal GET.
func (r *Runtime) SubmitDailyOrganization(ctx context.Context, token, monitor, csrf, ref string, in store.DailyOrganizationRequest) (store.Outcome, error) {
	p, err := r.commandProof(ctx, token, monitor, csrf, ident.Prepare)
	if err != nil {
		return store.Outcome{}, err
	}
	source, err := r.importSource(ref, p)
	if err != nil {
		return store.Outcome{}, err
	}
	if !source.Daily {
		return store.Outcome{}, store.ErrInvalid
	}
	in.AgencyID = source.AgencyID
	out, err := r.contracts.EnqueueDailyOrganization(ctx, token, p, in, source.ReceiptID, source.ValidUntil)
	if err != nil {
		return out, hideAccountObject(err)
	}
	svc := r.imports
	svc.mu.Lock()
	if !svc.pending[out.Resource] {
		select {
		case svc.queue <- reconImportWork{job: out.Resource, token: token, monitor: monitor, source: source, daily: &in}:
			svc.pending[out.Resource] = true
		default:
		}
	}
	svc.mu.Unlock()
	return out, nil
}

func (r *Runtime) ReadDailyOrganizationJob(ctx context.Context, token, monitor, ref, agency, org, jobID string) (store.TrialJobState, *store.DailyOrganizationView, error) {
	p, err := r.CheckStaff(ctx, token, monitor, ident.Read)
	if err != nil {
		return store.TrialJobState{}, nil, err
	}
	source, err := r.importSource(ref, p)
	if err != nil || !source.Daily || source.AgencyID != agency {
		return store.TrialJobState{}, nil, store.ErrNotFound
	}
	job, err := r.contracts.DailyOrganizationJob(ctx, token, p, agency, org, source.ReceiptID, jobID)
	if err != nil {
		return store.TrialJobState{}, nil, hideAccountObject(err)
	}
	var view *store.DailyOrganizationView
	if job.State == "accepted" {
		v, e := r.contracts.ReadDailyOrganization(ctx, token, p, job.Result, agency, org)
		if e != nil {
			return store.TrialJobState{}, nil, hideAccountObject(e)
		}
		view = &v
	}
	p, err = r.CheckStaff(ctx, token, monitor, ident.Read)
	if err != nil {
		return store.TrialJobState{}, nil, err
	}
	if _, err = r.importSource(ref, p); err != nil {
		return store.TrialJobState{}, nil, err
	}
	return job, view, nil
}

func (r *Runtime) executeDailyOrganizationWork(parent context.Context, w reconImportWork) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Minute)
	defer cancel()
	authorize := func(ctx context.Context) (ident.Proof, error) {
		p, err := r.CheckStaff(ctx, w.token, w.monitor, ident.Prepare)
		if err != nil {
			return p, err
		}
		current, err := r.importSource(w.source.Ref, p)
		if err != nil || current != w.source || !current.Daily {
			return ident.Proof{}, store.ErrNotFound
		}
		return p, nil
	}
	p, err := authorize(ctx)
	if err != nil {
		return
	}
	lease, err := r.store.ClaimRecon(ctx, w.job, "daily-organization-executor", store.DailyOrganizationJobInput(p.Principal(), *w.daily, w.source.ReceiptID, w.source.ValidUntil))
	if err != nil {
		return
	}
	_, err = r.contracts.CalculateDailyOrganizationSynthetic(ctx, w.token, p, *w.daily, w.source.ReceiptID, lease, w.source.ValidUntil, authorize)
	if err == nil {
		return
	}
	cleanup, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if !errors.Is(err, store.ErrCommitUnknown) && (ctx.Err() != nil || errors.Is(err, store.ErrBusy) || errors.Is(err, ident.ErrAuthorityUnavailable) || errors.Is(err, ident.ErrBackendUnavailable)) {
		_ = r.store.FailTransient(cleanup, lease)
		return
	}
	state := "reconcile"
	if errors.Is(err, ident.ErrForbidden) || errors.Is(err, ident.ErrUnauthenticated) || errors.Is(err, store.ErrNotFound) {
		state = "cancelled"
	}
	_ = r.store.StopRecon(cleanup, lease, state)
}
