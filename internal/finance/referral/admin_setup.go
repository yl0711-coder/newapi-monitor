package referral

import (
	"context"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

func (r *Runtime) SetupMandates(ctx context.Context, token, monitor, after string, limit int) (store.DirectoryPage[store.SetupMandateSummary], error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.DirectoryPage[store.SetupMandateSummary]{}, e
	}
	out, e := r.store.SetupMandates(ctx, token, p, after, limit)
	if e != nil {
		return store.DirectoryPage[store.SetupMandateSummary]{}, e
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.DirectoryPage[store.SetupMandateSummary]{}, e
	}
	return out, nil
}
func (r *Runtime) SetupCases(ctx context.Context, token, monitor, mandate string) ([]store.SetupCase, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return nil, e
	}
	out, e := r.store.SetupCases(ctx, token, p, mandate)
	if e != nil {
		return nil, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return nil, e
	}
	return out, nil
}
func (r *Runtime) SetupCaseView(ctx context.Context, token, monitor, id string) (store.SetupCaseView, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.SetupCaseView{}, e
	}
	out, e := r.store.SetupCaseView(ctx, token, p, id)
	if e != nil {
		return store.SetupCaseView{}, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.SetupCaseView{}, e
	}
	return out, nil
}
func (r *Runtime) ProposeAgency(ctx context.Context, token, monitor, csrf string, in store.SetupProposal) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Manage)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.setup.Propose(ctx, token, p, in)
	return out, hideAccountObject(e)
}
func (r *Runtime) ApproveAgencySetup(ctx context.Context, token, monitor, csrf string, in store.SetupApprovalRequest) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Approve)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.setup.Approve(ctx, token, p, in)
	return out, hideAccountObject(e)
}
func (r *Runtime) ExecuteAgencySetup(ctx context.Context, token, monitor, csrf, key, reason, id string) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Grant)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.setup.Execute(ctx, token, p, key, reason, id)
	return out, hideAccountObject(e)
}
func (r *Runtime) RevokeAgencySetup(ctx context.Context, token, monitor, csrf, key, reason, id string, mandate bool) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Approve)
	if e != nil {
		return store.Outcome{}, e
	}
	var out store.Outcome
	if mandate {
		out, e = r.setup.RevokeMandate(ctx, token, p, key, reason, id)
	} else {
		out, e = r.setup.RevokeApproval(ctx, token, p, key, reason, id)
	}
	return out, hideAccountObject(e)
}
