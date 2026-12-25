package referral

import (
	"context"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

func (r *Runtime) DefaultTerms(ctx context.Context, token, monitor, agency string, before int64) (store.DefaultTermsView, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.DefaultTermsView{}, e
	}
	out, e := r.contracts.Defaults(ctx, token, p, agency, before, 25)
	if e != nil {
		return store.DefaultTermsView{}, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.DefaultTermsView{}, e
	}
	return out, nil
}
func (r *Runtime) TermRevision(ctx context.Context, token, monitor, id string) (store.TermRevision, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.TermRevision{}, e
	}
	out, e := r.contracts.Revision(ctx, token, p, id)
	if e != nil {
		return store.TermRevision{}, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.TermRevision{}, e
	}
	return out, nil
}
func (r *Runtime) ProposeDefaultTerms(ctx context.Context, token, monitor, csrf string, in store.DefaultProposal) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Manage)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.contracts.ProposeDefault(ctx, token, p, in)
	return out, hideAccountObject(e)
}
func (r *Runtime) ApproveTerms(ctx context.Context, token, monitor, csrf string, in store.TermDecision) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Approve)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.contracts.Approve(ctx, token, p, in)
	return out, hideAccountObject(e)
}
func (r *Runtime) DecideTerms(ctx context.Context, token, monitor, csrf, key, reason, id string, revoke bool) (store.Outcome, error) {
	need := ident.Manage
	if revoke {
		need = ident.Approve
	}
	p, e := r.commandProof(ctx, token, monitor, csrf, need)
	if e != nil {
		return store.Outcome{}, e
	}
	var out store.Outcome
	if revoke {
		out, e = r.contracts.RevokeApproval(ctx, token, p, key, reason, id)
	} else {
		out, e = r.contracts.Activate(ctx, token, p, key, reason, id)
	}
	return out, hideAccountObject(e)
}
