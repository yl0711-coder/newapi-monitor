package referral

import (
	"context"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

func (r *Runtime) StaffDirectory(ctx context.Context, token, monitor string, need ident.Capability, after string, limit int) (store.DirectoryPage[store.StaffSummary], error) {
	p, e := r.CheckStaff(ctx, token, monitor, need)
	if e != nil {
		return store.DirectoryPage[store.StaffSummary]{}, e
	}
	out, e := r.store.StaffDirectory(ctx, token, p, need, after, limit)
	if e != nil {
		return store.DirectoryPage[store.StaffSummary]{}, e
	}
	if _, e = r.CheckStaff(ctx, token, monitor, need); e != nil {
		return store.DirectoryPage[store.StaffSummary]{}, e
	}
	return out, nil
}
func (r *Runtime) GrantDetails(ctx context.Context, token, monitor string, need ident.Capability, id string) (store.GrantDetails, error) {
	p, e := r.CheckStaff(ctx, token, monitor, need)
	if e != nil {
		return store.GrantDetails{}, e
	}
	out, e := r.store.GrantDetails(ctx, token, p, need, id)
	if e != nil {
		return store.GrantDetails{}, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, need); e != nil {
		return store.GrantDetails{}, e
	}
	return out, nil
}
func (r *Runtime) ApproveStaffGrant(ctx context.Context, token, monitor, csrf string, in store.StaffGrantRequest) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Approve)
	if e != nil {
		return store.Outcome{}, e
	}
	if e = r.store.CheckStaffTarget(ctx, token, p, ident.Approve, in.StaffID); e != nil {
		return store.Outcome{}, e
	}
	out, e := r.staffAccess.ApproveGrant(ctx, token, p, in)
	return out, hideAccountObject(e)
}
func (r *Runtime) ApplyStaffGrant(ctx context.Context, token, monitor, csrf, key, reason, id string) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Grant)
	if e != nil {
		return store.Outcome{}, e
	}
	if _, e = r.store.GrantDetails(ctx, token, p, ident.Grant, id); e != nil {
		return store.Outcome{}, hideAccountObject(e)
	}
	out, e := r.staffAccess.ApplyGrant(ctx, token, p, key, reason, id)
	return out, hideAccountObject(e)
}
func (r *Runtime) RevokeStaffGrant(ctx context.Context, token, monitor, csrf, key, reason, id string) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Approve)
	if e != nil {
		return store.Outcome{}, e
	}
	if _, e = r.store.GrantDetails(ctx, token, p, ident.Approve, id); e != nil {
		return store.Outcome{}, hideAccountObject(e)
	}
	out, e := r.staffAccess.RevokeApproval(ctx, token, p, key, reason, id)
	return out, hideAccountObject(e)
}
