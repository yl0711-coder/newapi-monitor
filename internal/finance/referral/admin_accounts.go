package referral

import (
	"context"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

func (r *Runtime) commandProof(ctx context.Context, token, monitor, csrf string, need ident.Capability) (ident.Proof, error) {
	if e := r.CheckStaffCSRF(ctx, monitor, token, csrf); e != nil {
		return ident.Proof{}, e
	}
	return r.CheckStaff(ctx, token, monitor, need)
}
func hideAccountObject(e error) error {
	if errors.Is(e, ident.ErrForbidden) || errors.Is(e, ident.ErrUnauthenticated) {
		return store.ErrNotFound
	}
	return e
}

func (r *Runtime) Agencies(ctx context.Context, token, monitor, after string, limit int) (store.DirectoryPage[store.AgencySummary], error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.DirectoryPage[store.AgencySummary]{}, e
	}
	out, e := r.store.Agencies(ctx, token, p, after, limit)
	if e != nil {
		return store.DirectoryPage[store.AgencySummary]{}, e
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.DirectoryPage[store.AgencySummary]{}, e
	}
	return out, nil
}
func (r *Runtime) Accounts(ctx context.Context, token, monitor, agency, after string, limit int) (store.DirectoryPage[store.AccountSummary], error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Grant)
	if e != nil {
		return store.DirectoryPage[store.AccountSummary]{}, e
	}
	out, e := r.store.Accounts(ctx, token, p, agency, after, limit)
	if e != nil {
		return store.DirectoryPage[store.AccountSummary]{}, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Grant); e != nil {
		return store.DirectoryPage[store.AccountSummary]{}, e
	}
	return out, nil
}
func (r *Runtime) CreateAccount(ctx context.Context, token, monitor, csrf string, in store.AccountCreate) (store.AccountDelivery, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Grant)
	if e != nil {
		return store.AccountDelivery{}, e
	}
	out, e := r.accounts.Create(ctx, token, p, in)
	return out, hideAccountObject(e)
}
func (r *Runtime) ResetAccount(ctx context.Context, token, monitor, csrf string, in store.AccountReset) (store.AccountDelivery, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Grant)
	if e != nil {
		return store.AccountDelivery{}, e
	}
	out, e := r.accounts.Reset(ctx, token, p, in)
	return out, hideAccountObject(e)
}
func (r *Runtime) EnableAccount(ctx context.Context, token, monitor, csrf string, in store.AccountEnable) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Grant)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.accounts.SetEnabled(ctx, token, p, in)
	return out, hideAccountObject(e)
}
