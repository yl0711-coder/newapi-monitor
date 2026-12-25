package referral

import (
	"context"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

func (r *Runtime) AgencyOverview(ctx context.Context, token, monitor, agency, month string) (store.AgencyOverview, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.AgencyOverview{}, e
	}
	out, e := r.contracts.AgencyOverview(ctx, token, p, agency, month)
	if e != nil {
		return store.AgencyOverview{}, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.AgencyOverview{}, e
	}
	return out, nil
}

func (r *Runtime) PreviewPublishedCustomers(ctx context.Context, token, monitor, agency, principal, month string) (store.PublishedSet, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.PublishedSet{}, e
	}
	out, e := r.contracts.PreviewPublishedCustomers(ctx, token, p, agency, principal, month)
	if e != nil {
		return store.PublishedSet{}, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.PublishedSet{}, e
	}
	return out, nil
}
