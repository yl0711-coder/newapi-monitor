//go:build unix

package referral

import (
	"context"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

// OrganizationConsumption is internal review only. It never imports or
// publishes data and does not infer an agency from the source customer label.
func (r *Runtime) OrganizationConsumption(ctx context.Context, token, monitor, sourceRef, agency, org string) (store.ConsumptionView, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.ConsumptionView{}, e
	}
	source, e := r.importSource(sourceRef, p)
	if e != nil || source.AgencyID != agency {
		return store.ConsumptionView{}, store.ErrNotFound
	}
	var out store.ConsumptionView
	if r.store.Identity().Environment == "real" {
		out, e = r.contracts.ConsumptionApproved(ctx, token, p, agency, org, source.ReceiptID)
	} else {
		out, e = r.contracts.ConsumptionSynthetic(ctx, token, p, agency, org, source.ReceiptID)
	}
	if e != nil {
		return store.ConsumptionView{}, hideAccountObject(e)
	}
	p, e = r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.ConsumptionView{}, e
	}
	if _, e = r.importSource(sourceRef, p); e != nil {
		return store.ConsumptionView{}, e
	}
	return out, nil
}
