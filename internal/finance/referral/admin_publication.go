//go:build unix

package referral

import (
	"context"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

// PreviewPublication accepts only startup-approved source references.
func (r *Runtime) PreviewPublication(ctx context.Context, token, monitor, csrf, sourceRef string, in store.PublicationRequest, preview string, create bool) (store.PublicCustomer, string, store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Prepare)
	if e != nil {
		return store.PublicCustomer{}, "", store.Outcome{}, e
	}
	source, e := r.importSource(sourceRef, p)
	if e != nil {
		return store.PublicCustomer{}, "", store.Outcome{}, e
	}
	if source.Daily != (in.Purpose == "daily") {
		return store.PublicCustomer{}, "", store.Outcome{}, store.ErrInvalid
	}
	in.AgencyID = source.AgencyID
	if create {
		out, e := r.contracts.CreatePublicationReview(ctx, token, p, in, source.ReceiptID, source.ValidUntil, preview)
		return store.PublicCustomer{}, "", out, hideAccountObject(e)
	}
	item, hash, e := r.contracts.PublicationPreview(ctx, token, p, in, source.ReceiptID, source.ValidUntil)
	return item, hash, store.Outcome{}, hideAccountObject(e)
}
func (r *Runtime) PublicationReview(ctx context.Context, token, monitor, id string) (store.PublicationReview, []string, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.PublicationReview{}, nil, e
	}
	out, states, e := r.contracts.ReadPublicationReview(ctx, token, p, id)
	if e != nil {
		return out, nil, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.PublicationReview{}, nil, e
	}
	return out, states, nil
}
func (r *Runtime) DecidePublication(ctx context.Context, token, monitor, csrf, key, reason, id, kind, evidence string) (store.Outcome, error) {
	need := ident.Approve
	if kind == "verify" {
		need = ident.Review
	}
	if kind == "publish" {
		need = ident.Publish
	}
	p, e := r.commandProof(ctx, token, monitor, csrf, need)
	if e != nil {
		return store.Outcome{}, e
	}
	if kind == "publish" {
		out, e := r.contracts.PublishPublication(ctx, token, p, key, reason, id)
		return out, hideAccountObject(e)
	}
	out, e := r.contracts.DecidePublication(ctx, token, p, key, reason, id, kind, evidence)
	return out, hideAccountObject(e)
}
func (r *Runtime) PublicationStatus(ctx context.Context, token, monitor, sourceRef, agency, org, purpose string) (store.PublicationStatus, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.PublicationStatus{}, e
	}
	source, e := r.importSource(sourceRef, p)
	if e != nil || source.AgencyID != agency || source.Daily != (purpose == "daily") {
		return store.PublicationStatus{}, store.ErrNotFound
	}
	out, e := r.contracts.PublicationStatus(ctx, token, p, agency, org, source.Permit.Month, purpose)
	if e != nil {
		return out, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.PublicationStatus{}, e
	}
	return out, nil
}
func (r *Runtime) WithdrawPublication(ctx context.Context, token, monitor, csrf, key, reason, agency, org, month, purpose string, expected int64) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Publish)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.contracts.WithdrawPublication(ctx, token, p, key, reason, agency, org, month, purpose, expected)
	return out, hideAccountObject(e)
}
