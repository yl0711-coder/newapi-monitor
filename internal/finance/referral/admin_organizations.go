package referral

import (
	"context"
	"database/sql"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"reflect"
)

func (r *Runtime) DirectoryEpoch() string {
	if r == nil {
		return ""
	}
	return r.directoryEpoch
}

// ConfigureDirectory is a startup-only local read port, not a public setter or
// an instruction to collect history. Automatic earnings start
// here only when they were enabled in the startup configuration.
func (r *Runtime) ConfigureDirectory(d source.DirectoryReader) error {
	if r == nil || r.staff == nil || r.directory != nil || d == nil {
		return ident.ErrInvalid
	}
	v := reflect.ValueOf(d)
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Func:
		if v.IsNil() {
			return ident.ErrInvalid
		}
	}
	if r.store.Identity().Environment == "real" {
		p, ok := d.(*source.MonitorDirectory)
		if !ok || p == nil || p.DB == nil || p.SiteID != r.site || p.SourceEpoch != r.epoch || p.DirectoryEpoch != r.directoryEpoch {
			return ident.ErrInvalid
		}
	}
	r.directory = d
	r.startEarnings()
	return nil
}
func (r *Runtime) CurrentOrganization(ctx context.Context, token, monitor, agency string, group int64) (source.DirectorySnapshot, string, error) {
	if r == nil || r.directory == nil {
		return source.DirectorySnapshot{}, "", ident.ErrBackendUnavailable
	}
	p, e := r.CheckStaff(ctx, token, monitor, ident.Manage)
	if e != nil {
		return source.DirectorySnapshot{}, "", e
	}
	if e = r.store.Read(ctx, func(tx *sql.Tx) error {
		return r.contracts.RequireAgency(ctx, tx, token, p, ident.Manage, agency, true)
	}); e != nil {
		return source.DirectorySnapshot{}, "", hideAccountObject(e)
	}
	snapshot, e := r.directory.Snapshot(ctx, group)
	if e != nil {
		return source.DirectorySnapshot{}, "", e
	}
	snapshot, d, e := snapshot.Canonical()
	if e != nil || snapshot.GroupID != group || snapshot.SiteID != r.site || snapshot.SourceEpoch != r.epoch || (r.directoryEpoch != "" && snapshot.DirectoryEpoch != r.directoryEpoch) {
		return source.DirectorySnapshot{}, "", ident.ErrBackendUnavailable
	}
	p, e = r.CheckStaff(ctx, token, monitor, ident.Manage)
	if e != nil {
		return source.DirectorySnapshot{}, "", e
	}
	e = r.store.Read(ctx, func(tx *sql.Tx) error {
		return r.contracts.RequireAgency(ctx, tx, token, p, ident.Manage, agency, true)
	})
	if e != nil {
		return source.DirectorySnapshot{}, "", hideAccountObject(e)
	}
	return snapshot, d, nil
}
func (r *Runtime) ObserveOrganization(ctx context.Context, token, monitor, csrf string, group int64, in store.OrganizationObservation) (store.Outcome, error) {
	if e := r.CheckStaffCSRF(ctx, monitor, token, csrf); e != nil {
		return store.Outcome{}, e
	}
	s, d, e := r.CurrentOrganization(ctx, token, monitor, in.AgencyID, group)
	if e != nil {
		return store.Outcome{}, e
	}
	if d != in.ExpectedDigest {
		return store.Outcome{}, store.ErrConflict
	}
	in.Snapshot = s
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Manage)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.contracts.ObserveOrganization(ctx, token, p, in)
	return out, hideAccountObject(e)
}
func (r *Runtime) Organizations(ctx context.Context, token, monitor, agency, after string, limit int) (store.DirectoryPage[store.OrganizationVersion], error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.DirectoryPage[store.OrganizationVersion]{}, e
	}
	out, e := r.contracts.Organizations(ctx, token, p, agency, after, limit)
	if e != nil {
		return store.DirectoryPage[store.OrganizationVersion]{}, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.DirectoryPage[store.OrganizationVersion]{}, e
	}
	return out, nil
}
func (r *Runtime) OrganizationVersion(ctx context.Context, token, monitor, id string) (store.OrganizationVersion, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.OrganizationVersion{}, e
	}
	out, e := r.contracts.OrganizationVersion(ctx, token, p, id)
	if e != nil {
		return store.OrganizationVersion{}, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.OrganizationVersion{}, e
	}
	return out, nil
}
func (r *Runtime) Timelines(ctx context.Context, token, monitor string, target store.TimelineTarget, before int64) (store.DefaultTermsView, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.DefaultTermsView{}, e
	}
	out, e := r.contracts.Timelines(ctx, token, p, target, before, 25)
	if e != nil {
		return store.DefaultTermsView{}, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.DefaultTermsView{}, e
	}
	return out, nil
}
func (r *Runtime) ProposeTimeline(ctx context.Context, token, monitor, csrf string, in store.TimelineProposal) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Manage)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.contracts.ProposeTimeline(ctx, token, p, in)
	return out, hideAccountObject(e)
}
