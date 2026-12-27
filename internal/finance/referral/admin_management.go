package referral

import (
	"context"
	"errors"
	"math/big"
	"reflect"
	"slices"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

type ManagementCustomer struct {
	GroupID                              int64
	AgencyID, DirectoryEpoch, Name       string
	Revision                             int64
	RevenueMicro, CostMicro, ProfitMicro *int64
	CountedElsewhere                     bool // The month is already in another agency's result.
}
type ManagementReport struct {
	Catalog        store.ManagementCatalog
	Customers      []ManagementCustomer
	DirectoryEpoch string
	Earnings       map[string]store.EarningsMonth
	Status         EarningsStatus
}

func (r *Runtime) ManagementCatalog(ctx context.Context, token, monitor string) (store.ManagementCatalog, error) {
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return store.ManagementCatalog{}, e
	}
	out, e := r.contracts.ManagementCatalog(ctx, token, p)
	if e != nil {
		return out, hideAccountObject(e)
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return store.ManagementCatalog{}, e
	}
	return out, nil
}

// SaveManagementAgency saves an agency together with its Finance login when
// in.Login is set. An existing login keeps its password when password is empty.
// password is hashed here and never stored or logged.
func (r *Runtime) SaveManagementAgency(ctx context.Context, token, monitor, csrf string, in store.ManagementAgencySave, password string) (store.Outcome, error) {
	need := ident.Manage
	if in.Login != "" {
		need |= ident.Grant
	}
	p, e := r.commandProof(ctx, token, monitor, csrf, need)
	if e != nil {
		return store.Outcome{}, e
	}
	if in.Login != "" && in.AgencyID == "" || password != "" {
		if in.OriginalRecord, p, e = r.originalPassword(ctx, token, monitor, password, need); e != nil {
			return store.Outcome{}, e
		}
	}
	out, e := r.contracts.SaveManagementAgency(ctx, token, p, in)
	return out, hideAccountObject(e)
}
func (r *Runtime) SetManagementAgencyEnabled(ctx context.Context, token, monitor, csrf string, in store.ManagementAgencyEnable) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Manage)
	if e != nil {
		return store.Outcome{}, e
	}
	out, e := r.contracts.SetManagementAgencyEnabled(ctx, token, p, in)
	return out, hideAccountObject(e)
}
func (r *Runtime) managementSnapshot(ctx context.Context, group int64) (source.DirectorySnapshot, string, error) {
	s, d, e := r.anySnapshot(ctx, group)
	if e == nil && s.Deleted {
		return source.DirectorySnapshot{}, "", store.ErrNotFound
	}
	return s, d, e
}

// anySnapshot also returns the marker of a deleted customer group.
func (r *Runtime) anySnapshot(ctx context.Context, group int64) (source.DirectorySnapshot, string, error) {
	if r.directory == nil {
		return source.DirectorySnapshot{}, "", ident.ErrBackendUnavailable
	}
	s, e := r.directory.Snapshot(ctx, group)
	if e != nil {
		return source.DirectorySnapshot{}, "", e
	}
	s, d, e := s.Canonical()
	if e != nil || s.GroupID != group || s.SiteID != r.site || s.SourceEpoch != r.epoch || (r.directoryEpoch != "" && s.DirectoryEpoch != r.directoryEpoch) {
		return source.DirectorySnapshot{}, "", ident.ErrBackendUnavailable
	}
	return s, d, nil
}
func (r *Runtime) SaveManagementAssociation(ctx context.Context, token, monitor, csrf string, in store.ManagementAssociationSave) (store.Outcome, error) {
	p, e := r.commandProof(ctx, token, monitor, csrf, ident.Manage)
	if e != nil {
		return store.Outcome{}, e
	}
	// A deleted group can still be removed from its agency, never attached.
	s, d, e := r.anySnapshot(ctx, in.GroupID)
	if e == nil && s.Deleted && in.AgencyID != "" {
		e = store.ErrNotFound
	}
	if e != nil {
		return store.Outcome{}, e
	}
	in.DirectoryEpoch, in.SnapshotDigest = s.DirectoryEpoch, d
	// Authenticate again before mutation. Current-directory management does
	// not approve or rewrite historical financial attribution.
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Manage); e != nil {
		return store.Outcome{}, e
	}
	out, e := r.contracts.SaveManagementAssociation(ctx, token, p, in)
	return out, hideAccountObject(e)
}

// customerIncome adds up the amounts of each customer. A key without
// rows had no consumption; only an open month with no row at all stays unknown.
func customerIncome(customers []ManagementCustomer, members [][]int64, income map[int64]store.ManagementUserIncome, final bool) error {
	for i, group := range members {
		revenue, cost := new(big.Int), new(big.Int)
		unknown, any := false, false
		for _, u := range group {
			v, found := income[u]
			any = any || found
			revenue.Add(revenue, big.NewInt(v.Revenue))
			cost.Add(cost, big.NewInt(v.Cost))
			unknown = unknown || v.Unknown
		}
		if !any && !final {
			continue
		}
		if !revenue.IsInt64() || !cost.IsInt64() {
			return store.ErrInvalid
		}
		v := revenue.Int64()
		customers[i].RevenueMicro = &v
		if !unknown {
			profit := new(big.Int).Sub(revenue, cost)
			if !profit.IsInt64() {
				return store.ErrInvalid
			}
			c, p := cost.Int64(), profit.Int64()
			customers[i].CostMicro, customers[i].ProfitMicro = &c, &p
		}
	}
	return nil
}

// importedMonth picks the catalogued import of a month without an adopted
// close, preferring a finalized one. nil means there is none.
func (r *Runtime) importedMonth(p ident.Proof, month string) (*ReconImportSource, error) {
	if r.imports == nil {
		return nil, nil
	}
	var selected *ReconImportSource
	for _, candidate := range r.imports.sources {
		if candidate.Daily || candidate.Permit.Month != month {
			continue
		}
		s, e := r.importSource(candidate.Ref, p)
		if e != nil {
			continue
		}
		if selected == nil || s.Permit.Sequence > 0 && selected.Permit.Sequence == 0 {
			copy := s
			selected = &copy
		} else if (s.Permit.Sequence > 0) == (selected.Permit.Sequence > 0) && s.ReceiptID != selected.ReceiptID {
			return nil, store.ErrConflict
		}
	}
	return selected, nil
}
func (r *Runtime) ManagementReport(ctx context.Context, token, monitor, month string) (ManagementReport, error) {
	catalog, e := r.ManagementCatalog(ctx, token, monitor)
	if e != nil {
		return ManagementReport{}, e
	}
	out := ManagementReport{Catalog: catalog, Customers: []ManagementCustomer{}, DirectoryEpoch: r.directoryEpoch}
	p, e := r.CheckStaff(ctx, token, monitor, ident.Read)
	if e != nil {
		return ManagementReport{}, e
	}
	users := map[int64]bool{}
	members := [][]int64{}
	visible := map[string]bool{}
	for _, agency := range catalog.Agencies {
		visible[agency.ID] = true
	}
	for _, g := range catalog.Groups {
		s, _, e := r.managementSnapshot(ctx, g.GroupID)
		if errors.Is(e, store.ErrNotFound) {
			continue
		}
		if e != nil {
			return ManagementReport{}, e
		}
		if s.DirectoryEpoch != g.DirectoryEpoch {
			continue
		}
		if out.DirectoryEpoch != "" && out.DirectoryEpoch != s.DirectoryEpoch {
			return ManagementReport{}, store.ErrConflict
		}
		out.DirectoryEpoch = s.DirectoryEpoch
		if g.AgencyID == "" || !visible[g.AgencyID] {
			continue
		}
		out.Customers = append(out.Customers, ManagementCustomer{GroupID: g.GroupID, AgencyID: g.AgencyID, DirectoryEpoch: s.DirectoryEpoch, Name: s.Name, Revision: g.Revision})
		members = append(members, s.Members)
		for _, u := range s.Members {
			if users[u] {
				return ManagementReport{}, store.ErrConflict
			}
			users[u] = true
		}
		if len(users) > 5000 {
			return ManagementReport{}, store.ErrSourceLimit
		}
	}
	ids := make([]int64, 0, len(users))
	for id := range users {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	// An automatically adopted close is authoritative for its month. Explicitly
	// catalogued imports remain the source for months without one.
	var selected *ReconImportSource
	groups := make([]int64, len(out.Customers))
	for i, v := range out.Customers {
		groups[i] = v.GroupID
	}
	income, final, e := r.contracts.CloseIncome(ctx, token, p, month, groups)
	named := e == nil
	if named { // Recon already names the customer of every row.
		members = make([][]int64, len(groups))
		for i, g := range groups {
			members[i] = []int64{g}
		}
	}
	if e != nil && !errors.Is(e, store.ErrNotFound) {
		return ManagementReport{}, hideAccountObject(e)
	}
	if !named {
		var err error
		if selected, err = r.importedMonth(p, month); err != nil {
			return ManagementReport{}, err
		}
	}
	if selected != nil {
		income, e = r.contracts.ManagementIncome(ctx, token, p, selected.AgencyID, selected.ReceiptID, month, ids)
		if e != nil && !errors.Is(e, store.ErrNotFound) {
			return ManagementReport{}, hideAccountObject(e)
		}
		final = e == nil && selected.Permit.Sequence > 0
	}
	if e == nil {
		if e = customerIncome(out.Customers, members, income, final); e != nil {
			return ManagementReport{}, e
		}
	}
	if _, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return ManagementReport{}, e
	}
	if selected != nil {
		again, err := r.importSource(selected.Ref, p)
		if err != nil || again != *selected {
			return ManagementReport{}, store.ErrConflict
		}
	}
	current, e := r.ManagementCatalog(ctx, token, monitor)
	if e != nil {
		return ManagementReport{}, e
	}
	if !reflect.DeepEqual(current, catalog) {
		return ManagementReport{}, store.ErrConflict
	}
	agencies := []string{}
	for _, agency := range catalog.Agencies {
		agencies = append(agencies, agency.ID)
	}
	if p, e = r.CheckStaff(ctx, token, monitor, ident.Read); e != nil {
		return ManagementReport{}, e
	}
	var counted store.EarningsCounted
	if out.Earnings, counted, e = r.contracts.EarningsOverview(ctx, token, p, month, agencies); e != nil {
		return ManagementReport{}, hideAccountObject(e)
	}
	for i, v := range out.Customers {
		out.Customers[i].CountedElsewhere = counted.Elsewhere(v.DirectoryEpoch, v.GroupID, v.AgencyID)
	}
	out.Status = r.EarningsStatus()
	return out, nil
}
