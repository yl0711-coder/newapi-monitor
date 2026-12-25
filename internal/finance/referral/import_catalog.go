//go:build unix

package referral

import (
	"context"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

func (r *Runtime) configureApprovedCatalog(ctx context.Context, path, pin string) error {
	if r.store.Identity().Environment != "real" || r.contracts == nil {
		return store.ErrInvalid
	}
	in, err := store.LoadImportCatalog(path, pin)
	if err != nil {
		return err
	}
	recovery, err := r.store.Recovery(ctx)
	if err != nil {
		return err
	}
	if in.Schema != "referral-import-catalog/1" || in.DatabaseID != r.store.Identity().DatabaseID || in.RecoveryID != recovery.Incarnation || recovery.State != "active" || len(in.Entries) == 0 || len(in.Entries) > 32 {
		return store.ErrIdentity
	}
	sources := make([]ReconImportSource, 0, len(in.Entries))
	for _, entry := range in.Entries {
		admission, err := r.store.ImportAdmission(ctx, entry.AdmissionID)
		if err != nil {
			return err
		}
		sources = append(sources, ReconImportSource{Ref: entry.Ref, PersonID: admission.PersonID, AgencyID: admission.AgencyID,
			ApprovalRef: admission.ApprovalRef, ReceiptID: admission.ReceiptID, ValidUntil: admission.ValidUntil,
			Permit: admission.Permit, ExpectedRevision: admission.ExpectedRevision, Daily: admission.Kind != "monthly", AdmissionID: entry.AdmissionID})
	}
	a, err := recon.OpenArchive(in.ArchiveDirectory)
	if err != nil {
		return err
	}
	if err = r.ConfigureApprovedReconImports(a, sources); err != nil {
		_ = a.Close()
		return err
	}
	r.ownedArchive = a
	return nil
}
