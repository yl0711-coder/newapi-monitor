package store

import (
	"context"
	"database/sql"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

// ImportMonthlyApproved admits a fixed or current monthly original with the
// same chunking, fencing and replay behavior as the existing tested importer.
func (s *Store) ImportMonthlyApproved(ctx context.Context, a *recon.Archive, admissionID string, l Lease, authorize ImportAuthorization) (Outcome, error) {
	if s.id.Environment != "real" || a == nil || authorize == nil {
		return Outcome{}, ErrInvalid
	}
	in, err := s.ImportAdmission(ctx, admissionID)
	if err != nil {
		return Outcome{}, err
	}
	if in.Kind != "monthly" {
		return Outcome{}, ErrInvalid
	}
	rr, _, err := a.Read(ctx, in.ReceiptID)
	if err != nil {
		return Outcome{}, err
	}
	if rr.Permit != in.Permit || rr.EvidenceSHA256 != in.EvidenceSHA256 {
		return Outcome{}, ErrIdentity
	}
	wrapped := s.admissionAuthorization(admissionID, in, authorize)
	guard := func(ctx context.Context) (func(*sql.Conn) error, error) {
		check, err := wrapped(ctx)
		if err != nil {
			return nil, err
		}
		return func(c *sql.Conn) error {
			if err := check(c); err != nil {
				return err
			}
			var n int
			err := c.QueryRowContext(ctx, "SELECT count(*) FROM ref_import_job_admission WHERE job_id=? AND admission_id=?", l.ID, admissionID).Scan(&n)
			if err != nil {
				return err
			}
			if n != 1 {
				return ErrConflict
			}
			return nil
		}, nil
	}
	return s.importReconGuarded(ctx, a, in.Permit, in.ReceiptID, l, in.ExpectedRevision, guard)
}
