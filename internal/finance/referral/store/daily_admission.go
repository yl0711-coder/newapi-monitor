//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

// ImportAuthorization is an INTERNAL trusted application callback. It must
// refresh source authority before each write and recheck that proof in the
// transaction. The store also independently checks immutable admission/fences.
type ImportAuthorization func(context.Context) (func(*sql.Conn) error, error)

func (s *Store) admissionAuthorization(id string, expected ImportAdmission, authorize ImportAuthorization) ImportAuthorization {
	return func(ctx context.Context) (func(*sql.Conn) error, error) {
		check, err := authorize(ctx)
		if err != nil {
			return nil, err
		}
		if check == nil {
			return nil, ErrInvalid
		}
		return func(c *sql.Conn) error {
			if err := check(c); err != nil {
				return err
			}
			current, err := s.checkImportAdmission(ctx, c, id)
			if err != nil {
				return err
			}
			if current != expected {
				return ErrConflict
			}
			return nil
		}, nil
	}
}

// EnqueueApprovedDaily is only the REAL internal import port. It cannot accept
// a legacy review, an unbound projection, a synthetic catalog or a URL.
func (s *Store) EnqueueApprovedDaily(ctx context.Context, actor, key, reason, admissionID string, authorize ImportAuthorization) (Outcome, error) {
	return s.enqueueApprovedImport(ctx, actor, key, reason, admissionID, authorize, true)
}

func (s *Store) EnqueueApprovedMonthly(ctx context.Context, actor, key, reason, admissionID string, authorize ImportAuthorization) (Outcome, error) {
	return s.enqueueApprovedImport(ctx, actor, key, reason, admissionID, authorize, false)
}

func (s *Store) enqueueApprovedImport(ctx context.Context, actor, key, reason, admissionID string, authorize ImportAuthorization, daily bool) (Outcome, error) {
	if s.id.Environment != "real" || authorize == nil {
		return Outcome{}, ErrInvalid
	}
	in, err := s.ImportAdmission(ctx, admissionID)
	if err != nil {
		return Outcome{}, err
	}
	if daily == (in.Kind == "monthly") {
		return Outcome{}, ErrInvalid
	}
	check, err := s.admissionAuthorization(admissionID, in, authorize)(ctx)
	if err != nil {
		return Outcome{}, err
	}
	jobInput := DailyJobInput(in.Permit, in.ReceiptID)
	cp := dailyCheckpoint(in.ReceiptID, in.ExpectedRevision)
	action := "daily.approved.enqueue"
	if !daily {
		jobInput = ReconJobInput(in.Permit, in.ReceiptID)
		binding, _ := json.Marshal(struct {
			ID       string
			Revision int64
		}{in.ReceiptID, in.ExpectedRevision})
		cp = "recon:" + digest(string(binding))
		action = "recon.approved.enqueue"
	}
	raw, _ := json.Marshal(struct{ Admission, Checkpoint string }{admissionID, cp})
	return s.executeChecked(ctx, Command{actor, action, key, digest(string(raw)), reason}, false, check, func(c *sql.Conn) (string, error) {
		var id, old string
		err := c.QueryRowContext(ctx, "SELECT id,checkpoint FROM ref_job WHERE action=? AND scope=? AND input_digest=?", jobInput.Action, jobInput.Scope, jobInput.InputDigest).Scan(&id, &old)
		if err == nil {
			if old != cp {
				return "", ErrConflict
			}
		} else if errors.Is(err, sql.ErrNoRows) {
			var n int
			if err = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_job WHERE state IN ('ready','running','staged','retry_wait')").Scan(&n); err != nil {
				return "", err
			}
			if n >= 32 {
				return "", ErrBusy
			}
			id, err = newID()
			if err != nil {
				return "", err
			}
			_, err = c.ExecContext(ctx, "INSERT INTO ref_job(id,action,scope,input_digest,state,checkpoint,created_at) VALUES(?,?,?,?,'ready',?,?)", id, jobInput.Action, jobInput.Scope, jobInput.InputDigest, cp, s.now().Unix())
			if err != nil {
				return "", err
			}
		} else {
			return "", err
		}
		_, err = c.ExecContext(ctx, "INSERT INTO ref_import_job_admission VALUES(?,?) ON CONFLICT DO NOTHING", id, admissionID)
		return id, err
	})
}

// ImportDailyApproved reuses the exact tested chunked importer. The proof is
// checked before/inside each chunk and before replay lookup/final head switch.
// This does not enable real organization history or portal publication.
func (s *Store) ImportDailyApproved(ctx context.Context, a *recon.Archive, admissionID string, l Lease, authorize ImportAuthorization) (Outcome, error) {
	if s.id.Environment != "real" || a == nil || authorize == nil {
		return Outcome{}, ErrInvalid
	}
	in, err := s.ImportAdmission(ctx, admissionID)
	if err != nil {
		return Outcome{}, err
	}
	if in.Kind == "monthly" {
		return Outcome{}, ErrInvalid
	}
	rr, _, err := a.ReadDaily(ctx, in.ReceiptID)
	if err != nil {
		return Outcome{}, err
	}
	if rr.Version != 2 || rr.Permit != in.Permit || rr.EvidenceSHA256 != in.EvidenceSHA256 {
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
	return s.importDailyGuarded(ctx, a, in.Permit, in.ReceiptID, l, in.ExpectedRevision, guard, "verified approved internal daily import")
}
