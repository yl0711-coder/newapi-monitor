//go:build unix

package recon

import (
	"context"
	"time"
)

// ReceiveDailyOriginal applies the same independently approved scope, operator,
// time window and two fingerprints to a daily companion. It does not grant
// business admission; a real caller must still check current staff revocation.
func (r *ApprovedReceiver) ReceiveDailyOriginal(ctx context.Context, ref, operator string, artifact Artifact) (Receipt, bool, error) {
	e, err := r.selected(ctx, ref, operator)
	if err != nil || e.Permit.Sequence != 0 {
		if err != nil {
			return Receipt{}, false, err
		}
		return Receipt{}, false, ErrInvalid
	}
	ctx, cancel := context.WithDeadline(ctx, time.Unix(e.ValidUntil, 0))
	defer cancel()
	return r.archive.ReceiveDaily(ctx, e.Permit, e.EvidenceSHA256, artifact)
}

// ReadDailyOriginal rechecks the expected receipt, source, operator and deadline.
func (r *ApprovedReceiver) ReadDailyOriginal(ctx context.Context, ref, operator, id string) (Receipt, DailyBatch, error) {
	e, err := r.selected(ctx, ref, operator)
	if err != nil {
		return Receipt{}, DailyBatch{}, err
	}
	if e.Permit.Sequence != 0 || id != approvedReceiptID(e) {
		return Receipt{}, DailyBatch{}, ErrInvalid
	}
	receipt, batch, err := r.archive.ReadDaily(ctx, id)
	if err != nil {
		return Receipt{}, DailyBatch{}, err
	}
	if receipt.Permit != e.Permit || receipt.EvidenceSHA256 != e.EvidenceSHA256 || receipt.FactsSHA256 != e.Permit.FactsSHA256 {
		return Receipt{}, DailyBatch{}, ErrInvalid
	}
	if _, err = r.selected(ctx, ref, operator); err != nil {
		return Receipt{}, DailyBatch{}, err
	}
	return receipt, batch, nil
}
