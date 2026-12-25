package store

import "context"

// StopRecon releases only a still-owned lease, never an accepted job or head.
func (s *Store) StopRecon(ctx context.Context, l Lease, state string) error {
	if state != "reconcile" && state != "cancelled" {
		return ErrInvalid
	}
	return s.leaseUpdate(ctx, l, "UPDATE ref_job SET state=?,owner='',lease_until=0", state)
}
