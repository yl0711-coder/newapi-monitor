//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

func (s *Store) reconLease(ctx context.Context, c *sql.Conn, p recon.Permit, id string, l Lease, completed bool) error {
	r, e := activeRecovery(ctx, c)
	if e != nil {
		return e
	}
	if r.Incarnation != l.RecoveryID {
		return ErrConflict
	}
	in := ReconJobInput(p, id)
	var action, scope, hash, owner, recovery, state, result string
	var fence, until int64
	e = c.QueryRowContext(ctx, "SELECT action,scope,input_digest,owner,recovery_id,state,result_ref,fence,lease_until FROM ref_job WHERE id=?", l.ID).
		Scan(&action, &scope, &hash, &owner, &recovery, &state, &result, &fence, &until)
	if e != nil {
		return e
	}
	if action != in.Action || scope != in.Scope || hash != id || fence != l.Fence || recovery != l.RecoveryID {
		return ErrConflict
	}
	if completed && state == "accepted" && result == id {
		return nil
	}
	if owner != l.Owner || (state != "running" && state != "staged") || until <= s.now().Unix() {
		return ErrConflict
	}
	return nil
}

// ImportReconChunksSynthetic resumes immutable staging in at most 500-row
// transactions. No network, worker goroutine, real-data port or publication to
// agents is enabled here. expectedRevision is frozen in the job's checkpoint.
func (s *Store) ImportReconChunksSynthetic(ctx context.Context, a *recon.Archive, p recon.Permit, id string, l Lease, expectedRevision int64) (Outcome, error) {
	return s.ImportReconGuardedSynthetic(ctx, a, p, id, l, expectedRevision, nil)
}

// ImportReconGuardedSynthetic reauthorizes outside each short write and checks
// that proof again inside the transaction. The production environment stays shut.
func (s *Store) ImportReconGuardedSynthetic(ctx context.Context, a *recon.Archive, p recon.Permit, id string, l Lease, expectedRevision int64, authorize func(context.Context) (func(*sql.Conn) error, error)) (Outcome, error) {
	if s.id.Environment != "synthetic" {
		return Outcome{}, ErrInvalid
	}
	return s.importReconGuarded(ctx, a, p, id, l, expectedRevision, authorize)
}
func (s *Store) importReconGuarded(ctx context.Context, a *recon.Archive, p recon.Permit, id string, l Lease, expectedRevision int64, authorize func(context.Context) (func(*sql.Conn) error, error)) (Outcome, error) {
	if a == nil || !validDigest(id) || !validID(l.ID) || !validID(l.RecoveryID) || !validText(l.Owner, 160) || l.Fence < 1 || expectedRevision < 0 || expectedRevision == 9223372036854775807 {
		return Outcome{}, ErrInvalid
	}
	receipt, batch, e := a.Read(ctx, id)
	if e != nil {
		return Outcome{}, e
	}
	if receipt.Permit != p {
		return Outcome{}, ErrInvalid
	}
	metadata := batch
	metadata.Rows = nil
	raw, e := json.Marshal(metadata)
	if e != nil {
		return Outcome{}, e
	}
	rr, e := json.Marshal(receipt)
	if e != nil {
		return Outcome{}, e
	}
	binding, _ := json.Marshal(struct {
		ID       string
		Revision int64
	}{id, expectedRevision})
	checkpoint := "recon:" + digest(string(binding))
	// Reserve the exact original and resume intent before writing any rows.
	write := func(apply func(*sql.Conn) error) error {
		return s.writeReconGuarded(ctx, authorize, apply)
	}
	e = write(func(c *sql.Conn) error {
		return s.reserveRecon(ctx, c, p, id, l, checkpoint, batch, raw, rr)
	})
	if e != nil {
		return Outcome{}, e
	}
	parts := []reconPart{}
	for offset := 0; offset < len(batch.Rows); {
		start := offset
		encoded := [][]byte{}
		size := 0
		for offset < len(batch.Rows) && len(encoded) < 500 {
			b, err := json.Marshal(batch.Rows[offset])
			if err != nil {
				return Outcome{}, err
			}
			if size+len(b) > 1<<20 && len(encoded) > 0 {
				break
			}
			size += len(b)
			encoded = append(encoded, b)
			offset++
		}
		joined, _ := json.Marshal(encoded)
		part := reconPart{start + 1, len(encoded), digest(string(joined))}
		parts = append(parts, part)
		e = write(func(c *sql.Conn) error {
			return s.stageReconPart(ctx, c, p, id, l, batch.Rows[start:offset], part, encoded)
		})
		if e != nil {
			return Outcome{}, e
		}
	}
	// No row scan under the publishing write lock: each immutable chunk's hash
	// and count was committed with its rows, and is matched to the verified source.
	cmd := Command{l.Owner, "recon.chunks", l.ID, digest(string(binding)), "synthetic staged archive import"}
	var finalCheck func(*sql.Conn) error
	if authorize != nil {
		finalCheck, e = authorize(ctx)
		if e != nil {
			return Outcome{}, e
		}
		if finalCheck == nil {
			return Outcome{}, ErrInvalid
		}
	}
	return s.executeChecked(ctx, cmd, false, func(c *sql.Conn) error {
		if finalCheck != nil {
			if err := finalCheck(c); err != nil {
				return err
			}
		}
		return s.reconLease(ctx, c, p, id, l, true)
	}, func(c *sql.Conn) (string, error) {
		return s.acceptReconParts(ctx, c, id, l, expectedRevision, batch, parts)
	})
}

// writeReconGuarded reauthorizes outside the write and checks that proof inside it.
func (s *Store) writeReconGuarded(ctx context.Context, authorize func(context.Context) (func(*sql.Conn) error, error), apply func(*sql.Conn) error) error {
	var check func(*sql.Conn) error
	if authorize != nil {
		var err error
		check, err = authorize(ctx)
		if err != nil {
			return err
		}
		if check == nil {
			return ErrInvalid
		}
	}
	return s.write(ctx, func(c *sql.Conn) error {
		if check != nil {
			if e := check(c); e != nil {
				return e
			}
		}
		return apply(c)
	})
}

// reserveRecon pins the exact original and resume intent on the job.
func (s *Store) reserveRecon(ctx context.Context, c *sql.Conn, p recon.Permit, id string, l Lease, checkpoint string, batch recon.Batch, raw, rr []byte) error {
	if e := s.reconLease(ctx, c, p, id, l, true); e != nil {
		return e
	}
	var state, old string
	if e := c.QueryRowContext(ctx, "SELECT state,checkpoint FROM ref_job WHERE id=?", l.ID).Scan(&state, &old); e != nil {
		return e
	}
	if state == "accepted" {
		return nil
	}
	if old != "" && old != checkpoint {
		return ErrConflict
	}
	var saved, savedReceipt string
	err := c.QueryRowContext(ctx, "SELECT batch_json,receipt_json FROM ref_source_batch WHERE id=?", id).Scan(&saved, &savedReceipt)
	if err == nil {
		if saved != string(raw) || savedReceipt != string(rr) {
			return ErrConflict
		}
	} else if errors.Is(err, sql.ErrNoRows) {
		// Fixed close collisions never replace the pinned original.
		var other string
		if batch.Sequence > 0 {
			err = c.QueryRowContext(ctx, "SELECT id FROM ref_source_batch WHERE site_id=? AND source_epoch=? AND month=? AND basis='fixed-close' AND sequence=?", batch.SiteID, batch.SourceEpoch, batch.Month, batch.Sequence).Scan(&other)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if other != "" && other != id {
				return ErrConflict
			}
		}
		if _, err = c.ExecContext(ctx, "INSERT INTO ref_source_batch VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", id, batch.SiteID, batch.SourceEpoch, batch.Month, batch.Basis, batch.Sequence, batch.FactsSHA256, batch.EvidenceSHA256, batch.PermitSHA256, string(rr), string(raw), len(batch.Rows), s.now().Unix()); err != nil {
			return err
		}
	} else {
		return err
	}
	_, err = c.ExecContext(ctx, "UPDATE ref_job SET checkpoint=?,state='staged' WHERE id=?", checkpoint, l.ID)
	return err
}

type reconPart struct {
	start, count int
	hash         string
}

// stageReconPart stores one immutable chunk, or matches the stored one.
func (s *Store) stageReconPart(ctx context.Context, c *sql.Conn, p recon.Permit, id string, l Lease, source []recon.Row, part reconPart, encoded [][]byte) error {
	if err := s.reconLease(ctx, c, p, id, l, true); err != nil {
		return err
	}
	var accepted int
	if err := c.QueryRowContext(ctx, "SELECT count(*) FROM ref_source_acceptance WHERE batch_id=?", id).Scan(&accepted); err != nil {
		return err
	}
	if accepted > 0 {
		return nil
	}
	var got string
	var count int
	err := c.QueryRowContext(ctx, "SELECT row_count,digest FROM ref_source_chunk WHERE batch_id=? AND start_row=?", id, part.start).Scan(&count, &got)
	if err == nil {
		if count != part.count || got != part.hash {
			return ErrConflict
		}
	} else if errors.Is(err, sql.ErrNoRows) {
		for i, b := range encoded {
			r := source[i]
			if _, err = c.ExecContext(ctx, "INSERT INTO ref_source_fact VALUES(?,?,?,?,?,?,?,?,?)", id, r.Number, r.UserID, r.CustomerID, r.Source, r.RevenueMicro, r.CostMicro, r.Kind, string(b)); err != nil {
				return err
			}
		}
		if _, err = c.ExecContext(ctx, "INSERT INTO ref_source_chunk VALUES(?,?,?,?)", id, part.start, part.count, part.hash); err != nil {
			return err
		}
	} else {
		return err
	}
	// Renew only when due; stale owners cannot revive an expired lease.
	_, err = c.ExecContext(ctx, "UPDATE ref_job SET lease_until=? WHERE id=? AND lease_until<?", s.now().Unix()+60, l.ID, s.now().Unix()+40)
	return err
}

// acceptReconParts matches every stored chunk, then publishes the source head.
func (s *Store) acceptReconParts(ctx context.Context, c *sql.Conn, id string, l Lease, expectedRevision int64, batch recon.Batch, parts []reconPart) (string, error) {
	rows, err := c.QueryContext(ctx, "SELECT start_row,row_count,digest FROM ref_source_chunk WHERE batch_id=? ORDER BY start_row", id)
	if err != nil {
		return "", err
	}
	i := 0
	for rows.Next() {
		var got reconPart
		if err = rows.Scan(&got.start, &got.count, &got.hash); err != nil {
			break
		}
		if i >= len(parts) || got != parts[i] {
			err = ErrConflict
			break
		}
		i++
	}
	if err == nil {
		err = rows.Err()
	}
	_ = rows.Close()
	if err != nil {
		return "", err
	}
	if i != len(parts) {
		return "", ErrConflict
	}
	var current string
	var rev int64
	err = c.QueryRowContext(ctx, "SELECT batch_id,revision FROM ref_source_head WHERE site_id=? AND source_epoch=? AND month=? AND basis=?", batch.SiteID, batch.SourceEpoch, batch.Month, batch.Basis).Scan(&current, &rev)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if rev != expectedRevision {
		return "", ErrConflict
	}
	if _, err = c.ExecContext(ctx, "INSERT INTO ref_source_acceptance VALUES(?,?)", id, s.now().Unix()); err != nil {
		return "", err
	}
	if current != id {
		if _, err = c.ExecContext(ctx, `INSERT INTO ref_source_head VALUES(?,?,?,?,?,?) ON CONFLICT(site_id,source_epoch,month,basis) DO UPDATE SET batch_id=excluded.batch_id,revision=excluded.revision`, batch.SiteID, batch.SourceEpoch, batch.Month, batch.Basis, id, rev+1); err != nil {
			return "", err
		}
	}
	_, err = c.ExecContext(ctx, "UPDATE ref_job SET state='accepted',result_ref=?,completed_at=?,owner='',lease_until=0 WHERE id=?", id, s.now().Unix(), l.ID)
	return id, err
}
