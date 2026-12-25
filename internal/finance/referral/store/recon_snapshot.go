//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

// ErrSourceLimit is the explicit capacity boundary of the small-batch storage
// slice. Callers must not silently truncate or treat this as corrupt evidence.
var ErrSourceLimit = errors.New("referral source requires chunked staging")

// ReconJobInput pins an INTERNAL worker job to a private, approved original.
// It grants no authority; HTTP callers must never construct permits themselves.
func ReconJobInput(p recon.Permit, receiptID string) JobInput {
	b, _ := json.Marshal(p)
	return JobInput{Action: "recon.import", Scope: digest(string(b)), InputDigest: receiptID}
}

// ImportReconSynthetic is the first bounded E02 storage slice, NOT a public
// endpoint or real-data authority. It accepts up to 500 rows in one transaction;
// larger input explicitly refuses without a partial batch. Chunked staging,
// authority-bound HTTP admission and real-data policy acceptance remain TODO.
func (s *Store) ImportReconSynthetic(ctx context.Context, a *recon.Archive, p recon.Permit, id string, l Lease, expectedRevision int64) (Outcome, error) {
	if s.id.Environment != "synthetic" || a == nil || !validDigest(id) || expectedRevision < 0 ||
		!validID(l.ID) || !validID(l.RecoveryID) || !validText(l.Owner, 160) || l.Fence < 1 {
		return Outcome{}, ErrInvalid
	}
	// The archive rechecks the actual bytes and scope before any database lock.
	receipt, batch, err := a.Read(ctx, id)
	if err != nil {
		return Outcome{}, err
	}
	if receipt.Permit != p {
		return Outcome{}, ErrInvalid
	}
	if len(batch.Rows) > 500 {
		return Outcome{}, ErrSourceLimit
	}
	rawReceipt, err := json.Marshal(receipt)
	if err != nil {
		return Outcome{}, err
	}
	rawBatch, err := json.Marshal(batch)
	if err != nil {
		return Outcome{}, err
	}
	if len(rawBatch)+len(rawReceipt) > 1<<20 {
		return Outcome{}, ErrSourceLimit
	}
	type fact struct {
		row recon.Row
		raw []byte
	}
	facts := make([]fact, len(batch.Rows))
	for i, r := range batch.Rows {
		b, e := json.Marshal(r)
		if e != nil {
			return Outcome{}, e
		}
		facts[i] = fact{r, b}
	}
	input := ReconJobInput(p, id)
	body, _ := json.Marshal(struct {
		Lease    Lease
		Receipt  string
		Revision int64
	}{l, id, expectedRevision})
	cmd := Command{l.Owner, "recon.import", l.ID, digest(string(body)), "synthetic approved archive import"}
	return s.executeChecked(ctx, cmd, false, func(c *sql.Conn) error {
		return s.smallReconLease(ctx, c, input, id, l)
	}, func(c *sql.Conn) (string, error) {
		var current string
		var revision int64
		e := c.QueryRowContext(ctx, "SELECT batch_id,revision FROM ref_source_head WHERE site_id=? AND source_epoch=? AND month=? AND basis=?",
			batch.SiteID, batch.SourceEpoch, batch.Month, batch.Basis).Scan(&current, &revision)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return "", e
		}
		if revision != expectedRevision {
			return "", ErrConflict
		}
		if revision == 9223372036854775807 {
			return "", ErrConflict
		}
		// A changed fixed close sequence requires a new explicit version, never overwrite.
		var previous string
		if batch.Sequence > 0 {
			e = c.QueryRowContext(ctx, "SELECT id FROM ref_source_batch WHERE site_id=? AND source_epoch=? AND month=? AND basis='fixed-close' AND sequence=?", batch.SiteID, batch.SourceEpoch, batch.Month, batch.Sequence).Scan(&previous)
			if e != nil && !errors.Is(e, sql.ErrNoRows) {
				return "", e
			}
			if previous != "" && previous != id {
				return "", ErrConflict
			}
		}
		var exists int
		e = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_source_batch WHERE id=?", id).Scan(&exists)
		if e != nil {
			return "", e
		}
		if exists == 0 {
			_, e = c.ExecContext(ctx, "INSERT INTO ref_source_batch VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", id, batch.SiteID, batch.SourceEpoch, batch.Month, batch.Basis, batch.Sequence, batch.FactsSHA256, batch.EvidenceSHA256, batch.PermitSHA256, string(rawReceipt), string(rawBatch), len(facts), s.now().Unix())
			if e != nil {
				return "", e
			}
			for _, f := range facts {
				r := f.row
				if _, e = c.ExecContext(ctx, "INSERT INTO ref_source_fact VALUES(?,?,?,?,?,?,?,?,?)", id, r.Number, r.UserID, r.CustomerID, r.Source, r.RevenueMicro, r.CostMicro, r.Kind, string(f.raw)); e != nil {
					return "", e
				}
			}
		} else {
			// A chunked batch may exist but remain private/incomplete. The
			// legacy small-batch path must never accept its unfinished rows.
			var accepted int
			if e = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_source_acceptance WHERE batch_id=?", id).Scan(&accepted); e != nil {
				return "", e
			}
			if accepted != 1 {
				return "", ErrConflict
			}
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_source_acceptance VALUES(?,?) ON CONFLICT(batch_id) DO NOTHING", id, s.now().Unix()); e != nil {
			return "", e
		}
		if current != id {
			_, e = c.ExecContext(ctx, `INSERT INTO ref_source_head VALUES(?,?,?,?,?,?)
    ON CONFLICT(site_id,source_epoch,month,basis) DO UPDATE SET batch_id=excluded.batch_id,revision=excluded.revision`,
				batch.SiteID, batch.SourceEpoch, batch.Month, batch.Basis, id, revision+1)
			if e != nil {
				return "", e
			}
		}
		// Source head, completion, audit and command record commit together.
		_, e = c.ExecContext(ctx, "UPDATE ref_job SET state='accepted',result_ref=?,completed_at=?,owner='',lease_until=0 WHERE id=?", id, s.now().Unix(), l.ID)
		return id, e
	})
}

// smallReconLease checks the job and lease of a single-transaction import.
func (s *Store) smallReconLease(ctx context.Context, c *sql.Conn, input JobInput, id string, l Lease) error {
	recovery, e := activeRecovery(ctx, c)
	if e != nil {
		return e
	}
	if recovery.Incarnation != l.RecoveryID {
		return ErrConflict
	}
	var action, scope, hash, owner, incarnation, state, result string
	var fence, until int64
	e = c.QueryRowContext(ctx, "SELECT action,scope,input_digest,owner,recovery_id,state,fence,lease_until,result_ref FROM ref_job WHERE id=?", l.ID).
		Scan(&action, &scope, &hash, &owner, &incarnation, &state, &fence, &until, &result)
	if e != nil {
		return e
	}
	if action != input.Action || scope != input.Scope || hash != input.InputDigest || fence != l.Fence || incarnation != l.RecoveryID {
		return ErrConflict
	}
	if state == "accepted" && result == id {
		return nil
	} // executeChecked still checks original command fingerprint.
	if owner != l.Owner || (state != "running" && state != "staged") || until <= s.now().Unix() {
		return ErrConflict
	}
	return nil
}

// ReconSnapshot reads an explicitly selected internal batch, not a portal DTO.
func (s *Store) ReconSnapshot(ctx context.Context, id string) (recon.Batch, error) {
	if !validDigest(id) {
		return recon.Batch{}, ErrInvalid
	}
	var raw string
	err := s.Read(ctx, func(tx *sql.Tx) error {
		if _, e := activeRecovery(ctx, tx); e != nil {
			return e
		}
		e := tx.QueryRowContext(ctx, "SELECT b.batch_json FROM ref_source_batch b JOIN ref_source_acceptance a ON a.batch_id=b.id WHERE b.id=?", id).Scan(&raw)
		if errors.Is(e, sql.ErrNoRows) {
			return ErrNotFound
		}
		if e != nil {
			return e
		}
		// Large imports persist their metadata separately from their rows.
		var b recon.Batch
		if json.Unmarshal([]byte(raw), &b) != nil {
			return ErrSchema
		}
		if b.Rows == nil {
			rows, e := tx.QueryContext(ctx, "SELECT row_json FROM ref_source_fact WHERE batch_id=? ORDER BY row_no", id)
			if e != nil {
				return e
			}
			defer rows.Close()
			b.Rows = []recon.Row{}
			for rows.Next() {
				var encoded string
				var row recon.Row
				if e = rows.Scan(&encoded); e != nil {
					return e
				}
				if json.Unmarshal([]byte(encoded), &row) != nil {
					return ErrSchema
				}
				b.Rows = append(b.Rows, row)
			}
			if e = rows.Err(); e != nil {
				return e
			}
			encoded, e := json.Marshal(b)
			if e != nil {
				return e
			}
			raw = string(encoded)
		}
		return nil
	})
	if err != nil {
		return recon.Batch{}, err
	}
	var b recon.Batch
	if json.Unmarshal([]byte(raw), &b) != nil {
		return recon.Batch{}, ErrSchema
	}
	return b, nil
}
