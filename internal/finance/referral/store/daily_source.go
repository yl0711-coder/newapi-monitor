//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

// DailyJobInput binds a private daily original, never a caller-supplied URL.
func DailyJobInput(p recon.Permit, receipt string) JobInput {
	b, _ := json.Marshal(p)
	return JobInput{"daily.import", digest(string(b)), receipt}
}

func dailyCheckpoint(id string, revision int64) string {
	b, _ := json.Marshal(struct {
		ID       string
		Revision int64
	}{id, revision})
	return "daily:" + digest(string(b))
}

// EnqueueDaily admits a scoped INTERNAL import. Real adoption remains disabled.
func (a *ContractTerms) EnqueueDaily(ctx context.Context, token string, p ident.Proof, agency, key, reason string, permit recon.Permit, receipt string, revision int64) (Outcome, error) {
	if a.s.id.Environment != "synthetic" || !validDigest(receipt) || permit.Sequence != 0 || permit.SiteID != a.site || permit.SourceEpoch != a.epoch || revision < 0 || revision == math.MaxInt64 {
		return Outcome{}, ErrInvalid
	}
	in := DailyJobInput(permit, receipt)
	checkpoint := dailyCheckpoint(receipt, revision)
	payload := struct {
		Input              JobInput
		Agency, Checkpoint string
	}{in, agency, checkpoint}
	return a.s.executeChecked(ctx, adminCommand(p, "daily.enqueue", key, reason, payload), false,
		func(c *sql.Conn) error { return a.RequireAgency(ctx, c, token, p, ident.Prepare, agency, true) }, func(c *sql.Conn) (string, error) {
			var id, old string
			err := c.QueryRowContext(ctx, "SELECT id,checkpoint FROM ref_job WHERE action=? AND scope=? AND input_digest=?", in.Action, in.Scope, in.InputDigest).Scan(&id, &old)
			if err == nil {
				if old != checkpoint {
					return "", ErrConflict
				}
				return id, nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return "", err
			}
			var count int
			if err = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_job WHERE state IN ('ready','running','staged','retry_wait')").Scan(&count); err != nil {
				return "", err
			}
			if count >= 32 {
				return "", ErrBusy
			}
			id, err = newID()
			if err != nil {
				return "", err
			}
			_, err = c.ExecContext(ctx, "INSERT INTO ref_job(id,action,scope,input_digest,state,checkpoint,created_at) VALUES(?,?,?,?,'ready',?,?)", id, in.Action, in.Scope, in.InputDigest, checkpoint, a.s.now().Unix())
			return id, err
		})
}

func (s *Store) dailyLease(ctx context.Context, c *sql.Conn, p recon.Permit, id string, l Lease) error {
	if !validID(l.ID) || !validID(l.RecoveryID) || !validText(l.Owner, 160) || l.Fence < 1 {
		return ErrInvalid
	}
	r, err := activeRecovery(ctx, c)
	if err != nil {
		return err
	}
	if r.Incarnation != l.RecoveryID {
		return ErrConflict
	}
	in := DailyJobInput(p, id)
	var action, scope, hash, owner, recovery, state, result string
	var fence, until int64
	err = c.QueryRowContext(ctx, "SELECT action,scope,input_digest,owner,recovery_id,state,result_ref,fence,lease_until FROM ref_job WHERE id=?", l.ID).Scan(&action, &scope, &hash, &owner, &recovery, &state, &result, &fence, &until)
	if err != nil {
		return err
	}
	if action != in.Action || scope != in.Scope || hash != in.InputDigest || fence != l.Fence || recovery != l.RecoveryID {
		return ErrConflict
	}
	if state == "accepted" && result == id {
		return nil
	}
	if owner != l.Owner || (state != "running" && state != "staged") || until <= s.now().Unix() {
		return ErrConflict
	}
	return nil
}

type dailyPart struct {
	kind         string
	start, count int
	hash         string
	rows         [][]byte
}

func dailyParts(b recon.DailyBatch) ([]dailyPart, error) {
	parts := []dailyPart{}
	for _, kind := range []string{"monthly", "daily"} {
		count := len(b.Rows)
		if kind == "monthly" {
			count = len(b.Monthly.Rows)
		}
		for offset := 0; offset < count; {
			part := dailyPart{kind: kind, start: offset + 1, rows: [][]byte{}}
			size := 0
			for offset < count && len(part.rows) < 500 {
				var value any
				if kind == "monthly" {
					value = b.Monthly.Rows[offset]
				} else {
					value = b.Rows[offset]
				}
				raw, err := json.Marshal(value)
				if err != nil {
					return nil, err
				}
				if len(raw) > 1<<20 {
					return nil, ErrSourceLimit
				}
				if len(part.rows) > 0 && size+len(raw) > 1<<20 {
					break
				}
				part.rows = append(part.rows, raw)
				size += len(raw)
				offset++
			}
			raw, _ := json.Marshal(part.rows)
			part.count, part.hash = len(part.rows), digest(string(raw))
			parts = append(parts, part)
		}
	}
	return parts, nil
}

// ImportDailySynthetic stages monthly and daily facts in bounded transactions,
// reauthorizing before and inside EVERY write. Only a complete validated source
// becomes readable; authority loss, stale leases or unknown COMMIT never retry
// implicitly. The caller reconciles the same job/command after uncertainty.
func (s *Store) ImportDailySynthetic(ctx context.Context, a *recon.Archive, permit recon.Permit, id string, l Lease, revision int64, authorize func(context.Context) (func(*sql.Conn) error, error)) (Outcome, error) {
	if s.id.Environment != "synthetic" {
		return Outcome{}, ErrInvalid
	}
	return s.importDailyGuarded(ctx, a, permit, id, l, revision, authorize, "synthetic verified daily import")
}

func (s *Store) importDailyGuarded(ctx context.Context, a *recon.Archive, permit recon.Permit, id string, l Lease, revision int64, authorize func(context.Context) (func(*sql.Conn) error, error), reason string) (Outcome, error) {
	if a == nil || authorize == nil || !validDigest(id) || permit.Sequence != 0 || revision < 0 || revision == math.MaxInt64 {
		return Outcome{}, ErrInvalid
	}
	receipt, batch, err := a.ReadDaily(ctx, id)
	if err != nil {
		return Outcome{}, err
	}
	if receipt.Permit != permit || receipt.Version != 2 || batch.SHA256 != receipt.EvidenceSHA256 || len(batch.Monthly.Users) > 500 {
		return Outcome{}, ErrInvalid
	}
	metadata := batch
	metadata.Rows, metadata.Monthly.Rows = nil, nil
	raw, err := json.Marshal(metadata)
	if err != nil || len(raw) > 1<<20 {
		return Outcome{}, ErrSourceLimit
	}
	rr, _ := json.Marshal(receipt)
	parts, err := dailyParts(batch)
	if err != nil {
		return Outcome{}, err
	}
	write := func(apply func(*sql.Conn) error) error {
		check, err := authorize(ctx)
		if err != nil {
			return err
		}
		if check == nil {
			return ErrInvalid
		}
		return s.write(ctx, func(c *sql.Conn) error {
			if err := check(c); err != nil {
				return err
			}
			if err := s.dailyLease(ctx, c, permit, id, l); err != nil {
				return err
			}
			return apply(c)
		})
	}
	err = write(func(c *sql.Conn) error {
		return s.reserveDaily(ctx, c, permit, id, l, revision, batch, raw, rr)
	})
	if err != nil {
		return Outcome{}, err
	}
	for _, part := range parts {
		err = write(func(c *sql.Conn) error {
			return s.stageDailyPart(ctx, c, id, l, batch, part)
		})
		if err != nil {
			return Outcome{}, err
		}
	}
	check, err := authorize(ctx)
	if err != nil {
		return Outcome{}, err
	}
	if check == nil {
		return Outcome{}, ErrInvalid
	}
	cmd := Command{l.Owner, "daily.complete", l.ID, digest(dailyCheckpoint(id, revision)), reason}
	return s.executeChecked(ctx, cmd, false, func(c *sql.Conn) error {
		if err := check(c); err != nil {
			return err
		}
		return s.dailyLease(ctx, c, permit, id, l)
	}, func(c *sql.Conn) (string, error) {
		return s.acceptDailyParts(ctx, c, permit, id, l, revision, parts)
	})
}

// reserveDaily pins the exact original on the staged job.
func (s *Store) reserveDaily(ctx context.Context, c *sql.Conn, permit recon.Permit, id string, l Lease, revision int64, batch recon.DailyBatch, raw, rr []byte) error {
	var state, checkpoint string
	if err := c.QueryRowContext(ctx, "SELECT state,checkpoint FROM ref_job WHERE id=?", l.ID).Scan(&state, &checkpoint); err != nil {
		return err
	}
	if checkpoint != dailyCheckpoint(id, revision) {
		return ErrConflict
	}
	if state == "accepted" {
		return nil
	}
	var saved, savedReceipt, savedHash string
	err := c.QueryRowContext(ctx, "SELECT metadata_json,receipt_json,metadata_digest FROM ref_day_batch WHERE id=?", id).Scan(&saved, &savedReceipt, &savedHash)
	if err == nil {
		if saved != string(raw) || savedReceipt != string(rr) || savedHash != digest(saved) {
			return ErrConflict
		}
	} else if errors.Is(err, sql.ErrNoRows) {
		_, err = c.ExecContext(ctx, "INSERT INTO ref_day_batch VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", id, permit.SiteID, permit.SourceEpoch, permit.Month, permit.FactsSHA256, batch.SHA256, permit.ManifestSHA256, string(rr), string(raw), digest(string(raw)), len(batch.Rows), len(batch.Monthly.Rows), s.now().Unix())
		if err != nil {
			return err
		}
	} else {
		return err
	}
	_, err = c.ExecContext(ctx, "UPDATE ref_job SET state='staged' WHERE id=?", l.ID)
	return err
}

// stageDailyPart stores one immutable chunk, or matches the stored one.
func (s *Store) stageDailyPart(ctx context.Context, c *sql.Conn, id string, l Lease, batch recon.DailyBatch, part dailyPart) error {
	var accepted int
	if err := c.QueryRowContext(ctx, "SELECT count(*) FROM ref_day_acceptance WHERE batch_id=?", id).Scan(&accepted); err != nil {
		return err
	}
	if accepted == 1 {
		return nil
	}
	var count int
	var hash string
	err := c.QueryRowContext(ctx, "SELECT row_count,digest FROM ref_day_chunk WHERE batch_id=? AND kind=? AND start_row=?", id, part.kind, part.start).Scan(&count, &hash)
	if err == nil {
		if count != part.count || hash != part.hash {
			return ErrConflict
		}
		_, err = c.ExecContext(ctx, "UPDATE ref_job SET lease_until=? WHERE id=? AND lease_until<?", s.now().Unix()+60, l.ID, s.now().Unix()+40)
		return err
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	for n, row := range part.rows {
		day, source, user := "", "", int64(0)
		if part.kind == "daily" {
			r := batch.Rows[part.start+n-1]
			day, source, user = r.Day, r.Identity.Source, r.Identity.UserID
		} else {
			r := batch.Monthly.Rows[part.start+n-1]
			source, user = r.Source, r.UserID
		}
		if _, err = c.ExecContext(ctx, "INSERT INTO ref_day_fact VALUES(?,?,?,?,?,?,?)", id, part.kind, part.start+n, day, user, source, string(row)); err != nil {
			return err
		}
	}
	if _, err = c.ExecContext(ctx, "INSERT INTO ref_day_chunk VALUES(?,?,?,?,?)", id, part.kind, part.start, part.count, part.hash); err != nil {
		return err
	}
	_, err = c.ExecContext(ctx, "UPDATE ref_job SET lease_until=? WHERE id=? AND lease_until<?", s.now().Unix()+60, l.ID, s.now().Unix()+40)
	return err
}

// acceptDailyParts matches every stored chunk, then publishes the source head.
func (s *Store) acceptDailyParts(ctx context.Context, c *sql.Conn, permit recon.Permit, id string, l Lease, revision int64, parts []dailyPart) (string, error) {
	var storedParts int
	if err := c.QueryRowContext(ctx, "SELECT count(*) FROM ref_day_chunk WHERE batch_id=?", id).Scan(&storedParts); err != nil {
		return "", err
	}
	if storedParts != len(parts) {
		return "", ErrConflict
	}
	for _, part := range parts {
		var count int
		var hash string
		if err := c.QueryRowContext(ctx, "SELECT row_count,digest FROM ref_day_chunk WHERE batch_id=? AND kind=? AND start_row=?", id, part.kind, part.start).Scan(&count, &hash); err != nil {
			return "", err
		}
		if count != part.count || hash != part.hash {
			return "", ErrConflict
		}
	}
	var current string
	var actual int64
	err := c.QueryRowContext(ctx, "SELECT batch_id,revision FROM ref_day_head WHERE site_id=? AND source_epoch=? AND month=?", permit.SiteID, permit.SourceEpoch, permit.Month).Scan(&current, &actual)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if actual != revision {
		return "", ErrConflict
	}
	if _, err = c.ExecContext(ctx, "INSERT INTO ref_day_acceptance VALUES(?,?)", id, s.now().Unix()); err != nil {
		return "", err
	}
	if current != id {
		if _, err = c.ExecContext(ctx, "INSERT INTO ref_day_head VALUES(?,?,?,?,?) ON CONFLICT(site_id,source_epoch,month) DO UPDATE SET batch_id=excluded.batch_id,revision=excluded.revision", permit.SiteID, permit.SourceEpoch, permit.Month, id, actual+1); err != nil {
			return "", err
		}
	}
	_, err = c.ExecContext(ctx, "UPDATE ref_job SET state='accepted',result_ref=?,completed_at=?,owner='',lease_until=0 WHERE id=?", id, s.now().Unix(), l.ID)
	return id, err
}

// DailySnapshot returns only accepted facts. Chunk digests are verified while
// reading, never under the publishing write lock. This is INTERNAL, not an
// authenticated or field-filtered portal query.
func (s *Store) DailySnapshot(ctx context.Context, id string) (recon.DailyBatch, error) {
	if !validDigest(id) {
		return recon.DailyBatch{}, ErrInvalid
	}
	var out recon.DailyBatch
	err := s.Read(ctx, func(tx *sql.Tx) error {
		if _, err := activeRecovery(ctx, tx); err != nil {
			return err
		}
		var raw, metadataHash string
		var dailyCount, monthlyCount int
		err := tx.QueryRowContext(ctx, "SELECT b.metadata_json,b.metadata_digest,b.row_count,b.monthly_count FROM ref_day_batch b JOIN ref_day_acceptance a ON a.batch_id=b.id WHERE b.id=?", id).Scan(&raw, &metadataHash, &dailyCount, &monthlyCount)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if digest(raw) != metadataHash || json.Unmarshal([]byte(raw), &out) != nil {
			return ErrSchema
		}
		out.Rows, out.Monthly.Rows = []recon.DailyRow{}, []recon.Row{}
		for _, kind := range []string{"monthly", "daily"} {
			rows, err := tx.QueryContext(ctx, "SELECT start_row,row_count,digest FROM ref_day_chunk WHERE batch_id=? AND kind=? ORDER BY start_row", id, kind)
			if err != nil {
				return err
			}
			parts := []dailyPart{}
			for rows.Next() {
				part := dailyPart{kind: kind}
				if err = rows.Scan(&part.start, &part.count, &part.hash); err != nil {
					break
				}
				parts = append(parts, part)
			}
			if err == nil {
				err = rows.Err()
			}
			_ = rows.Close()
			if err != nil {
				return err
			}
			next := 1
			for _, part := range parts {
				if part.start != next {
					return ErrSchema
				}
				chunk, err := tx.QueryContext(ctx, "SELECT row_no,row_json FROM ref_day_fact WHERE batch_id=? AND kind=? AND row_no>=? AND row_no<? ORDER BY row_no", id, kind, part.start, part.start+part.count)
				if err != nil {
					return err
				}
				encoded := [][]byte{}
				for chunk.Next() {
					var number int
					var value string
					if err = chunk.Scan(&number, &value); err != nil {
						break
					}
					if number != next {
						err = ErrSchema
						break
					}
					next++
					encoded = append(encoded, []byte(value))
					if kind == "daily" {
						var r recon.DailyRow
						if json.Unmarshal([]byte(value), &r) != nil {
							err = ErrSchema
							break
						}
						out.Rows = append(out.Rows, r)
					} else {
						var r recon.Row
						if json.Unmarshal([]byte(value), &r) != nil {
							err = ErrSchema
							break
						}
						out.Monthly.Rows = append(out.Monthly.Rows, r)
					}
				}
				if err == nil {
					err = chunk.Err()
				}
				_ = chunk.Close()
				if err != nil {
					return err
				}
				raw, _ := json.Marshal(encoded)
				if len(encoded) != part.count || digest(string(raw)) != part.hash {
					return ErrSchema
				}
			}
		}
		if len(out.Rows) != dailyCount || len(out.Monthly.Rows) != monthlyCount {
			return ErrSchema
		}
		return nil
	})
	if err != nil {
		return recon.DailyBatch{}, err
	}
	return out, nil
}
