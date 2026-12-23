package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

var ErrNoImportWork = errors.New("no eligible usage import job")

func jobClaim(l Lease, t wirev1.Trust, key string, j importJob) ImportClaim {
	return ImportClaim{Trust: t, Key: key, ETag: j.etag, Size: j.size, Observation: j.observation,
		Revision: j.revision, Term: l.Term, ModifiedAt: j.modified, Attempt: j.attempt}
}

func (w *Writer) startImportClaim(ctx context.Context, tx *sql.Tx, c *ImportClaim) error {
	return tx.QueryRowContext(ctx, `UPDATE site_usage.ingest_jobs SET state='in_flight',claim_rev=claim_rev+1,claim_term=$5,
 claimed_at=clock_timestamp(),attempt=attempt+1 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND object_key=$4
 RETURNING claim_rev,attempt`, w.scope.SiteID, w.scope.SourceEpoch, c.Trust.BindingID, c.Key, c.Term).Scan(&c.Revision, &c.Attempt)
}

// ClaimNextImport reserves at most one job. Separate pending and audit lanes
// let a caller budget both; imported objects cannot starve new arrivals.
// Every reclaim, including a same-term interrupted call, changes claim_rev.
// A caller must serialize a process's intake rounds and use a unique holder.
// This method owns no loop, connection pool or network operation.
func (w *Writer) ClaimNextImport(ctx context.Context, l Lease, t wirev1.Trust, audit bool, interval time.Duration) (ImportClaim, error) {
	if t.Validate() != nil || t.Scope != w.scope || interval < time.Minute || interval > 7*24*time.Hour || interval%time.Second != 0 {
		return ImportClaim{}, ErrImportJob
	}
	var out ImportClaim
	e := w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
		if e := w.lockUsageBinding(ctx, tx, t); e != nil {
			return e
		}
		var key string
		query := importReadyQuery
		args := []any{w.scope.SiteID, w.scope.SourceEpoch, t.BindingID}
		if audit {
			query = importAuditQuery
			args = append(args, int64(interval/time.Second))
		}
		if e := tx.QueryRowContext(ctx, query, args...).Scan(&key); e != nil {
			if errors.Is(e, sql.ErrNoRows) {
				return ErrNoImportWork
			}
			return e
		}
		j, e := w.loadImportJob(ctx, tx, t, key)
		if e != nil {
			return e
		}
		out = jobClaim(l, t, key, j)
		return w.startImportClaim(ctx, tx, &out)
	})
	if e != nil {
		return ImportClaim{}, importStorageError{e}
	}
	return out, nil
}
