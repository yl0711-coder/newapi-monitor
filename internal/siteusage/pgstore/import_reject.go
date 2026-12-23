package pgstore

import (
	"context"
	"database/sql"
)

// RejectImport preserves only trusted discovery/claim metadata, never unverified
// payload or an invented content hash. Unknown impact revokes the whole K.
// The immutable rejection and job quarantine/view block commit atomically.
func (w *Writer) RejectImport(ctx context.Context, l Lease, c ImportClaim) error {
	if c.Trust.Validate() != nil || c.Trust.Scope != w.scope {
		return ErrImportJob
	}
	e := w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
		if e := w.lockUsageBinding(ctx, tx, c.Trust); e != nil {
			return e
		}
		j, e := w.loadImportJob(ctx, tx, c.Trust, c.Key)
		if e != nil {
			return e
		}
		if !j.matches(c, l) || (j.state != "in_flight" && j.state != "quarantined") {
			return ErrImportJob
		}
		if j.state == "quarantined" {
			// Only replay our own immutable rejection. A late rejection cannot
			// replace a content-conflict disposition or expand its impact.
			var same bool
			e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM site_usage.ingest_rejections
 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND object_key=$4
 AND observation_rev=$5 AND reason='invalid_archive' AND observed_size=$6
 AND observed_etag=$7 AND observed_modified_at=$8 AND EXISTS(SELECT 1 FROM site_usage.ingest_jobs
 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND object_key=$4 AND error_kind='invalid_archive'))`, w.scope.SiteID, w.scope.SourceEpoch,
				c.Trust.BindingID, c.Key, c.Observation, c.Size, c.ETag, c.ModifiedAt).Scan(&same)
			if e != nil {
				return e
			}
			if !same {
				return ErrImportJob
			}
			return nil
		}
		return w.rejectObservation(ctx, tx, c.Trust.BindingID, c.Key, "invalid_archive")
	})
	if e != nil {
		return importStorageError{e}
	}
	return nil
}

func (w *Writer) rejectObservation(ctx context.Context, tx *sql.Tx, binding, key, reason string) error {
	res, e := tx.ExecContext(ctx, `INSERT INTO site_usage.ingest_rejections
 (site_id,source_epoch,binding_id,object_key,observation_rev,reason,observed_size,observed_etag,observed_modified_at)
 SELECT site_id,source_epoch,binding_id,object_key,observation_rev,$5,size,etag,modified_at FROM site_usage.ingest_jobs
 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND object_key=$4 ON CONFLICT DO NOTHING`,
		w.scope.SiteID, w.scope.SourceEpoch, binding, key, reason)
	if e != nil {
		return e
	}
	n, e := res.RowsAffected()
	if e != nil {
		return e
	}
	if n > 0 {
		_, e = tx.ExecContext(ctx, `INSERT INTO site_usage.view_state AS v(site_id,source_epoch,blocked_reason)
 VALUES($1,$2,'invalid_archive') ON CONFLICT(site_id,source_epoch) DO UPDATE SET
 control_rev=v.control_rev+1,revoke_rev=v.revoke_rev+1,blocked_reason=coalesce(v.blocked_reason,'invalid_archive')`,
			w.scope.SiteID, w.scope.SourceEpoch)
		if e != nil {
			return e
		}
	}
	_, e = tx.ExecContext(ctx, `UPDATE site_usage.ingest_jobs SET state='quarantined',error_kind=$5,next_retry=NULL
 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND object_key=$4`,
		w.scope.SiteID, w.scope.SourceEpoch, binding, key, reason)
	return e
}
