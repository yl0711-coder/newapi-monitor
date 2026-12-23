package pgstore

import (
	"context"
	"database/sql"
	"encoding/hex"
	"sort"
)

func (w *Writer) quarantineImport(ctx context.Context, tx *sql.Tx, c ImportClaim, p preparedImport, bad importConflict) error {
	sha, _ := hex.DecodeString(p.archive.Digest())
	_, e := tx.ExecContext(ctx, `INSERT INTO site_usage.ingest_conflicts(site_id,source_epoch,binding_id,object_key,body_sha,reason)
 VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`, w.scope.SiteID, w.scope.SourceEpoch, c.Trust.BindingID, c.Key, sha, bad.reason)
	if e != nil {
		return e
	}
	// Deduplicate evidence independently of this claim's revocation obligation.
	res, e := tx.ExecContext(ctx, `INSERT INTO site_usage.conflict_dispositions
 (site_id,source_epoch,binding_id,object_key,claim_rev,observation_rev,body_sha)
 VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`,
		w.scope.SiteID, w.scope.SourceEpoch, c.Trust.BindingID, c.Key, c.Revision, c.Observation, sha)
	if e != nil {
		return e
	}
	n, e := res.RowsAffected()
	if e != nil {
		return e
	}
	if n != 0 {
		hours := map[int64]bool{}
		for _, h := range p.hours {
			hours[h] = true
		}
		rows, e := tx.QueryContext(ctx, `SELECT created_at/3600*3600 FROM site_usage.events WHERE site_id=$1 AND source_epoch=$2 AND source_log_id=ANY($3::bigint[])
 UNION SELECT hour_start FROM site_usage.batch_hours WHERE site_id=$1 AND source_epoch=$2 AND batch_id=$4`,
			w.scope.SiteID, w.scope.SourceEpoch, p.ids, p.archive.BatchID())
		if e != nil {
			return e
		}
		for rows.Next() {
			var h int64
			if e = rows.Scan(&h); e != nil {
				rows.Close()
				return e
			}
			hours[h] = true
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return e
		}
		keys := make([]int64, 0, len(hours))
		for h := range hours {
			keys = append(keys, h)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
		if len(keys) > 0 {
			_, e = tx.ExecContext(ctx, `INSERT INTO site_usage.hour_state AS h(site_id,source_epoch,hour_start,blocked_reason)
 SELECT $1,$2,x,'ingest_conflict' FROM unnest($3::bigint[]) x ORDER BY x
 ON CONFLICT(site_id,source_epoch,hour_start) DO UPDATE SET blocked_reason='ingest_conflict',
 revoke_rev=h.revoke_rev+1,proof_rev=NULL,coverage_rev=h.coverage_rev+1`, w.scope.SiteID, w.scope.SourceEpoch, keys)
			if e != nil {
				return e
			}
		}
		if len(keys) == 0 || bad.unknownImpact {
			_, e = tx.ExecContext(ctx, "INSERT INTO site_usage.view_state(site_id,source_epoch) VALUES($1,$2) ON CONFLICT DO NOTHING", w.scope.SiteID, w.scope.SourceEpoch)
			if e != nil {
				return e
			}
			// Unknown historical impact also escalates to K. Known impact is revoked per hour
			// above; H05-c/H06 must check those manifest revisions before business reads.
			_, e = tx.ExecContext(ctx, `UPDATE site_usage.view_state SET control_rev=control_rev+1,revoke_rev=revoke_rev+1,
 blocked_reason=CASE WHEN $3 THEN coalesce(blocked_reason,'ingest_conflict') ELSE blocked_reason END
 WHERE site_id=$1 AND source_epoch=$2`, w.scope.SiteID, w.scope.SourceEpoch, len(keys) == 0 || bad.unknownImpact)
			if e != nil {
				return e
			}
		}
	}
	_, e = tx.ExecContext(ctx, `UPDATE site_usage.ingest_jobs SET state='quarantined',error_kind=$5,next_retry=NULL
 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND object_key=$4`,
		w.scope.SiteID, w.scope.SourceEpoch, c.Trust.BindingID, c.Key, bad.reason)
	return e
}
