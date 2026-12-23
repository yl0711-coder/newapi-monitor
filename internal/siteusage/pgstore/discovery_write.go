package pgstore

import (
	"context"
	"database/sql"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

func observeJob(ctx context.Context, tx *sql.Tx, t wirev1.Trust, o su.ArchiveCandidate) error {
	state := "pending"
	var kind any
	if o.Unexpected {
		state = "quarantined"
		kind = "unexpected_object"
	}
	// Metadata changes reopen verification, never rewrite business receipts.
	// Same metadata retains retry/quarantine/import state. Periodic content audit
	// with unchanged metadata is a later scheduler obligation, not inferred here.
	_, e := tx.ExecContext(ctx, `INSERT INTO site_usage.ingest_jobs AS j
 (site_id,source_epoch,binding_id,object_key,size,etag,modified_at,state,error_kind)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
 ON CONFLICT(site_id,source_epoch,binding_id,object_key) DO UPDATE SET
 size=excluded.size,etag=excluded.etag,modified_at=excluded.modified_at,last_seen_at=clock_timestamp(),
 observation_rev=CASE WHEN (j.size,j.etag,j.modified_at) IS DISTINCT FROM (excluded.size,excluded.etag,excluded.modified_at) THEN j.observation_rev+1 ELSE j.observation_rev END,
 state=CASE WHEN (j.size,j.etag,j.modified_at) IS DISTINCT FROM (excluded.size,excluded.etag,excluded.modified_at) THEN excluded.state ELSE j.state END,
 object_version=CASE WHEN (j.size,j.etag,j.modified_at) IS DISTINCT FROM (excluded.size,excluded.etag,excluded.modified_at) THEN NULL ELSE j.object_version END,
 next_retry=CASE WHEN (j.size,j.etag,j.modified_at) IS DISTINCT FROM (excluded.size,excluded.etag,excluded.modified_at) THEN NULL ELSE j.next_retry END,
 error_kind=CASE WHEN (j.size,j.etag,j.modified_at) IS DISTINCT FROM (excluded.size,excluded.etag,excluded.modified_at) THEN excluded.error_kind ELSE j.error_kind END`,
		t.Scope.SiteID, t.Scope.SourceEpoch, t.BindingID, o.Key, o.Size, o.ETag, o.ModifiedAt, state, kind)
	return e
}

func advanceScan(ctx context.Context, tx *sql.Tx, t wirev1.Trust, c scanChange) (ScanPosition, error) {
	p := c.Expected
	p.Revision++
	p.Continuation = c.Page.Next
	if c.Restart || c.Page.Complete {
		p.Round++
		p.Continuation = ""
	}
	_, e := tx.ExecContext(ctx, `UPDATE site_usage.scan_state SET revision=$4,round=$5,continuation=$6,
 last_complete_round=CASE WHEN $7 THEN $8 ELSE last_complete_round END,
 last_complete_at=CASE WHEN $7 THEN clock_timestamp() ELSE last_complete_at END,updated_at=clock_timestamp()
 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3`,
		t.Scope.SiteID, t.Scope.SourceEpoch, t.BindingID, p.Revision, p.Round, p.Continuation, c.Page.Complete, c.Expected.Round)
	return p, e
}
