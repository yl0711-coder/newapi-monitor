package pgstore

import (
	"context"
	"database/sql"
	"errors"
)

// Called under the binding/job/writer locks, AFTER looking up a successful
// immutable receipt. A first receipt cannot erase trusted conflict history.
func (w *Writer) checkPriorConflict(ctx context.Context, tx *sql.Tx, p preparedImport) error {
	var reason string
	var changed bool
	e := tx.QueryRowContext(ctx, `SELECT reason,body_sha<>decode($5,'hex') FROM site_usage.ingest_conflicts
 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND object_key=$4
 ORDER BY (body_sha<>decode($5,'hex')) DESC,body_sha LIMIT 1`, w.scope.SiteID, w.scope.SourceEpoch,
		p.archive.Trust().BindingID, p.archive.ObjectKey(), p.archive.Digest()).Scan(&reason, &changed)
	if errors.Is(e, sql.ErrNoRows) {
		return nil
	}
	if e != nil {
		return e
	}
	if changed {
		// Legacy conflict evidence has no complete per-key hour manifest. Do
		// not pretend current content describes all earlier affected hours.
		return importConflict{reason: "batch_conflict", unknownImpact: true}
	}
	return importConflict{reason: reason}
}
