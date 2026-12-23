package pgstore

import (
	"context"
	"database/sql"
	"errors"
)

var ErrDirectoryOwnership = errors.New("directory run is not staged by current writer; explicit recovery required")

// DirectoryRun is scoped by the Writer. ProducerTerm identifies the directory
// producer; it is independent of Lease.Term, which fences the storage writer.
type DirectoryRun struct {
	ProducerTerm int64
	Sequence     int64
}

// withDirectoryRunTx is the mandatory gate for future chunk/profile/accept/head
// writes to an existing staged run. Creating a run must derive owner_term from
// the validated lease, never from an archive. This foundation deliberately
// refuses orphan takeover: no caller may relabel an old run without a reviewed
// recovery protocol and durable takeover evidence. Replay of a terminal receipt
// is a separate read path and must not mutate it.
func (w *Writer) withDirectoryRunTx(ctx context.Context, lease Lease, run DirectoryRun, fn func(context.Context, *sql.Tx) error) error {
	if run.ProducerTerm <= 0 || run.Sequence <= 0 || fn == nil {
		return ErrDirectoryOwnership
	}
	return w.withWriterTx(ctx, lease, func(ctx context.Context, tx *sql.Tx) error {
		var owner int64
		var status, binding string
		e := tx.QueryRowContext(ctx, `SELECT owner_term,status,binding_id FROM site_usage.directory_runs
 WHERE site_id=$1 AND source_epoch=$2 AND term=$3 AND seq=$4 FOR UPDATE`, w.scope.SiteID, w.scope.SourceEpoch, run.ProducerTerm, run.Sequence).Scan(&owner, &status, &binding)
		if errors.Is(e, sql.ErrNoRows) {
			return ErrDirectoryOwnership
		}
		if e != nil {
			return e
		}
		if owner != lease.Term || status != "staging" {
			return ErrDirectoryOwnership
		}
		if _, e = tx.ExecContext(ctx, `SELECT site_usage.lock_directory_source($1,$2,$3,$4)`, w.scope.SiteID, w.scope.SourceEpoch, run.ProducerTerm, binding); e != nil {
			return e
		}
		return fn(ctx, tx)
	})
}
