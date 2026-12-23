package pgstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

var ErrImportReceiptMissing = errors.New("usage import receipt not found; no rollback inferred")

func (w *Writer) lookupImport(ctx context.Context, tx *sql.Tx, p preparedImport) (ImportResult, error) {
	out := ImportResult{Receipt: ImportReceipt{BatchID: p.archive.BatchID()}, Replay: true}
	var digest []byte
	var binding, key string
	var shard int64
	e := tx.QueryRowContext(ctx, `SELECT body_sha,binding_id,object_key,shard_id,new_count,dup_count,smoke_count,committed_at
 FROM site_usage.imports WHERE site_id=$1 AND source_epoch=$2 AND batch_id=$3`,
		w.scope.SiteID, w.scope.SourceEpoch, p.archive.BatchID()).Scan(&digest, &binding, &key, &shard, &out.Receipt.New, &out.Receipt.Duplicate, &out.Receipt.Smoke, &out.Receipt.CommittedAt)
	if e != nil {
		return ImportResult{}, e
	}
	sha, _ := hex.DecodeString(p.archive.Digest())
	if !bytes.Equal(digest, sha) || binding != p.archive.Trust().BindingID || key != p.archive.ObjectKey() || shard != p.batch.Binding.ShardID {
		return ImportResult{}, importConflict{reason: "batch_conflict"}
	}
	return out, nil
}

// ReconcileImport reads the immutable receipt with the CURRENT writer lease.
// It needs no old claim or live S3 call. Missing isn't proof of rollback while
// a previous connection is unresolved; settle that transaction before retrying.
func (w *Writer) ReconcileImport(ctx context.Context, l Lease, v wirev1.Verified) (ImportResult, error) {
	var out ImportResult
	p, e := prepareImport(v)
	if e != nil {
		return out, e
	}
	if v.Trust().Scope != w.scope {
		return out, wirev1.ErrTrust
	}
	e = w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
		if e := w.lockArchiveBinding(ctx, tx, v.Trust(), p.batch.Binding); e != nil {
			return e
		}
		var e error
		out, e = w.lookupImport(ctx, tx, p)
		if errors.Is(e, sql.ErrNoRows) {
			return ErrImportReceiptMissing
		}
		var bad importConflict
		if errors.As(e, &bad) {
			return ErrImportConflict
		}
		return e
	})
	if e != nil {
		return ImportResult{}, e
	}
	return out, nil
}
