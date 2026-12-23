package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"time"
)

type ImportReceipt struct {
	BatchID               string
	New, Duplicate, Smoke int64
	CommittedAt           time.Time
}
type ImportResult struct {
	Receipt    ImportReceipt
	Replay     bool
	Inserted   int64
	DirtyHours []int64
}
type ImportEvidence struct {
	Archive             wirev1.Verified
	ETag, ObjectVersion string
	ModifiedAt          time.Time
}
type importConflict struct {
	reason        string
	unknownImpact bool
}

func (e importConflict) Error() string { return e.reason }

// PostgreSQL constraint details can contain the failing source row. Preserve
// classification through Unwrap, but never put that row in the public error.
type importStorageError struct{ cause error }

func (e importStorageError) Error() string { return "usage import storage unavailable" }
func (e importStorageError) Unwrap() error { return e.cause }

// Import commits facts, the original immutable receipt and job completion
// together. A business savepoint is rolled back before persisting quarantine,
// so a conflict cannot leave either partial facts or a gap before revocation.
func (w *Writer) Import(ctx context.Context, l Lease, c ImportClaim, evidence ImportEvidence) (ImportResult, error) {
	var out ImportResult
	v := evidence.Archive
	if c.Trust.Scope != w.scope || c.Trust != v.Trust() || c.Key != v.ObjectKey() || c.Size != v.Size() ||
		c.ETag != "" && c.ETag != evidence.ETag || !c.ModifiedAt.Equal(evidence.ModifiedAt) ||
		!scanText(evidence.ETag, 1024) || !scanText(evidence.ObjectVersion, 1024) {
		return out, ErrImportJob
	}
	p, e := prepareImport(v)
	if e != nil {
		return out, e
	}
	var conflict bool
	e = w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
		if e := w.lockArchiveBinding(ctx, tx, c.Trust, p.batch.Binding); e != nil {
			return e
		}
		j, e := w.loadImportJob(ctx, tx, c.Trust, c.Key)
		if e != nil {
			return e
		}
		if !j.matches(c, l) || (j.state != "in_flight" && j.state != "imported") {
			return ErrImportJob
		}
		if _, e = tx.ExecContext(ctx, "SAVEPOINT import_business"); e != nil {
			return e
		}
		if j.state == "imported" {
			// An already completed claim cannot refresh verification metadata
			// or create a missing receipt from stale evidence.
			out, e = w.lookupImport(ctx, tx, p)
			if errors.Is(e, sql.ErrNoRows) {
				return ErrImportJob
			}
		} else {
			out, e = w.importFacts(ctx, tx, p, evidence.ObjectVersion)
		}
		var bad importConflict
		if errors.As(e, &bad) {
			if _, e = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT import_business"); e != nil {
				return e
			}
			if e = w.quarantineImport(ctx, tx, c, p, bad); e != nil {
				return e
			}
			conflict = true
			out = ImportResult{}
			return nil
		}
		if e != nil {
			return e
		}
		if j.state == "imported" {
			return nil
		}
		_, e = tx.ExecContext(ctx, `UPDATE site_usage.ingest_jobs SET state='imported',attempt=0,verified_at=clock_timestamp(),object_version=nullif($5,''),verified_etag=nullif($6,''),
 next_retry=NULL,error_kind=NULL WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND object_key=$4`,
			w.scope.SiteID, w.scope.SourceEpoch, c.Trust.BindingID, c.Key, evidence.ObjectVersion, evidence.ETag)
		return e
	})
	if e != nil {
		return ImportResult{}, importStorageError{e}
	}
	if conflict {
		return ImportResult{}, ErrImportConflict
	}
	return out, nil
}

func (w *Writer) importFacts(ctx context.Context, tx *sql.Tx, p preparedImport, version string) (ImportResult, error) {
	out, e := w.lookupImport(ctx, tx, p)
	id := p.archive.BatchID()
	if e == nil {
		return out, nil
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return out, e
	}
	if e = w.checkPriorConflict(ctx, tx, p); e != nil {
		return ImportResult{}, e
	}
	out = ImportResult{Receipt: ImportReceipt{BatchID: id}}
	fresh, e := w.classifyFacts(ctx, tx, p)
	if e != nil {
		return ImportResult{}, e
	}
	out.Receipt.New = int64(len(fresh))
	out.Receipt.Duplicate = int64(len(p.records) - len(fresh))
	out.Receipt.Smoke = int64(p.batch.SmokeExcluded)
	if e = w.writeImportReceipt(ctx, tx, p, &out.Receipt, version); e != nil {
		return ImportResult{}, e
	}
	dirty := map[int64]bool{}
	for _, r := range fresh {
		dirty[r.record.CreatedAt/3600*3600] = true
	}
	if e = w.writeEvents(ctx, tx, id, fresh); e != nil {
		return ImportResult{}, e
	}
	if e = w.writeBatchHours(ctx, tx, p, dirty); e != nil {
		return ImportResult{}, e
	}
	out.Inserted = out.Receipt.New
	for _, h := range p.hours {
		if dirty[h] {
			out.DirtyHours = append(out.DirtyHours, h)
		}
	}
	return out, nil
}
