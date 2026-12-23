package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"time"
)

var ErrImportJob = errors.New("import job unavailable or changed")
var ErrImportConflict = errors.New("usage import quarantined due to immutable fact conflict")

// ImportClaim pins a durable observation/attempt, not merely a downloaded key.
// It is established by this store, never supplied by an HTTP client.
type ImportClaim struct {
	Trust                             wirev1.Trust
	Key, ETag                         string
	Size, Observation, Revision, Term int64
	ModifiedAt                        time.Time
	// Attempt counts claims since the most recent successful content check.
	Attempt int64
}
type importJob struct {
	observation, revision, term, size, attempt int64
	state, etag                                string
	modified                                   time.Time
	due                                        bool
}

func (w *Writer) loadImportJob(ctx context.Context, tx *sql.Tx, t wirev1.Trust, key string) (importJob, error) {
	var j importJob
	e := tx.QueryRowContext(ctx, `SELECT observation_rev,claim_rev,coalesce(claim_term,0),state,size,etag,modified_at,attempt,
 next_retry IS NULL OR next_retry<=clock_timestamp() FROM site_usage.ingest_jobs
 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND object_key=$4 FOR UPDATE`,
		w.scope.SiteID, w.scope.SourceEpoch, t.BindingID, key).Scan(&j.observation, &j.revision, &j.term, &j.state, &j.size, &j.etag, &j.modified, &j.attempt, &j.due)
	if errors.Is(e, sql.ErrNoRows) {
		return j, ErrImportJob
	}
	return j, e
}

// ClaimImport must precede network I/O. An older writer's in-flight attempt is
// reclaimed with a new claim revision. Old attempts cannot finish the new job.
// audit=true explicitly schedules content revalidation of unchanged metadata;
// a scheduler still has to budget that work, this does not start one.
func (w *Writer) ClaimImport(ctx context.Context, l Lease, t wirev1.Trust, key string, observation int64, audit bool) (ImportClaim, error) {
	var out ImportClaim
	if t.Validate() != nil || t.Scope != w.scope || wirev1.BatchIDFromKey(key) == "" || observation < 1 {
		return out, ErrImportJob
	}
	e := w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
		if e := w.lockUsageBinding(ctx, tx, t); e != nil {
			return e
		}
		j, e := w.loadImportJob(ctx, tx, t, key)
		if e != nil {
			return e
		}
		if j.observation != observation || j.state == "quarantined" || !j.due || j.state == "imported" && !audit {
			return ErrImportJob
		}
		out = jobClaim(l, t, key, j)
		if j.state == "in_flight" && j.term == l.Term {
			return nil
		}
		return w.startImportClaim(ctx, tx, &out)
	})
	if e != nil {
		return ImportClaim{}, e
	}
	return out, nil
}
func (j importJob) matches(c ImportClaim, l Lease) bool {
	return j.observation == c.Observation && j.revision == c.Revision && j.term == c.Term && c.Term == l.Term && j.size == c.Size && j.etag == c.ETag && j.modified.Equal(c.ModifiedAt)
}

// RetryImport records bounded backoff for a transient network failure.
// No arbitrary error text or source payload may be stored as the reason.
func (w *Writer) RetryImport(ctx context.Context, l Lease, c ImportClaim, delay time.Duration) error {
	if c.Trust.Validate() != nil || c.Trust.Scope != w.scope || delay < time.Second || delay > time.Hour || delay%time.Second != 0 {
		return ErrImportJob
	}
	return w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
		if e := w.lockUsageBinding(ctx, tx, c.Trust); e != nil {
			return e
		}
		j, e := w.loadImportJob(ctx, tx, c.Trust, c.Key)
		if e != nil {
			return e
		}
		if !j.matches(c, l) || j.state != "in_flight" {
			return ErrImportJob
		}
		_, e = tx.ExecContext(ctx, `UPDATE site_usage.ingest_jobs SET state='retry',error_kind='fetch_unavailable',
 next_retry=clock_timestamp()+$5::bigint*interval '1 second' WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND object_key=$4`,
			w.scope.SiteID, w.scope.SourceEpoch, c.Trust.BindingID, c.Key, int64(delay/time.Second))
		return e
	})
}
