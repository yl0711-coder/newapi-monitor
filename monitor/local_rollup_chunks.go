package monitor

import (
	"database/sql"
	"gorm.io/gorm"
	"time"
)

// Local hour rollups (hour_samples, stability_hour_samples,
// stability_reject_hours) re-sum minute rows with INSERT ... SELECT ...
// GROUP BY hour. At startup they cover the whole minute retention; as one
// statement each held the SQLite write lock for seconds, longer than the 5s
// busy_timeout, so probe, infra and problem writes failed with SQLITE_BUSY in
// the first minutes after a restart (2026-12-10).
//
// Every output row belongs to exactly one source hour and is computed only
// from that hour's minutes, so running the same statement over consecutive
// whole-hour ranges writes exactly the same rows. Only the lock is released
// between hours.
const (
	localRollupChunkSec = 3600
	// A short pause after a non-empty hour lets writers that are polling in
	// SQLite's busy handler (sleeps up to 100ms) take the lock. Empty hours
	// do not pause, so sparse ranges and tests stay fast.
	localRollupYield = 10 * time.Millisecond
)

// localRollupBucketSpan returns the first and last bucket_ts at or after
// sinceTs in table. table is a fixed internal identifier, never user input.
func (m *Monitor) localRollupBucketSpan(table string, sinceTs int64) (first, last int64, ok bool, err error) {
	var span struct{ First, Last sql.NullInt64 }
	if err := m.storeDB.Raw("SELECT (SELECT MIN(bucket_ts) FROM "+table+" WHERE bucket_ts>=?) AS first, (SELECT MAX(bucket_ts) FROM "+table+" WHERE bucket_ts>=?) AS last", sinceTs, sinceTs).
		Scan(&span).Error; err != nil {
		return 0, 0, false, err
	}
	if !span.First.Valid || !span.Last.Valid {
		return 0, 0, false, nil
	}
	return span.First.Int64, span.Last.Int64, true, nil
}

// localRollupChunks returns consecutive half-open ranges that cover
// [from, last] and never cross a whole hour. The first range starts at from
// itself (it may be mid-hour, exactly like the unchunked statement's lower
// bound); every later range is one whole hour.
func localRollupChunks(from, last int64) [][2]int64 {
	var chunks [][2]int64
	for from <= last {
		to := from - from%localRollupChunkSec + localRollupChunkSec
		if to <= from { // negative timestamps: keep progressing
			to = from + localRollupChunkSec
		}
		chunks = append(chunks, [2]int64{from, to})
		from = to
	}
	return chunks
}

// runLocalRollupChunks runs exec for each hour range holding rows of table at
// or after sinceTs. exec returns the rows it wrote. A failed hour stops the
// pass with its error; earlier hours stay written, which is safe because each
// hour's upsert is idempotent and the callers retry the whole range.
func (m *Monitor) runLocalRollupChunks(table string, sinceTs int64, exec func(fromTs, toTs int64) (int64, error)) error {
	first, last, ok, err := m.localRollupBucketSpan(table, sinceTs)
	if err != nil || !ok {
		return err
	}
	// Start at the first existing minute (an hour boundary unless it is
	// sinceTs itself) so a low sinceTs does not walk empty years.
	from := sinceTs
	if first > from {
		from = max(sinceTs, first-first%localRollupChunkSec)
	}
	chunks := localRollupChunks(from, last)
	for i, chunk := range chunks {
		n, err := exec(chunk[0], chunk[1])
		if err != nil {
			return err
		}
		if n > 0 && i+1 < len(chunks) {
			time.Sleep(localRollupYield)
		}
	}
	return nil
}

// One transaction per hour. Release the shared writer before yielding.
func (m *Monitor) writeRollupChunk(query string, args ...any) (int64, error) {
	var n int64
	err := m.runLocalWrite(m.taskContext(), localWriteBackground, func(tx *gorm.DB) error {
		res := tx.Exec(query, args...)
		n = res.RowsAffected
		return res.Error
	})
	return n, err
}
