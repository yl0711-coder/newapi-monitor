package siteusage

import (
	"context"
	"database/sql"
	"errors"
)

// Reconciliation reads these tables. source_* is what the source database
// held at checked_at, internal records included. An hour is complete when the
// imported events add up to exactly that and every counted event has its
// pricing row. Additive like the channel tables, so an older Monitor still
// opens the store.
const createHourTables = `
CREATE TABLE IF NOT EXISTS site_usage_pricing (
    site_id TEXT NOT NULL,
    source_log_id INTEGER NOT NULL,
    group_ratio TEXT,
    user_group_ratio TEXT,
    billing_source TEXT,
    wallet_quota_deducted INTEGER,
    PRIMARY KEY (site_id, source_log_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS site_usage_hours (
    site_id TEXT NOT NULL,
    hour_start INTEGER NOT NULL,
    source_consume_count INTEGER NOT NULL,
    source_consume_quota INTEGER NOT NULL,
    source_refund_count INTEGER NOT NULL,
    source_refund_quota INTEGER NOT NULL,
    source_max_id INTEGER NOT NULL,
    checked_at INTEGER NOT NULL,
    complete INTEGER NOT NULL CHECK (complete IN (0,1)),
    PRIMARY KEY (site_id, hour_start)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS site_usage_hour_objects (
    object_key TEXT PRIMARY KEY
) STRICT, WITHOUT ROWID;`

// reopenHour takes the mark off in the transaction that changes the events,
// so a reader never sees a complete hour that no longer adds up.
func reopenHour(ctx context.Context, tx *sql.Tx, site string, at int64) error {
	_, err := tx.ExecContext(ctx, "UPDATE site_usage_hours SET complete=0 WHERE site_id=? AND hour_start=?", site, at-at%3600)
	return err
}

func (s *SQLiteStore) applyHours(ctx context.Context, key string, snap HourSnapshot) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var known int64
	err = tx.QueryRowContext(ctx, "SELECT checked_at FROM site_usage_hours WHERE site_id=? AND hour_start=?", snap.Site, snap.HourStart).Scan(&known)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// An older reading that arrives late only fills gaps.
	onConflict := "DO NOTHING"
	if snap.CapturedAt >= known {
		onConflict = `DO UPDATE SET group_ratio=excluded.group_ratio, user_group_ratio=excluded.user_group_ratio,
billing_source=excluded.billing_source, wallet_quota_deducted=excluded.wallet_quota_deducted`
		if _, err := tx.ExecContext(ctx, `INSERT INTO site_usage_hours VALUES (?,?,?,?,?,?,?,?,0)
ON CONFLICT (site_id, hour_start) DO UPDATE SET source_consume_count=excluded.source_consume_count,
source_consume_quota=excluded.source_consume_quota, source_refund_count=excluded.source_refund_count,
source_refund_quota=excluded.source_refund_quota, source_max_id=excluded.source_max_id, checked_at=excluded.checked_at`,
			snap.Site, snap.HourStart, snap.ConsumeCount, snap.ConsumeQuota, snap.RefundCount, snap.RefundQuota, snap.MaxID, snap.CapturedAt); err != nil {
			return err
		}
	}
	for _, p := range snap.Pricing {
		if _, err := tx.ExecContext(ctx, "INSERT INTO site_usage_pricing VALUES (?,?,?,?,?,?) ON CONFLICT (site_id, source_log_id) "+onConflict,
			snap.Site, p.ID, p.GroupRatio, p.UserGroupRatio, p.BillingSource, p.WalletQuotaDeducted); err != nil {
			return err
		}
	}
	if err := settleHour(ctx, tx, snap.Site, snap.HourStart); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO site_usage_hour_objects VALUES (?) ON CONFLICT DO NOTHING", key); err != nil {
		return err
	}
	return tx.Commit()
}

type execer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func settleHour(ctx context.Context, db execer, site string, hour int64) error {
	_, err := db.ExecContext(ctx, `UPDATE site_usage_hours AS h SET complete=(
SELECT COALESCE(SUM(e.event_type='consume'),0)=h.source_consume_count
   AND COALESCE(SUM(CASE WHEN e.event_type='consume' THEN e.quota END),0)=h.source_consume_quota
   AND COALESCE(SUM(e.event_type='refund'),0)=h.source_refund_count
   AND COALESCE(SUM(CASE WHEN e.event_type='refund' THEN e.quota END),0)=h.source_refund_quota
   AND COALESCE(MAX(e.source_log_id),0)=h.source_max_id
   AND COALESCE(SUM(p.source_log_id IS NULL AND x.source_log_id IS NULL),0)=0
FROM site_usage_events AS e
LEFT JOIN site_usage_pricing AS p ON p.site_id=e.site_id AND p.source_log_id=e.source_log_id
LEFT JOIN site_usage_excluded AS x ON x.site_id=e.site_id AND x.source_log_id=e.source_log_id
WHERE e.site_id=h.site_id AND e.created_at>=h.hour_start AND e.created_at<h.hour_start+3600)
WHERE h.site_id=? AND h.hour_start=?`, site, hour)
	return err
}

// settleHours looks again at the open hours. The first run after a start takes
// every hour, because an older Monitor may have imported events meanwhile.
func (s *SQLiteStore) settleHours(ctx context.Context, site string) error {
	hours, err := queryColumn[int64](ctx, s.db, "SELECT hour_start FROM site_usage_hours WHERE site_id=? AND (complete=0 OR ?)", site, !s.hoursSettled)
	if err != nil {
		return err
	}
	for _, hour := range hours {
		if err := settleHour(ctx, s.db, site, hour); err != nil {
			return err
		}
	}
	s.hoursSettled = true
	return nil
}

func queryColumn[T any](ctx context.Context, db *sql.DB, query string, args ...any) ([]T, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []T
	for rows.Next() {
		var v T
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// SyncHours applies every archived hour once and then settles open hours. Call
// it after the usage import. A damaged object is reported on every run and
// does not hold back the others.
func SyncHours(ctx context.Context, r *ArchiveReader, s *SQLiteStore) (int, error) {
	n, bad := r.eachNew(ctx, s, hkHoursPrefix, "site_usage_hour_objects", func(key string) error {
		snap, err := r.fetchHours(ctx, key)
		if err != nil {
			return err
		}
		return s.applyHours(ctx, key, snap)
	})
	if bad != nil && !errors.Is(bad, ErrBatch) {
		return n, bad
	}
	if err := s.settleHours(ctx, HongKongSite); err != nil {
		return n, err
	}
	return n, bad
}

// HoursState summarizes the hourly check; zero First means it never ran.
type HoursState struct {
	First, Last int64 // first and last checked hour
	Missing     int   // hours in between that were never checked
	Open        int   // checked hours older than the given time that do not add up
}

func (s *SQLiteStore) ReadHourChecks(ctx context.Context, site string, before int64) (HoursState, error) {
	var st HoursState
	var tables int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='site_usage_hours'").Scan(&tables); err != nil || tables == 0 {
		return st, err
	}
	var n int64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MIN(hour_start),0), COALESCE(MAX(hour_start),0), COUNT(*),
COALESCE(SUM(complete=0 AND hour_start<?),0) FROM site_usage_hours WHERE site_id=?`, before, site).Scan(&st.First, &st.Last, &n, &st.Open)
	if err == nil && n > 0 {
		st.Missing = int((st.Last-st.First)/3600 + 1 - n)
	}
	return st, err
}
