package siteusage

import (
	"context"
	"database/sql"
	"errors"
	"strings"
)

// Internal acceptance requests (for example the agreed (aliyun-hk, 99)) stay
// visible as events but never count in customer totals. Exclusion is by
// (site, source_log_id), never by token or user name.

func isExcluded(ctx context.Context, tx *sql.Tx, k Key) (bool, error) {
	var one int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM site_usage_excluded WHERE site_id=? AND source_log_id=?", k.Site, k.SourceLogID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// eventCounters reads an imported event as the minute delta it contributed.
func eventCounters(ctx context.Context, tx *sql.Tx, k Key) (int64, MinuteCounters, bool, error) {
	var r Record
	err := tx.QueryRowContext(ctx, `SELECT created_at, event_type, quota, prompt_tokens, completion_tokens,
cache_read_tokens, cache_write_tokens FROM site_usage_events WHERE site_id=? AND source_log_id=?`, k.Site, k.SourceLogID).Scan(
		&r.CreatedAt, &r.EventType, &r.Quota, &r.PromptTokens, &r.CompletionTokens, &r.CacheReadTokens, &r.CacheWriteTokens)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, MinuteCounters{}, false, nil
	}
	if err != nil {
		return 0, MinuteCounters{}, false, err
	}
	var c MinuteCounters
	if !c.addRecord(r) {
		return 0, MinuteCounters{}, false, ErrMetricRange
	}
	return r.CreatedAt - r.CreatedAt%60, c, true, nil
}

func (c MinuteCounters) negated() MinuteCounters {
	return MinuteCounters{-c.ConsumptionCount, -c.RefundCount, -c.ConsumeQuota, -c.RefundQuota, -c.PromptTokens,
		-c.CompletionTokens, -c.CacheReadTotal, -c.CacheWriteTotal, -c.CacheReadKnown, -c.CacheWriteKnown}
}

// Exclude registers one record. If it was already imported, its contribution
// is removed from the minute totals in the same transaction. Registering
// twice is a no-op, so callers may apply a fixed list on every run.
func (s *SQLiteStore) Exclude(ctx context.Context, k Key, reason string, at int64) (bool, error) {
	reason = strings.TrimSpace(reason)
	if !ValidSite(k.Site) || k.SourceLogID <= 0 || reason == "" || len(reason) > 200 {
		return false, ErrRecord
	}
	return s.changeExclusion(ctx, k, func(tx *sql.Tx) (int64, error) {
		res, err := tx.ExecContext(ctx, "INSERT INTO site_usage_excluded VALUES (?,?,?,?) ON CONFLICT DO NOTHING", k.Site, k.SourceLogID, reason, at)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	}, true)
}

// Include reverses Exclude, adding an imported record back to the totals.
func (s *SQLiteStore) Include(ctx context.Context, k Key) (bool, error) {
	return s.changeExclusion(ctx, k, func(tx *sql.Tx) (int64, error) {
		res, err := tx.ExecContext(ctx, "DELETE FROM site_usage_excluded WHERE site_id=? AND source_log_id=?", k.Site, k.SourceLogID)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	}, false)
}

func (s *SQLiteStore) changeExclusion(ctx context.Context, k Key, change func(*sql.Tx) (int64, error), remove bool) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	n, err := change(tx)
	if err != nil || n == 0 {
		return false, err
	}
	start, delta, found, err := eventCounters(ctx, tx, k)
	if err != nil {
		return false, err
	}
	if found {
		if remove {
			delta = delta.negated()
		}
		if err := writeMinute(ctx, tx, k.Site, start, delta); err != nil {
			return false, err
		}
		// A counted record needs its price ratio, an excluded one does not.
		if err := reopenHour(ctx, tx, k.Site, start); err != nil {
			return false, err
		}
	}
	return true, tx.Commit()
}

// ExcludedCount is shown on the page so a removed record is never a surprise.
func (s *SQLiteStore) ExcludedCount(ctx context.Context, site string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM site_usage_excluded WHERE site_id=?", site).Scan(&n)
	return n, err
}
