package siteusage

import (
	"context"
	"database/sql"
	"math"
)

// MinuteCounters are observed ledger facts, not proof of source completeness.
// Only consume rows count toward usage RPM/TPM; refunds are counted separately.
// Cache fields distinguish actual zero from missing (known < consumption count).
type MinuteCounters struct {
	ConsumptionCount, RefundCount   int64
	ConsumeQuota, RefundQuota       int64
	PromptTokens, CompletionTokens  int64
	CacheReadTotal, CacheWriteTotal int64
	CacheReadKnown, CacheWriteKnown int64
}

type Minute struct {
	Start int64
	MinuteCounters
}

type UsageWindow struct {
	MinuteCounters
	ObservedMinutes                       int
	PeakObservedUsageRPM, PeakObservedTPM int64
}

func addInt(a *int64, b int64) bool {
	if b > 0 && *a > math.MaxInt64-b || b < 0 && *a < math.MinInt64-b {
		return false
	}
	*a += b
	return true
}

func (c *MinuteCounters) add(o MinuteCounters) bool {
	return addInt(&c.ConsumptionCount, o.ConsumptionCount) && addInt(&c.RefundCount, o.RefundCount) &&
		addInt(&c.ConsumeQuota, o.ConsumeQuota) && addInt(&c.RefundQuota, o.RefundQuota) &&
		addInt(&c.PromptTokens, o.PromptTokens) && addInt(&c.CompletionTokens, o.CompletionTokens) &&
		addInt(&c.CacheReadTotal, o.CacheReadTotal) && addInt(&c.CacheWriteTotal, o.CacheWriteTotal) &&
		addInt(&c.CacheReadKnown, o.CacheReadKnown) && addInt(&c.CacheWriteKnown, o.CacheWriteKnown)
}

func (c *MinuteCounters) addRecord(r Record) bool {
	if r.EventType == "refund" {
		return c.add(MinuteCounters{RefundCount: 1, RefundQuota: r.Quota})
	}
	o := MinuteCounters{ConsumptionCount: 1, ConsumeQuota: r.Quota, PromptTokens: r.PromptTokens, CompletionTokens: r.CompletionTokens}
	if r.CacheReadTokens != nil {
		o.CacheReadKnown, o.CacheReadTotal = 1, *r.CacheReadTokens
	}
	if r.CacheWriteTokens != nil {
		o.CacheWriteKnown, o.CacheWriteTotal = 1, *r.CacheWriteTokens
	}
	return c.add(o)
}

func writeMinute(ctx context.Context, tx *sql.Tx, site string, start int64, c MinuteCounters) error {
	// STRICT INTEGER columns make an overflowing SQLite addition fail the
	// transaction instead of storing an approximate REAL value.
	_, err := tx.ExecContext(ctx, `INSERT INTO site_usage_minutes VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT (site_id, minute_start) DO UPDATE SET
    consumption_count = consumption_count + excluded.consumption_count,
    refund_count = refund_count + excluded.refund_count,
    consume_quota = consume_quota + excluded.consume_quota,
    refund_quota = refund_quota + excluded.refund_quota,
    prompt_tokens = prompt_tokens + excluded.prompt_tokens,
    completion_tokens = completion_tokens + excluded.completion_tokens,
    cache_read_total = cache_read_total + excluded.cache_read_total,
    cache_write_total = cache_write_total + excluded.cache_write_total,
    cache_read_known = cache_read_known + excluded.cache_read_known,
    cache_write_known = cache_write_known + excluded.cache_write_known`,
		site, start, c.ConsumptionCount, c.RefundCount, c.ConsumeQuota, c.RefundQuota,
		c.PromptTokens, c.CompletionTokens, c.CacheReadTotal, c.CacheWriteTotal, c.CacheReadKnown, c.CacheWriteKnown)
	return err
}

// ReadMinutes uses only a site-bound indexed range of at most one day.
// Missing minutes are deliberately not synthesized as verified zeros.
func (s *SQLiteStore) ReadMinutes(ctx context.Context, site string, start, end int64) ([]Minute, error) {
	if !ValidSite(site) || start < 0 || end <= start || end-start > 86400 || start%60 != 0 || end%60 != 0 {
		return nil, ErrMetricRange
	}
	rows, err := s.db.QueryContext(ctx, `SELECT minute_start, consumption_count, refund_count, consume_quota, refund_quota,
prompt_tokens, completion_tokens, cache_read_total, cache_write_total, cache_read_known, cache_write_known
FROM site_usage_minutes WHERE site_id=? AND minute_start>=? AND minute_start<? ORDER BY minute_start`, site, start, end)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Minute
	for rows.Next() {
		var m Minute
		if err := rows.Scan(&m.Start, &m.ConsumptionCount, &m.RefundCount, &m.ConsumeQuota, &m.RefundQuota,
			&m.PromptTokens, &m.CompletionTokens, &m.CacheReadTotal, &m.CacheWriteTotal,
			&m.CacheReadKnown, &m.CacheWriteKnown); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// ReadUsageWindow returns observed totals and peaks only. The caller must
// check a separate source watermark before publishing complete-window rates.
func (s *SQLiteStore) ReadUsageWindow(ctx context.Context, site string, start, end int64) (UsageWindow, error) {
	minutes, err := s.ReadMinutes(ctx, site, start, end)
	if err != nil {
		return UsageWindow{}, err
	}
	return summarizeMinutes(minutes)
}

type Hour struct {
	Start int64
	UsageWindow
}

// ReadHours derives hourly totals and peaks from one indexed query, keeping
// the page's total and all hourly rows on the same SQLite read snapshot.
func (s *SQLiteStore) ReadHours(ctx context.Context, site string, start, end int64) (UsageWindow, []Hour, error) {
	if start%3600 != 0 || end%3600 != 0 {
		return UsageWindow{}, nil, ErrMetricRange
	}
	rows, err := s.ReadMinutes(ctx, site, start, end)
	if err != nil {
		return UsageWindow{}, nil, err
	}
	total, err := summarizeMinutes(rows)
	if err != nil {
		return UsageWindow{}, nil, err
	}
	hours := make([]Hour, 0, (end-start)/3600)
	for ts := start; ts < end; ts += 3600 {
		i := 0
		for i < len(rows) && rows[i].Start-ts < 3600 {
			i++
		}
		u, err := summarizeMinutes(rows[:i])
		if err != nil {
			return UsageWindow{}, nil, err
		}
		hours = append(hours, Hour{Start: ts, UsageWindow: u})
		rows = rows[i:]
	}
	return total, hours, nil
}

func summarizeMinutes(minutes []Minute) (UsageWindow, error) {
	var u UsageWindow
	for _, m := range minutes {
		tokens := m.PromptTokens
		if !addInt(&tokens, m.CompletionTokens) || !u.add(m.MinuteCounters) {
			return UsageWindow{}, ErrMetricRange
		}
		u.PeakObservedUsageRPM = max(u.PeakObservedUsageRPM, m.ConsumptionCount)
		u.PeakObservedTPM = max(u.PeakObservedTPM, tokens)
	}
	u.ObservedMinutes = len(minutes)
	return u, nil
}
