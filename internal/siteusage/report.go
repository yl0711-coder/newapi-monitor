package siteusage

import (
	"context"
	"database/sql"
)

// Totals follows the main-site usage page: consumption is gross, refunds are
// reported beside it, and tokens never include cache tokens twice.
type Totals struct {
	Requests, Refunds, Quota, RefundQuota                        int64
	PromptTokens, CompletionTokens, CacheReadTokens, WriteTokens int64
}

type DayUser struct {
	Day    int64 // local days since 1970-01-01
	UserID int64
	Totals
}

type Dimension struct {
	Key string
	Totals
}

type Report struct {
	Summary                  Totals
	Days                     []DayUser
	Groups, Models, Channels []Dimension
	FirstRecordAt            int64
	ChannelTests             int64 // in range, left out of every total above
}

const reportSums = `
COALESCE(SUM(e.event_type='consume'),0), COALESCE(SUM(e.event_type='refund'),0),
COALESCE(SUM(CASE WHEN e.event_type='consume' THEN e.quota ELSE 0 END),0),
COALESCE(SUM(CASE WHEN e.event_type='refund' THEN e.quota ELSE 0 END),0),
COALESCE(SUM(CASE WHEN e.event_type='consume' THEN e.prompt_tokens ELSE 0 END),0),
COALESCE(SUM(CASE WHEN e.event_type='consume' THEN e.completion_tokens ELSE 0 END),0),
COALESCE(SUM(CASE WHEN e.event_type='consume' THEN e.cache_read_tokens ELSE 0 END),0),
COALESCE(SUM(CASE WHEN e.event_type='consume' THEN e.cache_write_tokens ELSE 0 END),0)`

// channelTest matches the administrator's built-in channel tests, which the
// main site leaves out of usage too. The Hong Kong export carries no token name
// or log text, so they are recognized by the root account without any token;
// every API call, including root's own, has one.
const channelTest = `(e.user_id=1 AND e.token_id=0)`

const reportFrom = reportScope + ` AND NOT ` + channelTest

const reportScope = `
FROM site_usage_events e
WHERE e.site_id=? AND e.created_at>=? AND e.created_at<? AND (?=0 OR e.user_id=?)
AND NOT EXISTS (SELECT 1 FROM site_usage_excluded x WHERE x.site_id=e.site_id AND x.source_log_id=e.source_log_id)`

func (t *Totals) fields() []any {
	return []any{&t.Requests, &t.Refunds, &t.Quota, &t.RefundQuota, &t.PromptTokens, &t.CompletionTokens,
		&t.CacheReadTokens, &t.WriteTokens}
}

// ReadReport reads every part from one snapshot, so an import finishing in
// between cannot make the breakdowns disagree with the total. userID 0 means
// all users; tzOffset is the local offset from UTC in seconds.
func (s *SQLiteStore) ReadReport(ctx context.Context, site string, start, end, userID, tzOffset int64) (Report, error) {
	var out Report
	if !ValidSite(site) || start < 0 || end <= start || userID < 0 {
		return out, ErrMetricRange
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer func() { _ = tx.Rollback() }()
	args := []any{site, start, end, userID, userID}
	if err := tx.QueryRowContext(ctx, "SELECT "+reportSums+reportFrom, args...).Scan(out.Summary.fields()...); err != nil {
		return out, err
	}
	if out.Days, err = readDayUsers(ctx, tx, tzOffset, args); err != nil {
		return out, err
	}
	for _, d := range []struct {
		expr string
		dst  *[]Dimension
	}{
		{"e.group_name", &out.Groups},
		{"e.model", &out.Models},
		// A renamed channel keeps one row under its newest name.
		{`'#' || e.channel_id || ' ' || COALESCE((SELECT n.channel_name FROM site_usage_events n
WHERE n.site_id=e.site_id AND n.channel_id=e.channel_id AND n.channel_name IS NOT NULL
ORDER BY n.source_log_id DESC LIMIT 1),'')`, &out.Channels},
	} {
		if *d.dst, err = readDimension(ctx, tx, d.expr, args); err != nil {
			return out, err
		}
	}
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*)"+reportScope+" AND "+channelTest, args...).Scan(&out.ChannelTests); err != nil {
		return out, err
	}
	var first sql.NullInt64
	if err := tx.QueryRowContext(ctx, "SELECT MIN(created_at) FROM site_usage_events WHERE site_id=?", site).Scan(&first); err != nil {
		return out, err
	}
	out.FirstRecordAt = first.Int64
	return out, nil
}

func readDayUsers(ctx context.Context, tx *sql.Tx, tzOffset int64, args []any) ([]DayUser, error) {
	rows, err := tx.QueryContext(ctx, "SELECT (e.created_at+?)/86400 d, e.user_id,"+reportSums+reportFrom+
		" GROUP BY d, e.user_id ORDER BY d, e.user_id", append([]any{tzOffset}, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DayUser
	for rows.Next() {
		var r DayUser
		if err := rows.Scan(append([]any{&r.Day, &r.UserID}, r.fields()...)...); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func readDimension(ctx context.Context, tx *sql.Tx, expr string, args []any) ([]Dimension, error) {
	group := expr
	if expr != "e.group_name" && expr != "e.model" {
		group = "e.channel_id"
	}
	rows, err := tx.QueryContext(ctx, "SELECT "+expr+","+reportSums+reportFrom+
		" GROUP BY "+group+" ORDER BY 4 DESC, 1", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Dimension
	for rows.Next() {
		var r Dimension
		if err := rows.Scan(append([]any{&r.Key}, r.fields()...)...); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ChannelUsage is one channel and group within a time range, by the same rules
// as ReadReport: internal records and channel tests are left out.
type ChannelUsage struct {
	ChannelID int64
	Name      string // newest name seen in the log, for channels never listed
	Group     string
	Totals
}

func (s *SQLiteStore) ReadChannelUsage(ctx context.Context, site string, start, end int64) ([]ChannelUsage, error) {
	if !ValidSite(site) || start < 0 || end <= start {
		return nil, ErrMetricRange
	}
	rows, err := s.db.QueryContext(ctx, `SELECT e.channel_id, COALESCE((SELECT n.channel_name FROM site_usage_events n
WHERE n.site_id=e.site_id AND n.channel_id=e.channel_id AND n.channel_name IS NOT NULL
ORDER BY n.source_log_id DESC LIMIT 1),''), e.group_name,`+reportSums+reportFrom+
		" GROUP BY e.channel_id, e.group_name ORDER BY e.channel_id, e.group_name", site, start, end, 0, 0)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ChannelUsage
	for rows.Next() {
		var u ChannelUsage
		if err := rows.Scan(append([]any{&u.ChannelID, &u.Name, &u.Group}, u.fields()...)...); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}
