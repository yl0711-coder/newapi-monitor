package siteusage

import (
	"context"
	"database/sql"
	"strings"
)

// MemberLog is one log as its owner sees it. Known is false while the timing
// and text of a usage record have not arrived.
type MemberLog struct {
	LogRow
	Type           int // the source's own number
	Known          bool
	UseTime        sql.NullInt64
	IsStream       sql.NullBool
	Content, Other string
}

const memberEventColumns = `SELECT e.source_log_id, e.created_at, CASE e.event_type WHEN 'refund' THEN 6 ELSE 2 END, e.user_id, e.token_id,
e.group_name, e.model, e.request_id, e.quota, e.prompt_tokens, e.completion_tokens, e.cache_read_tokens, e.cache_write_tokens,
d.source_log_id IS NOT NULL, d.use_time, d.is_stream, COALESCE(d.content,''), COALESCE(d.other,'')`

const memberDetailColumns = `SELECT e.source_log_id, e.created_at, e.type, e.user_id, e.token_id,
e.group_name, e.model, e.request_id, e.quota, e.prompt_tokens, e.completion_tokens, NULL, NULL,
1, e.use_time, e.is_stream, e.content, e.other`

type memberArm struct {
	columns, from string
	args          []any
}

// memberArms selects usage from the usage records, which every total is based
// on, and only top-ups, system entries and errors from the details.
func (s *SQLiteStore) memberArms(ctx context.Context, site string, f LogFilter, logType int) ([]memberArm, error) {
	if !ValidSite(site) || len(f.UserIDs) == 0 {
		return nil, ErrMetricRange
	}
	known, err := s.hasTable(ctx, "site_log_details")
	if err != nil {
		return nil, err
	}
	var arms []memberArm
	if logType == 0 || logType == 2 || logType == 6 {
		f.EventType = map[int]string{2: "consume", 6: "refund"}[logType]
		// A store written by an older version has no details yet.
		details := "(SELECT NULL site_id, NULL source_log_id, NULL use_time, NULL is_stream, NULL content, NULL other WHERE 0)"
		if known {
			details = "site_log_details"
		}
		from, args := f.whereFrom("site_usage_events e LEFT JOIN "+details+" d ON d.site_id=e.site_id AND d.source_log_id=e.source_log_id", site)
		arms = append(arms, memberArm{memberEventColumns, from + " AND NOT " + channelTest, args})
	}
	if known && (logType == 0 || logType == 1 || logType == 4 || logType == 5) {
		f.EventType = ""
		from, args := f.whereFrom("site_log_details e", site)
		from += " AND (?=0 OR e.type=?) AND e.type IN (1,4,5) AND NOT (e.type=5 AND " + channelTest + ")"
		arms = append(arms, memberArm{memberDetailColumns, from, append(args, logType, logType)})
	}
	return arms, nil
}

// ReadMemberLogs returns a customer's own logs, newest first, and whether more
// follow. A zero logType means every type.
func (s *SQLiteStore) ReadMemberLogs(ctx context.Context, site string, f LogFilter, logType int, after *LogCursor, limit int) ([]MemberLog, bool, error) {
	if limit < 1 || limit > MaxLogPage {
		return nil, false, ErrMetricRange
	}
	// Without this bound every page scans again from the newest record.
	if after != nil && (f.End == 0 || after.CreatedAt < f.End) {
		f.End = after.CreatedAt
	}
	arms, err := s.memberArms(ctx, site, f, logType)
	if err != nil || len(arms) == 0 {
		return nil, false, err
	}
	var parts []string
	var args []any
	for _, a := range arms {
		q := a.columns + a.from
		args = append(args, a.args...)
		if after != nil {
			q += " AND (e.created_at<? OR (e.created_at=? AND e.source_log_id<?))"
			args = append(args, after.CreatedAt, after.CreatedAt, after.ID)
		}
		parts = append(parts, "SELECT * FROM ("+q+" ORDER BY 2 DESC, 1 DESC LIMIT ?)")
		args = append(args, limit+1)
	}
	rows, err := s.db.QueryContext(ctx, strings.Join(parts, " UNION ALL ")+" ORDER BY 2 DESC, 1 DESC LIMIT ?", append(args, limit+1)...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	out := make([]MemberLog, 0, limit+1)
	for rows.Next() {
		var r MemberLog
		if err := rows.Scan(&r.ID, &r.CreatedAt, &r.Type, &r.UserID, &r.TokenID, &r.Group, &r.Model, &r.RequestID, &r.Quota, &r.PromptTokens,
			&r.CompletionTokens, &r.CacheReadTokens, &r.CacheWriteTokens, &r.Known, &r.UseTime, &r.IsStream, &r.Content, &r.Other); err != nil {
			return nil, false, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	if len(out) > limit {
		return out[:limit], true, nil
	}
	return out, false, nil
}

// CountMemberLogs counts what ReadMemberLogs returns and gives the newest ID.
// With that as MaxID, records imported meanwhile stay out of an export.
func (s *SQLiteStore) CountMemberLogs(ctx context.Context, site string, f LogFilter, logType int) (count, newest int64, err error) {
	arms, err := s.memberArms(ctx, site, f, logType)
	if err != nil {
		return 0, 0, err
	}
	for _, a := range arms {
		var n, id int64
		if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(MAX(e.source_log_id),0)"+a.from, a.args...).Scan(&n, &id); err != nil {
			return 0, 0, err
		}
		count, newest = count+n, max(newest, id)
	}
	return count, newest, nil
}

// DetailsMissing counts usage records from before the given time whose details
// never arrived. It is zero until the source sends the first ones.
func (s *SQLiteStore) DetailsMissing(ctx context.Context, site string, before int64) (int64, error) {
	if ok, err := s.hasTable(ctx, "site_log_details"); err != nil || !ok {
		return 0, err
	}
	var n int64
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM site_usage_events e WHERE e.site_id=? AND e.created_at<?
AND EXISTS (SELECT 1 FROM site_log_details x WHERE x.site_id=e.site_id)
AND NOT EXISTS (SELECT 1 FROM site_log_details d WHERE d.site_id=e.site_id AND d.source_log_id=e.source_log_id)`, site, before).Scan(&n)
	return n, err
}
