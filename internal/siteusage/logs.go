package siteusage

import (
	"context"
	"database/sql"
	"strings"
)

// MaxLogPage is the most records ReadLogs returns at once.
const MaxLogPage = 100

// LogFilter selects imported records. Zero values mean "any"; both time bounds
// are inclusive, like the main site's usage log.
type LogFilter struct {
	EventType               string
	Start, End              int64
	UserIDs, TokenIDs       []int64
	ChannelID               int64
	Model, Group, RequestID string
	ModelLike               bool // Model is a LIKE pattern escaped with '!'
	MaxID                   int64
	TokenName               string // exact, ignoring ASCII case
}

type LogCursor struct{ CreatedAt, ID int64 }

type LogRow struct {
	ID, CreatedAt                         int64
	EventType                             string
	UserID, TokenID, ChannelID            int64
	ChannelName, Group, Model, RequestID  string
	Quota, PromptTokens, CompletionTokens int64
	CacheReadTokens, CacheWriteTokens     sql.NullInt64
}

func (f LogFilter) where(site string) (string, []any) {
	return f.whereFrom("site_usage_events e", site)
}

func (f LogFilter) whereFrom(tables, site string) (string, []any) {
	q := strings.Builder{}
	q.WriteString(" FROM " + tables + ` WHERE e.site_id=?
AND NOT EXISTS (SELECT 1 FROM site_usage_excluded x WHERE x.site_id=e.site_id AND x.source_log_id=e.source_log_id)`)
	args := []any{site}
	add := func(on bool, clause string, v any) {
		if on {
			q.WriteString(" AND " + clause)
			args = append(args, v)
		}
	}
	add(f.EventType != "", "e.event_type=?", f.EventType)
	add(f.Start != 0, "e.created_at>=?", f.Start)
	add(f.End != 0, "e.created_at<=?", f.End)
	for _, ids := range []struct {
		column string
		list   []int64
	}{{"e.user_id", f.UserIDs}, {"e.token_id", f.TokenIDs}} {
		if len(ids.list) > 0 {
			clause, in := idClause(ids.column, ids.list)
			q.WriteString(" AND " + clause)
			args = append(args, in...)
		}
	}
	add(f.ChannelID != 0, "e.channel_id=?", f.ChannelID)
	add(f.Model != "" && !f.ModelLike, "e.model=?", f.Model)
	add(f.Model != "" && f.ModelLike, "e.model LIKE ? ESCAPE '!'", f.Model)
	add(f.Group != "", "e.group_name=?", f.Group)
	add(f.RequestID != "", "e.request_id=?", f.RequestID)
	add(f.TokenName != "", `e.token_id IN (SELECT n.id FROM site_names n WHERE n.site_id=e.site_id
AND n.kind='token' AND n.name=? COLLATE NOCASE)`, f.TokenName)
	add(f.MaxID != 0, "e.source_log_id<=?", f.MaxID)
	return q.String(), args
}

func idClause(column string, ids []int64) (string, []any) {
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	return column + " IN (?" + strings.Repeat(",?", len(ids)-1) + ")", args
}

// ReadLogs returns newest records first and whether more follow. A cursor
// continues after the given record; otherwise offset rows are skipped.
func (s *SQLiteStore) ReadLogs(ctx context.Context, site string, f LogFilter, after *LogCursor, offset, limit int) ([]LogRow, bool, error) {
	if !ValidSite(site) || offset < 0 || limit < 1 || limit > MaxLogPage {
		return nil, false, ErrMetricRange
	}
	where, args := f.where(site)
	if after != nil {
		where += " AND (e.created_at<? OR (e.created_at=? AND e.source_log_id<?))"
		args = append(args, after.CreatedAt, after.CreatedAt, after.ID)
		offset = 0
	}
	rows, err := s.db.QueryContext(ctx, `SELECT e.source_log_id, e.created_at, e.event_type, e.user_id, e.token_id, e.channel_id,
COALESCE(e.channel_name,''), e.group_name, e.model, e.request_id, e.quota, e.prompt_tokens, e.completion_tokens,
e.cache_read_tokens, e.cache_write_tokens`+where+" ORDER BY e.created_at DESC, e.source_log_id DESC LIMIT ? OFFSET ?",
		append(args, limit+1, offset)...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	out := make([]LogRow, 0, limit+1)
	for rows.Next() {
		var r LogRow
		if err := rows.Scan(&r.ID, &r.CreatedAt, &r.EventType, &r.UserID, &r.TokenID, &r.ChannelID, &r.ChannelName, &r.Group,
			&r.Model, &r.RequestID, &r.Quota, &r.PromptTokens, &r.CompletionTokens, &r.CacheReadTokens, &r.CacheWriteTokens); err != nil {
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

// CountLogs returns the matching records and the quota they consumed.
func (s *SQLiteStore) CountLogs(ctx context.Context, site string, f LogFilter) (count, quota int64, err error) {
	if !ValidSite(site) {
		return 0, 0, ErrMetricRange
	}
	where, args := f.where(site)
	err = s.db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(CASE WHEN e.event_type='consume' THEN e.quota ELSE 0 END),0)"+where, args...).Scan(&count, &quota)
	return count, quota, err
}

func (s *SQLiteStore) LogGroups(ctx context.Context, site string) ([]string, error) {
	if !ValidSite(site) {
		return nil, ErrMetricRange
	}
	rows, err := s.db.QueryContext(ctx, "SELECT DISTINCT group_name FROM site_usage_events WHERE site_id=? AND group_name<>'' ORDER BY 1", site)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var g string
		if err := rows.Scan(&g); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}
