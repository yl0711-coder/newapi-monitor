package siteusage

import (
	"context"
	"database/sql"
)

// MemberQuery limits a report to a customer's own users. A zero TokenID means
// every token.
type MemberQuery struct {
	Start, End int64
	UserIDs    []int64
	TokenID    int64
}

type DayModel struct {
	Day   int64
	Model string
	Totals
}

type UserToken struct {
	UserID, TokenID int64
	Totals
}

type MemberReport struct {
	Summary        Totals
	Days           []DayUser
	DayModels      []DayModel
	Groups, Models []Dimension
	Tokens         []UserToken
}

// ReadMembers follows the rules of ReadReport for a fixed list of users. An
// empty list is refused: it must never widen into "all users".
func (s *SQLiteStore) ReadMembers(ctx context.Context, site string, q MemberQuery, tzOffset int64) (MemberReport, error) {
	var out MemberReport
	if !ValidSite(site) || q.Start < 0 || q.End <= q.Start || len(q.UserIDs) == 0 || q.TokenID < 0 {
		return out, ErrMetricRange
	}
	clause, ids := idClause("e.user_id", q.UserIDs)
	from := reportFrom + " AND " + clause
	args := append([]any{site, q.Start, q.End, 0, 0}, ids...)
	if q.TokenID > 0 {
		from += " AND e.token_id=?"
		args = append(args, q.TokenID)
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := tx.QueryRowContext(ctx, "SELECT "+reportSums+from, args...).Scan(out.Summary.fields()...); err != nil {
		return out, err
	}
	dayArgs := append([]any{tzOffset}, args...)
	var d DayUser
	if err := eachRow(ctx, tx, "SELECT (e.created_at+?)/86400 d, e.user_id,"+reportSums+from+" GROUP BY d, e.user_id ORDER BY d, e.user_id",
		dayArgs, append([]any{&d.Day, &d.UserID}, d.fields()...), func() { out.Days = append(out.Days, d) }); err != nil {
		return out, err
	}
	var m DayModel
	if err := eachRow(ctx, tx, "SELECT (e.created_at+?)/86400 d, e.model,"+reportSums+from+" GROUP BY d, e.model ORDER BY d, e.model",
		dayArgs, append([]any{&m.Day, &m.Model}, m.fields()...), func() { out.DayModels = append(out.DayModels, m) }); err != nil {
		return out, err
	}
	for _, x := range []struct {
		column string
		dst    *[]Dimension
	}{{"e.group_name", &out.Groups}, {"e.model", &out.Models}} {
		var r Dimension
		if err := eachRow(ctx, tx, "SELECT "+x.column+","+reportSums+from+" GROUP BY 1 ORDER BY 4 DESC, 1",
			args, append([]any{&r.Key}, r.fields()...), func() { *x.dst = append(*x.dst, r) }); err != nil {
			return out, err
		}
	}
	var t UserToken
	err = eachRow(ctx, tx, "SELECT e.user_id, e.token_id,"+reportSums+from+" GROUP BY 1, 2 ORDER BY 5 DESC, 2",
		args, append([]any{&t.UserID, &t.TokenID}, t.fields()...), func() { out.Tokens = append(out.Tokens, t) })
	return out, err
}

func eachRow(ctx context.Context, tx *sql.Tx, query string, args, dst []any, add func()) error {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := rows.Scan(dst...); err != nil {
			return err
		}
		add()
	}
	return rows.Err()
}

// HasUsage reports whether any of the users ever consumed anything, was given
// quota or holds a balance.
func (s *SQLiteStore) HasUsage(ctx context.Context, site string, userIDs []int64) (bool, error) {
	if !ValidSite(site) {
		return false, ErrMetricRange
	}
	if len(userIDs) == 0 {
		return false, nil
	}
	clause, ids := idClause("e.user_id", userIDs)
	args := append([]any{site}, ids...)
	for _, x := range []struct{ table, rule string }{
		{"site_usage_events", " AND NOT EXISTS (SELECT 1 FROM site_usage_excluded x WHERE x.site_id=e.site_id AND x.source_log_id=e.source_log_id) AND NOT " + channelTest},
		{"site_log_details", " AND e.type=1"},
		{"site_accounts", " AND (e.quota<>0 OR e.used_quota<>0)"},
	} {
		if ok, err := s.hasTable(ctx, x.table); err != nil {
			return false, err
		} else if !ok {
			continue
		}
		var found bool
		if err := s.db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM "+x.table+" e WHERE e.site_id=? AND "+clause+x.rule+")", args...).Scan(&found); err != nil || found {
			return found, err
		}
	}
	return false, nil
}
