package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/trafficclass"
)

func (i *inspector) json(v any) error {
	b, e := json.Marshal(v)
	if e == nil {
		_, e = fmt.Fprintln(i.out, string(b))
	}
	return e
}

type usageSummary struct {
	From             int64 `json:"from"`
	To               int64 `json:"to"`
	Users            int   `json:"users"`
	Queries          int   `json:"queries"`
	Requests         int64 `json:"requests"`
	RefundRecords    int64 `json:"refund_records"`
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	ConsumeQuota     int64 `json:"consume_quota"`
	RefundQuota      int64 `json:"refund_quota"`
}

func validateUsageWindow(from, to int64) error {
	switch {
	case from <= 0 || to <= from:
		return errors.New("usage from/to must define a positive half-open range")
	case from%3600 != 0 || to%3600 != 0:
		return errors.New("usage from/to must be aligned to UTC hours")
	case to-from > 24*3600:
		return errors.New("usage range must not exceed 24 hours")
	}
	return nil
}

const usageRowLimit = 50000

// The same grouping as the production facts reader, one hour at a time.
const usageSQL = `SELECT
  CAST(COALESCE(SUM(CASE WHEN type = 2 THEN 1 ELSE 0 END),0) AS SIGNED),
  CAST(COALESCE(SUM(CASE WHEN type = 6 THEN 1 ELSE 0 END),0) AS SIGNED),
  CAST(COALESCE(SUM(CASE WHEN type = 2 THEN COALESCE(prompt_tokens,0) ELSE 0 END),0) AS SIGNED),
  CAST(COALESCE(SUM(CASE WHEN type = 2 THEN COALESCE(completion_tokens,0) ELSE 0 END),0) AS SIGNED),
  CAST(COALESCE(SUM(CASE WHEN type = 2 THEN COALESCE(quota,0) ELSE 0 END),0) AS SIGNED),
  CAST(COALESCE(SUM(CASE WHEN type = 6 THEN COALESCE(quota,0) ELSE 0 END),0) AS SIGNED)
FROM logs
WHERE type IN (2,6) AND created_at >= ? AND created_at < ? AND user_id IN (%s)
  AND NOT (` + trafficclass.SourceExclusionPredicateSQL + `)
GROUP BY user_id, channel_id, ` + "`group`" + `, model_name, token_id
LIMIT 50001`

func (i *inspector) usage(users []int64, from, to int64) error {
	hours := int((to - from) / 3600)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(hours)*25*time.Second)
	defer cancel()
	out := usageSummary{From: from, To: to, Users: len(users), Queries: hours}
	for n := range hours {
		if n > 0 {
			// The same pace as the background facts reader, to spare the source.
			if e := i.wait(ctx, 15*time.Second); e != nil {
				return fmt.Errorf("usage pause: %w", e)
			}
		}
		if e := i.usageHour(ctx, &out, users, from+int64(n)*3600); e != nil {
			return fmt.Errorf("usage hour %d: %w", from+int64(n)*3600, e)
		}
		_, _ = fmt.Fprintf(i.log, "usage parity progress: %d/%d hours\n", n+1, hours)
	}
	return i.json(out)
}
func (i *inspector) usageHour(ctx context.Context, out *usageSummary, users []int64, hour int64) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	tx, e := i.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	args := []any{hour, hour + 3600}
	for _, id := range users {
		args = append(args, id)
	}
	rows, e := tx.QueryContext(ctx, fmt.Sprintf(usageSQL, placeholders(len(users))), args...)
	if e != nil {
		return e
	}
	defer func() { _ = rows.Close() }()
	for n := 1; rows.Next(); n++ {
		var v usageSummary
		if e = rows.Scan(&v.Requests, &v.RefundRecords, &v.PromptTokens, &v.CompletionTokens, &v.ConsumeQuota, &v.RefundQuota); e != nil {
			return e
		}
		if n > usageRowLimit {
			return fmt.Errorf("more than %d groups", usageRowLimit)
		}
		out.Requests += v.Requests
		out.RefundRecords += v.RefundRecords
		out.PromptTokens += v.PromptTokens
		out.CompletionTokens += v.CompletionTokens
		out.ConsumeQuota += v.ConsumeQuota
		out.RefundQuota += v.RefundQuota
	}
	return rows.Err()
}

const rawPageLimit, rawPageTurns = 1000, 3

type rawPageResult struct {
	UserID     int64         `json:"user_id"`
	Hour       int64         `json:"hour"`
	PageLimit  int           `json:"page_limit"`
	TurnLimit  int           `json:"turn_limit"`
	Consistent bool          `json:"consistent"`
	Passes     []rawPagePass `json:"passes"`
}
type rawPagePass struct {
	Pages         int    `json:"pages"`
	Rows          int    `json:"rows"`
	Complete      bool   `json:"complete"`
	DurationMS    int64  `json:"duration_ms"`
	MaxPageMS     int64  `json:"max_page_ms"`
	LastCreatedAt int64  `json:"last_created_at,omitempty"`
	LastType      int64  `json:"last_type,omitempty"`
	LastID        int64  `json:"last_id,omitempty"`
	Hash          string `json:"hash"`
}

func validateRawPage(o options) error {
	if (o.rawUser <= 0) == (o.email == "") || o.rawUser < 0 || len(o.email) > 320 || o.rawHour <= 0 || o.rawHour%3600 != 0 {
		return errors.New("raw page needs either a positive -raw-page-user or -raw-page-email, and -raw-page-hour aligned to a UTC hour")
	}
	return nil
}

const rawPageSQL = `SELECT id, created_at, type, COALESCE(user_id,0), COALESCE(channel_id,0),
 COALESCE(` + "`group`" + `,''), COALESCE(model_name,''), COALESCE(token_id,0), COALESCE(token_name,''),
 COALESCE(prompt_tokens,0), COALESCE(completion_tokens,0), COALESCE(quota,0)
FROM logs FORCE INDEX (idx_user_created_type)
WHERE user_id=? AND created_at>=? AND created_at<? AND type IN (2,6)
 AND NOT (` + trafficclass.SourceExclusionPredicateSQL + `)
 AND (created_at>? OR (created_at=? AND type>?) OR (created_at=? AND type=? AND id>?))
ORDER BY created_at, type, id LIMIT 1000`

// rawPages reads the same hour twice, at most three pages each, and reports only
// counts, the last position and a hash of the rows.
func (i *inspector) rawPages(user int64, email string, hour int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if email != "" {
		var e error
		if user, e = i.userByEmail(ctx, email); e != nil {
			return e
		}
	}
	out := rawPageResult{UserID: user, Hour: hour, PageLimit: rawPageLimit, TurnLimit: rawPageTurns}
	for n := range 2 {
		if n > 0 {
			if e := i.wait(ctx, 2*time.Second); e != nil {
				return fmt.Errorf("raw page pause: %w", e)
			}
		}
		pass, e := i.rawPass(ctx, user, hour)
		if e != nil {
			return fmt.Errorf("raw page: %w", e)
		}
		out.Passes = append(out.Passes, pass)
	}
	a, b := out.Passes[0], out.Passes[1]
	out.Consistent = a.Rows == b.Rows && a.Complete == b.Complete && a.LastCreatedAt == b.LastCreatedAt && a.LastType == b.LastType && a.LastID == b.LastID && a.Hash == b.Hash
	return i.json(out)
}
func (i *inspector) userByEmail(ctx context.Context, email string) (int64, error) {
	rows, e := i.db.QueryContext(ctx, "SELECT id FROM users WHERE email = ? ORDER BY id LIMIT 2", email)
	if e != nil {
		return 0, fmt.Errorf("find user: %w", e)
	}
	defer func() { _ = rows.Close() }()
	ids := []int64{}
	for rows.Next() {
		var id int64
		if e = rows.Scan(&id); e != nil {
			return 0, fmt.Errorf("find user: %w", e)
		}
		ids = append(ids, id)
	}
	if e = rows.Err(); e != nil {
		return 0, fmt.Errorf("find user: %w", e)
	}
	if len(ids) != 1 || ids[0] <= 0 {
		return 0, errors.New("the email does not belong to exactly one user")
	}
	return ids[0], nil
}
func (i *inspector) rawPass(ctx context.Context, user, hour int64) (rawPagePass, error) {
	var out rawPagePass
	started, h := time.Now(), sha256.New()
	for !out.Complete && out.Pages < rawPageTurns {
		if out.Pages > 0 {
			if e := i.wait(ctx, 2*time.Second); e != nil {
				return out, e
			}
		}
		at := time.Now()
		n, e := i.rawPage(ctx, h, &out, user, hour)
		if e != nil {
			return out, e
		}
		out.MaxPageMS = max(out.MaxPageMS, time.Since(at).Milliseconds())
		out.Pages++
		out.Rows += n
		out.Complete = n < rawPageLimit
	}
	out.DurationMS, out.Hash = time.Since(started).Milliseconds(), hex.EncodeToString(h.Sum(nil))
	return out, nil
}
func (i *inspector) rawPage(ctx context.Context, h hash.Hash, p *rawPagePass, user, hour int64) (int, error) {
	rows, e := i.db.QueryContext(ctx, rawPageSQL, user, hour, hour+3600, p.LastCreatedAt, p.LastCreatedAt, p.LastType, p.LastCreatedAt, p.LastType, p.LastID)
	if e != nil {
		return 0, e
	}
	defer func() { _ = rows.Close() }()
	n := 0
	for ; rows.Next(); n++ {
		var id, at, kind, userID, channel, tokenID, prompt, completion, quota int64
		var group, model, tokenName string
		if e = rows.Scan(&id, &at, &kind, &userID, &channel, &group, &model, &tokenID, &tokenName, &prompt, &completion, &quota); e != nil {
			return n, e
		}
		for _, v := range []int64{id, at, userID, channel, tokenID, kind, prompt, completion, quota} {
			_ = binary.Write(h, binary.LittleEndian, v)
		}
		for _, v := range []string{group, model, tokenName} {
			_ = binary.Write(h, binary.LittleEndian, uint64(len(v)))
			_, _ = h.Write([]byte(v))
		}
		p.LastID, p.LastCreatedAt, p.LastType = id, at, kind
	}
	return n, rows.Err()
}
