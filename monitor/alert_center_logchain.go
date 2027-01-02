package monitor

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"gorm.io/gorm"
	"slices"
	"strconv"
	"strings"
	"time"
)

type acErrorKey struct {
	Bucket                             int64
	Customer, Model, Channel, Category string
}
type acErrorProjection struct {
	seen     map[int64]bool
	counts   map[acErrorKey]int
	overflow bool
}

func (m *Monitor) acObserve(enabled bool, observers *[]func(LogChainRow, logChainFault)) *acErrorProjection {
	if !enabled || !m.acEvaluating() || m.cfg.UsageFactsHistorySourceEpoch == "" {
		return nil
	}
	p := &acErrorProjection{seen: map[int64]bool{}, counts: map[acErrorKey]int{}}
	*observers = append(*observers, p.observe)
	return p
}
func (p *acErrorProjection) observe(r LogChainRow, f logChainFault) {
	if p.overflow || p.seen[r.ID] {
		return
	}
	if r.ID <= 0 || len(p.seen) >= 10000 {
		p.overflow = true
		return
	}
	p.seen[r.ID] = true
	fault := logChainAttachUnifiedFault(r, f).Unified
	category := string(fault.FaultClass)
	if category == "" {
		category = "unknown"
	}
	k := acErrorKey{acMinute(r.CreatedAt), strconv.FormatInt(r.UserID, 10), r.ModelName, strconv.FormatInt(r.ChannelID, 10), category}
	p.counts[k]++
}

// This runs only after the independent sampler commit and classification
// reconciliation. A missing minute is a gap, never a synthetic zero.
func (m *Monitor) acPublishErrors(ctx context.Context, p *acErrorProjection, w sampleMinuteWindow, valid bool) {
	if p == nil || w.to <= w.from {
		return
	}
	if !valid || p.overflow || w.to-w.from > 3600 {
		m.acErrorGap.Store(max(m.acErrorGap.Load(), w.to))
		return
	}
	env, epoch := m.cfg.AlertCenter.Environment, m.cfg.UsageFactsHistorySourceEpoch
	err := m.acShortWrite(ctx, "error_minutes", time.Now().Unix(), 350*time.Millisecond, func(tx *gorm.DB) error {
		if err := tx.Exec("DELETE FROM ac_error_minute WHERE env=? AND epoch=? AND bucket>=? AND bucket<?", env, epoch, w.from, w.to).Error; err != nil {
			return err
		}
		args := make([]any, 0, 800)
		flush := func() error {
			if len(args) == 0 {
				return nil
			}
			q := "INSERT INTO ac_error_minute VALUES " + strings.TrimSuffix(strings.Repeat("(?,?,?,?,?,?,?,?),", len(args)/8), ",")
			err := tx.Exec(q, args...).Error
			args = args[:0]
			return err
		}
		for k, n := range p.counts {
			if k.Bucket < w.from || k.Bucket >= w.to {
				continue
			}
			args = append(args, env, epoch, k.Bucket, k.Customer, k.Model, k.Channel, k.Category, n)
			if len(args) == 800 {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if err := flush(); err != nil {
			return err
		}
		for t := w.from; t < w.to; t += 60 {
			if err := tx.Exec("INSERT OR IGNORE INTO ac_coverage VALUES(?,?,?)", env, epoch, t).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		m.acErrorGap.Store(w.to)
	} else if gap := m.acErrorGap.Load(); gap > w.from && gap <= w.to {
		m.acErrorGap.CompareAndSwap(gap, 0)
	}
}
func (m *Monitor) acErrors(db *gorm.DB, r acRule, now int64) acBatch {
	var result acBatch
	err := db.Transaction(func(tx *gorm.DB) error { result = m.acErrorSnapshot(tx, r, now); return nil })
	if err != nil {
		return acBatch{Status: "错误投影读取失败"}
	}
	return result
}
func (m *Monitor) acErrorSnapshot(db *gorm.DB, r acRule, now int64) acBatch {
	epoch, env := m.cfg.UsageFactsHistorySourceEpoch, m.cfg.AlertCenter.Environment
	b := acBatch{Epoch: epoch, Status: "错误分钟未覆盖"}
	if epoch == "" {
		b.Status = "未配置来源标识"
		return b
	}
	var end int64
	if db.Raw("SELECT coalesce(max(bucket)+60,0) FROM ac_coverage WHERE env=? AND epoch=?", env, epoch).Scan(&end).Error != nil || end == 0 || now-end > 300 || end > now {
		return b
	}
	from := end - int64(r.Window)*60
	var n int
	if from < m.acErrorGap.Load() || db.Raw("SELECT count(*) FROM ac_coverage WHERE env=? AND epoch=? AND bucket>=? AND bucket<?", env, epoch, from, end).Scan(&n).Error != nil || n != r.Window {
		return b
	}
	if r.Group != "channel" && r.Group != "category" && r.Group != "customer" && r.Group != "model" {
		return b
	}
	q := "SELECT bucket,customer,model,channel,category,n FROM ac_error_minute WHERE env=? AND epoch=? AND bucket>=? AND bucket<?"
	args := []any{env, epoch, from, end}
	for field, val := range map[string]string{"model": r.Model, "category": r.Category, "channel": r.Channel} {
		if val != "" {
			q += " AND " + field + "=?"
			args = append(args, val)
		}
	}
	if r.Scope != "*" {
		q += " AND customer IN ?"
		args = append(args, acScope(r.Scope))
	}
	counts := map[string]int{}
	// Walk the covering primary key in one read snapshot. A deterministic
	// digest includes changes to individual buckets even when totals match.
	type minute struct {
		Bucket                             int64
		Customer, Model, Channel, Category string
		N                                  int
	}
	var last minute
	h := sha256.New()
	for {
		sql := q
		params := args
		if last.Bucket != 0 {
			sql += " AND (bucket,customer,model,channel,category)>(?,?,?,?,?)"
			params = append(params, last.Bucket, last.Customer, last.Model, last.Channel, last.Category)
		}
		var page []minute
		if db.Raw(sql+" ORDER BY bucket,customer,model,channel,category LIMIT 100", params...).Scan(&page).Error != nil {
			return acBatch{Status: "错误投影读取失败"}
		}
		for _, row := range page {
			h.Write([]byte(wbJSON(row)))
			key := "用户 " + row.Customer
			dim := map[string]string{"channel": row.Channel, "category": row.Category, "model": row.Model}[r.Group]
			if dim != "" {
				key += " / " + dim
			}
			counts[key] += row.N
			last = row
		}
		if len(page) < 100 {
			break
		}
	}
	b.Position = int64(binary.BigEndian.Uint64(h.Sum(nil)) >> 1)
	b.Through, b.Status = end, "ok"
	for key, count := range counts {
		b.Facts = append(b.Facts, acFact{Subject: key, Stamp: end, Through: end, Hit: count >= r.Threshold, Evidence: fmt.Sprintf("%d 分钟 %d 条正式错误日志，阈值 %d；不代表最终失败请求", r.Window, count, r.Threshold)})
	}
	slices.SortFunc(b.Facts, func(x, y acFact) int { return strings.Compare(x.Subject, y.Subject) })
	return b
}
