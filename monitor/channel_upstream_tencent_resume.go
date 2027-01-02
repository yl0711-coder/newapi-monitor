package monitor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"gorm.io/gorm/clause"
)

// Only the reduced hourly totals, opaque row hashes and pagination boundaries
// survive a round. Credentials and raw provider bills are never staged.
type TencentBillCheckpoint struct {
	Domain    string `gorm:"primaryKey"`
	Lane      string `gorm:"primaryKey"`
	UserID    int64
	StartedAt int64
	Payload   []byte
}

var errTencentBillPending = errors.New("腾讯云账单已保存分页进度，待续读")

type tencentScan struct {
	From, End            int64
	Months               []string
	Month, Offset, Total int
	Seen                 map[[32]byte]bool
	Sums                 map[int64]*tencentHourSum
	First, Last          [32]byte
	LastOffset           int
}

func newTencentScan(months []string, from, end int64) *tencentScan {
	return &tencentScan{From: from, End: end, Months: months, Seen: make(map[[32]byte]bool), Sums: make(map[int64]*tencentHourSum)}
}

func tencentPageHash(items []tencentBillItem) [32]byte {
	b, _ := json.Marshal(items)
	return sha256.Sum256(b)
}

func (s *tencentScan) accept(page tencentBillPage) error {
	s.Total = max(s.Total, *page.Total)
	if len(page.Items) == 0 {
		if s.Offset < s.Total {
			return fmt.Errorf("腾讯云账单分页提前结束，未发布部分账单")
		}
		s.Month++
		s.Offset, s.Total, s.LastOffset = 0, 0, 0
		return nil
	}
	if len(s.Seen)+len(page.Items) > 500000 {
		return fmt.Errorf("腾讯云账单超过单窗口 50 万行保护上限，未发布账单")
	}
	for _, item := range page.Items {
		if item.ID == "" {
			return fmt.Errorf("腾讯云账单行缺少记录 ID，未发布账单")
		}
		id := sha256.Sum256([]byte(item.ID))
		if s.Seen[id] {
			return fmt.Errorf("腾讯云账单行重复（含跨月重复），稍后重试")
		}
		s.Seen[id] = true
		if s.End > 0 {
			if err := s.add(item); err != nil {
				return err
			}
		}
	}
	s.LastOffset, s.Last = s.Offset, tencentPageHash(page.Items)
	if s.Offset == 0 {
		s.First = s.Last
	}
	s.Offset += len(page.Items)
	return nil
}

func (s *tencentScan) add(item tencentBillItem) error {
	if item.BusinessCode != tencentTokenHubProduct {
		return fmt.Errorf("腾讯云账单含其他产品，未发布账单")
	}
	hour, minute, err := tencentBillBucket(item)
	if err != nil {
		return err
	}
	if hour < s.From || hour >= s.End {
		return nil
	}
	if s.Sums[hour] == nil {
		s.Sums[hour] = &tencentHourSum{Minute: minute}
	} else if s.Sums[hour].Minute != minute {
		return fmt.Errorf("腾讯云账单小时与分钟明细重叠（%s 北京时间），未发布账单", time.Unix(hour, 0).In(cstLocation).Format("2006-01-02 15:04"))
	}
	return s.Sums[hour].add(item)
}

func (m *Monitor) loadTencentScan(ctx context.Context, key *TencentBillCheckpoint, from, end, now int64) (*tencentScan, error) {
	if m != nil {
		var saved TencentBillCheckpoint
		if err := m.storeDB.WithContext(ctx).Where("domain = ? AND lane = ?", key.Domain, key.Lane).Limit(1).Find(&saved).Error; err != nil {
			return nil, err
		}
		if len(saved.Payload) > 0 {
			key.Payload = saved.Payload
		}
		if len(saved.Payload) > 0 && saved.UserID == key.UserID && saved.StartedAt > now-86400 && saved.StartedAt <= now {
			var s tencentScan
			if gob.NewDecoder(bytes.NewReader(saved.Payload)).Decode(&s) == nil && s.From == from && s.End > from && s.End <= end && s.End%3600 == 0 && s.Month >= 0 && s.Month < len(s.Months) && s.Offset >= 0 && s.Offset <= len(s.Seen) && s.Seen != nil && s.Sums != nil && slices.Equal(s.Months, tencentBillMonths(from, s.End, now)) {
				key.StartedAt = saved.StartedAt
				return &s, nil
			}
		}
	}
	return newTencentScan(tencentBillMonths(from, end, now), from, end), nil
}

func (m *Monitor) saveTencentScan(ctx context.Context, key *TencentBillCheckpoint, s *tencentScan) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(s); err != nil {
		return err
	}
	key.Payload = buf.Bytes()
	local, cancel := upstreamUsageLocalCommitContext(ctx)
	defer cancel()
	return m.queuedWriteStore().WithContext(local).Clauses(clause.OnConflict{UpdateAll: true}).Create(key).Error
}

func (m *Monitor) scanTencentBill(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tencentCredential, from, end, now int64, tail bool, pacer *upstreamUsageRequestPacer) (*tencentScan, error) {
	key := &TencentBillCheckpoint{Domain: row.Domain, Lane: "history", UserID: row.UserID, StartedAt: now}
	if tail {
		key.Lane = "tail"
	}
	s, err := m.loadTencentScan(ctx, key, from, end, now)
	if err != nil {
		return nil, err
	}
	forget := func() error {
		if m == nil || len(key.Payload) == 0 {
			return nil
		}
		return m.queuedWriteStore().WithContext(ctx).Where("domain = ? AND lane = ?", key.Domain, key.Lane).Delete(&TencentBillCheckpoint{}).Error
	}
	probes := []int{}
	if s.Offset > 0 {
		probes = append(probes, 0)
		if s.LastOffset != 0 {
			probes = append(probes, s.LastOffset)
		}
	}
	advanced := 0
	for s.Month < len(s.Months) {
		offset := s.Offset
		if len(probes) > 0 {
			offset = probes[0]
		}
		page, err := fetchTencentBillPage(ctx, client, cred, s.Months[s.Month], tencentTokenHubProduct, offset, pacer)
		if err != nil {
			if m != nil && advanced > 0 && !errors.Is(err, context.Canceled) {
				if e := m.saveTencentScan(ctx, key, s); e != nil {
					return nil, e
				}
				// Running out of time between pages is a saved pause, not a
				// failure to get a request slot.
				if upstreamUsageRunBudgetWasExhausted(err) || isUpstreamLocalQueueTimeout(err) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
					return nil, errTencentBillPending
				}
			}
			return nil, err
		}
		if len(probes) > 0 {
			expected := s.First
			if offset != 0 {
				expected = s.Last
			}
			if tencentPageHash(page.Items) != expected {
				if err := forget(); err != nil {
					return nil, err
				}
				return nil, fmt.Errorf("腾讯云账单分页边界变化，已撤销旧进度，下轮重新读取")
			}
			s.Total = max(s.Total, *page.Total)
			probes = probes[1:]
			continue
		}
		if err := s.accept(page); err != nil {
			return nil, errors.Join(err, forget())
		}
		advanced++
		if m != nil && advanced == tencentBillMaxPages && s.Month < len(s.Months) {
			if err := m.saveTencentScan(ctx, key, s); err != nil {
				return nil, err
			}
			return nil, errTencentBillPending
		}
	}
	return s, forget()
}
