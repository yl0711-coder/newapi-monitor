package monitor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// UsageReviewSegment is a private prefix of a closed hour, including
// forward hours which were both too slow and too dense for one round.
// Neither the live watermark nor the historical paging cursor belongs here.
type UsageReviewSegment struct {
	Domain           string `gorm:"primaryKey"`
	HourFrom         int64  `gorm:"primaryKey;autoIncrement:false"`
	Next             int64
	Requests, Tokens int64
	Quota            float64
}

func clearUsageResumeTx(tx *gorm.DB, domain string) error {
	if err := tx.Where("domain = ?", domain).Delete(&UsageReviewSegment{}).Error; err != nil {
		return err
	}
	return tx.Where("domain = ?", domain).Delete(&TencentBillCheckpoint{}).Error
}

func (m *Monitor) resumeUsageReview(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, s *UsageReviewSegment, now int64, pacer *upstreamUsageRequestPacer) error {
	const maxStep = int64(newAPIBackfillAdaptiveSegment / time.Second)
	end := s.HourFrom + 3600
	if s.HourFrom%3600 != 0 || s.Next < s.HourFrom || s.Next > end {
		return fmt.Errorf("上游复核断点无效")
	}
	for step := maxStep; s.Next < end; {
		to := min(end, s.Next+step)
		part, err := m.readUsageReviewStep(ctx, row, cred, s.Next, to, pacer)
		if newAPIUsageWindowTooDense(err) && to-s.Next > 1 {
			// Save shorter steps, so a very dense span still advances each round.
			step = (to - s.Next) / 2
			continue
		}
		if err != nil {
			return err
		}
		next := *s
		next.Next = to
		next.Requests += part.Requests
		next.Tokens += part.Tokens
		next.Quota += part.Quota
		if err := m.queuedWriteStore().WithContext(ctx).Save(&next).Error; err != nil {
			return err
		}
		*s = next
		step = min(maxStep, step*2)
	}
	if err := m.verifyReviewedHourQuota(ctx, row, cred, s, pacer); err != nil {
		return err
	}
	unit := row.BalanceUnit
	if unit <= 0 {
		unit = defaultNewAPIQuotaPerUSD
	}
	h := ChannelUpstreamUsageHour{Domain: row.Domain, HourTs: s.HourFrom, BucketSeconds: 3600, Provider: row.Provider, Requests: s.Requests, Quota: s.Quota, Tokens: s.Tokens, UnitPerUSD: unit, CostUSD: s.Quota / unit}
	return m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := persistUpstreamUsageWindowTx(tx, row.Domain, s.HourFrom, end, []ChannelUpstreamUsageHour{h}, now); err != nil {
			return err
		}
		if err := tx.Where("domain = ? AND window_from = ? AND window_to = ?", row.Domain, s.HourFrom, end).Delete(&NewAPIUsageTailCheckpoint{}).Error; err != nil {
			return err
		}
		return tx.Delete(s).Error
	})
}

func (m *Monitor) deferUsageReview(ctx context.Context, domain string, from, to int64, reason error) (string, error) {
	// Authentication, rate limits, integrity failures and cancellations must
	// still follow their original handling. Only timeout / budget is deferred.
	var httpErr *upstreamHTTPError
	if errors.As(reason, &httpErr) && httpErr.Status != 408 && httpErr.Status != 504 && httpErr.Status != 524 {
		return "", reason
	}
	if errors.Is(reason, context.Canceled) || upstreamProvenAuthenticationFailure(reason) || upstreamRetryAt(reason) > 0 || (!isNewAPIBackfillTimeout(reason) && !upstreamUsageRunBudgetWasExhausted(reason) && !isUpstreamLocalQueueTimeout(reason)) {
		return "", reason
	}
	local, cancel := upstreamUsageLocalCommitContext(ctx)
	defer cancel()
	var queued []UsageReviewSegment
	for h := from; h < to; h += 3600 {
		queued = append(queued, UsageReviewSegment{Domain: domain, HourFrom: h, Next: h})
	}
	if len(queued) > 0 {
		if err := m.queuedWriteStore().WithContext(local).Clauses(clause.OnConflict{DoNothing: true}).Create(&queued).Error; err != nil {
			return "", err
		}
	}
	var first UsageReviewSegment
	if err := m.storeDB.WithContext(local).Where("domain = ?", domain).Order("hour_from ASC").First(&first).Error; err != nil {
		return "", err
	}
	label := "本轮预算用完"
	if isNewAPIBackfillTimeout(reason) {
		label = "查询超时"
	}
	return fmt.Sprintf("%s，%s 已复核 %d/12 段，将自动续查", label, time.Unix(first.HourFrom, 0).In(cstLocation).Format("01-02 15:04"), (first.Next-first.HourFrom)/300), nil
}

func (m *Monitor) reviewNewAPIOverlap(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, from, to, now int64, pacer *upstreamUsageRequestPacer) (string, error) {
	var pending []UsageReviewSegment
	local, cancel := upstreamUsageLocalCommitContext(ctx)
	err := m.storeDB.WithContext(local).Where("domain = ? AND hour_from < ?", row.Domain, to).Order("hour_from ASC").Find(&pending).Error
	cancel()
	if err != nil {
		return "", err
	}
	// Oldest first, even if the original overlap has moved past midnight.
	done := make(map[int64]bool)
	for i := range pending {
		s := &pending[i]
		if err := m.resumeUsageReview(ctx, row, cred, s, now, pacer); err != nil {
			return m.deferUsageReview(ctx, row.Domain, max(from, s.HourFrom), to, err)
		}
		done[s.HourFrom] = true
	}
	for cursor := from; cursor < to; cursor += 3600 {
		if done[cursor] {
			continue
		}
		end := min(to, cursor+3600)
		window, err := m.syncNewAPIUsage(ctx, row, cred, cursor, end, pacer)
		if err != nil {
			return m.deferUsageReview(ctx, row.Domain, cursor, to, err)
		}
		if err := m.persistUpstreamUsageWindow(ctx, row.Domain, cursor, end, window.Hours, now); err != nil {
			return "", err
		}
	}
	return "", nil
}

// A regular whole-hour page attempt remains the default. Only a closed hour
// that exhausted both the page and split strategies, or reached the source's
// row cap, creates this marker. published means that this round already
// published an earlier hour, so running out of budget here is still progress.
func (m *Monitor) resumeSlowForwardHour(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, hour, now int64, published bool, pacer *upstreamUsageRequestPacer) (bool, bool, error) {
	var part UsageReviewSegment
	if err := m.storeDB.WithContext(ctx).Where("domain = ? AND hour_from = ?", row.Domain, hour).Limit(1).Find(&part).Error; err != nil {
		return false, false, err
	}
	if part.Domain == "" {
		return false, false, nil
	}
	start := part.Next
	err := m.resumeUsageReview(ctx, row, cred, &part, now, pacer)
	if err != nil && (published || part.Next > start) && (upstreamUsageRunBudgetWasExhausted(err) || errors.Is(err, context.DeadlineExceeded) || isUpstreamLocalQueueTimeout(err)) {
		return true, true, nil
	}
	return true, false, err
}

func (m *Monitor) planSlowForwardHour(ctx context.Context, domain string, hour int64) error {
	local, cancel := upstreamUsageLocalCommitContext(ctx)
	defer cancel()
	return m.queuedWriteStore().WithContext(local).Clauses(clause.OnConflict{DoNothing: true}).Create(&UsageReviewSegment{Domain: domain, HourFrom: hour, Next: hour}).Error
}
