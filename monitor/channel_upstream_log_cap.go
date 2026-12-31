package monitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"gorm.io/gorm"
)

// newAPILogTotalCap is NewAPI's logSearchCountLimit: /api/log/self counts at
// most this many rows, so a reported total of 10000 means "10000 or more".
// Paging by it drops the oldest rows of a busier window while every page and
// count check still agrees.
const newAPILogTotalCap = 10000

// newAPILogStatCheckRows is the paid-request count from which a reviewed hour
// is also compared with the source's own sum. It sits below the cap because
// the count leaves out zero-quota rows.
const newAPILogStatCheckRows = newAPILogTotalCap * 9 / 10

func newAPIUsageWindowTooDense(err error) bool {
	var dense *upstreamUsageWindowTooDense
	return errors.As(err, &dense)
}

func validateNewAPILogFirstPage(total int64, items int) error {
	if total >= newAPILogTotalCap {
		return &upstreamUsageWindowTooDense{total: total}
	}
	if want := int(min(total, upstreamUsagePageSize)); items != want {
		return fmt.Errorf("NewAPI 使用日志首页数量异常（got=%d want=%d）", items, want)
	}
	return nil
}

// usableNewAPIUsageCheckpoint rejects foreign, corrupt and capped cursors. A
// capped one was written by a version that took the cap for the real total.
func usableNewAPIUsageCheckpoint(cp NewAPIUsageBackfillCheckpoint, from, to int64) bool {
	return cp.WindowFrom == from && cp.WindowTo == to && cp.NextPage >= 2 &&
		cp.Total >= 0 && cp.Total < newAPILogTotalCap &&
		cp.SourceRows >= 0 && cp.SourceRows <= cp.Total && len(cp.FirstPageFingerprint) == 64
}

// splitDenseNewAPIUsageBackfillSegment goes down to single seconds: unlike a
// timeout, a row cap is always solved by a shorter window.
func (m *Monitor) splitDenseNewAPIUsageBackfillSegment(ctx context.Context, segment NewAPIUsageBackfillSegment) error {
	seconds := segment.SegmentTo - segment.SegmentFrom
	if seconds <= 1 {
		return fmt.Errorf("单秒上游使用日志达到 %d 条上限，无法完整读取", newAPILogTotalCap)
	}
	return m.splitNewAPIUsageBackfillSegmentInto(ctx, segment, max(1, nextNewAPIBackfillSegmentSize(seconds)))
}

// readUsageReviewStep sums one short step. Unlike the in-memory split it
// returns a too-dense window to the caller, which persists shorter steps.
func (m *Monitor) readUsageReviewStep(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pacer *upstreamUsageRequestPacer) (UsageReviewSegment, error) {
	var sum UsageReviewSegment
	if cred.AccessToken == "" {
		return sum, &upstreamAuthError{err: fmt.Errorf("NewAPI 访问令牌为空，请重新连接")}
	}
	client := m.channelUpstreamUsageHTTPClient()
	items, err := fetchNewAPIUsageItems(ctx, client, row, cred, from, to, pacer)
	if child := newAPIUsageChildWindow(to - from); err != nil && child > 0 && ctx.Err() == nil && isNewAPIBackfillTimeout(err) {
		markNewAPISlowLogDomain(row.Domain)
		items, err = fetchNewAPIUsageItemsInChildren(ctx, client, row, cred, from, to, child, pacer)
	}
	if err != nil {
		return sum, err
	}
	for _, item := range items {
		if item.CreatedAt < from || item.CreatedAt >= to || item.Quota <= 0 {
			continue
		}
		sum.Requests++
		sum.Tokens += item.PromptTokens + item.CompletionTokens
		sum.Quota += item.Quota
	}
	return sum, nil
}

type newAPIQuotaMismatch struct {
	from      int64
	got, want float64
}

func (e *newAPIQuotaMismatch) Error() string {
	return fmt.Sprintf("%s 小时逐条合计与上游统计不一致（逐条 %.0f，统计 %.0f），未发布，将重新读取",
		time.Unix(e.from, 0).In(cstLocation).Format("2006-01-02 15:00"), e.got, e.want)
}

// verifyNewAPIHourQuota compares the entries read for [from,to) with the
// source's own sum. Every short window was already read in full, so a source
// without a usable stat endpoint, or too slow to sum a whole hour, does not
// block publication. A different sum does, and a passing failure is retried.
func (m *Monitor) verifyNewAPIHourQuota(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, quota float64, pacer *upstreamUsageRequestPacer) error {
	if usesAipipeUsageUSD(row, 2) {
		return nil // entries are normalized to USD, the stat endpoint is not
	}
	if err := pacer.beforeRequest(ctx); err != nil {
		return err
	}
	query := url.Values{}
	query.Set("type", "2")
	query.Set("start_timestamp", strconv.FormatInt(from, 10))
	query.Set("end_timestamp", strconv.FormatInt(to-1, 10)) // inclusive upstream filter
	headers := map[string]string{"Authorization": "Bearer " + cred.AccessToken, "New-Api-User": strconv.FormatInt(row.UserID, 10)}
	want, err := fetchNewAPIQuotaStat(ctx, m.channelUpstreamUsageHTTPClient(), upstreamEndpoint(row.BaseURL, "/api/log/self/stat")+"?"+query.Encode(), headers)
	if err != nil {
		if ctx.Err() != nil || upstreamRetryAt(err) > 0 || isUpstreamLocalQueueTimeout(err) || newAPIStatRetryable(err) {
			return err
		}
		slog.Warn("上游统计接口不可用，按逐条合计发布", "domain", row.Domain, "hour", from, "err", err)
		return nil
	}
	if math.Abs(want-quota) >= 0.5 {
		return &newAPIQuotaMismatch{from: from, got: quota, want: want}
	}
	return nil
}

func newAPIStatRetryable(err error) bool {
	var status *upstreamHTTPError
	if errors.As(err, &status) {
		return status.Status == http.StatusUnauthorized || status.Status == http.StatusTooManyRequests ||
			status.Status >= 500 && !isNewAPIBackfillTimeout(err)
	}
	var network *url.Error
	return errors.As(err, &network) && !isNewAPIBackfillTimeout(err)
}

func fetchNewAPIQuotaStat(ctx context.Context, client *http.Client, endpoint string, headers map[string]string) (float64, error) {
	body, err := doUpstreamJSON(ctx, client, http.MethodGet, endpoint, headers, nil)
	if err != nil {
		return 0, err
	}
	var data map[string]any
	if err := decodeNewAPIData(body, &data); err != nil {
		return 0, err
	}
	quota, ok := data["quota"].(float64)
	if !ok || quota < 0 {
		return 0, fmt.Errorf("NewAPI 统计缺少有效 quota")
	}
	return quota, nil
}

// verifyReviewedHourQuota checks a busy hour read in steps; on a mismatch the
// private progress restarts so the next round reads the whole hour again.
func (m *Monitor) verifyReviewedHourQuota(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, s *UsageReviewSegment, pacer *upstreamUsageRequestPacer) error {
	if s.Requests < newAPILogStatCheckRows {
		return nil
	}
	err := m.verifyNewAPIHourQuota(ctx, row, cred, s.HourFrom, s.HourFrom+3600, s.Quota, pacer)
	var mismatch *newAPIQuotaMismatch
	if !errors.As(err, &mismatch) {
		return err
	}
	*s = UsageReviewSegment{Domain: s.Domain, HourFrom: s.HourFrom, Next: s.HourFrom}
	return errors.Join(err, m.queuedWriteStore().WithContext(ctx).Save(s).Error)
}

// verifyNewAPIBackfillHourQuota is the history counterpart: a mismatch drops
// the hour's plan and cursor, so the next attempt starts over.
func (m *Monitor) verifyNewAPIBackfillHourQuota(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, quota float64, pacer *upstreamUsageRequestPacer) error {
	err := m.verifyNewAPIHourQuota(ctx, row, cred, from, to, quota, pacer)
	var mismatch *newAPIQuotaMismatch
	if !errors.As(err, &mismatch) {
		return err
	}
	return errors.Join(err, m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("domain = ?", row.Domain).Delete(&NewAPIUsageBackfillCheckpoint{}).Error; err != nil {
			return err
		}
		return tx.Where("domain = ? AND hour_from = ?", row.Domain, from).Delete(&NewAPIUsageBackfillSegment{}).Error
	}))
}
