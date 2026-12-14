package monitor

// An explicit, root-only re-read of missing hourly bills for NewAPI and Orion
// accounts. Two gaps are otherwise permanent: a NewAPI live watermark older
// than newAPITailStaleCatchUpSeconds resumes at today while history is already
// done, and an Orion closed day may lack hours that a past run never committed.
//
// The repair follows the Sub2API prefix repair's safety model: preview reads
// the upstream and returns a per-day digest; apply re-reads, re-derives the
// digest and only then commits. An Orion hour is read twice into staging, across
// several previews if it is busy, and apply re-derives the digest from that. It inserts hours that have no stored row and
// completes hours whose stored row covers only the first part of the hour (the
// sync stopped mid-hour); such a row is replaced only when the full hour is at
// least as large in every metric, and its old values are archived first. It
// never changes any other stored hour, never touches the live tail or
// history cursors and watermarks, and writes one immutable receipt per
// applied day. An empty or partial upstream answer is never treated as proof
// of zero spend.

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

const (
	upstreamGapRepairMaxDays = 45
	// One call (preview or apply) may spend at most this many upstream
	// requests in total; each read window keeps the normal per-run cap
	// (upstreamUsageMaxRequestsPerRun). Days beyond the budget are reported as
	// not read, never as zero.
	upstreamGapRepairMaxRequestsPerCall = 300
	// Below the HTTP server's two-minute write timeout: a longer call would
	// finish its work but lose its answer.
	upstreamGapRepairCallTimeout = 100 * time.Second
	// The identity anchor is a stored non-zero hour that closed long enough ago
	// for the tail overlap to have re-read it; it must match the upstream now.
	upstreamGapRepairAnchorMinAge = int64(6 * 3600)
	upstreamGapRepairAnchorSearch = int64(30 * 86400)
	// Receipts share channel_upstream_historical_repairs with the Sub2API
	// prefix repair. The adapter prefix marks the "missing hours only"
	// semantics; the provider column tells the two apart as well.
	upstreamGapRepairReceiptPrefix = "missing_hours:"
	// Archive reason of a partial hour replaced by the complete one.
	upstreamArchiveReasonPartialHour = "partial_hour_completed"
	// Orion hours are staged page by page, one lane per hour, so a busy hour
	// continues in the next call. Older staging is read again from scratch.
	orionGapLanePrefix        = "gap"
	orionGapStagingMaxSeconds = int64(86400)
)

const (
	upstreamGapDayComplete   = "complete"   // no missing hour, nothing to do
	upstreamGapDayReady      = "ready"      // complete upstream read, may be applied
	upstreamGapDayApplied    = "applied"    // inserted with a receipt
	upstreamGapDayIncomplete = "incomplete" // cap hit or partial answer: nothing written
	upstreamGapDayEmpty      = "empty"      // upstream returned no spend for the gap
	upstreamGapDayNotRead    = "not_read"   // call budget/deadline or an earlier error
	upstreamGapDayRejected   = "rejected"   // local evidence forbids the repair
)

var (
	errUpstreamGapRepairRefused = errors.New("该上游账户当前不允许缺失小时补采")
	errUpstreamGapRepairPartial = errors.New("上游返回的小时账单不完整，未写入")
	errUpstreamGapRepairPaused  = errors.New("本次调用的上游请求预算或时间已用完，读取进度已保存，再次预览会接着读")
	// The same pace as a normal sync run; a variable only so tests can run
	// dense fixtures without real waiting.
	upstreamGapRepairRequestInterval = upstreamUsageRequestInterval
)

type upstreamGapRepairApproval struct {
	Day            string `json:"day"`
	ExpectedDigest string `json:"expected_digest"`
}

type upstreamGapRepairInput struct {
	Domain string                      `json:"domain"`
	From   string                      `json:"from"`
	To     string                      `json:"to"`
	Days   []upstreamGapRepairApproval `json:"days"`
}

type upstreamGapRepairDayView struct {
	Day              string  `json:"day"`
	Status           string  `json:"status"`
	Reason           string  `json:"reason,omitempty"`
	ExistingHours    int     `json:"existing_hours"`
	MissingHours     []int   `json:"missing_hours"`
	PartialHours     []int   `json:"partial_hours,omitempty"`
	FetchedHours     int     `json:"fetched_hours"`
	NonzeroHours     int     `json:"nonzero_hours"`
	Requests         int64   `json:"requests"`
	Tokens           int64   `json:"tokens"`
	Quota            float64 `json:"quota"`
	CostUSD          float64 `json:"cost_usd"`
	UnitUnknownHours int     `json:"unit_unknown_hours"`
	Digest           string  `json:"digest,omitempty"`
	// Resumable: progress is saved; the same preview continues the read.
	Resumable bool `json:"resumable,omitempty"`

	dayTs    int64
	existing []int64
	partial  []ChannelUpstreamUsageHour
	hours    []ChannelUpstreamUsageHour
}

type upstreamGapRepairView struct {
	Domain           string                     `json:"domain"`
	Provider         string                     `json:"provider"`
	Adapter          string                     `json:"adapter"`
	AnchorHourTs     int64                      `json:"anchor_hour_ts"`
	AnchorMatched    bool                       `json:"anchor_matched"`
	UpstreamRequests int                        `json:"upstream_requests"`
	Incomplete       bool                       `json:"incomplete"`
	Days             []upstreamGapRepairDayView `json:"days"`
}

type upstreamGapRepairRun struct {
	m            *Monitor
	row          ChannelUpstreamAccount
	epoch        string
	adapter      string
	sourceKind   string
	secrets      []string
	fetch        func(context.Context, int64, int64, *upstreamUsageRequestPacer) (upstreamUsageResult, error)
	orion        *orionCredential // set for Orion: hours are read through staging
	budget       *upstreamUsageRequestPacer
	anchorDigest string
	stopReason   string
}

// parseUpstreamGapRepairDays returns sorted closed CST days and, for apply,
// the approved digest per day.
func parseUpstreamGapRepairDays(input upstreamGapRepairInput, apply bool, now time.Time) ([]string, map[string]string, error) {
	if !apply {
		fromTs, _, err := parseClosedHistoricalDay(strings.TrimSpace(input.From), now)
		if err != nil {
			return nil, nil, err
		}
		toTs, _, err := parseClosedHistoricalDay(strings.TrimSpace(input.To), now)
		if err != nil {
			return nil, nil, err
		}
		if toTs < fromTs || (toTs-fromTs)/86400+1 > upstreamGapRepairMaxDays {
			return nil, nil, fmt.Errorf("日期范围无效，单次最多 %d 个自然日", upstreamGapRepairMaxDays)
		}
		var days []string
		for ts := fromTs; ts <= toTs; ts += 86400 {
			days = append(days, time.Unix(ts, 0).In(cstLocation).Format("2006-01-02"))
		}
		return days, nil, nil
	}
	if len(input.Days) == 0 || len(input.Days) > upstreamGapRepairMaxDays {
		return nil, nil, fmt.Errorf("提交补采需列出 1-%d 个已预览的自然日及其摘要", upstreamGapRepairMaxDays)
	}
	approvals := make(map[string]string, len(input.Days))
	for _, item := range input.Days {
		day := strings.TrimSpace(item.Day)
		if _, _, err := parseClosedHistoricalDay(day, now); err != nil {
			return nil, nil, err
		}
		if _, dup := approvals[day]; dup || len(strings.TrimSpace(item.ExpectedDigest)) != 64 {
			return nil, nil, fmt.Errorf("提交补采的日期重复或缺少本次预览摘要: %s", day)
		}
		approvals[day] = strings.TrimSpace(item.ExpectedDigest)
	}
	days := make([]string, 0, len(approvals))
	for day := range approvals {
		days = append(days, day)
	}
	slices.Sort(days)
	return days, approvals, nil
}

// runUpstreamGapRepair previews (approvals == nil) or applies the given days.
// The account gate is taken without waiting: a sync already running for this
// account makes the repair fail as busy, and while the repair holds the gate
// the background sync of this account yields.
func (m *Monitor) runUpstreamGapRepair(ctx context.Context, domain string, days []string, approvals map[string]string, actor string) (upstreamGapRepairView, error) {
	domain = strings.ToLower(strings.TrimSpace(domain))
	if domain == "" || len(days) == 0 {
		return upstreamGapRepairView{}, fmt.Errorf("请选择已配置的上游主域名和日期")
	}
	if approvals != nil && strings.TrimSpace(actor) == "" {
		return upstreamGapRepairView{}, fmt.Errorf("提交补采缺少可审计的管理员身份")
	}
	release, ok := m.upstreamAccountGate(domain).tryAcquireNow()
	if !ok {
		return upstreamGapRepairView{}, errUpstreamAccountBusy
	}
	defer release()
	run, err := m.prepareUpstreamGapRepair(ctx, domain)
	if err != nil {
		return upstreamGapRepairView{}, err
	}
	view := upstreamGapRepairView{Domain: domain, Provider: run.row.Provider, Adapter: run.adapter}
	firstTs, _, _ := parseClosedHistoricalDay(days[0], time.Now())
	lastTs, _, _ := parseClosedHistoricalDay(days[len(days)-1], time.Now())
	anchorHour, err := run.verifyAnchor(ctx, firstTs, lastTs+86400)
	view.UpstreamRequests = run.budget.calls
	if err != nil {
		return view, err
	}
	view.AnchorHourTs, view.AnchorMatched = anchorHour, true
	for _, day := range days {
		dayView := run.inspectDay(ctx, day)
		if expected, approved := approvals[day]; approved {
			run.applyDay(ctx, &dayView, expected, actor)
		}
		if dayView.Status == upstreamGapDayIncomplete || dayView.Status == upstreamGapDayNotRead {
			view.Incomplete = true
		}
		view.Days = append(view.Days, dayView)
	}
	view.UpstreamRequests = run.budget.calls
	return view, nil
}

func (m *Monitor) prepareUpstreamGapRepair(ctx context.Context, domain string) (*upstreamGapRepairRun, error) {
	var row ChannelUpstreamAccount
	if err := m.storeDB.WithContext(ctx).First(&row, "domain = ?", domain).Error; err != nil {
		return nil, err
	}
	now := time.Now().Unix()
	if (row.Provider != upstreamProviderNewAPI && row.Provider != upstreamProviderOrion) || !row.Enabled || !row.UsageSyncEnabled {
		return nil, fmt.Errorf("%w：仅支持已启用使用日志同步的 NewAPI / Orion 账户", errUpstreamGapRepairRefused)
	}
	if row.UsageStatus == upstreamStatusReconnect || (row.UsageStatus == upstreamStatusError && row.UsageNextSyncAt > now) ||
		(row.UsageBackfillConsecutiveFails > 0 && row.UsageBackfillNextSyncAt > now) {
		return nil, fmt.Errorf("%w：账户需重新连接或仍处于同步退避期，不能绕过限频", errUpstreamGapRepairRefused)
	}
	// The same source selection the sync applies before planning; the copy is
	// never persisted, so the live adapter/tail mode are untouched.
	selectNewAPIUsageAdapter(m.cfg, &row)
	credential, err := m.credentialForAccount(row)
	if err != nil {
		return nil, fmt.Errorf("%w：凭据不可用", errUpstreamGapRepairRefused)
	}
	run := &upstreamGapRepairRun{
		m: m, row: row, epoch: newAPIUpstreamAccountEpoch(row), secrets: upstreamCredentialSecrets(credential),
		budget: newUpstreamUsageRequestPacer(upstreamGapRepairMaxRequestsPerCall, upstreamGapRepairRequestInterval),
	}
	switch cred := credential.(type) {
	case newAPICredential:
		run.adapter, run.sourceKind = upstreamUsageAdapterNewAPILog, ""
		if newAPIUsesQuotaData(row) {
			run.adapter, run.sourceKind = upstreamUsageAdapterNewAPIQuotaData, upstreamUsageAdapterNewAPIQuotaData
		}
		run.fetch = func(callCtx context.Context, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
			return m.syncNewAPIUsage(callCtx, row, cred, from, to, pacer)
		}
	case orionCredential:
		run.adapter, run.sourceKind, run.orion = upstreamUsageAdapterOrion, upstreamUsageAdapterOrion, &cred
		if err := m.discardStaleOrionGapStaging(ctx, row.Domain, now); err != nil {
			return nil, err
		}
		run.fetch = func(callCtx context.Context, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
			return fetchOrionUsageWindow(callCtx, m.channelUpstreamUsageHTTPClient(), row, cred, from, to, pacer)
		}
	default:
		return nil, fmt.Errorf("%w：凭据与供应商不匹配", errUpstreamGapRepairRefused)
	}
	return run, nil
}

// readWindow reads [from,to) with the normal per-run cap, drawn from the
// call budget, and checks that every hour of the window came back closed,
// hourly and attributed to this account exactly as the tail would store it.
func (r *upstreamGapRepairRun) readWindow(ctx context.Context, from, to int64) ([]ChannelUpstreamUsageHour, error) {
	remaining := r.budget.maxRequests - r.budget.calls
	if remaining <= 0 {
		return nil, &upstreamUsageRunBudgetExhausted{max: r.budget.maxRequests}
	}
	chunk := newUpstreamUsageRequestPacer(min(upstreamUsageMaxRequestsPerRun, remaining), r.budget.interval)
	chunk.next = r.budget.next
	result, err := r.fetch(ctx, from, to, chunk)
	r.budget.calls += chunk.calls
	r.budget.next = chunk.next
	if err != nil {
		return nil, err
	}
	return r.checkWindow(result, from, to)
}

func (r *upstreamGapRepairRun) checkWindow(result upstreamUsageResult, from, to int64) ([]ChannelUpstreamUsageHour, error) {
	if result.Adapter != r.adapter || result.DataUntil != to || int64(len(result.Hours)) != (to-from)/3600 {
		return nil, errUpstreamGapRepairPartial
	}
	for i, hour := range result.Hours {
		if hour.Domain != r.row.Domain || hour.Provider != r.row.Provider || hour.SourceKind != r.sourceKind || hour.Provisional ||
			hour.HourTs != from+int64(i)*3600 || hour.BucketSeconds != 3600 || hour.Requests < 0 || hour.Tokens < 0 ||
			hour.Quota < 0 || math.IsNaN(hour.Quota) || math.IsInf(hour.Quota, 0) || math.IsNaN(hour.CostUSD) || math.IsInf(hour.CostUSD, 0) {
			return nil, errUpstreamGapRepairPartial
		}
		result.Hours[i].FetchedAt = 0
	}
	return result.Hours, nil
}

func orionGapLane(hour int64) string { return orionGapLanePrefix + strconv.FormatInt(hour, 10) }

// readStagedOrionHour reads one hour through the same resumable, twice-read
// staging the normal Orion sync uses. An hour may need more requests than one
// call allows; its pages stay staged and the next call continues. A finished
// hour is answered from staging, so apply sees exactly what preview saw.
func (r *upstreamGapRepairRun) readStagedOrionHour(ctx context.Context, hour int64) ([]ChannelUpstreamUsageHour, error) {
	for {
		result, yielded, err := r.m.syncOrionUsageCheckpoint(ctx, r.row, *r.orion, orionGapLane(hour), hour, hour+3600, r.budget)
		switch {
		case err != nil && ctx.Err() == nil:
			return nil, err
		case err == nil && !yielded:
			return r.checkWindow(result, hour, hour+3600)
		case ctx.Err() != nil || r.budget.calls >= r.budget.maxRequests:
			return nil, errUpstreamGapRepairPaused
		}
	}
}

// discardStaleOrionGapStaging drops staging left by an abandoned repair.
func (m *Monitor) discardStaleOrionGapStaging(ctx context.Context, domain string, now int64) error {
	var stale []OrionUsageCheckpoint
	if err := m.storeDB.WithContext(ctx).Where("domain = ? AND lane LIKE ? AND updated_at < ?", domain, orionGapLanePrefix+"%", now-orionGapStagingMaxSeconds).Find(&stale).Error; err != nil {
		return err
	}
	for _, cp := range stale {
		if err := m.resetOrionCheckpoint(ctx, cp); err != nil {
			return err
		}
	}
	return nil
}

func clearOrionGapStagingTx(tx *gorm.DB, domain string, hours []ChannelUpstreamUsageHour) error {
	lanes := make([]string, 0, len(hours))
	for _, hour := range hours {
		lanes = append(lanes, orionGapLane(hour.HourTs))
	}
	if err := tx.Where("domain = ? AND lane IN ?", domain, lanes).Delete(&OrionUsagePage{}).Error; err != nil {
		return err
	}
	return tx.Where("domain = ? AND lane IN ?", domain, lanes).Delete(&OrionUsageCheckpoint{}).Error
}

func upstreamGapRepairCapHit(err error) bool {
	var budget *upstreamUsageRunBudgetExhausted
	var dense *upstreamUsageWindowTooDense
	return errors.As(err, &budget) || errors.As(err, &dense) || errors.Is(err, errUpstreamGapRepairPartial) ||
		strings.Contains(err.Error(), "超出单轮安全上限") || strings.Contains(err.Error(), "无法安全拆分")
}

// readSpan reads one contiguous run of missing hours. Orion is read one hour
// per window like its tail and history lanes. NewAPI first tries the whole run
// and falls back to single hours when the run exceeds one window's cap.
func (r *upstreamGapRepairRun) readSpan(ctx context.Context, from, to int64) ([]ChannelUpstreamUsageHour, error) {
	if r.row.Provider != upstreamProviderOrion {
		hours, err := r.readWindow(ctx, from, to)
		if err == nil || to-from == 3600 || !upstreamGapRepairCapHit(err) || r.budget.calls >= r.budget.maxRequests {
			return hours, err
		}
	}
	var out []ChannelUpstreamUsageHour
	for hour := from; hour < to; hour += 3600 {
		read := r.readStagedOrionHour
		if r.orion == nil {
			read = func(ctx context.Context, hour int64) ([]ChannelUpstreamUsageHour, error) {
				return r.readWindow(ctx, hour, hour+3600)
			}
		}
		hours, err := read(ctx, hour)
		if err != nil {
			return out, err
		}
		out = append(out, hours...)
	}
	return out, nil
}

func (r *upstreamGapRepairRun) verifyAnchor(ctx context.Context, from, to int64) (int64, error) {
	latest := time.Now().Unix() - upstreamGapRepairAnchorMinAge - 3600
	var anchors []ChannelUpstreamUsageHour
	if err := r.m.storeDB.WithContext(ctx).Raw(`SELECT * FROM channel_upstream_usage_hours
		WHERE domain = ? AND COALESCE(source_kind, '') = ? AND bucket_seconds = 3600 AND COALESCE(provisional, 0) = 0
		AND requests > 0 AND hour_ts >= ? AND hour_ts < ? AND hour_ts <= ?
		ORDER BY ABS(hour_ts - ?) ASC, hour_ts ASC LIMIT 1`,
		r.row.Domain, r.sourceKind, from-upstreamGapRepairAnchorSearch, to+upstreamGapRepairAnchorSearch, latest, from).Scan(&anchors).Error; err != nil {
		return 0, err
	}
	if len(anchors) == 0 {
		return 0, fmt.Errorf("%w：目标范围前后 30 天内没有可核对的已存非零小时，无法证明凭据属于同一上游账户", errUpstreamGapRepairRefused)
	}
	stored := anchors[0]
	remote, err := r.readWindow(ctx, stored.HourTs, stored.HourTs+3600)
	if err != nil {
		return 0, fmt.Errorf("核对已存小时账单失败: %s", sanitizeUpstreamErrorWithSecrets(err, r.secrets...))
	}
	got := remote[0]
	if got.Requests != stored.Requests || got.Tokens != stored.Tokens || math.Abs(got.Quota-stored.Quota) > 1e-6*math.Max(1, math.Abs(stored.Quota)) {
		return 0, fmt.Errorf("%w：已存小时账单与当前上游返回不一致（凭据可能属于其他账户，或上游已改写历史）", errUpstreamGapRepairRefused)
	}
	sum := sha256.Sum256(fmt.Appendf(nil, "%d:%d:%d:%v", stored.HourTs, stored.Requests, stored.Tokens, stored.Quota))
	r.anchorDigest = hex.EncodeToString(sum[:])
	return stored.HourTs, nil
}

// loadUpstreamGapRepairDay returns the stored full hours and the stored partial
// hours of one closed CST day, or a rejection reason when local evidence
// forbids an hourly gap fill.
func loadUpstreamGapRepairDay(ctx context.Context, db *gorm.DB, domain string, dayTs int64) ([]int64, []ChannelUpstreamUsageHour, string, error) {
	var stored, partial []ChannelUpstreamUsageHour
	if err := db.WithContext(ctx).Where("domain = ? AND hour_ts >= ? AND hour_ts < ?", domain, dayTs, dayTs+86400).
		Order("hour_ts ASC").Find(&stored).Error; err != nil {
		return nil, nil, "", err
	}
	existing := make([]int64, 0, len(stored))
	for _, hour := range stored {
		if hour.HourTs%3600 == 0 && hour.BucketSeconds > 0 && hour.BucketSeconds < 3600 {
			partial = append(partial, hour)
			continue
		}
		if hour.BucketSeconds != 3600 || hour.HourTs%3600 != 0 {
			return nil, nil, "该日已存账单不是整点小时粒度，不能按小时补缺", nil
		}
		existing = append(existing, hour.HourTs)
	}
	var archived, receipts int64
	if err := db.WithContext(ctx).Model(&ChannelUpstreamUsageArchive{}).Where("domain = ? AND hour_ts >= ? AND hour_ts < ? AND archive_reason <> ?", domain, dayTs, dayTs+86400, upstreamArchiveReasonPartialHour).Count(&archived).Error; err != nil {
		return nil, nil, "", err
	}
	if archived != 0 {
		return nil, nil, "该日存在旧账户归档账单，不能作为当前账户缺口补入", nil
	}
	if err := db.WithContext(ctx).Model(&ChannelUpstreamHistoricalRepair{}).Where("domain = ? AND day_ts = ?", domain, dayTs).Count(&receipts).Error; err != nil {
		return nil, nil, "", err
	}
	if receipts != 0 {
		return nil, nil, "该日已有补采回执，不重复补采", nil
	}
	return existing, partial, "", nil
}

func (r *upstreamGapRepairRun) inspectDay(ctx context.Context, day string) upstreamGapRepairDayView {
	dayTs, _, _ := parseClosedHistoricalDay(day, time.Now())
	view := upstreamGapRepairDayView{Day: day, dayTs: dayTs, MissingHours: []int{}}
	existing, partial, reject, err := loadUpstreamGapRepairDay(ctx, r.m.storeDB, r.row.Domain, dayTs)
	if err != nil || reject != "" {
		view.Status, view.Reason = upstreamGapDayRejected, reject
		if err != nil {
			view.Reason = "读取本地账单失败"
			if r.stopReason != "" { // the call ran out of time on an earlier day
				view.Status, view.Reason = upstreamGapDayNotRead, r.stopReason
			}
		}
		return view
	}
	view.existing, view.partial, view.ExistingHours = existing, partial, len(existing)
	for _, hour := range partial {
		if hour.Provider != r.row.Provider || hour.SourceKind != r.sourceKind {
			view.Status, view.Reason = upstreamGapDayRejected, "该日有不完整的小时来自其他账户或其他读取方式，不能补全"
			return view
		}
		view.PartialHours = append(view.PartialHours, int((hour.HourTs-dayTs)/3600))
	}
	var missing []int64
	for hour := dayTs; hour < dayTs+86400; hour += 3600 {
		if !slices.Contains(existing, hour) {
			missing = append(missing, hour)
			if h := int((hour - dayTs) / 3600); !slices.Contains(view.PartialHours, h) {
				view.MissingHours = append(view.MissingHours, h)
			}
		}
	}
	if len(missing) == 0 {
		view.Status = upstreamGapDayComplete
		return view
	}
	if r.stopReason != "" {
		view.Status, view.Reason = upstreamGapDayNotRead, r.stopReason
		return view
	}
	var hours []ChannelUpstreamUsageHour
	for start := 0; start < len(missing); {
		end := start + 1
		for end < len(missing) && missing[end] == missing[end-1]+3600 {
			end++
		}
		span, readErr := r.readSpan(ctx, missing[start], missing[end-1]+3600)
		if readErr != nil {
			view.FetchedHours = len(hours) + len(span)
			r.classifyReadError(&view, readErr)
			return view
		}
		hours = append(hours, span...)
		start = end
	}
	r.finalizeDay(&view, hours)
	return view
}

func (r *upstreamGapRepairRun) classifyReadError(view *upstreamGapRepairDayView, err error) {
	view.Status, view.Reason = upstreamGapDayIncomplete, sanitizeUpstreamErrorWithSecrets(err, r.secrets...)
	switch {
	case errors.Is(err, errUpstreamGapRepairPaused):
		r.stopReason = err.Error()
		view.Status, view.Reason, view.Resumable = upstreamGapDayNotRead, r.stopReason, true
	case r.budget.calls >= r.budget.maxRequests:
		r.stopReason = "本次调用的上游请求预算已用完，请缩小范围后重新预览"
		view.Reason = r.stopReason
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled):
		r.stopReason = "本次调用已超时，请缩小范围后重新预览"
		view.Status, view.Reason = upstreamGapDayNotRead, r.stopReason
	case upstreamGapRepairCapHit(err):
		view.Reason = "该日缺失小时超过单轮安全上限或上游返回不完整，未写入：" + view.Reason
	default:
		// Authentication, rate limit or transport failure: stop instead of
		// repeating the same failing request for every remaining day.
		r.stopReason = "前一日读取上游失败，已停止本次调用：" + view.Reason
	}
}

// upstreamGapRepairPlannedCost mirrors the unit choice persistUpstreamUsageWindowTx
// makes for an hour that has no stored row, using the same conversion helpers.
// It only feeds the preview; the written amount comes from that function.
func upstreamGapRepairPlannedCost(row ChannelUpstreamAccount, hour ChannelUpstreamUsageHour) (float64, bool) {
	unit := hour.UnitPerUSD
	if row.Provider == upstreamProviderNewAPI {
		var known bool
		if unit, known = upstreamEconomicUnitAt(row, hour.HourTs); !known {
			return 0, false
		}
	}
	if !validUpstreamEconomicUnit(unit) {
		return 0, false
	}
	return hour.Quota / unit, true
}

// upstreamGapRepairCoversPartial proves the complete hour still contains
// everything the partial row had already recorded.
func upstreamGapRepairCoversPartial(old ChannelUpstreamUsageHour, hours []ChannelUpstreamUsageHour) bool {
	for _, hour := range hours {
		if hour.HourTs == old.HourTs {
			return hour.Requests >= old.Requests && hour.Tokens >= old.Tokens && hour.Quota >= old.Quota-1e-6*math.Max(1, math.Abs(old.Quota))
		}
	}
	return false
}

// archivePartialHoursTx keeps the replaced values as immutable evidence.
func archivePartialHoursTx(tx *gorm.DB, epoch, batchID string, partial []ChannelUpstreamUsageHour, now int64) error {
	for _, old := range partial {
		archive := ChannelUpstreamUsageArchive{
			SourceKind: old.SourceKind, Provisional: old.Provisional, SourceCostUnits: old.SourceCostUnits, UnitPerUSD: old.UnitPerUSD,
			ArchiveBatchID: batchID, Domain: old.Domain, AccountEpoch: epoch, ArchivedAt: now, ArchiveReason: upstreamArchiveReasonPartialHour,
			HourTs: old.HourTs, BucketSeconds: old.BucketSeconds, Requests: old.Requests, Tokens: old.Tokens, Quota: old.Quota,
			CostUSD: old.CostUSD, FetchedAt: old.FetchedAt, Provider: old.Provider,
		}
		if err := tx.Create(&archive).Error; err != nil {
			return err
		}
	}
	return nil
}

func (r *upstreamGapRepairRun) finalizeDay(view *upstreamGapRepairDayView, hours []ChannelUpstreamUsageHour) {
	view.FetchedHours = len(hours)
	for _, hour := range hours {
		if err := addEconomicsInt64(&view.Requests, hour.Requests); err != nil {
			view.Status, view.Reason = upstreamGapDayIncomplete, "上游小时请求数溢出"
			return
		}
		if err := addEconomicsInt64(&view.Tokens, hour.Tokens); err != nil {
			view.Status, view.Reason = upstreamGapDayIncomplete, "上游小时 token 数溢出"
			return
		}
		view.Quota += hour.Quota
		if hour.Requests > 0 || hour.Tokens > 0 || hour.Quota > 0 {
			view.NonzeroHours++
		}
		if cost, known := upstreamGapRepairPlannedCost(r.row, hour); known {
			view.CostUSD += cost
		} else {
			view.UnitUnknownHours++
		}
	}
	if view.NonzeroHours == 0 {
		view.Status, view.Reason = upstreamGapDayEmpty, "上游对缺失小时返回零用量，不能据此补成零消费"
		return
	}
	for _, old := range view.partial {
		if !upstreamGapRepairCoversPartial(old, hours) {
			view.Status, view.Reason = upstreamGapDayRejected, "上游返回的完整小时少于已存的部分小时，不能覆盖，未写入"
			return
		}
	}
	canonical, err := json.Marshal(struct {
		Epoch, Domain, Day, Adapter, SourceKind, Anchor string
		Existing                                        []int64
		Partial                                         []ChannelUpstreamUsageHour
		Hours                                           []ChannelUpstreamUsageHour
	}{r.epoch, r.row.Domain, view.Day, r.adapter, r.sourceKind, r.anchorDigest, view.existing, view.partial, hours})
	if err != nil {
		view.Status, view.Reason = upstreamGapDayIncomplete, "无法生成预览摘要"
		return
	}
	sum := sha256.Sum256(canonical)
	view.Digest, view.hours, view.Status = hex.EncodeToString(sum[:]), hours, upstreamGapDayReady
}

func (r *upstreamGapRepairRun) applyDay(ctx context.Context, view *upstreamGapRepairDayView, expected, actor string) {
	if view.Status != upstreamGapDayReady {
		return
	}
	if subtle.ConstantTimeCompare([]byte(expected), []byte(view.Digest)) != 1 {
		view.Status, view.Reason = upstreamGapDayRejected, errUpstreamHistoricalDayConflict.Error()
		return
	}
	now := time.Now().Unix()
	err := r.m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return r.commitDayTx(ctx, tx, view, strings.TrimSpace(actor), now)
	})
	if err != nil {
		view.Status, view.Reason = upstreamGapDayRejected, "写入失败，未保存任何小时："+err.Error()
		if errors.Is(err, errUpstreamHistoricalDayConflict) {
			view.Reason = err.Error()
		}
		return
	}
	view.Status = upstreamGapDayApplied
	slog.Info("upstream usage gap repaired", "domain", r.row.Domain, "day", view.Day, "hours", len(view.hours), "actor", strings.TrimSpace(actor))
}

// commitDayTx re-proves, inside the write transaction, that the account
// identity, the stored hours of the day and the absence of archives/receipts
// are exactly what the preview saw, then inserts each missing hour through the
// same persist function the tail uses. Each one-hour window is empty or
// holds only the archived partial row, so the replace step deletes nothing else.
func (r *upstreamGapRepairRun) commitDayTx(ctx context.Context, tx *gorm.DB, view *upstreamGapRepairDayView, actor string, now int64) error {
	var current ChannelUpstreamAccount
	if err := tx.First(&current, "domain = ?", r.row.Domain).Error; err != nil {
		return err
	}
	if newAPIUpstreamAccountEpoch(current) != r.epoch || !current.Enabled || !current.UsageSyncEnabled {
		return errUpstreamHistoricalDayConflict
	}
	existing, partial, reject, err := loadUpstreamGapRepairDay(ctx, tx, r.row.Domain, view.dayTs)
	if err != nil {
		return err
	}
	if reject != "" || !slices.Equal(existing, view.existing) || !slices.Equal(partial, view.partial) {
		return errUpstreamHistoricalDayConflict
	}
	if err := archivePartialHoursTx(tx, r.epoch, view.Digest, partial, now); err != nil {
		return err
	}
	for i := range view.hours {
		hour := view.hours[i]
		if slices.Contains(existing, hour.HourTs) {
			return errUpstreamHistoricalDayConflict
		}
		if err := persistUpstreamUsageWindowTx(tx, r.row.Domain, hour.HourTs, hour.HourTs+3600, []ChannelUpstreamUsageHour{hour}, now); err != nil {
			return err
		}
	}
	var written []ChannelUpstreamUsageHour
	if err := tx.Where("domain = ? AND hour_ts >= ? AND hour_ts < ?", r.row.Domain, view.dayTs, view.dayTs+86400).Find(&written).Error; err != nil {
		return err
	}
	if len(written) != len(existing)+len(view.hours) {
		return errUpstreamHistoricalDayConflict
	}
	receipt := ChannelUpstreamHistoricalRepair{
		Domain: r.row.Domain, DayTs: view.dayTs, Provider: r.row.Provider, SourceEpoch: r.epoch,
		Adapter: upstreamGapRepairReceiptPrefix + r.adapter, Digest: view.Digest, Requests: view.Requests,
		Tokens: view.Tokens, Actor: actor, CreatedAt: now,
	}
	for _, hour := range written {
		if !slices.Contains(existing, hour.HourTs) {
			receipt.CostUSD += hour.CostUSD
		}
	}
	view.CostUSD = receipt.CostUSD
	if r.orion != nil {
		if err := clearOrionGapStagingTx(tx, r.row.Domain, view.hours); err != nil {
			return err
		}
	}
	return tx.Create(&receipt).Error
}

func upstreamHistoryRepairDomainAllowed(s Settings, domain string) bool {
	for _, configured := range s.UpstreamUsageHistoryRepairDomains {
		if strings.EqualFold(strings.TrimSpace(configured), strings.TrimSpace(domain)) {
			return true
		}
	}
	return false
}

func upstreamGapRepairHTTPStatus(err error) int {
	switch {
	case errors.Is(err, errUpstreamAccountBusy), errors.Is(err, errUpstreamGapRepairRefused), errors.Is(err, errUpstreamHistoricalDayConflict):
		return http.StatusConflict
	case errors.Is(err, gorm.ErrRecordNotFound):
		return http.StatusNotFound
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	}
	return http.StatusBadGateway
}

func (m *Monitor) serveUpstreamGapRepair(c *gin.Context, apply bool) {
	if !m.cfg.UpstreamUsageSyncEnabled || !m.cfg.UpstreamUsageHistoryRepairEnabled || m.cfg.LocalSnapshotOnly {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "历史账单修复处于灰度关闭状态"})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxChannelUpstreamBody)
	var input upstreamGapRepairInput
	if err := c.ShouldBindJSON(&input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请求格式无效"})
		return
	}
	if !upstreamHistoryRepairDomainAllowed(m.cfg, input.Domain) {
		c.JSON(http.StatusForbidden, gin.H{"error": "该上游不在历史账单修复白名单"})
		return
	}
	days, approvals, err := parseUpstreamGapRepairDays(input, apply, time.Now())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), upstreamGapRepairCallTimeout)
	defer cancel()
	view, err := m.runUpstreamGapRepair(ctx, input.Domain, days, approvals, c.GetString("uname"))
	if err != nil {
		c.JSON(upstreamGapRepairHTTPStatus(err), gin.H{"error": err.Error(), "upstream_requests": view.UpstreamRequests})
		return
	}
	c.JSON(http.StatusOK, view)
}

func (m *Monitor) previewUpstreamGapRepairHandler(c *gin.Context) {
	m.serveUpstreamGapRepair(c, false)
}

func (m *Monitor) applyUpstreamGapRepairHandler(c *gin.Context) {
	m.serveUpstreamGapRepair(c, true)
}
