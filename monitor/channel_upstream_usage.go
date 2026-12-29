package monitor

// 上游使用日志同步是一个低频、显式启用的旁路任务。它只把日志汇总写入
// Monitor SQLite；不向 NewAPI 主库写入，也不会因管理页查询访问上游。

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	sqlite "github.com/glebarez/go-sqlite"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	maxUpstreamUsagePages = 50
	upstreamUsagePageSize = 100
	// One due account may need several offset pages and one historical split.
	// Bound and pace that whole tail+history operation so a dense day cannot
	// turn a low-frequency scheduler into a burst against the upstream WAF.
	upstreamUsageMaxRequestsPerRun = 60
	upstreamUsageRequestInterval   = 200 * time.Millisecond
	// Re-read a short overlap on every tail pass so delayed log commits are
	// corrected without re-reading the whole open day every 30 minutes.
	upstreamUsageTailOverlap = 3 * time.Hour
	// A NewAPI live watermark that fell behind midnight resumes from itself, up
	// to this far back; older gaps are left to history or a manual repair.
	newAPITailStaleCatchUpSeconds = 7 * 86400
	// AICodeWith 的按 Key 账单接口最多接受 31 个中国自然日。
	// 历史每轮一次请求批量补齐，避免把按天聚合接口退化为逐日请求。
	aiCodeWithUsageMaxDays = 31
	// 文档约定每把 Key 最多 10 次/分钟。多 Key 账户内的所有请求也共用
	// 同一个 8 秒节流器，避免逐 Key 新建节流器后瞬时打满上游账户限额。
	aiCodeWithUsageMaxRequestsPerRun = 2
	aiCodeWithUsageRequestInterval   = 8 * time.Second
	aiCodeWithKeysPerTurn            = 4
	// The scheduler selects one bounded batch per turn (one account by default,
	// at most two distinct hosts after explicit rollout). A short cadence removes
	// the old one-minute idle gap; per-account next_sync_at and host protection
	// still enforce the actual request frequency.
	upstreamUsageSchedulerInterval = 10 * time.Second
	upstreamUsageAdapterNewAPILog  = "newapi_log"
	upstreamUsageAdapterSub2Trend  = "sub2api_trend"
	upstreamUsageAdapterSub2Stats  = "sub2api_stats"
	upstreamUsageAdapterAICodeWith = "aicodewith_key"
	upstreamUsageAdapterTokenForce = "tokenforce_detail"
	upstreamUsageTailModeHourly    = "hourly"
	// "paged" is learned when a single closed hour needs more pages than one
	// bounded tail round allows. Closed hours are then read with a durable
	// live-lane page cursor across rounds; the open hour keeps the normal path.
	upstreamUsageTailModePaged = "paged"
	// Tail 与历史补数是两条调度泳道。管理员手动同步仍走 auto，后台必须
	// 显式选择一条，防止一个历史密集小时占满整轮而拖延其他账户的 Tail。
	upstreamUsageLaneAuto    upstreamUsageLane = "auto"
	upstreamUsageLaneTail    upstreamUsageLane = "tail"
	upstreamUsageLaneHistory upstreamUsageLane = "history"
	// 历史是可恢复的低优先级工作。20 次请求/45 秒足够连续推进，又能在
	// Tail 到期前及时让出调度器；断点会保留在 SQLite，下轮继续。
	upstreamUsageHistoryMaxRequestsPerRun = 20
	upstreamUsageHistoryOperationTimeout  = 45 * time.Second
	// A whole-hour NewAPI query may be slow even when small time ranges are
	// healthy. After a persisted timeout the history lane switches that hour to
	// durable five-minute children. The same 20-request/45-second lane budget
	// still applies, so recovery cannot turn into an upstream request burst.
	newAPIBackfillAdaptiveSegment    = 5 * time.Minute
	newAPIBackfillAdaptiveMinSegment = 10 * time.Second
	// A whole-hour scan that resumes from page 2 must first re-read page 1 to
	// prove the source did not change. When each page takes most of the lane
	// budget, every round re-reads page 1 and then yields on page 2, so the
	// durable cursor never advances and no request-local timeout ever fires.
	// A parent checkpoint that has not advanced for this long is treated as
	// slow and switched to the same durable five-minute children.
	newAPIBackfillParentStallAfter = 20 * time.Minute
	// Tail 持续有流量时，每完成 4 个 Tail 批次允许 1 个历史批次；但只要
	// 最老 Tail 已逾期超过 5 分钟，就继续优先追新，不为历史让路。
	upstreamUsageHistoryFairnessTailBatches = 4
	upstreamUsageTailOverdueGuard           = 5 * time.Minute
)

type upstreamUsageLane string

// OpenOx returns at most openOxMaxPages pages per calendar window and requires
// one final first-page read to reject a changing result set. Its history lane
// needs room for that verification; other providers retain the shared limit.
func upstreamUsageRequestBudget(provider string, lane upstreamUsageLane) int {
	if lane != upstreamUsageLaneHistory {
		return upstreamUsageMaxRequestsPerRun
	}
	if provider == upstreamProviderOpenOx {
		return openOxMaxPages + 1
	}
	if provider == upstreamProviderOrion || provider == upstreamProviderTencent {
		// One closed Orion hour must be read whole (cursor pages, no partial
		// publish); a busy hour needs more than the shared 20-request budget.
		// The same holds for a Tencent bill month.
		return upstreamUsageMaxRequestsPerRun
	}
	return upstreamUsageHistoryMaxRequestsPerRun
}

func (m *Monitor) aiCodeWithRequestInterval() time.Duration {
	if m != nil && m.upstreamAICodeWithInterval > 0 {
		return m.upstreamAICodeWithInterval
	}
	return aiCodeWithUsageRequestInterval
}

type upstreamUsageResult struct {
	ReviewProgress string
	Hours          []ChannelUpstreamUsageHour
	DataUntil      int64
	Adapter        string
	// SourceKeyID is populated only by per-Key providers. It is an independent
	// control identity from the upstream response and prevents two configured
	// credentials that resolve to the same remote Key from being double-counted.
	SourceKeyID int64
}

// cstDayStart 返回给定 Unix 时刻所在中国自然日的起点。使用自然日切片可让历史
// 补全不随服务器时区漂移；当前日滚动覆盖最近数小时，修正上游延迟入库。
func cstDayStart(ts int64) int64 {
	t := time.Unix(ts, 0).In(cstLocation)
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, cstLocation).Unix()
}

func nextUpstreamUsageSyncAt(s Settings, domain string, now int64, failures int) int64 {
	return nextUpstreamUsageScheduledAt(s, domain+":tail", now, failures)
}

func nextUpstreamUsageSyncAtForProvider(s Settings, provider, domain string, now int64, failures int) int64 {
	// AICodeWith 是多 Key 账户级账单接口，且线上已经观察到 429。即使其他
	// 适配器提速到 20 分钟，也为该提供方保留至少 30 分钟的 Tail 间隔。
	if provider == upstreamProviderAICodeWith && upstreamUsageSyncMinutes(s) < 30 {
		s.UpstreamUsageSyncMinutes = 30
	}
	if provider == upstreamProviderTencent && upstreamUsageSyncMinutes(s) < tencentUsageSyncMinutes {
		s.UpstreamUsageSyncMinutes = tencentUsageSyncMinutes
	}
	return nextUpstreamUsageSyncAt(s, domain, now, failures)
}

func nextUpstreamUsageBackfillAt(s Settings, domain string, now int64, failures int) int64 {
	return nextUpstreamUsageScheduledAt(s, domain+":backfill", now, failures)
}

func nextUpstreamUsageScheduledAt(s Settings, scheduleKey string, now int64, failures int) int64 {
	minutes := upstreamUsageSyncMinutes(s)
	if failures > 0 {
		shift := failures
		if shift > 3 {
			shift = 3
		}
		minutes *= 1 << shift
		if minutes > 240 {
			minutes = 240
		}
	}
	base := int64(minutes * 60)
	// 基于域名和时桶的确定性单向抖动，既可测试又避免各上游在同一秒
	// 被同时请求；不会缩短配置的最小安全间隔。
	h := sha256Sum(scheduleKey + ":usage:" + strconv.FormatInt(now/base, 10))
	jitterMax := base / 10
	if jitterMax > 45 {
		jitterMax = 45
	}
	jitter := int64(0)
	if jitterMax > 0 {
		jitter = int64(h[0]) % (jitterMax + 1)
	}
	return now + base + jitter
}

var upstreamUsageTransientRetryDelays = [...]time.Duration{
	2 * time.Minute, 5 * time.Minute, 15 * time.Minute, 30 * time.Minute, time.Hour,
}

var upstreamUsageLocalStoreRetryDelays = [...]time.Duration{
	10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute,
}

func upstreamUsageRetryDelay(delays []time.Duration, failures int) time.Duration {
	index := failures - 1
	if index < 0 {
		index = 0
	}
	if index >= len(delays) {
		index = len(delays) - 1
	}
	return delays[index]
}

// isUpstreamUsageLocalStoreBusy reports contention on our own SQLite store.
// An upstream that itself runs on SQLite can return the same "database is
// locked" text; that is an upstream failure and must be recorded, so errors
// carrying upstream response text never count as local busy.
func isUpstreamUsageLocalStoreBusy(err error) bool {
	if err == nil {
		return false
	}
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) {
		code := sqliteErr.Code() & 0xff
		return code == sqliteCodeBusy || code == sqliteCodeLocked
	}
	var httpErr *upstreamHTTPError
	var remoteErr *upstreamRemoteError
	var tokenForceErr *tokenForceAPIError
	if errors.As(err, &httpErr) || errors.As(err, &remoteErr) || errors.As(err, &tokenForceErr) {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "database is locked") || strings.Contains(message, "database is busy") || strings.Contains(message, "sqlite_busy")
}

func isUpstreamUsageTransientFailure(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var statusErr *upstreamHTTPError
	if errors.As(err, &statusErr) {
		return statusErr.Status == http.StatusRequestTimeout || statusErr.Status == http.StatusTooEarly || statusErr.Status >= 500
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "timeout") || strings.Contains(message, "deadline exceeded") ||
		strings.Contains(message, "connection reset") || strings.Contains(message, "connection refused") ||
		strings.Contains(message, "unexpected eof") || strings.Contains(message, "broken pipe") ||
		strings.Contains(message, "no such host") ||
		// OFFSET 分页上游在扫描期间刚好写入一条日志时，total/首页指纹会变。
		// 本轮已 fail-closed 且没有覆盖本地数据，这是短暂并发变化而非格式不兼容；
		// 应在 2/5/15 分钟退避后重读，不能等完整的常规同步周期。
		strings.Contains(message, "newapi 使用日志扫描期间 total 变化") ||
		strings.Contains(message, "newapi 使用日志扫描期间首页已变化")
}

func upstreamUsageFailureRetryAt(s Settings, domain string, now int64, failures int, err error, scheduleKey string) int64 {
	if retryAt := upstreamRetryAt(err); retryAt > now {
		return retryAt
	}
	if isUpstreamUsageLocalStoreBusy(err) {
		return now + int64(upstreamUsageRetryDelay(upstreamUsageLocalStoreRetryDelays[:], failures)/time.Second)
	}
	if isUpstreamUsageTransientFailure(err) {
		return now + int64(upstreamUsageRetryDelay(upstreamUsageTransientRetryDelays[:], failures)/time.Second)
	}
	var statusErr *upstreamHTTPError
	if errors.As(err, &statusErr) && statusErr.Status == http.StatusTooManyRequests {
		return now + int64(upstreamRetryAfterDefault/time.Second)
	}
	// 响应格式或适配器错误通常不是秒级自愈，保持低频但有上限的探测。
	return nextUpstreamUsageScheduledAt(s, domain+":"+scheduleKey+":other", now, max(1, failures))
}

// upstreamUsageRateLimited reports a supplier 429: the account and host are
// healthy, the supplier only asks for fewer log queries. It must not consume
// the incident budget, whose last stages wait 30 min/2 h/6 h; Retry-After of a
// minute or two burned that budget in ~10 minutes and then left the account
// four to six hours behind (bcai.online, 2026-12-02).
func upstreamUsageRateLimited(err error) bool {
	var statusErr *upstreamHTTPError
	return errors.As(err, &statusErr) && statusErr.Status == http.StatusTooManyRequests
}

// applyUpstreamUsageRateLimit backs off 2/5/15/30/60 minutes (Retry-After is a
// lower bound) and keeps the counter below the recovery-probe stage, so a
// rate-limited account is retried at most hourly but never parked for hours.
func applyUpstreamUsageRateLimit(failures *int, status *string, next *int64, err error, now int64) {
	*failures = min(*failures+1, upstreamRecoveryProbeThreshold-1)
	*status = upstreamStatusError
	*next = max(upstreamRetryAt(err), now+int64(upstreamUsageRetryDelay(upstreamUsageTransientRetryDelays[:], *failures)/time.Second))
}

func upstreamUsageOperationTimeout(s Settings) time.Duration {
	// Leave enough wall-clock budget for a fast upstream to consume the full
	// guarded request allowance. Slow responses are still bounded by the hard
	// two-minute operation cap and each request's own HTTP timeout.
	pacingBudget := time.Duration(upstreamUsageMaxRequestsPerRun-1) * (upstreamGuardMinInterval + upstreamGuardMaxJitter)
	timeout := pacingBudget + 2*upstreamUsageRequestTimeout(s)
	if timeout < 30*time.Second {
		return 30 * time.Second
	}
	if timeout > 2*time.Minute {
		return 2 * time.Minute
	}
	return timeout
}

// upstreamUsageOperationTimeoutForAccount gives TokenForce history the full
// operation budget. One TokenForce hour is not resumable inside the window
// (own pages, late-finish slice, widened earlier hours) and the host guard
// spaces requests by at least one second, so a busy hour of ~22 requests
// cannot finish inside the 45-second history lane deadline and would fail on
// every retry. Other providers keep the short history deadline.
func upstreamUsageOperationTimeoutForAccount(s Settings, lane upstreamUsageLane, provider string) time.Duration {
	if lane == upstreamUsageLaneHistory && (provider == upstreamProviderTokenForce || provider == upstreamProviderOrion || provider == upstreamProviderTencent) {
		return upstreamUsageOperationTimeout(s)
	}
	if lane == upstreamUsageLaneHistory {
		return upstreamUsageHistoryOperationTimeout
	}
	return upstreamUsageOperationTimeout(s)
}

// sha256Sum 隔离使用日志调度的 hash 细节，避免把凭据混入调度输入。
func sha256Sum(s string) [32]byte { return sha256.Sum256([]byte(s)) }

type newAPIUsageItem struct {
	CreatedAt        int64
	Quota            float64
	PromptTokens     int64
	CompletionTokens int64
}

type newAPIUsagePage[T any] struct {
	Items       []T
	Total       int64
	Fingerprint [32]byte
}

type tokenForceUsageItem struct {
	RequestID    string
	RequestAt    int64
	InputTokens  int64
	OutputTokens int64
	CostCNY      float64
}

func tokenForceUsageNumber(raw json.RawMessage, field string, integer bool) (float64, error) {
	value, err := rawJSONNumber(raw)
	if err != nil || value < 0 || math.IsNaN(value) || math.IsInf(value, 0) ||
		integer && (value != math.Trunc(value) || value > math.MaxInt64) {
		return 0, fmt.Errorf("TokenForce 使用明细缺少有效 %s", field)
	}
	return value, nil
}

func tokenForceOptionalTokenCount(raw json.RawMessage, field string) (int64, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, nil
	}
	value, err := tokenForceUsageNumber(raw, field, true)
	return int64(value), err
}

func parseTokenForceUsageTime(raw json.RawMessage) (int64, error) {
	if value, err := rawJSONNumber(raw); err == nil {
		if value > 1e12 {
			value = math.Floor(value / 1000)
		}
		if value > 0 && value <= math.MaxInt64 {
			return int64(value), nil
		}
	}
	var text string
	if json.Unmarshal(raw, &text) != nil {
		return 0, fmt.Errorf("TokenForce 使用明细缺少有效 requestTime")
	}
	text = strings.TrimSpace(text)
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05", "2006-01-02 15:04:05.999999999"} {
		var parsed time.Time
		var err error
		if strings.Contains(layout, "Z07") {
			parsed, err = time.Parse(layout, text)
		} else {
			parsed, err = time.ParseInLocation(layout, text, cstLocation)
		}
		if err == nil {
			return parsed.Unix(), nil
		}
	}
	return 0, fmt.Errorf("TokenForce 使用明细 requestTime 格式无效")
}

func validateUniqueTokenForceUsageItems(items []tokenForceUsageItem, scope string) error {
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		if _, duplicate := seen[item.RequestID]; duplicate {
			return fmt.Errorf("TokenForce 使用明细包含%s重复 requestId，窗口将重试", scope)
		}
		seen[item.RequestID] = struct{}{}
	}
	return nil
}

func decodeTokenForceUsageItem(raw json.RawMessage) (tokenForceUsageItem, error) {
	var item struct {
		RequestID    string          `json:"requestId"`
		RequestTime  json.RawMessage `json:"requestTime"`
		InputTokens  json.RawMessage `json:"inputTokens"`
		OutputTokens json.RawMessage `json:"outputTokens"`
		CostInCNY    json.RawMessage `json:"costInCny"`
	}
	if err := json.Unmarshal(raw, &item); err != nil {
		return tokenForceUsageItem{}, fmt.Errorf("TokenForce 使用明细格式无效")
	}
	item.RequestID = strings.TrimSpace(item.RequestID)
	if item.RequestID == "" || len(item.RequestID) > 512 {
		return tokenForceUsageItem{}, fmt.Errorf("TokenForce 使用明细缺少有效 requestId")
	}
	requestAt, err := parseTokenForceUsageTime(item.RequestTime)
	if err != nil {
		return tokenForceUsageItem{}, err
	}
	input, err := tokenForceOptionalTokenCount(item.InputTokens, "inputTokens")
	if err != nil {
		return tokenForceUsageItem{}, err
	}
	output, err := tokenForceOptionalTokenCount(item.OutputTokens, "outputTokens")
	if err != nil {
		return tokenForceUsageItem{}, err
	}
	cost, err := tokenForceUsageNumber(item.CostInCNY, "costInCny", false)
	if err != nil {
		return tokenForceUsageItem{}, err
	}
	return tokenForceUsageItem{RequestID: item.RequestID, RequestAt: requestAt, InputTokens: input, OutputTokens: output, CostCNY: cost}, nil
}

func fetchTokenForceUsagePage(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tokenForceCredential, from, to int64, pageNumber int, pacer *upstreamUsageRequestPacer) (newAPIUsagePage[tokenForceUsageItem], error) {
	if err := pacer.beforeRequest(ctx); err != nil {
		return newAPIUsagePage[tokenForceUsageItem]{}, err
	}
	if pageNumber < 0 || row.UserID <= 0 {
		return newAPIUsagePage[tokenForceUsageItem]{}, fmt.Errorf("TokenForce 使用日志查询参数无效")
	}
	query, path := tokenForceUsageQuery(row, cred, from, to, pageNumber)
	body, err := doUpstreamJSON(ctx, client, http.MethodGet, upstreamEndpoint(row.BaseURL, path)+"?"+query.Encode(), map[string]string{
		"Authorization": "Bearer " + cred.bearer(),
	}, nil)
	if err != nil {
		if cred.usesOpenAPI() {
			return newAPIUsagePage[tokenForceUsageItem]{}, tokenForceOpenAPIAuthError(err)
		}
		var statusErr *upstreamHTTPError
		if errors.As(err, &statusErr) && (statusErr.Status == http.StatusUnauthorized || statusErr.Status == http.StatusForbidden) {
			return newAPIUsagePage[tokenForceUsageItem]{}, &upstreamAuthError{err: err}
		}
		return newAPIUsagePage[tokenForceUsageItem]{}, err
	}
	var data struct {
		Content       []json.RawMessage `json:"content"`
		TotalElements json.RawMessage   `json:"totalElements"`
		Page          struct {
			TotalElements json.RawMessage `json:"totalElements"`
		} `json:"page"`
	}
	if err := decodeTokenForceData(body, &data); err != nil {
		var apiErr *tokenForceAPIError
		if errors.As(err, &apiErr) && apiErr.authenticationFailure() {
			return newAPIUsagePage[tokenForceUsageItem]{}, &upstreamAuthError{err: err}
		}
		return newAPIUsagePage[tokenForceUsageItem]{}, err
	}
	totalRaw := data.TotalElements
	if len(totalRaw) == 0 {
		totalRaw = data.Page.TotalElements
	}
	total, err := tokenForceUsageNumber(totalRaw, "totalElements", true)
	if err != nil {
		return newAPIUsagePage[tokenForceUsageItem]{}, err
	}
	fingerprint, err := canonicalUsagePageFingerprint(data.Content)
	if err != nil {
		return newAPIUsagePage[tokenForceUsageItem]{}, fmt.Errorf("TokenForce 使用明细页无效: %w", err)
	}
	page := newAPIUsagePage[tokenForceUsageItem]{Items: make([]tokenForceUsageItem, 0, len(data.Content)), Total: int64(total), Fingerprint: fingerprint}
	for _, raw := range data.Content {
		if cred.usesOpenAPI() {
			if orgErr := tokenForceCheckUsageOrg(raw, row.UserID); orgErr != nil {
				return newAPIUsagePage[tokenForceUsageItem]{}, orgErr
			}
		}
		item, decodeErr := decodeTokenForceUsageItem(raw)
		if decodeErr != nil {
			return newAPIUsagePage[tokenForceUsageItem]{}, decodeErr
		}
		page.Items = append(page.Items, item)
	}
	return page, nil
}

// tokenForceCheckUsageOrg rejects an open-API detail row of another
// organization. The API key itself carries no org id, so the configured org
// is otherwise unverified: a key pasted from a different org would silently
// book that org's spend under this domain. A row without orgId is accepted.
func tokenForceCheckUsageOrg(raw json.RawMessage, want int64) error {
	var row struct {
		OrgID json.RawMessage `json:"orgId"`
	}
	if json.Unmarshal(raw, &row) != nil || len(row.OrgID) == 0 || string(row.OrgID) == "null" {
		return nil
	}
	got, err := tokenForceUsageNumber(row.OrgID, "orgId", true)
	if err != nil || int64(got) != want {
		return &upstreamAuthError{err: fmt.Errorf("TokenForce API Key 所属组织与配置的组织 ID %d 不一致，请确认 Key 和组织 ID", want)}
	}
	return nil
}

// tokenForceUsageQuery builds the detail query for either mode. The open API
// (/api/open-apis/usages/detail) is organization-wide for an admin key, takes
// no orgId and rejects timestamps without milliseconds (HTTP 400).
func tokenForceUsageQuery(row ChannelUpstreamAccount, cred tokenForceCredential, from, to int64, pageNumber int) (url.Values, string) {
	query := url.Values{}
	path, layout := "/api/usages/detail", time.RFC3339
	if cred.usesOpenAPI() {
		path, layout = "/api/open-apis/usages/detail", "2006-01-02T15:04:05.000Z"
	} else {
		query.Set("orgId", strconv.FormatInt(row.UserID, 10))
	}
	query.Set("beginTime", time.Unix(from, 0).UTC().Format(layout))
	query.Set("endTime", time.Unix(to, 0).UTC().Format(layout))
	query.Set("page", strconv.Itoa(pageNumber))
	query.Set("size", strconv.Itoa(upstreamUsagePageSize))
	return query, path
}

func fetchTokenForceUsageItems(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tokenForceCredential, from, to int64, pacer *upstreamUsageRequestPacer) ([]tokenForceUsageItem, error) {
	first, err := fetchTokenForceUsagePage(ctx, client, row, cred, from, to, 0, pacer)
	if err != nil {
		return nil, err
	}
	if first.Total > int64(maxUpstreamUsagePages*upstreamUsagePageSize) {
		return nil, &upstreamUsageWindowTooDense{total: first.Total}
	}
	expectedFirst := int(first.Total)
	if expectedFirst > upstreamUsagePageSize {
		expectedFirst = upstreamUsagePageSize
	}
	if len(first.Items) != expectedFirst {
		return nil, fmt.Errorf("TokenForce 使用明细首页数量异常（got=%d want=%d）", len(first.Items), expectedFirst)
	}
	items := append(make([]tokenForceUsageItem, 0, first.Total), first.Items...)
	pages := int((first.Total + upstreamUsagePageSize - 1) / upstreamUsagePageSize)
	for pageNumber := 1; pageNumber < pages; pageNumber++ {
		page, pageErr := fetchTokenForceUsagePage(ctx, client, row, cred, from, to, pageNumber, pacer)
		if pageErr != nil {
			return nil, pageErr
		}
		if page.Total != first.Total {
			return nil, fmt.Errorf("TokenForce 使用明细扫描期间 total 变化（%d -> %d）", first.Total, page.Total)
		}
		expected := upstreamUsagePageSize
		if pageNumber == pages-1 && first.Total%upstreamUsagePageSize != 0 {
			expected = int(first.Total % upstreamUsagePageSize)
		}
		if len(page.Items) != expected {
			return nil, fmt.Errorf("TokenForce 使用明细第 %d 页数量异常（got=%d want=%d）", pageNumber+1, len(page.Items), expected)
		}
		items = append(items, page.Items...)
	}
	if pages > 1 {
		probe, probeErr := fetchTokenForceUsagePage(ctx, client, row, cred, from, to, 0, pacer)
		if probeErr != nil {
			return nil, probeErr
		}
		if probe.Total != first.Total || probe.Fingerprint != first.Fingerprint {
			return nil, fmt.Errorf("TokenForce 使用明细扫描期间首页已变化，窗口将重试")
		}
	}
	// The console filters both ends inclusively: a request at exactly `to`
	// also belongs to the next window, which starts at `to`. Count it there
	// only, so adjacent (and split) windows stay disjoint. Anything else
	// outside [from, to) is still rejected by the aggregation below.
	kept := items[:0]
	for _, item := range items {
		if item.RequestAt != to {
			kept = append(kept, item)
		}
	}
	items = kept
	if err := validateUniqueTokenForceUsageItems(items, ""); err != nil {
		return nil, err
	}
	return items, nil
}

func fetchTokenForceUsageItemsSplit(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tokenForceCredential, from, to int64, pacer *upstreamUsageRequestPacer) ([]tokenForceUsageItem, error) {
	items, err := fetchTokenForceUsageItems(ctx, client, row, cred, from, to, pacer)
	var dense *upstreamUsageWindowTooDense
	if !errors.As(err, &dense) {
		return items, err
	}
	if to-from <= 1 {
		return nil, fmt.Errorf("TokenForce 单秒使用明细超过 %d 条，无法安全拆分", maxUpstreamUsagePages*upstreamUsagePageSize)
	}
	mid := from + (to-from)/2
	left, err := fetchTokenForceUsageItemsSplit(ctx, client, row, cred, from, mid, pacer)
	if err != nil {
		return nil, err
	}
	right, err := fetchTokenForceUsageItemsSplit(ctx, client, row, cred, mid, to, pacer)
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}

// mergeTokenForceUsageItems appends extra to items, skipping requestIds
// already present: overlapping reads list a boundary request twice.
func mergeTokenForceUsageItems(items, extra []tokenForceUsageItem) []tokenForceUsageItem {
	seen := make(map[string]struct{}, len(items)+len(extra))
	for _, item := range items {
		seen[item.RequestID] = struct{}{}
	}
	for _, item := range extra {
		if _, duplicate := seen[item.RequestID]; duplicate {
			continue
		}
		seen[item.RequestID] = struct{}{}
		items = append(items, item)
	}
	return items
}

func fetchTokenForceUsageWindow(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tokenForceCredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
	if cred.bearer() == "" {
		return upstreamUsageResult{}, &upstreamAuthError{err: fmt.Errorf("TokenForce 访问令牌为空，请重新连接")}
	}
	if to <= from || to-from > 26*3600 {
		return upstreamUsageResult{}, fmt.Errorf("TokenForce 使用明细同步窗口无效")
	}
	items, err := fetchTokenForceUsageItemsSplit(ctx, client, row, cred, from, to, pacer)
	if err != nil {
		return upstreamUsageResult{}, err
	}
	// TokenForce lists a request by a timestamp later than its requestTime (a
	// request that started at 01:59:41 is listed for a window beginning at
	// 02:00), so an hour is complete only together with the requests that
	// started in it but finished after it. Read a short slice past `to` and
	// keep only those; without it, re-reading an older hour (history) would
	// delete such a request that an earlier, wider read had recorded.
	if slackTo := min(to+tokenForceLateFinishSeconds, time.Now().Unix()); slackTo > to {
		late, lateErr := fetchTokenForceUsageItemsSplit(ctx, client, row, cred, to, slackTo, pacer)
		if lateErr != nil {
			return upstreamUsageResult{}, lateErr
		}
		finishedLate := late[:0]
		for _, item := range late {
			if item.RequestAt >= from && item.RequestAt < to {
				finishedLate = append(finishedLate, item)
			}
		}
		items = mergeTokenForceUsageItems(items, finishedLate)
	}
	// A request listed here that started before `from` belongs to an earlier
	// hour, which may already have been stored without it (for example the
	// live tail, which reads no late slice, or a request listed after the
	// earlier window's late slice). Widen to that hour, reading only the
	// missing slice [widened, from), so the hour is replaced complete; every
	// request stays counted once (merged by requestId).
	//
	// The first widening considers every early row. Rows that the widened slice
	// itself lists as starting at most tokenForceLateFinishSeconds before the
	// widened boundary are left to that earlier hour: on a busy account almost
	// every hour has one, and widening for each chained back hour by hour until
	// the expansion limit failed history for good (hainahn.com, 2026-11-09).
	// Only a longer call keeps widening.
	for expansions := 0; ; expansions++ {
		threshold := from
		if expansions > 0 {
			threshold = from - tokenForceLateFinishSeconds
		}
		earliest := from
		for _, item := range items {
			if item.RequestAt < threshold && item.RequestAt < earliest {
				earliest = item.RequestAt
			}
		}
		if earliest >= from {
			break
		}
		widened := earliest - earliest%3600
		if expansions >= tokenForceMaxWindowExpansions || from-widened > tokenForceMaxEarlyStartSeconds || to-widened > 26*3600 {
			return upstreamUsageResult{}, fmt.Errorf("TokenForce 使用明细包含查询区间之外的 requestTime（%s 不在 %s ~ %s）",
				time.Unix(earliest, 0).In(cstLocation).Format("01-02 15:04:05"),
				time.Unix(from, 0).In(cstLocation).Format("01-02 15:04:05"), time.Unix(to, 0).In(cstLocation).Format("01-02 15:04:05"))
		}
		earlier, earlierErr := fetchTokenForceUsageItemsSplit(ctx, client, row, cred, widened, from, pacer)
		if earlierErr != nil {
			return upstreamUsageResult{}, earlierErr
		}
		items = mergeTokenForceUsageItems(items, earlier)
		from = widened
	}
	// Dense windows are recursively split. The API could still return the same
	// boundary request in both half-open ranges, so re-check the combined result
	// before aggregating. Silently double billing is never acceptable here.
	if err := validateUniqueTokenForceUsageItems(items, "跨窗口"); err != nil {
		return upstreamUsageResult{}, err
	}
	buckets := make(map[int64]*ChannelUpstreamUsageHour)
	for _, item := range items {
		if item.RequestAt < from && item.RequestAt >= from-tokenForceLateFinishSeconds {
			// Only reachable after a widening: a late finisher of the hour
			// before the widened boundary, left to that hour (see above).
			continue
		}
		if item.RequestAt < from || item.RequestAt >= to {
			return upstreamUsageResult{}, fmt.Errorf("TokenForce 使用明细包含查询区间之外的 requestTime（%s 不在 %s ~ %s）",
				time.Unix(item.RequestAt, 0).In(cstLocation).Format("01-02 15:04:05"),
				time.Unix(from, 0).In(cstLocation).Format("01-02 15:04:05"), time.Unix(to, 0).In(cstLocation).Format("01-02 15:04:05"))
		}
		hour := item.RequestAt - item.RequestAt%3600
		bucket := buckets[hour]
		if bucket == nil {
			bucket = &ChannelUpstreamUsageHour{Domain: row.Domain, HourTs: hour, Provider: row.Provider, UnitPerUSD: tokenForceLedgerUnit}
			buckets[hour] = bucket
		}
		if bucket.Requests == math.MaxInt64 || item.InputTokens > math.MaxInt64-item.OutputTokens ||
			bucket.Tokens > math.MaxInt64-item.InputTokens-item.OutputTokens {
			return upstreamUsageResult{}, fmt.Errorf("TokenForce 使用明细聚合计数溢出")
		}
		costUSD := item.CostCNY // Currency labels must not add a second cost conversion.
		if math.IsInf(bucket.Quota+item.CostCNY, 0) || math.IsNaN(bucket.Quota+item.CostCNY) ||
			math.IsInf(bucket.CostUSD+costUSD, 0) || math.IsNaN(bucket.CostUSD+costUSD) {
			return upstreamUsageResult{}, fmt.Errorf("TokenForce 使用明细聚合金额溢出")
		}
		bucket.Requests++
		bucket.Tokens += item.InputTokens + item.OutputTokens
		bucket.Quota += item.CostCNY
		bucket.CostUSD += costUSD
		bucket.UnitPerUSD = tokenForceLedgerUnit
	}
	firstHour := from - from%3600
	for hour := firstHour; hour < to; hour += 3600 {
		bucket := buckets[hour]
		if bucket == nil {
			bucket = &ChannelUpstreamUsageHour{Domain: row.Domain, HourTs: hour, Provider: row.Provider, UnitPerUSD: tokenForceLedgerUnit}
			buckets[hour] = bucket
		}
		coveredFrom := hour
		if coveredFrom < from {
			coveredFrom = from
		}
		coveredTo := hour + 3600
		if coveredTo > to {
			coveredTo = to
		}
		bucket.BucketSeconds = coveredTo - coveredFrom
	}
	hours := make([]ChannelUpstreamUsageHour, 0, len(buckets))
	for _, bucket := range buckets {
		hours = append(hours, *bucket)
	}
	sort.Slice(hours, func(i, j int) bool { return hours[i].HourTs < hours[j].HourTs })
	return upstreamUsageResult{Hours: hours, DataUntil: to, Adapter: upstreamUsageAdapterTokenForce}, nil
}

func syncTokenForceUsage(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tokenForceCredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, tokenForceCredential, error) {
	if cred.usesOpenAPI() {
		result, err := fetchTokenForceUsageWindow(ctx, client, row, cred, from, to, pacer)
		return result, cred, err
	}
	refreshed := false
	if cred.AccessToken == "" || cred.ExpiresAt <= time.Now().Add(2*time.Minute).Unix() {
		var err error
		cred, err = refreshTokenForce(ctx, client, row, cred)
		if err != nil {
			return upstreamUsageResult{}, cred, err
		}
		refreshed = true
	}
	result, err := fetchTokenForceUsageWindow(ctx, client, row, cred, from, to, pacer)
	if err == nil {
		return result, cred, nil
	}
	var authErr *upstreamAuthError
	if !refreshed && errors.As(err, &authErr) {
		updated, refreshErr := refreshTokenForce(ctx, client, row, cred)
		if refreshErr != nil {
			return upstreamUsageResult{}, cred, refreshErr
		}
		cred = updated
		result, err = fetchTokenForceUsageWindow(ctx, client, row, cred, from, to, pacer)
	}
	return result, cred, err
}

// tokenForceBackfillWindowSeconds bounds one TokenForce history window. Busy
// three-hour windows needed more requests than one run allows and never
// completed (hainahn.com, 2026-11), so history advances one hour at a time.
const tokenForceBackfillWindowSeconds = 3600

// A request listed before its window may have started at most this long ago
// (long streaming calls); anything earlier is treated as invalid data.
const (
	tokenForceMaxEarlyStartSeconds = 6 * 3600
	tokenForceMaxWindowExpansions  = 3
	// Requests that start in a window and finish within this long after it
	// are read back into it (see fetchTokenForceUsageWindow).
	tokenForceLateFinishSeconds = 30 * 60
)

type upstreamUsageWindowTooDense struct {
	total int64
}

func (e *upstreamUsageWindowTooDense) Error() string {
	return fmt.Sprintf("上游使用日志窗口超过单次安全上限（至少 %d 条）", e.total)
}

type upstreamUsageRequestPacer struct {
	maxRequests int
	interval    time.Duration
	calls       int
	next        time.Time
}

type upstreamUsageRunBudgetExhausted struct{ max int }

func (e *upstreamUsageRunBudgetExhausted) Error() string {
	return fmt.Sprintf("上游使用日志单轮请求达到安全上限（%d 次）", e.max)
}

func newUpstreamUsageRequestPacer(maxRequests int, interval time.Duration) *upstreamUsageRequestPacer {
	return &upstreamUsageRequestPacer{maxRequests: maxRequests, interval: interval}
}

func (p *upstreamUsageRequestPacer) beforeRequest(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.maxRequests > 0 && p.calls >= p.maxRequests {
		return &upstreamUsageRunBudgetExhausted{max: p.maxRequests}
	}
	if wait := time.Until(p.next); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	p.calls++
	p.next = time.Now().Add(p.interval)
	return nil
}

func fetchNewAPIUsagePage(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pageNumber int, pacer *upstreamUsageRequestPacer) (newAPIUsagePage[newAPIUsageItem], error) {
	return fetchNewAPIUsagePageWithDecoder(ctx, client, row, cred, from, to, pageNumber, pacer, decodeLegacyNewAPIUsageItem)
}

func fetchNewAPIPricingPage(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pageNumber int, pacer *upstreamUsageRequestPacer) (newAPIUsagePage[newAPIPricingUsageItem], error) {
	return fetchNewAPIUsagePageWithDecoder(ctx, client, row, cred, from, to, pageNumber, pacer, decodeNewAPIUsageItem)
}

// fetchNewAPIUsagePageWithDecoder 取一页上游**消费**日志（type=2）。
// 保留这个名字与签名：既有调用方（计价台账、回填、趋势）都在用，不动它们。
func fetchNewAPIUsagePageWithDecoder[T any](ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pageNumber int, pacer *upstreamUsageRequestPacer, decodeItem func(json.RawMessage) (T, error)) (newAPIUsagePage[T], error) {
	return fetchNewAPILogPageWithType(ctx, client, row, cred, from, to, pageNumber, pacer, 2, decodeItem)
}

// fetchNewAPILogPageWithType 是上面那个函数的一般化：把写死的 type 抽成参数。
//
// 抽出来是为了让上游**错误**日志（type=5，见 channel_upstream_errorlog.go）
// 能复用同一套分页/限速/认证/页指纹，而不是另写一份——
// 另写必然漏掉其中几条（半开区间的 to-1、页指纹防漏页、401/403 转换）。
//
// logType 只由调用方以常量传入，不接受用户输入，无注入面。
func fetchNewAPILogPageWithType[T any](ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pageNumber int, pacer *upstreamUsageRequestPacer, logType int, decodeItem func(json.RawMessage) (T, error)) (newAPIUsagePage[T], error) {
	if err := pacer.beforeRequest(ctx); err != nil {
		return newAPIUsagePage[T]{}, err
	}
	if pageNumber <= 0 {
		return newAPIUsagePage[T]{}, fmt.Errorf("NewAPI 使用日志页码无效")
	}
	query := url.Values{}
	query.Set("p", strconv.Itoa(pageNumber))
	query.Set("page_size", strconv.Itoa(upstreamUsagePageSize))
	query.Set("type", strconv.Itoa(logType))
	query.Set("start_timestamp", strconv.FormatInt(from, 10))
	// NewAPI's existing filter is inclusive. Use to-1 so every Monitor window
	// remains the documented half-open interval [from,to), including splits.
	query.Set("end_timestamp", strconv.FormatInt(to-1, 10))
	headers := map[string]string{"Authorization": "Bearer " + cred.AccessToken, "New-Api-User": strconv.FormatInt(row.UserID, 10)}
	// 上游账户保存的是普通用户访问令牌，只能读取该账户自己的消费日志。
	// /api/log/ 是管理员全站日志接口，普通用户凭据会得到 403；不得为了同步
	// 上游账单而要求或保存管理员令牌。
	body, err := doUpstreamJSON(withUpstreamLogQuery(ctx, row), client, http.MethodGet, upstreamEndpoint(row.BaseURL, "/api/log/self")+"?"+query.Encode(), headers, nil)
	if err != nil {
		var statusErr *upstreamHTTPError
		if errors.As(err, &statusErr) && (statusErr.Status == http.StatusUnauthorized || statusErr.Status == http.StatusForbidden) {
			return newAPIUsagePage[T]{}, &upstreamAuthError{err: err}
		}
		return newAPIUsagePage[T]{}, err
	}
	var data struct {
		Items []json.RawMessage `json:"items"`
		Total json.RawMessage   `json:"total"`
	}
	if err := decodeNewAPIData(body, &data); err != nil {
		return newAPIUsagePage[T]{}, err
	}
	total, err := rawJSONNumber(data.Total)
	if err != nil || total < 0 || total != float64(int64(total)) {
		return newAPIUsagePage[T]{}, fmt.Errorf("NewAPI 使用日志缺少有效 total")
	}
	fingerprint, err := canonicalUsagePageFingerprint(data.Items)
	if err != nil {
		return newAPIUsagePage[T]{}, fmt.Errorf("NewAPI 使用日志条目无效: %w", err)
	}
	page := newAPIUsagePage[T]{
		Items:       make([]T, 0, len(data.Items)),
		Total:       int64(total),
		Fingerprint: fingerprint,
	}
	aipipeAmounts := usesAipipeUsageUSD(row, logType)
	for _, itemJSON := range data.Items {
		if aipipeAmounts {
			// Fingerprint the untouched upstream page above; normalize only the
			// decoder input so pagination identity and retry checks stay stable.
			var normalizeErr error
			itemJSON, normalizeErr = normalizeAipipeUsageItem(itemJSON, row.BalanceUnit)
			if normalizeErr != nil {
				return newAPIUsagePage[T]{}, normalizeErr
			}
		}
		item, decodeErr := decodeItem(itemJSON)
		if decodeErr != nil {
			return newAPIUsagePage[T]{}, decodeErr
		}
		page.Items = append(page.Items, item)
	}
	return page, nil
}

// decodeLegacyNewAPIUsageItem intentionally preserves the old, lightweight
// usage aggregation parser. The pricing ledger is gray-off by default, so its
// big.Rat/other parsing must not add CPU, allocation or compatibility risk to
// the already stable usage worker.
func decodeLegacyNewAPIUsageItem(itemJSON json.RawMessage) (newAPIUsageItem, error) {
	var raw struct {
		CreatedAt        json.RawMessage `json:"created_at"`
		Quota            json.RawMessage `json:"quota"`
		PromptTokens     json.RawMessage `json:"prompt_tokens"`
		CompletionTokens json.RawMessage `json:"completion_tokens"`
	}
	if err := json.Unmarshal(itemJSON, &raw); err != nil {
		return newAPIUsageItem{}, fmt.Errorf("NewAPI 使用日志条目无效: %w", err)
	}
	created, err := rawJSONNumber(raw.CreatedAt)
	if err != nil {
		return newAPIUsageItem{}, fmt.Errorf("NewAPI 使用日志缺少有效 created_at")
	}
	quota, err := rawJSONNumber(raw.Quota)
	if err != nil {
		return newAPIUsageItem{}, fmt.Errorf("NewAPI 使用日志缺少有效 quota")
	}
	prompt, _ := rawJSONNumber(raw.PromptTokens)
	completion, _ := rawJSONNumber(raw.CompletionTokens)
	return newAPIUsageItem{CreatedAt: int64(created), Quota: quota, PromptTokens: int64(prompt), CompletionTokens: int64(completion)}, nil
}

func canonicalUsagePageFingerprint(raw []json.RawMessage) ([32]byte, error) {
	// NewAPI 未修改版本不暴露真实日志 ID：响应里的 id 会被重写为
	// 页内序号。因此这里对完整首页条目做规范化指纹，用于扫描后复核。
	normalized := make([]any, 0, len(raw))
	for _, item := range raw {
		var value any
		decoder := json.NewDecoder(bytes.NewReader(item))
		decoder.UseNumber()
		if err := decoder.Decode(&value); err != nil {
			return [32]byte{}, err
		}
		normalized = append(normalized, value)
	}
	encoded, err := json.Marshal(normalized)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(encoded), nil
}

// fetchNewAPIUsageItems 兼容未修改 NewAPI 的 OFFSET 分页协议。旧接口不暴露
// 真实 ID，所以 Monitor 通过 total、每页数量与扫描后首页指纹三重复核。
// 任一复核失败都整窗口放弃，不覆盖已有 SQLite 数据。
func fetchNewAPIUsageItems(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pacer *upstreamUsageRequestPacer) ([]newAPIUsageItem, error) {
	first, err := fetchNewAPIUsagePage(ctx, client, row, cred, from, to, 1, pacer)
	if err != nil {
		return nil, err
	}
	if first.Total > int64(maxUpstreamUsagePages*upstreamUsagePageSize) {
		return nil, &upstreamUsageWindowTooDense{total: first.Total}
	}
	expectedFirst := int(first.Total)
	if expectedFirst > upstreamUsagePageSize {
		expectedFirst = upstreamUsagePageSize
	}
	if len(first.Items) != expectedFirst {
		return nil, fmt.Errorf("NewAPI 使用日志首页数量异常（got=%d want=%d）", len(first.Items), expectedFirst)
	}
	items := append(make([]newAPIUsageItem, 0, first.Total), first.Items...)
	pageCount := int((first.Total + upstreamUsagePageSize - 1) / upstreamUsagePageSize)
	for pageNumber := 2; pageNumber <= pageCount; pageNumber++ {
		page, err := fetchNewAPIUsagePage(ctx, client, row, cred, from, to, pageNumber, pacer)
		if err != nil {
			return nil, err
		}
		if page.Total != first.Total {
			return nil, fmt.Errorf("NewAPI 使用日志扫描期间 total 变化（%d -> %d）", first.Total, page.Total)
		}
		expected := upstreamUsagePageSize
		if pageNumber == pageCount && first.Total%upstreamUsagePageSize != 0 {
			expected = int(first.Total % upstreamUsagePageSize)
		}
		if len(page.Items) != expected {
			return nil, fmt.Errorf("NewAPI 使用日志第 %d 页数量异常（got=%d want=%d）", pageNumber, len(page.Items), expected)
		}
		items = append(items, page.Items...)
	}
	if pageCount > 1 {
		probe, err := fetchNewAPIUsagePage(ctx, client, row, cred, from, to, 1, pacer)
		if err != nil {
			return nil, err
		}
		if probe.Total != first.Total || probe.Fingerprint != first.Fingerprint {
			return nil, fmt.Errorf("NewAPI 使用日志扫描期间首页已变化，窗口将重试")
		}
	}
	return items, nil
}

// Some NewAPI sites answer short ranges quickly but time out on a whole hour
// (query cost grows with the range). After a request-local timeout the window
// is read again as consecutive shorter children (5 min, then 1 min, then 10 s)
// in the same run; every child is fully scanned, so the parent is complete
// exactly when all children are. The domain is then remembered as slow for a
// while so later windows start with children instead of first paying another
// whole-window timeout. The run's request budget and deadline still apply.
var newAPISlowLogDomains = struct {
	sync.Mutex
	until map[string]time.Time
}{until: map[string]time.Time{}}

const newAPISlowLogHint = 6 * time.Hour

func newAPISlowLogDomain(domain string) bool {
	newAPISlowLogDomains.Lock()
	defer newAPISlowLogDomains.Unlock()
	until, ok := newAPISlowLogDomains.until[domain]
	if ok && time.Now().After(until) {
		delete(newAPISlowLogDomains.until, domain)
		return false
	}
	return ok
}

func markNewAPISlowLogDomain(domain string) {
	newAPISlowLogDomains.Lock()
	defer newAPISlowLogDomains.Unlock()
	newAPISlowLogDomains.until[domain] = time.Now().Add(newAPISlowLogHint)
}

func newAPIUsageChildWindow(seconds int64) int64 {
	switch {
	case seconds > int64(newAPIBackfillAdaptiveSegment/time.Second):
		return int64(newAPIBackfillAdaptiveSegment / time.Second)
	case seconds > 60:
		return 60
	case seconds > int64(newAPIBackfillAdaptiveMinSegment/time.Second):
		return int64(newAPIBackfillAdaptiveMinSegment / time.Second)
	}
	return 0
}

func fetchNewAPIUsageItemsInChildren(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential, from, to, step int64, pacer *upstreamUsageRequestPacer) ([]newAPIUsageItem, error) {
	var items []newAPIUsageItem
	for childFrom := from; childFrom < to; childFrom += step {
		child, err := fetchNewAPIUsageItemsSplit(ctx, client, row, cred, childFrom, min(to, childFrom+step), pacer)
		if err != nil {
			return nil, err
		}
		items = append(items, child...)
	}
	return items, nil
}

func fetchNewAPIUsageItemsSplit(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pacer *upstreamUsageRequestPacer) ([]newAPIUsageItem, error) {
	step := newAPIUsageChildWindow(to - from)
	if step > 0 && to-from > int64(newAPIBackfillAdaptiveSegment/time.Second) && newAPISlowLogDomain(row.Domain) {
		return fetchNewAPIUsageItemsInChildren(ctx, client, row, cred, from, to, step, pacer)
	}
	items, err := fetchNewAPIUsageItems(ctx, client, row, cred, from, to, pacer)
	if err != nil && step > 0 && ctx.Err() == nil && isNewAPIBackfillTimeout(err) {
		markNewAPISlowLogDomain(row.Domain)
		return fetchNewAPIUsageItemsInChildren(ctx, client, row, cred, from, to, step, pacer)
	}
	var dense *upstreamUsageWindowTooDense
	if !errors.As(err, &dense) {
		return items, err
	}
	if to-from <= 1 {
		return nil, fmt.Errorf("单秒上游使用日志超过 %d 条，无法安全拆分", maxUpstreamUsagePages*upstreamUsagePageSize)
	}
	mid := from + (to-from)/2
	left, err := fetchNewAPIUsageItemsSplit(ctx, client, row, cred, from, mid, pacer)
	if err != nil {
		return nil, err
	}
	right, err := fetchNewAPIUsageItemsSplit(ctx, client, row, cred, mid, to, pacer)
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}

// fetchNewAPIUsageWindow 读取一个不超过 24 小时的窗口。任何分页异常都会返回错误，
// 调用方不会覆盖既有本地汇总，因此“部分页成功”绝不会表现为完整消费数据。
func fetchNewAPIUsageWindow(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential, from, to int64) (upstreamUsageResult, error) {
	return fetchNewAPIUsageWindowWithPacer(ctx, client, row, cred, from, to, nil)
}

func fetchNewAPIUsageWindowWithPacer(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
	if cred.AccessToken == "" {
		return upstreamUsageResult{}, &upstreamAuthError{err: fmt.Errorf("NewAPI 访问令牌为空，请重新连接")}
	}
	if to <= from || to-from > 26*3600 {
		return upstreamUsageResult{}, fmt.Errorf("上游日志同步窗口无效")
	}
	buckets := map[int64]*ChannelUpstreamUsageHour{}
	items, err := fetchNewAPIUsageItemsSplit(ctx, client, row, cred, from, to, pacer)
	if err != nil {
		return upstreamUsageResult{}, err
	}
	for _, item := range items {
		// Upstream versions may apply filters differently; retain a local range
		// check before persisting the aggregate.
		if item.CreatedAt < from || item.CreatedAt >= to || item.Quota <= 0 {
			continue
		}
		hour := item.CreatedAt - item.CreatedAt%3600
		bucket := buckets[hour]
		if bucket == nil {
			bucket = &ChannelUpstreamUsageHour{Domain: row.Domain, HourTs: hour, BucketSeconds: 3600, Provider: row.Provider}
			buckets[hour] = bucket
		}
		bucket.Requests++
		bucket.Quota += item.Quota
		bucket.Tokens += item.PromptTokens + item.CompletionTokens
	}
	unit := row.BalanceUnit
	if unit <= 0 {
		unit = defaultNewAPIQuotaPerUSD
	}
	// 为每个已完整读取的小时保留零值桶，后续才能区分“零消费”与“尚未同步”。
	for hour := from - from%3600; hour+3600 <= to; hour += 3600 {
		if buckets[hour] == nil {
			buckets[hour] = &ChannelUpstreamUsageHour{Domain: row.Domain, HourTs: hour, BucketSeconds: 3600, Provider: row.Provider}
		}
	}
	out := make([]ChannelUpstreamUsageHour, 0, len(buckets))
	for _, bucket := range buckets {
		bucket.CostUSD = bucket.Quota / unit
		bucket.UnitPerUSD = unit
		out = append(out, *bucket)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].HourTs < out[j].HourTs })
	return upstreamUsageResult{Hours: out, DataUntil: to, Adapter: upstreamUsageAdapterNewAPILog}, nil
}

func newAPIBackfillProgress(checkpoint NewAPIUsageBackfillCheckpoint) string {
	pageCount := int((checkpoint.Total + upstreamUsagePageSize - 1) / upstreamUsagePageSize)
	completedPages := checkpoint.NextPage - 1
	if completedPages > pageCount {
		completedPages = pageCount
	}
	if completedPages < 1 && checkpoint.Total > 0 {
		completedPages = 1
	}
	return fmt.Sprintf("%s 小时已安全保存 %d/%d 条（%d/%d 页）",
		time.Unix(checkpoint.WindowFrom, 0).In(cstLocation).Format("2006-01-02 15:00"),
		checkpoint.SourceRows, checkpoint.Total, completedPages, pageCount)
}

func accumulateNewAPIBackfillPage(checkpoint *NewAPIUsageBackfillCheckpoint, items []newAPIUsageItem) {
	checkpoint.SourceRows += int64(len(items))
	for _, item := range items {
		if item.CreatedAt < checkpoint.WindowFrom || item.CreatedAt >= checkpoint.WindowTo || item.Quota <= 0 {
			continue
		}
		checkpoint.Requests++
		checkpoint.Quota += item.Quota
		checkpoint.Tokens += item.PromptTokens + item.CompletionTokens
	}
}

func validateNewAPIUsagePage[T any](page newAPIUsagePage[T], total int64, pageNumber, pageCount int) error {
	if page.Total != total {
		return fmt.Errorf("NewAPI 使用日志扫描期间 total 变化（%d -> %d）", total, page.Total)
	}
	expected := upstreamUsagePageSize
	if pageNumber == pageCount && total%upstreamUsagePageSize != 0 {
		expected = int(total % upstreamUsagePageSize)
	}
	if len(page.Items) != expected {
		return fmt.Errorf("NewAPI 使用日志第 %d 页数量异常（got=%d want=%d）", pageNumber, len(page.Items), expected)
	}
	return nil
}

func (m *Monitor) saveNewAPIUsageBackfillCheckpoint(ctx context.Context, checkpoint *NewAPIUsageBackfillCheckpoint) error {
	return m.saveNewAPIUsagePageCheckpoint(ctx, newAPIUsageBackfillCheckpointTable, checkpoint)
}

func (m *Monitor) saveNewAPIUsagePageCheckpoint(ctx context.Context, table string, checkpoint *NewAPIUsageBackfillCheckpoint) error {
	checkpoint.UpdatedAt = time.Now().Unix()
	return m.storeDB.WithContext(ctx).Table(table).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "domain"}},
		UpdateAll: true,
	}).Create(checkpoint).Error
}

// syncNewAPIUsageBackfillWindow imports one closed historical hour with a
// durable page cursor. A request-budget yield is a normal scheduling event:
// completed pages stay only in the checkpoint and public hourly data remains
// untouched until the final total/fingerprint verification succeeds.
func (m *Monitor) syncNewAPIUsageBackfillWindowDirect(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pacer *upstreamUsageRequestPacer, requireStableProbe bool) (upstreamUsageResult, string, bool, error) {
	return m.syncNewAPIUsagePagedWindow(ctx, newAPIUsageBackfillCheckpointTable, row, cred, from, to, pacer, requireStableProbe)
}

// syncNewAPIUsagePagedWindow reads one window inside a single hour with a
// durable page cursor stored in table (history or live lane checkpoint).
func (m *Monitor) syncNewAPIUsagePagedWindow(ctx context.Context, table string, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pacer *upstreamUsageRequestPacer, requireStableProbe bool) (upstreamUsageResult, string, bool, error) {
	if to <= from || to-from > 3600 || from-from%3600 != (to-1)-(to-1)%3600 {
		return upstreamUsageResult{}, "", false, fmt.Errorf("NewAPI 历史补数窗口必须位于同一小时且不超过一小时")
	}
	var checkpoint NewAPIUsageBackfillCheckpoint
	loadErr := m.storeDB.WithContext(ctx).Table(table).First(&checkpoint, "domain = ?", row.Domain).Error
	if loadErr != nil && !errors.Is(loadErr, gorm.ErrRecordNotFound) {
		return upstreamUsageResult{}, "", false, loadErr
	}
	hasCheckpoint := loadErr == nil
	if hasCheckpoint && !usableNewAPIUsageCheckpoint(checkpoint, from, to) {
		if err := m.storeDB.WithContext(ctx).Exec("DELETE FROM "+table+" WHERE domain = ?", row.Domain).Error; err != nil {
			return upstreamUsageResult{}, "", false, err
		}
		hasCheckpoint = false
		checkpoint = NewAPIUsageBackfillCheckpoint{}
	}

	client := m.channelUpstreamUsageHTTPClient()
	if table == newAPIUsageBackfillCheckpointTable {
		client = m.channelUpstreamUsageHistoryHTTPClient()
	}
	var first newAPIUsagePage[newAPIUsageItem]
	firstLoaded := false
	checkpointVerified := false
	deferProbe := slowUpstreamLogPace(ctx, client, row)
	if hasCheckpoint && !deferProbe {
		page, err := fetchNewAPIUsagePage(ctx, client, row, cred, from, to, 1, pacer)
		if err != nil {
			var exhausted *upstreamUsageRunBudgetExhausted
			if errors.As(err, &exhausted) {
				return upstreamUsageResult{}, newAPIBackfillProgress(checkpoint), false, nil
			}
			return upstreamUsageResult{}, "", false, err
		}
		first, firstLoaded = page, true
		fingerprint := hex.EncodeToString(page.Fingerprint[:])
		if page.Total == checkpoint.Total && fingerprint == checkpoint.FirstPageFingerprint {
			checkpointVerified = true
		} else {
			if err := m.storeDB.WithContext(ctx).Exec("DELETE FROM "+table+" WHERE domain = ?", row.Domain).Error; err != nil {
				return upstreamUsageResult{}, "", false, err
			}
			hasCheckpoint = false
			checkpoint = NewAPIUsageBackfillCheckpoint{}
		}
	}

	if !hasCheckpoint {
		if !firstLoaded {
			page, err := fetchNewAPIUsagePage(ctx, client, row, cred, from, to, 1, pacer)
			if err != nil {
				var exhausted *upstreamUsageRunBudgetExhausted
				if errors.As(err, &exhausted) {
					return upstreamUsageResult{}, fmt.Sprintf("等待下一轮安全额度继续 %s 小时", time.Unix(from, 0).In(cstLocation).Format("2006-01-02 15:00")), false, nil
				}
				return upstreamUsageResult{}, "", false, err
			}
			first = page
		}
		if err := validateNewAPILogFirstPage(first.Total, len(first.Items)); err != nil {
			return upstreamUsageResult{}, "", false, err
		}
		checkpoint = NewAPIUsageBackfillCheckpoint{
			Domain: row.Domain, WindowFrom: from, WindowTo: to, NextPage: 2,
			Total: first.Total, FirstPageFingerprint: hex.EncodeToString(first.Fingerprint[:]),
		}
		accumulateNewAPIBackfillPage(&checkpoint, first.Items)
		if err := m.saveNewAPIUsagePageCheckpoint(ctx, table, &checkpoint); err != nil {
			return upstreamUsageResult{}, "", false, err
		}
	}

	pageCount := int((checkpoint.Total + upstreamUsagePageSize - 1) / upstreamUsagePageSize)
	for checkpoint.NextPage <= pageCount {
		pageNumber := checkpoint.NextPage
		page, err := fetchNewAPIUsagePage(ctx, client, row, cred, from, to, pageNumber, pacer)
		if err != nil {
			var exhausted *upstreamUsageRunBudgetExhausted
			if errors.As(err, &exhausted) {
				return upstreamUsageResult{}, newAPIBackfillProgress(checkpoint), false, nil
			}
			return upstreamUsageResult{}, "", false, err
		}
		if err := m.validateNewAPIUsageCheckpointPage(ctx, table, checkpoint, page, pageNumber, pageCount, deferProbe); err != nil {
			return upstreamUsageResult{}, "", false, err
		}
		accumulateNewAPIBackfillPage(&checkpoint, page.Items)
		checkpoint.NextPage++
		if err := m.saveNewAPIUsagePageCheckpoint(ctx, table, &checkpoint); err != nil {
			return upstreamUsageResult{}, "", false, err
		}
	}
	if checkpoint.SourceRows != checkpoint.Total {
		return upstreamUsageResult{}, "", false, fmt.Errorf("NewAPI 使用日志分页数量不完整（got=%d want=%d）", checkpoint.SourceRows, checkpoint.Total)
	}
	if (pageCount > 1 || requireStableProbe) && !checkpointVerified {
		probe, err := fetchNewAPIUsagePage(ctx, client, row, cred, from, to, 1, pacer)
		if err != nil {
			var exhausted *upstreamUsageRunBudgetExhausted
			if errors.As(err, &exhausted) {
				return upstreamUsageResult{}, newAPIBackfillProgress(checkpoint), false, nil
			}
			return upstreamUsageResult{}, "", false, err
		}
		if probe.Total != checkpoint.Total || hex.EncodeToString(probe.Fingerprint[:]) != checkpoint.FirstPageFingerprint {
			if deleteErr := m.storeDB.WithContext(ctx).Exec("DELETE FROM "+table+" WHERE domain = ?", row.Domain).Error; deleteErr != nil {
				return upstreamUsageResult{}, "", false, deleteErr
			}
			return upstreamUsageResult{}, "", false, fmt.Errorf("NewAPI 使用日志扫描期间首页已变化，窗口将重试")
		}
	}

	return newAPIUsageCheckpointResult(row, checkpoint, from, to), "", true, nil
}

func (m *Monitor) validateNewAPIUsageCheckpointPage(ctx context.Context, table string, checkpoint NewAPIUsageBackfillCheckpoint, page newAPIUsagePage[newAPIUsageItem], pageNumber, pageCount int, deferProbe bool) error {
	if err := validateNewAPIUsagePage(page, checkpoint.Total, pageNumber, pageCount); err != nil {
		if deferProbe && page.Total != checkpoint.Total {
			if deleteErr := m.storeDB.WithContext(ctx).Exec("DELETE FROM "+table+" WHERE domain = ?", checkpoint.Domain).Error; deleteErr != nil {
				return deleteErr
			}
		}
		return err
	}
	return nil
}

func newAPIUsageCheckpointResult(row ChannelUpstreamAccount, checkpoint NewAPIUsageBackfillCheckpoint, from, to int64) upstreamUsageResult {
	unit := row.BalanceUnit
	if unit <= 0 {
		unit = defaultNewAPIQuotaPerUSD
	}
	hour := ChannelUpstreamUsageHour{
		Domain: row.Domain, HourTs: from, BucketSeconds: to - from,
		Requests: checkpoint.Requests, Tokens: checkpoint.Tokens, Quota: checkpoint.Quota,
		CostUSD: checkpoint.Quota / unit, UnitPerUSD: unit, Provider: row.Provider,
	}
	return upstreamUsageResult{Hours: []ChannelUpstreamUsageHour{hour}, DataUntil: to, Adapter: upstreamUsageAdapterNewAPILog}
}

const (
	newAPIBackfillSegmentPending  = "pending"
	newAPIBackfillSegmentComplete = "complete"
)

func isNewAPIBackfillTimeout(err error) bool {
	if err == nil || isUpstreamLocalQueueTimeout(err) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var statusErr *upstreamHTTPError
	if errors.As(err, &statusErr) && (statusErr.Status == http.StatusRequestTimeout || statusErr.Status == http.StatusGatewayTimeout || statusErr.Status == 524) {
		return true
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "timeout") || strings.Contains(message, "deadline exceeded") ||
		strings.Contains(message, "awaiting headers") || strings.Contains(message, "请求超时")
}

// newAPIBackfillParentStalled reports whether a whole-hour page cursor has
// stopped advancing across rounds (see newAPIBackfillParentStallAfter).
// Wall-clock age alone is not enough: when the history lane simply did not run
// (tail catch-up, backoff, restart) the cursor also stops moving. Require that
// the lane kept attempting for the whole stall window after the last advance.
func newAPIBackfillParentStalled(exists bool, checkpoint NewAPIUsageBackfillCheckpoint, from, to, lastAttemptAt int64, now time.Time) bool {
	stall := int64(newAPIBackfillParentStallAfter / time.Second)
	return exists && checkpoint.WindowFrom == from && checkpoint.WindowTo == to && checkpoint.UpdatedAt > 0 &&
		now.Unix()-checkpoint.UpdatedAt >= stall && lastAttemptAt-checkpoint.UpdatedAt >= stall
}

func newAPIBackfillNeedsAdaptiveSegments(row ChannelUpstreamAccount) bool {
	return row.UsageBackfillConsecutiveFails > 0 && isNewAPIBackfillTimeout(errors.New(row.UsageBackfillLastError))
}

func newAPIBackfillSegmentProgress(from int64, complete, total int, current string) string {
	progress := fmt.Sprintf("%s 小时慢查询降档已完成 %d/%d 个子窗口",
		time.Unix(from, 0).In(cstLocation).Format("2006-01-02 15:00"), complete, total)
	if strings.TrimSpace(current) != "" {
		progress += "；" + current
	}
	return progress
}

func newAPIBackfillOperationBudgetYield(ctx context.Context, from int64, complete, total int) (upstreamUsageResult, string, bool, error) {
	return upstreamUsageResult{}, newAPIBackfillSegmentProgress(from, complete, total, "本轮历史读取时间预算已用完，断点已保留"), false, nil
}

func (m *Monitor) saveNewAPIUsageBackfillSegment(ctx context.Context, segment NewAPIUsageBackfillSegment) error {
	segment.UpdatedAt = time.Now().Unix()
	segment.Status = newAPIBackfillSegmentComplete
	return m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "domain"}, {Name: "hour_from"}, {Name: "segment_from"}},
			UpdateAll: true,
		}).Create(&segment).Error; err != nil {
			return err
		}
		return tx.Where("domain = ? AND window_from = ? AND window_to = ?", segment.Domain, segment.SegmentFrom, segment.SegmentTo).
			Delete(&NewAPIUsageBackfillCheckpoint{}).Error
	})
}

func (m *Monitor) ensureNewAPIUsageBackfillSegmentPlan(ctx context.Context, domain string, from, to int64) error {
	return m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var count int64
		if err := tx.Model(&NewAPIUsageBackfillSegment{}).Where("domain = ? AND hour_from = ?", domain, from).Count(&count).Error; err != nil {
			return err
		}
		if count == 0 {
			step := int64(newAPIBackfillAdaptiveSegment / time.Second)
			now := time.Now().Unix()
			for segmentFrom := from; segmentFrom < to; segmentFrom += step {
				segment := NewAPIUsageBackfillSegment{
					Domain: domain, HourFrom: from, SegmentFrom: segmentFrom, SegmentTo: min(to, segmentFrom+step),
					Status: newAPIBackfillSegmentPending, UpdatedAt: now,
				}
				if err := tx.Create(&segment).Error; err != nil {
					return err
				}
			}
		}
		// A child finished by a version that did not know the source's total cap
		// may be truncated; read it again.
		if err := tx.Model(&NewAPIUsageBackfillSegment{}).
			Where("domain = ? AND hour_from = ? AND status = ? AND total >= ?", domain, from, newAPIBackfillSegmentComplete, newAPILogTotalCap).
			Update("status", newAPIBackfillSegmentPending).Error; err != nil {
			return err
		}
		// Switching topology and discarding an unfinished parent accumulation is
		// one SQLite commit. A child-page checkpoint is deliberately retained.
		return tx.Where("domain = ? AND window_from = ? AND window_to = ?", domain, from, to).
			Delete(&NewAPIUsageBackfillCheckpoint{}).Error
	})
}

func nextNewAPIBackfillSegmentSize(seconds int64) int64 {
	switch {
	case seconds > 60:
		return 60
	case seconds > int64(newAPIBackfillAdaptiveMinSegment/time.Second):
		return int64(newAPIBackfillAdaptiveMinSegment / time.Second)
	default:
		return 0
	}
}

func (m *Monitor) splitNewAPIUsageBackfillSegment(ctx context.Context, segment NewAPIUsageBackfillSegment) error {
	step := nextNewAPIBackfillSegmentSize(segment.SegmentTo - segment.SegmentFrom)
	if step == 0 {
		return fmt.Errorf("NewAPI 历史补数最小子窗口仍然超时")
	}
	return m.splitNewAPIUsageBackfillSegmentInto(ctx, segment, step)
}

func (m *Monitor) splitNewAPIUsageBackfillSegmentInto(ctx context.Context, segment NewAPIUsageBackfillSegment, step int64) error {
	return m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Where("domain = ? AND hour_from = ? AND segment_from = ? AND status = ?", segment.Domain, segment.HourFrom, segment.SegmentFrom, newAPIBackfillSegmentPending).
			Delete(&NewAPIUsageBackfillSegment{})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return fmt.Errorf("NewAPI 历史补数子窗口状态已变化")
		}
		if err := tx.Where("domain = ? AND window_from = ? AND window_to = ?", segment.Domain, segment.SegmentFrom, segment.SegmentTo).
			Delete(&NewAPIUsageBackfillCheckpoint{}).Error; err != nil {
			return err
		}
		now := time.Now().Unix()
		for childFrom := segment.SegmentFrom; childFrom < segment.SegmentTo; childFrom += step {
			child := NewAPIUsageBackfillSegment{
				Domain: segment.Domain, HourFrom: segment.HourFrom, SegmentFrom: childFrom,
				SegmentTo: min(segment.SegmentTo, childFrom+step), Status: newAPIBackfillSegmentPending, UpdatedAt: now,
			}
			if err := tx.Create(&child).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func validateNewAPIUsageBackfillSegments(segments []NewAPIUsageBackfillSegment, from, to int64, requireComplete bool) error {
	expected := from
	for _, segment := range segments {
		if segment.HourFrom != from || segment.SegmentFrom != expected || segment.SegmentTo <= segment.SegmentFrom || segment.SegmentTo > to ||
			(segment.Status != newAPIBackfillSegmentPending && segment.Status != newAPIBackfillSegmentComplete) {
			return fmt.Errorf("NewAPI 历史补数子窗口覆盖不连续或证据无效")
		}
		if segment.Status == newAPIBackfillSegmentComplete && (segment.Total < 0 || segment.SourceRows != segment.Total || len(segment.FirstPageFingerprint) != 64) {
			return fmt.Errorf("NewAPI 历史补数子窗口完整性证据无效")
		}
		if requireComplete && segment.Status != newAPIBackfillSegmentComplete {
			return fmt.Errorf("NewAPI 历史补数子窗口尚未全部完成")
		}
		expected = segment.SegmentTo
	}
	if expected != to {
		return fmt.Errorf("NewAPI 历史补数子窗口尚未完整覆盖父小时")
	}
	return nil
}

func (m *Monitor) syncNewAPIUsageBackfillWindowSegmented(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, string, bool, error) {
	var stored []NewAPIUsageBackfillSegment
	if err := m.storeDB.WithContext(ctx).Where("domain = ? AND hour_from = ?", row.Domain, from).
		Order("segment_from ASC").Find(&stored).Error; err != nil {
		return upstreamUsageResult{}, "", false, err
	}
	if len(stored) == 0 {
		return upstreamUsageResult{}, "", false, fmt.Errorf("NewAPI 历史补数降档计划缺失")
	}
	if err := validateNewAPIUsageBackfillSegments(stored, from, to, false); err != nil {
		return upstreamUsageResult{}, "", false, err
	}
	completed := 0
	for index := range stored {
		segment := stored[index]
		if segment.Status == newAPIBackfillSegmentComplete {
			completed++
			continue
		}

		result, progress, complete, err := m.syncNewAPIUsageBackfillWindowDirect(ctx, row, cred, segment.SegmentFrom, segment.SegmentTo, pacer, true)
		if err != nil {
			// The lane's 45-second parent deadline is a cooperative yield, not
			// evidence that this source interval is slow. Preserve topology and
			// checkpoints; only a request-local timeout may split the interval.
			if errors.Is(ctx.Err(), context.DeadlineExceeded) || isUpstreamLocalQueueTimeout(err) {
				return newAPIBackfillOperationBudgetYield(ctx, from, completed, len(stored))
			}
			if isNewAPIBackfillTimeout(err) && segment.SegmentTo-segment.SegmentFrom > int64(newAPIBackfillAdaptiveMinSegment/time.Second) {
				if splitErr := m.splitNewAPIUsageBackfillSegment(ctx, segment); splitErr != nil {
					return upstreamUsageResult{}, "", false, splitErr
				}
				return upstreamUsageResult{}, newAPIBackfillSegmentProgress(from, completed, len(stored), "子窗口再次超时，已持久降档"), false, nil
			}
			if newAPIUsageWindowTooDense(err) {
				if splitErr := m.splitDenseNewAPIUsageBackfillSegment(ctx, segment); splitErr != nil {
					return upstreamUsageResult{}, "", false, splitErr
				}
				return upstreamUsageResult{}, newAPIBackfillSegmentProgress(from, completed, len(stored), "子窗口达到上游条数上限，已持久细分"), false, nil
			}
			return upstreamUsageResult{}, "", false, err
		}
		if !complete {
			return upstreamUsageResult{}, newAPIBackfillSegmentProgress(from, completed, len(stored), progress), false, nil
		}
		if len(result.Hours) != 1 || result.Hours[0].HourTs != segment.SegmentFrom || result.Hours[0].BucketSeconds != segment.SegmentTo-segment.SegmentFrom {
			return upstreamUsageResult{}, "", false, fmt.Errorf("NewAPI 历史补数子窗口汇总无效")
		}
		var checkpoint NewAPIUsageBackfillCheckpoint
		if err := m.storeDB.WithContext(ctx).First(&checkpoint, "domain = ? AND window_from = ? AND window_to = ?", row.Domain, segment.SegmentFrom, segment.SegmentTo).Error; err != nil {
			return upstreamUsageResult{}, "", false, err
		}
		segment.Total, segment.SourceRows = checkpoint.Total, checkpoint.SourceRows
		segment.Requests, segment.Tokens, segment.Quota = result.Hours[0].Requests, result.Hours[0].Tokens, result.Hours[0].Quota
		segment.FirstPageFingerprint = checkpoint.FirstPageFingerprint
		if err := m.saveNewAPIUsageBackfillSegment(ctx, segment); err != nil {
			return upstreamUsageResult{}, "", false, err
		}
		segment.Status = newAPIBackfillSegmentComplete
		stored[index] = segment
		completed++
	}

	if err := validateNewAPIUsageBackfillSegments(stored, from, to, true); err != nil {
		return upstreamUsageResult{}, "", false, err
	}
	hour := ChannelUpstreamUsageHour{Domain: row.Domain, HourTs: from, BucketSeconds: to - from, Provider: row.Provider}
	var sourceRows int64
	for _, segment := range stored {
		sourceRows += segment.SourceRows
		hour.Requests += segment.Requests
		hour.Tokens += segment.Tokens
		hour.Quota += segment.Quota
	}
	unit := row.BalanceUnit
	if unit <= 0 {
		unit = defaultNewAPIQuotaPerUSD
	}
	hour.CostUSD = hour.Quota / unit
	hour.UnitPerUSD = unit
	if sourceRows >= newAPILogTotalCap {
		if err := m.verifyNewAPIBackfillHourQuota(ctx, row, cred, from, to, hour.Quota, pacer); err != nil {
			if upstreamUsageRunBudgetWasExhausted(err) {
				return upstreamUsageResult{}, newAPIBackfillSegmentProgress(from, completed, len(stored), "等待下一轮核对金额"), false, nil
			}
			return upstreamUsageResult{}, "", false, err
		}
	}
	return upstreamUsageResult{Hours: []ChannelUpstreamUsageHour{hour}, DataUntil: to, Adapter: upstreamUsageAdapterNewAPILog}, "", true, nil
}

func (m *Monitor) syncNewAPIUsageBackfillWindow(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, string, bool, error) {
	var checkpoint NewAPIUsageBackfillCheckpoint
	checkpointErr := m.storeDB.WithContext(ctx).First(&checkpoint, "domain = ?", row.Domain).Error
	if checkpointErr != nil && !errors.Is(checkpointErr, gorm.ErrRecordNotFound) {
		return upstreamUsageResult{}, "", false, checkpointErr
	}
	var segmentCount int64
	if err := m.storeDB.WithContext(ctx).Model(&NewAPIUsageBackfillSegment{}).
		Where("domain = ? AND hour_from = ?", row.Domain, from).Count(&segmentCount).Error; err != nil {
		return upstreamUsageResult{}, "", false, err
	}
	checkpointIsChild := checkpointErr == nil && checkpoint.WindowFrom >= from && checkpoint.WindowTo <= to && (checkpoint.WindowFrom != from || checkpoint.WindowTo != to)
	if segmentCount > 0 || checkpointIsChild || newAPIBackfillNeedsAdaptiveSegments(row) || newAPIBackfillParentStalled(checkpointErr == nil, checkpoint, from, to, row.UsageBackfillLastAttemptAt, time.Now()) {
		if err := m.ensureNewAPIUsageBackfillSegmentPlan(ctx, row.Domain, from, to); err != nil {
			return upstreamUsageResult{}, "", false, err
		}
		return m.syncNewAPIUsageBackfillWindowSegmented(ctx, row, cred, from, to, pacer)
	}
	result, progress, complete, err := m.syncNewAPIUsageBackfillWindowDirect(ctx, row, cred, from, to, pacer, false)
	if err != nil && (errors.Is(ctx.Err(), context.DeadlineExceeded) || isUpstreamLocalQueueTimeout(err)) {
		return newAPIBackfillOperationBudgetYield(ctx, from, 0, 1)
	}
	reason := "整小时查询超时，已持久降档"
	if newAPIUsageWindowTooDense(err) {
		reason = "整小时达到上游条数上限，已持久细分"
	} else if !isNewAPIBackfillTimeout(err) {
		return result, progress, complete, err
	}
	if planErr := m.ensureNewAPIUsageBackfillSegmentPlan(ctx, row.Domain, from, to); planErr != nil {
		return upstreamUsageResult{}, "", false, planErr
	}
	return upstreamUsageResult{}, newAPIBackfillSegmentProgress(from, 0, int((to-from)/int64(newAPIBackfillAdaptiveSegment/time.Second)), reason), false, nil
}

func (m *Monitor) syncNewAPIUsage(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
	if newAPIUsesQuotaData(row) {
		return fetchNewAPIQuotaDataWindow(ctx, m.channelUpstreamUsageHTTPClient(), row, cred, from, to, pacer)
	}
	return fetchNewAPIUsageWindowWithPacer(ctx, m.channelUpstreamUsageHTTPClient(), row, cred, from, to, pacer)
}

// syncNewAPITailIncremental keeps the live NewAPI watermark moving even when a
// busy account cannot fit its entire catch-up range inside one request budget.
// Each hour is still fully scanned, verified and atomically replaced before the
// watermark advances; an incomplete hour is never published. The forward range
// is processed before the overlap range so repeatedly refreshing recent closed
// hours cannot starve a stale account forever.
func (m *Monitor) syncNewAPITailIncremental(ctx context.Context, row ChannelUpstreamAccount, cred newAPICredential, from, to, now int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, bool, bool, error) {
	result := upstreamUsageResult{DataUntil: row.UsageDataUntil, Adapter: upstreamUsageAdapterNewAPILog}
	if to <= from {
		return result, false, false, fmt.Errorf("上游日志同步窗口无效")
	}

	forwardFrom := from
	if row.UsageDataUntil > from && row.UsageDataUntil < to {
		// Re-read the whole hour containing the published watermark. Replacing a
		// partial hour from the exact watermark would discard its earlier rows.
		forwardFrom = row.UsageDataUntil - row.UsageDataUntil%3600
	}
	currentHour := now - now%3600
	completedForward := false
	for cursor := forwardFrom; cursor < to; {
		hourEnd := cursor - cursor%3600 + 3600
		windowTo := min(to, hourEnd)
		closedHour := windowTo == hourEnd && windowTo <= currentHour
		pagedHour := closedHour && m.newAPITailUsesPagedHour(ctx, row, cursor, windowTo)
		var pagedErr error
		if pagedHour {
			resumed, yield, err := m.resumeSlowForwardHour(ctx, row, cred, cursor, now, completedForward, pacer)
			if err != nil || yield {
				return result, yield, false, err
			}
			if resumed {
				completedForward = true
				result.DataUntil = max(result.DataUntil, windowTo)
				cursor = windowTo
				continue
			}
			pageBefore := m.newAPITailCheckpointPage(ctx, row.Domain, cursor, windowTo)
			window, _, complete, err := m.syncNewAPIUsagePagedWindow(ctx, newAPIUsageTailCheckpointTable, row, cred, cursor, windowTo, pacer, false)
			switch {
			case err == nil && complete:
				if err := m.persistNewAPITailPagedWindow(ctx, row.Domain, cursor, windowTo, window.Hours, now); err != nil {
					return result, false, false, err
				}
			case err == nil || errors.Is(ctx.Err(), context.DeadlineExceeded) || isUpstreamLocalQueueTimeout(err):
				// The round budget (requests or wall clock) ended mid-hour. Verified
				// pages are durable. Resume soon only if this round actually moved
				// the cursor; otherwise report the real outcome so a stuck hour is
				// visible and backs off instead of looping or looking healthy.
				if completedForward {
					return result, true, false, nil
				}
				stalled := m.newAPITailPagedStall(ctx, row.Domain, cursor, windowTo, pageBefore, err)
				return result, stalled == nil, false, stalled
			case newAPIUsageWindowTooDense(err):
				// Capped total: read this hour in durable short steps instead.
				if err := m.planSlowForwardHour(ctx, row.Domain, cursor); err != nil {
					return result, false, false, err
				}
				continue
			case ctx.Err() == nil && isNewAPIBackfillTimeout(err):
				// A whole-hour page query timed out on a slow source. Fall back to
				// the single-read path for this round, which splits slow windows.
				pagedHour, pagedErr = false, err
			default:
				return result, false, false, err
			}
		}
		if !pagedHour {
			window, err := m.syncNewAPIUsage(ctx, row, cred, cursor, windowTo, pacer)
			if err != nil {
				var exhausted *upstreamUsageRunBudgetExhausted
				if !errors.As(err, &exhausted) {
					if completedForward && newAPITailYieldsAfterProgress(err) {
						// Earlier hours of this run are already published. Report
						// that progress and resume soon from the failed hour; if it
						// fails again without progress, that run records the error
						// and backs off. Returning the error here discarded the
						// progress, so every run re-read the same hours and stalled
						// on the same slow hour (funnycode.cc, 2026-11-12).
						return result, true, false, nil
					}
					// Auth, rate-limit and circuit errors keep their own status
					// and backoff; the committed hours still move the watermark
					// (applyUpstreamUsageResult keeps result.DataUntil on error).
					return result, false, false, err
				}
				if pagedErr != nil {
					if err := m.planSlowForwardHour(ctx, row.Domain, cursor); err != nil {
						return result, false, false, err
					}
				}
				if completedForward {
					return result, true, false, nil
				}
				if pagedErr != nil {
					// Slow and dense: neither path finished this hour. Surface the
					// paged timeout as the outcome (normal failure backoff, visible
					// in status) rather than a fast loop or a silent success.
					return result, false, false, pagedErr
				}
				if closedHour {
					// One closed hour does not fit a bounded round. Switch this
					// account to durable paged hours and resume soon; the request
					// budget per round stays unchanged.
					return result, true, true, nil
				}
				// The open hour alone exceeds the round budget. Earlier hours are
				// already published; keep the watermark and retry on the normal
				// cadence. Once the hour closes it is read with the paged cursor.
				return result, false, true, nil
			}
			persist := m.persistUpstreamUsageWindow
			if pagedErr != nil {
				// Clear the abandoned paged cursor in the same commit.
				persist = m.persistNewAPITailPagedWindow
			}
			if err := persist(ctx, row.Domain, cursor, windowTo, window.Hours, now); err != nil {
				return result, false, false, err
			}
		}
		completedForward = true
		result.DataUntil = max(result.DataUntil, windowTo)
		cursor = windowTo
	}

	progress, err := m.reviewNewAPIOverlap(ctx, row, cred, from, forwardFrom, now, pacer)
	result.ReviewProgress = progress
	return result, false, false, err
}

// newAPITailUsesPagedHour selects the durable page cursor for a closed hour of
// an account that has needed it before, or whose checkpoint already holds this
// hour. Other accounts keep the cheaper single-read path with slow-window split.
func (m *Monitor) newAPITailUsesPagedHour(ctx context.Context, row ChannelUpstreamAccount, from, to int64) bool {
	if row.UsageTailMode == upstreamUsageTailModePaged {
		return true
	}
	var count int64
	if err := m.storeDB.WithContext(ctx).Model(&NewAPIUsageTailCheckpoint{}).
		Where("domain = ? AND window_from = ? AND window_to = ?", row.Domain, from, to).Count(&count).Error; err != nil {
		return false
	}
	return count > 0
}

// newAPITailPagedStall returns nil when this round moved the durable page
// cursor past pageBefore, otherwise the outcome to report.
func (m *Monitor) newAPITailPagedStall(ctx context.Context, domain string, from, to int64, pageBefore int, err error) error {
	if m.newAPITailCheckpointPage(context.WithoutCancel(ctx), domain, from, to) > pageBefore {
		return nil
	}
	if err == nil {
		err = fmt.Errorf("上游使用日志单小时分页本轮未推进（%s）", time.Unix(from, 0).In(cstLocation).Format("2006-01-02 15:00"))
	}
	return err
}

// newAPITailCheckpointPage returns the next page of the live-lane cursor for
// this hour, or 0 when there is none (or it belongs to another hour).
func (m *Monitor) newAPITailCheckpointPage(ctx context.Context, domain string, from, to int64) int {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var cp NewAPIUsageTailCheckpoint
	if err := m.storeDB.WithContext(qctx).First(&cp, "domain = ?", domain).Error; err != nil || cp.WindowFrom != from || cp.WindowTo != to {
		return 0
	}
	return cp.NextPage
}

// persistNewAPITailPagedWindow publishes a fully verified paged hour and clears
// its live-lane checkpoint in one commit.
func (m *Monitor) persistNewAPITailPagedWindow(ctx context.Context, domain string, from, to int64, hours []ChannelUpstreamUsageHour, now int64) error {
	return m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := persistUpstreamUsageWindowTx(tx, domain, from, to, hours, now); err != nil {
			return err
		}
		return tx.Where("domain = ?", domain).Delete(&NewAPIUsageTailCheckpoint{}).Error
	})
}

type sub2APIUsageMetric struct {
	Requests int64
	Tokens   int64
	CostUSD  float64
}

func decodeSub2APIUsageMetric(requestsRaw, tokensRaw, costRaw json.RawMessage) (sub2APIUsageMetric, error) {
	requests, err := rawJSONNumber(requestsRaw)
	if err != nil || requests < 0 || requests != math.Trunc(requests) || requests > math.MaxInt64 {
		return sub2APIUsageMetric{}, fmt.Errorf("缺少有效 total_requests")
	}
	tokens, err := rawJSONNumber(tokensRaw)
	if err != nil || tokens < 0 || tokens != math.Trunc(tokens) || tokens > math.MaxInt64 {
		return sub2APIUsageMetric{}, fmt.Errorf("缺少有效 total_tokens")
	}
	cost, err := rawJSONNumber(costRaw)
	if err != nil || cost < 0 || math.IsNaN(cost) || math.IsInf(cost, 0) {
		return sub2APIUsageMetric{}, fmt.Errorf("缺少有效 total_actual_cost")
	}
	return sub2APIUsageMetric{Requests: int64(requests), Tokens: int64(tokens), CostUSD: cost}, nil
}

func validateSub2APIUsageWindow(from, to int64) (string, error) {
	if from != cstDayStart(from) || to <= from || to > from+86400 {
		return "", fmt.Errorf("Sub2API 使用量必须按单个中国自然日同步")
	}
	return time.Unix(from, 0).In(cstLocation).Format("2006-01-02"), nil
}

func sub2APIUsageHeaders(cred sub2APICredential) map[string]string {
	return map[string]string{"Authorization": "Bearer " + cred.AccessToken}
}

func wrapSub2APIUsageHTTPError(err error) error {
	if err == nil {
		return nil
	}
	var statusErr *upstreamHTTPError
	if errors.As(err, &statusErr) && (statusErr.Status == http.StatusUnauthorized || statusErr.Status == http.StatusForbidden) {
		return &upstreamAuthError{err: err}
	}
	return err
}

// fetchSub2APIUsageTrend reads a single account-scoped aggregate query. It does
// not download raw prompts, responses, API keys, IPs, or individual log rows.
func fetchSub2APIUsageTrend(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred sub2APICredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
	day, err := validateSub2APIUsageWindow(from, to)
	if err != nil {
		return upstreamUsageResult{}, err
	}
	if strings.TrimSpace(cred.AccessToken) == "" {
		return upstreamUsageResult{}, &upstreamAuthError{err: fmt.Errorf("Sub2API 访问令牌为空，请重新连接")}
	}
	if err := pacer.beforeRequest(ctx); err != nil {
		return upstreamUsageResult{}, err
	}
	query := url.Values{}
	query.Set("start_date", day)
	query.Set("end_date", day)
	query.Set("timezone", "Asia/Shanghai")
	query.Set("granularity", "hour")
	body, err := doUpstreamJSON(ctx, client, http.MethodGet, upstreamEndpoint(row.BaseURL, "/api/v1/usage/dashboard/trend")+"?"+query.Encode(), sub2APIUsageHeaders(cred), nil)
	if err != nil {
		return upstreamUsageResult{}, wrapSub2APIUsageHTTPError(err)
	}
	var data struct {
		Trend *[]struct {
			Date        string          `json:"date"`
			Requests    json.RawMessage `json:"requests"`
			TotalTokens json.RawMessage `json:"total_tokens"`
			ActualCost  json.RawMessage `json:"actual_cost"`
		} `json:"trend"`
		StartDate   string `json:"start_date"`
		EndDate     string `json:"end_date"`
		Granularity string `json:"granularity"`
	}
	if err := decodeSub2APIData(body, &data); err != nil {
		return upstreamUsageResult{}, fmt.Errorf("Sub2API 小时用量响应无效: %w", err)
	}
	if data.StartDate != day || data.EndDate != day || data.Granularity != "hour" {
		return upstreamUsageResult{}, fmt.Errorf("Sub2API 用量返回的统计范围与请求不一致")
	}
	// An explicitly empty array can represent a zero day; an omitted/null
	// field is not usage evidence, even when the daily endpoint reports zero.
	if data.Trend == nil {
		return upstreamUsageResult{}, fmt.Errorf("Sub2API 小时用量响应缺少有效 trend 数组，不能确认为零消费")
	}
	buckets := make(map[int64]ChannelUpstreamUsageHour, len(*data.Trend))
	for _, item := range *data.Trend {
		hour, parseErr := time.ParseInLocation("2006-01-02 15:04", strings.TrimSpace(item.Date), cstLocation)
		if parseErr != nil || hour.Minute() != 0 || hour.Second() != 0 || hour.Unix() < from || hour.Unix() >= from+86400 {
			return upstreamUsageResult{}, fmt.Errorf("Sub2API 用量包含越界或无效小时")
		}
		if _, duplicate := buckets[hour.Unix()]; duplicate {
			return upstreamUsageResult{}, fmt.Errorf("Sub2API 用量包含重复小时")
		}
		metric, metricErr := decodeSub2APIUsageMetric(item.Requests, item.TotalTokens, item.ActualCost)
		if metricErr != nil {
			return upstreamUsageResult{}, fmt.Errorf("Sub2API %s 用量无效: %w", item.Date, metricErr)
		}
		buckets[hour.Unix()] = ChannelUpstreamUsageHour{
			Domain: row.Domain, HourTs: hour.Unix(), BucketSeconds: 3600,
			Requests: metric.Requests, Tokens: metric.Tokens, Quota: metric.CostUSD,
			CostUSD: metric.CostUSD, Provider: row.Provider,
		}
	}
	hours := make([]ChannelUpstreamUsageHour, 0, int(math.Ceil(float64(to-from)/3600)))
	for hour := from; hour < to; hour += 3600 {
		seconds := int64(3600)
		if hour+seconds > to {
			seconds = to - hour
		}
		bucket, ok := buckets[hour]
		if !ok {
			// A sparse trend can mean either no usage or unavailable history.
			// Only a closed-day total reconciliation may confirm these zeros.
			bucket = ChannelUpstreamUsageHour{Domain: row.Domain, HourTs: hour, Provider: row.Provider, Provisional: true}
		}
		bucket.BucketSeconds = seconds
		hours = append(hours, bucket)
	}
	return upstreamUsageResult{Hours: hours, DataUntil: to, Adapter: upstreamUsageAdapterSub2Trend}, nil
}

// fetchSub2APIUsageStats is the compatibility path for older Sub2API sites
// without the hourly trend route. It stores one truthful natural-day bucket
// instead of inventing an hourly distribution.
func fetchSub2APIUsageStats(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred sub2APICredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
	day, err := validateSub2APIUsageWindow(from, to)
	if err != nil {
		return upstreamUsageResult{}, err
	}
	if strings.TrimSpace(cred.AccessToken) == "" {
		return upstreamUsageResult{}, &upstreamAuthError{err: fmt.Errorf("Sub2API 访问令牌为空，请重新连接")}
	}
	if err := pacer.beforeRequest(ctx); err != nil {
		return upstreamUsageResult{}, err
	}
	query := url.Values{}
	query.Set("start_date", day)
	query.Set("end_date", day)
	query.Set("timezone", "Asia/Shanghai")
	body, err := doUpstreamJSON(ctx, client, http.MethodGet, upstreamEndpoint(row.BaseURL, "/api/v1/usage/stats")+"?"+query.Encode(), sub2APIUsageHeaders(cred), nil)
	if err != nil {
		return upstreamUsageResult{}, wrapSub2APIUsageHTTPError(err)
	}
	var data struct {
		TotalRequests   json.RawMessage `json:"total_requests"`
		TotalTokens     json.RawMessage `json:"total_tokens"`
		TotalActualCost json.RawMessage `json:"total_actual_cost"`
	}
	if err := decodeSub2APIData(body, &data); err != nil {
		return upstreamUsageResult{}, fmt.Errorf("Sub2API 单日用量响应无效: %w", err)
	}
	metric, err := decodeSub2APIUsageMetric(data.TotalRequests, data.TotalTokens, data.TotalActualCost)
	if err != nil {
		return upstreamUsageResult{}, fmt.Errorf("Sub2API %s 单日用量无效: %w", day, err)
	}
	bucket := ChannelUpstreamUsageHour{
		Domain: row.Domain, HourTs: from, BucketSeconds: to - from,
		Requests: metric.Requests, Tokens: metric.Tokens, Quota: metric.CostUSD,
		CostUSD: metric.CostUSD, Provider: row.Provider,
	}
	return upstreamUsageResult{Hours: []ChannelUpstreamUsageHour{bucket}, DataUntil: to, Adapter: upstreamUsageAdapterSub2Stats}, nil
}

func sub2APIUsageRouteMissing(err error) bool {
	var statusErr *upstreamHTTPError
	return errors.As(err, &statusErr) && (statusErr.Status == http.StatusNotFound || statusErr.Status == http.StatusMethodNotAllowed)
}

func fetchSub2APIUsageWindow(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred sub2APICredential, from, to int64, pacer *upstreamUsageRequestPacer, adapter string) (upstreamUsageResult, error) {
	if adapter == upstreamUsageAdapterSub2Stats {
		return fetchSub2APIUsageStats(ctx, client, row, cred, from, to, pacer)
	}
	result, err := fetchSub2APIUsageTrend(ctx, client, row, cred, from, to, pacer)
	if err == nil || !sub2APIUsageRouteMissing(err) {
		return result, err
	}
	return fetchSub2APIUsageStats(ctx, client, row, cred, from, to, pacer)
}

func syncSub2APIUsage(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred sub2APICredential, from, to int64, pacer *upstreamUsageRequestPacer, adapter string) (upstreamUsageResult, sub2APICredential, error) {
	refreshed := false
	if cred.AccessToken == "" || cred.ExpiresAt <= time.Now().Add(2*time.Minute).Unix() {
		var err error
		cred, err = refreshSub2API(ctx, client, row, cred)
		if err != nil {
			return upstreamUsageResult{}, cred, err
		}
		refreshed = true
	}
	result, err := fetchSub2APIUsageForSync(ctx, client, row, cred, from, to, pacer, adapter)
	if err == nil {
		return result, cred, nil
	}
	var statusErr *upstreamHTTPError
	if !refreshed && errors.As(err, &statusErr) && statusErr.Status == http.StatusUnauthorized {
		updated, refreshErr := refreshSub2API(ctx, client, row, cred)
		if refreshErr != nil {
			return upstreamUsageResult{}, cred, refreshErr
		}
		cred = updated
		result, err = fetchSub2APIUsageForSync(ctx, client, row, cred, from, to, pacer, adapter)
		if err == nil {
			return result, cred, nil
		}
	}
	return upstreamUsageResult{}, cred, err
}

type aiCodeWithUsageMetric struct {
	Cost     float64
	Tokens   int64
	Requests int64
}

func decodeAICodeWithUsageMetric(costRaw, tokensRaw, requestsRaw json.RawMessage) (aiCodeWithUsageMetric, error) {
	cost, err := rawJSONNumber(costRaw)
	if err != nil || cost < 0 {
		return aiCodeWithUsageMetric{}, fmt.Errorf("缺少有效 cost")
	}
	tokens, err := rawJSONNumber(tokensRaw)
	if err != nil || tokens < 0 || tokens != math.Trunc(tokens) || tokens > math.MaxInt64 {
		return aiCodeWithUsageMetric{}, fmt.Errorf("缺少有效 total_tokens")
	}
	requests, err := rawJSONNumber(requestsRaw)
	if err != nil || requests < 0 || requests != math.Trunc(requests) || requests > math.MaxInt64 {
		return aiCodeWithUsageMetric{}, fmt.Errorf("缺少有效 requests")
	}
	return aiCodeWithUsageMetric{Cost: cost, Tokens: int64(tokens), Requests: int64(requests)}, nil
}

func fetchAICodeWithUsageWindow(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, apiKey string, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
	if strings.TrimSpace(apiKey) == "" {
		return upstreamUsageResult{}, &upstreamAuthError{err: fmt.Errorf("AICodeWith API Key 为空，请重新连接")}
	}
	if to <= from || from != cstDayStart(from) {
		return upstreamUsageResult{}, fmt.Errorf("AICodeWith 使用量必须按中国自然日同步")
	}
	lastDay := cstDayStart(to - 1)
	days := int((lastDay-from)/86400) + 1
	if days <= 0 || days > aiCodeWithUsageMaxDays {
		return upstreamUsageResult{}, fmt.Errorf("AICodeWith 使用量窗口最多 %d 天", aiCodeWithUsageMaxDays)
	}
	if err := pacer.beforeRequest(ctx); err != nil {
		return upstreamUsageResult{}, err
	}
	startText := time.Unix(from, 0).In(cstLocation).Format("2006-01-02")
	endText := time.Unix(lastDay, 0).In(cstLocation).Format("2006-01-02")
	query := url.Values{}
	query.Set("start", startText)
	query.Set("end", endText)
	query.Set("group_by", "day")
	body, err := doUpstreamJSON(ctx, client, http.MethodGet, aicodeWithEndpoint(row.BaseURL, "/api/v1/api-keys/usage")+"?"+query.Encode(), map[string]string{
		"Authorization": "Bearer " + apiKey,
	}, nil)
	if err != nil {
		var statusErr *upstreamHTTPError
		if errors.As(err, &statusErr) && (statusErr.Status == http.StatusUnauthorized || statusErr.Status == http.StatusForbidden) {
			return upstreamUsageResult{}, &upstreamAuthError{err: err}
		}
		return upstreamUsageResult{}, err
	}
	var envelope struct {
		Data struct {
			APIKeyID int64 `json:"api_key_id"`
			Period   struct {
				Start string `json:"start"`
				End   string `json:"end"`
			} `json:"period"`
			GroupBy string `json:"group_by"`
			Summary struct {
				Cost        json.RawMessage `json:"cost"`
				TotalTokens json.RawMessage `json:"total_tokens"`
				Requests    json.RawMessage `json:"requests"`
			} `json:"summary"`
			Daily []struct {
				Date        string          `json:"date"`
				Cost        json.RawMessage `json:"cost"`
				TotalTokens json.RawMessage `json:"total_tokens"`
				Requests    json.RawMessage `json:"requests"`
			} `json:"daily"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return upstreamUsageResult{}, fmt.Errorf("AICodeWith 使用量响应格式无效")
	}
	if envelope.Data.GroupBy != "day" || envelope.Data.Period.Start != startText || envelope.Data.Period.End != endText {
		return upstreamUsageResult{}, fmt.Errorf("AICodeWith 使用量返回的统计范围与请求不一致")
	}
	if envelope.Data.APIKeyID <= 0 {
		return upstreamUsageResult{}, fmt.Errorf("AICodeWith 使用量缺少有效 api_key_id")
	}
	summary, err := decodeAICodeWithUsageMetric(envelope.Data.Summary.Cost, envelope.Data.Summary.TotalTokens, envelope.Data.Summary.Requests)
	if err != nil {
		return upstreamUsageResult{}, fmt.Errorf("AICodeWith 使用量 summary 无效: %w", err)
	}
	byDay := make(map[int64]aiCodeWithUsageMetric, len(envelope.Data.Daily))
	var summed aiCodeWithUsageMetric
	for _, item := range envelope.Data.Daily {
		day, parseErr := time.ParseInLocation("2006-01-02", item.Date, cstLocation)
		if parseErr != nil || day.Format("2006-01-02") != item.Date || day.Unix() < from || day.Unix() > lastDay {
			return upstreamUsageResult{}, fmt.Errorf("AICodeWith 使用量包含越界或无效日期")
		}
		if _, duplicate := byDay[day.Unix()]; duplicate {
			return upstreamUsageResult{}, fmt.Errorf("AICodeWith 使用量包含重复日期")
		}
		metric, metricErr := decodeAICodeWithUsageMetric(item.Cost, item.TotalTokens, item.Requests)
		if metricErr != nil {
			return upstreamUsageResult{}, fmt.Errorf("AICodeWith %s 使用量无效: %w", item.Date, metricErr)
		}
		byDay[day.Unix()] = metric
		summed.Cost += metric.Cost
		summed.Tokens += metric.Tokens
		summed.Requests += metric.Requests
	}
	// summary 是服务端对同一 Key/同一范围的独立控制总数。对不上时整窗口放弃，
	// 不用部分 daily 覆盖已有 SQLite 账单。
	if math.Abs(summed.Cost-summary.Cost) > 0.0001 || summed.Tokens != summary.Tokens || summed.Requests != summary.Requests {
		return upstreamUsageResult{}, fmt.Errorf("AICodeWith 使用量分日合计与 summary 不一致")
	}
	hours := make([]ChannelUpstreamUsageHour, 0, days)
	unit, err := aiCodeWithDailyUnit(row.BalanceUnit)
	if err != nil {
		return upstreamUsageResult{}, err
	}
	for day := from; day <= lastDay; day += 86400 {
		bucketTo := day + 86400
		if bucketTo > to {
			bucketTo = to
		}
		metric := byDay[day]
		hours = append(hours, ChannelUpstreamUsageHour{
			Domain: row.Domain, HourTs: day, BucketSeconds: bucketTo - day,
			Requests: metric.Requests, Tokens: metric.Tokens, Quota: metric.Cost,
			CostUSD: metric.Cost / unit, UnitPerUSD: unit, Provider: row.Provider,
		})
	}
	return upstreamUsageResult{Hours: hours, DataUntil: to, Adapter: upstreamUsageAdapterAICodeWith, SourceKeyID: envelope.Data.APIKeyID}, nil
}

func (m *Monitor) syncAICodeWithUsage(ctx context.Context, row ChannelUpstreamAccount, cred aiCodeWithCredential, from, to int64, pacers map[string]*upstreamUsageRequestPacer) (upstreamUsageResult, error) {
	keys, err := aiCodeWithCredentialKeys(cred)
	if err != nil || len(keys) == 0 {
		if err == nil {
			err = fmt.Errorf("AICodeWith API Key 为空，请重新连接")
		}
		return upstreamUsageResult{}, &upstreamAuthError{err: err}
	}
	combined := make(map[int64]ChannelUpstreamUsageHour)
	seenKeyIDs := make(map[int64]bool, len(keys))
	for index, apiKey := range keys {
		pacer := pacers[apiKey]
		if pacer == nil {
			pacer = newUpstreamUsageRequestPacer(aiCodeWithUsageMaxRequestsPerRun, aiCodeWithUsageRequestInterval)
			pacers[apiKey] = pacer
		}
		result, fetchErr := fetchAICodeWithUsageWindow(ctx, m.channelUpstreamHTTPClient(), row, apiKey, from, to, pacer)
		if fetchErr != nil {
			return upstreamUsageResult{}, fmt.Errorf("第 %d 把 AICodeWith API Key: %w", index+1, fetchErr)
		}
		if seenKeyIDs[result.SourceKeyID] {
			return upstreamUsageResult{}, fmt.Errorf("多把 AICodeWith 凭据解析为同一个 api_key_id，拒绝重复累计")
		}
		seenKeyIDs[result.SourceKeyID] = true
		for _, bucket := range result.Hours {
			current, exists := combined[bucket.HourTs]
			if exists && (current.BucketSeconds != bucket.BucketSeconds || current.UnitPerUSD != bucket.UnitPerUSD) {
				return upstreamUsageResult{}, fmt.Errorf("AICodeWith 多 Key 账单覆盖范围不一致")
			}
			if !exists {
				current = ChannelUpstreamUsageHour{
					Domain: row.Domain, HourTs: bucket.HourTs, BucketSeconds: bucket.BucketSeconds,
					Provider: row.Provider, UnitPerUSD: bucket.UnitPerUSD,
				}
			}
			current.Requests += bucket.Requests
			current.Tokens += bucket.Tokens
			current.Quota += bucket.Quota
			current.CostUSD += bucket.CostUSD
			combined[bucket.HourTs] = current
		}
	}
	hours := make([]ChannelUpstreamUsageHour, 0, len(combined))
	for _, bucket := range combined {
		hours = append(hours, bucket)
	}
	sort.Slice(hours, func(i, j int) bool { return hours[i].HourTs < hours[j].HourTs })
	return upstreamUsageResult{Hours: hours, DataUntil: to, Adapter: upstreamUsageAdapterAICodeWith}, nil
}

func newAICodeWithRoundID(domain, kind, version string, from, to int64) string {
	h := sha256Sum(strings.Join([]string{domain, kind, version, strconv.FormatInt(from, 10), strconv.FormatInt(to, 10), strconv.FormatInt(time.Now().UnixNano(), 10)}, "\x00"))
	return fmt.Sprintf("acwr_%x", h[:16])
}

func (m *Monitor) ensureAICodeWithUsageRound(ctx context.Context, row ChannelUpstreamAccount, version, kind string, from, to int64, total int, now int64) (AICodeWithUsageRound, error) {
	unit := row.BalanceUnit
	if unit <= 0 {
		unit = 1
	}
	epoch := newAPIUpstreamAccountEpoch(row)
	var round AICodeWithUsageRound
	err := m.storeDB.WithContext(ctx).First(&round, "domain = ? AND kind = ?", row.Domain, kind).Error
	if err == nil && round.CredentialSetVersion == version && round.Status == upstreamStatusPending && (!round.RecordMode || (round.UnitPerUSD == unit && round.SourceEpoch == epoch)) {
		return round, nil
	}
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return round, err
	}
	oldRoundID := round.RoundID
	round = AICodeWithUsageRound{
		UnitPerUSD: unit, SourceEpoch: epoch,
		RecordMode: m.cfg.UpstreamAICodeWithRecordsEnabled,
		Domain:     row.Domain, Kind: kind, RoundID: newAICodeWithRoundID(row.Domain, kind, version, from, to),
		CredentialSetVersion: version, WindowFrom: from, WindowTo: to, TotalKeys: total,
		Status: upstreamStatusPending, CreatedAt: now, UpdatedAt: now,
	}
	err = m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if oldRoundID != "" {
			if err := clearAICodeWithRecordCheckpoint(tx, row.Domain, oldRoundID, ""); err != nil {
				return err
			}
			if err := tx.Where("domain = ? AND round_id = ?", row.Domain, oldRoundID).Delete(&AICodeWithUsageStage{}).Error; err != nil {
				return err
			}
		}
		if err := tx.Where("domain = ? AND kind = ?", row.Domain, kind).Delete(&AICodeWithUsageRound{}).Error; err != nil {
			return err
		}
		return tx.Create(&round).Error
	})
	return round, err
}

func (m *Monitor) stageAICodeWithKeyResult(ctx context.Context, round AICodeWithUsageRound, state *AICodeWithKeySyncState, result upstreamUsageResult, now int64) error {
	return m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if result.SourceKeyID <= 0 {
			return fmt.Errorf("AICodeWith 使用量缺少有效 api_key_id")
		}
		var duplicate int64
		if err := tx.Model(&AICodeWithKeySyncState{}).
			Where("domain = ? AND credential_set_version = ? AND slot_id <> ? AND source_key_id = ?", state.Domain, round.CredentialSetVersion, state.SlotID, result.SourceKeyID).
			Count(&duplicate).Error; err != nil {
			return err
		}
		if duplicate > 0 {
			return fmt.Errorf("多把 AICodeWith 凭据解析为同一个 api_key_id，拒绝重复累计")
		}
		if err := tx.Where("domain = ? AND round_id = ? AND slot_id = ?", state.Domain, round.RoundID, state.SlotID).Delete(&AICodeWithUsageStage{}).Error; err != nil {
			return err
		}
		for _, bucket := range result.Hours {
			stage := AICodeWithUsageStage{
				SourceCostUnits: bucket.SourceCostUnits,
				SourceKind:      bucket.SourceKind, Provisional: bucket.Provisional, UnitPerUSD: bucket.UnitPerUSD,
				Domain: state.Domain, RoundID: round.RoundID, SlotID: state.SlotID,
				HourTs: bucket.HourTs, CredentialSetVersion: round.CredentialSetVersion,
				BucketSeconds: bucket.BucketSeconds, Requests: bucket.Requests, Tokens: bucket.Tokens,
				Quota: bucket.Quota, CostUSD: bucket.CostUSD, FetchedAt: now,
			}
			if err := tx.Create(&stage).Error; err != nil {
				return err
			}
		}
		state.SourceKeyID, state.UpdatedAt = result.SourceKeyID, now
		if round.Kind == "tail" {
			state.Status, state.LastError = upstreamStatusOK, ""
			state.LastAttemptAt, state.LastSuccessAt, state.ConsecutiveFails, state.NextSyncAt = now, now, 0, 0
			state.TailRoundID = round.RoundID
		} else {
			state.BackfillRoundID = round.RoundID
			state.BackfillLastSuccessAt, state.BackfillConsecutiveFails, state.BackfillNextSyncAt, state.BackfillLastError = now, 0, 0, ""
		}
		return tx.Save(state).Error
	})
}

func (m *Monitor) recordAICodeWithKeyFailure(ctx context.Context, round AICodeWithUsageRound, state *AICodeWithKeySyncState, err error, secret string, now int64) error {
	if errors.Is(err, context.Canceled) {
		return err
	}
	commitCtx, cancel := upstreamUsageLocalCommitContext(ctx)
	defer cancel()
	sanitized := sanitizeUpstreamErrorWithSecrets(err, secret)
	if round.Kind == "backfill" {
		state.UpdatedAt = now
		state.BackfillLastError = sanitized
		state.BackfillConsecutiveFails++
		state.BackfillNextSyncAt = upstreamUsageFailureRetryAt(m.cfg, round.Domain, now, state.BackfillConsecutiveFails, err, round.Kind+":"+state.SlotID)
		if upstreamProvenAuthenticationFailure(err) {
			// 凭据失效不是历史车道专属问题；只有这种证据才同时隔离 Tail。
			state.Status, state.LastError = upstreamStatusReconnect, sanitized
			state.LastAttemptAt = now
			state.ConsecutiveFails++
			state.NextSyncAt = upstreamAccountIsolatedUntil
			state.BackfillNextSyncAt = upstreamAccountIsolatedUntil
		}
		historyStatus := upstreamStatusError
		boundUpstreamFailure(err, now, &state.BackfillConsecutiveFails, &historyStatus, &state.BackfillNextSyncAt)
		return m.storeDB.WithContext(commitCtx).Save(state).Error
	}
	state.Status = upstreamStatusError
	state.LastAttemptAt, state.UpdatedAt = now, now
	state.LastError = sanitized
	state.ConsecutiveFails++
	state.NextSyncAt = upstreamUsageFailureRetryAt(m.cfg, round.Domain, now, state.ConsecutiveFails, err, round.Kind+":"+state.SlotID)
	var authErr *upstreamAuthError
	if errors.As(err, &authErr) {
		state.Status, state.NextSyncAt = upstreamStatusReconnect, upstreamAccountIsolatedUntil
	}
	boundUpstreamFailure(err, now, &state.ConsecutiveFails, &state.Status, &state.NextSyncAt)
	return m.storeDB.WithContext(commitCtx).Save(state).Error
}

func (m *Monitor) publishAICodeWithRound(ctx context.Context, row *ChannelUpstreamAccount, round AICodeWithUsageRound, now int64) (bool, error) {
	var completed int64
	roundColumn := "tail_round_id"
	if round.Kind == "backfill" {
		roundColumn = "backfill_round_id"
	}
	if err := m.storeDB.WithContext(ctx).Model(&AICodeWithKeySyncState{}).
		Where("domain = ? AND credential_set_version = ? AND "+roundColumn+" = ?", row.Domain, round.CredentialSetVersion, round.RoundID).
		Count(&completed).Error; err != nil {
		return false, err
	}
	if completed != int64(round.TotalKeys) {
		return false, nil
	}
	var staged []AICodeWithUsageStage
	if err := m.storeDB.WithContext(ctx).Where("domain = ? AND round_id = ?", row.Domain, round.RoundID).Order("hour_ts ASC").Find(&staged).Error; err != nil {
		return false, err
	}
	aggregated := make(map[int64]ChannelUpstreamUsageHour)
	if round.RecordMode && len(staged) != round.TotalKeys*int((round.WindowTo-round.WindowFrom)/3600) {
		return false, fmt.Errorf("AICodeWith record 暂存小时不完整，拒绝发布")
	}
	for _, part := range staged {
		if !round.RecordMode {
			unit, err := aiCodeWithDailyStageUnit(part)
			if err != nil {
				return false, err
			}
			part.UnitPerUSD = unit
		}
		bucket := aggregated[part.HourTs]
		if bucket.Domain == "" {
			bucket = ChannelUpstreamUsageHour{Domain: row.Domain, HourTs: part.HourTs, BucketSeconds: part.BucketSeconds, Provider: upstreamProviderAICodeWith, SourceKind: part.SourceKind, UnitPerUSD: part.UnitPerUSD}
		} else if bucket.BucketSeconds != part.BucketSeconds {
			return false, fmt.Errorf("AICodeWith 多 Key 账单覆盖范围不一致")
		}
		if err := addPricingCounter(&bucket.Requests, part.Requests); err != nil {
			return false, err
		}
		if err := addPricingCounter(&bucket.Tokens, part.Tokens); err != nil {
			return false, err
		}
		bucket.Quota += part.Quota
		bucket.CostUSD += part.CostUSD
		if round.RecordMode {
			if !validUpstreamEconomicUnit(round.UnitPerUSD) || part.UnitPerUSD != round.UnitPerUSD {
				return false, fmt.Errorf("AICodeWith record 暂存换算单位无效")
			}
			if part.BucketSeconds != 3600 || part.HourTs < round.WindowFrom || part.HourTs >= round.WindowTo || part.HourTs%3600 != 0 || part.SourceKind != upstreamUsageAdapterAICodeWithRecord {
				return false, fmt.Errorf("AICodeWith record 暂存小时边界无效")
			}
			if err := addPricingCounter(&bucket.SourceCostUnits, part.SourceCostUnits); err != nil {
				return false, err
			}
			bucket.Quota = float64(bucket.SourceCostUnits) / float64(aiCodeWithRecordScale)
			bucket.CostUSD = bucket.Quota / round.UnitPerUSD
		}
		bucket.Provisional = bucket.Provisional || part.Provisional
		if bucket.SourceKind != part.SourceKind || bucket.UnitPerUSD != part.UnitPerUSD {
			return false, fmt.Errorf("AICodeWith 多 Key 账单来源或换算单位不一致")
		}
		bucket.FetchedAt = now
		aggregated[part.HourTs] = bucket
	}
	return true, m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var current AICodeWithUsageRound
		if err := tx.First(&current, "domain = ? AND kind = ?", row.Domain, round.Kind).Error; err != nil {
			return err
		}
		if current.RoundID != round.RoundID || current.CredentialSetVersion != round.CredentialSetVersion {
			return fmt.Errorf("AICodeWith 凭据集合已变更，拒绝发布旧批次")
		}
		if err := archiveAICodeWithRepresentationChange(tx, *row, round, now); err != nil {
			return err
		}
		if round.RecordMode {
			if err := preserveAICodeWithRecordUnits(tx, row.Domain, round, aggregated); err != nil {
				return err
			}
		}
		if err := tx.Where("domain = ? AND hour_ts >= ? AND hour_ts < ?", row.Domain, round.WindowFrom, round.WindowTo).Delete(&ChannelUpstreamUsageHour{}).Error; err != nil {
			return err
		}
		hours := make([]int64, 0, len(aggregated))
		for hour := range aggregated {
			hours = append(hours, hour)
		}
		sort.Slice(hours, func(i, j int) bool { return hours[i] < hours[j] })
		for _, hour := range hours {
			bucket := aggregated[hour]
			if err := tx.Create(&bucket).Error; err != nil {
				return err
			}
		}
		if err := tx.Where("domain = ? AND round_id = ?", row.Domain, round.RoundID).Delete(&AICodeWithUsageStage{}).Error; err != nil {
			return err
		}
		if err := clearAICodeWithRecordCheckpoint(tx, row.Domain, round.RoundID, ""); err != nil {
			return err
		}
		if err := tx.Where("domain = ? AND kind = ?", row.Domain, round.Kind).Delete(&AICodeWithUsageRound{}).Error; err != nil {
			return err
		}
		if round.Kind == "backfill" && round.WindowTo >= cstDayStart(now) {
			// Keep the per-key diagnostic state in the same transaction as the
			// final account-level history publication. The account row remains the
			// scheduling authority, while these fields make the sync-status page
			// accurately report every key as complete.
			if err := tx.Model(&AICodeWithKeySyncState{}).
				Where("domain = ? AND credential_set_version = ?", row.Domain, round.CredentialSetVersion).
				Updates(map[string]any{
					"backfill_done":              true,
					"backfill_last_error":        "",
					"backfill_next_sync_at":      int64(0),
					"backfill_consecutive_fails": 0,
					"updated_at":                 now,
				}).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func (m *Monitor) processAICodeWithRound(ctx context.Context, row *ChannelUpstreamAccount, normalized aiCodeWithCredential, version, kind string, from, to, now int64, budget int) (bool, int64, int, error) {
	var states []AICodeWithKeySyncState
	if err := m.storeDB.WithContext(ctx).Where("domain = ? AND credential_set_version = ?", row.Domain, version).Order("ordinal ASC").Find(&states).Error; err != nil {
		return false, 0, 0, err
	}
	if len(states) != len(normalized.Slots) {
		if err := m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := clearAICodeWithRecordCheckpoint(tx, row.Domain, "", ""); err != nil {
				return err
			}
			if err := tx.Where("domain = ?", row.Domain).Delete(&AICodeWithKeySyncState{}).Error; err != nil {
				return err
			}
			if err := tx.Where("domain = ?", row.Domain).Delete(&AICodeWithUsageStage{}).Error; err != nil {
				return err
			}
			if err := tx.Where("domain = ?", row.Domain).Delete(&AICodeWithUsageRound{}).Error; err != nil {
				return err
			}
			for i, slot := range normalized.Slots {
				state := AICodeWithKeySyncState{Domain: row.Domain, SlotID: slot.SlotID, CredentialSetVersion: version, Ordinal: i + 1, Status: upstreamStatusPending, UpdatedAt: now}
				if err := tx.Create(&state).Error; err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return false, 0, 0, err
		}
		states = nil
		if err := m.storeDB.WithContext(ctx).Where("domain = ? AND credential_set_version = ?", row.Domain, version).Order("ordinal ASC").Find(&states).Error; err != nil {
			return false, 0, 0, err
		}
		if len(states) != len(normalized.Slots) {
			return false, 0, 0, fmt.Errorf("AICodeWith Key 同步状态与凭据集合不一致")
		}
	}
	round, err := m.ensureAICodeWithUsageRound(ctx, *row, version, kind, from, to, len(states), now)
	if err != nil {
		return false, 0, 0, err
	}
	secretByID := make(map[string]string, len(normalized.Slots))
	for _, slot := range normalized.Slots {
		secretByID[slot.SlotID] = slot.Secret
	}
	processed := 0
	// 单个账户无论有多少 Key 都共享同一个请求节流器；否则每把 Key 各自的
	// “第一个请求”会同时发出，实际仍可能触发账户级 429。
	roundPacer := newUpstreamUsageRequestPacer(max(1, budget), m.aiCodeWithRequestInterval())
	for _, i := range selectAICodeWithKeyStatesForTurn(states, round, kind, now, budget) {
		state := &states[i]
		var result upstreamUsageResult
		var fetchErr error
		ready := true
		probeTask, probeFailures, probeStatus := "usage", state.ConsecutiveFails, state.Status
		if kind == "backfill" {
			probeTask, probeFailures, probeStatus = "usage_history", state.BackfillConsecutiveFails, upstreamStatusError
		}
		if upstreamNeedsRecoveryProbe(probeStatus, probeFailures) {
			probeRow := *row
			fetchErr = m.sealUpstreamAccountCredential(&probeRow, aiCodeWithCredential{APIKey: secretByID[state.SlotID]})
			if fetchErr == nil {
				fetchErr = upstreamProbeBeforeRetry(ctx, m, probeRow, probeTask, probeStatus, probeFailures)
			}
		}
		if fetchErr != nil {
			// Probe failure must not fall through to a bulk read.
		} else if round.RecordMode {
			result, ready, fetchErr = m.fetchAICodeWithRecordWindow(ctx, *row, secretByID[state.SlotID], round, state.SlotID, now, roundPacer)
		} else {
			result, fetchErr = fetchAICodeWithUsageWindow(ctx, m.channelUpstreamHTTPClient(), *row, secretByID[state.SlotID], round.WindowFrom, round.WindowTo, roundPacer)
		}
		if round.RecordMode && fetchErr == nil && !ready {
			if kind == "tail" {
				state.Status = upstreamStatusPending
				state.NextSyncAt = now + aiCodeWithRecordResumeSeconds
			} else {
				state.BackfillNextSyncAt = now + aiCodeWithRecordResumeSeconds
			}
			state.UpdatedAt = now
			if err := m.storeDB.WithContext(ctx).Save(state).Error; err != nil {
				return false, 0, roundPacer.calls, err
			}
			break
		}
		if fetchErr == nil {
			fetchErr = m.stageAICodeWithKeyResult(ctx, round, state, result, now)
		}
		if errors.Is(fetchErr, context.Canceled) {
			return false, 0, processed, fetchErr
		}
		if fetchErr != nil {
			if persistErr := m.recordAICodeWithKeyFailure(ctx, round, state, fetchErr, secretByID[state.SlotID], now); persistErr != nil {
				return false, 0, processed, persistErr
			}
		}
		processed++
		if round.RecordMode && roundPacer.calls >= budget {
			break
		}
		// 认证错误只隔离当前 Key，继续验证其他 Key；而限流、主机熔断、
		// 超时和 5xx 属于账户/主机级信号，本轮立即止步，避免一个故障
		// 被剩余 Key 放大为请求风暴。未处理 Key 保持 pending，下轮续跑。
		var authErr *upstreamAuthError
		if fetchErr != nil && !errors.As(fetchErr, &authErr) &&
			(upstreamRetryAt(fetchErr) > now || isUpstreamUsageTransientFailure(fetchErr)) {
			break
		}
		if ctx.Err() != nil {
			break
		}
	}
	if round.RecordMode {
		processed = roundPacer.calls
	}
	published, err := m.publishAICodeWithRound(ctx, row, round, now)
	if err != nil {
		return false, 0, processed, err
	}
	if published {
		// round.WindowTo 在第一轮创建时即被冻结。多 Key 分轮期间即使 now
		// 已向后推进，也只能发布这个已被所有 Key 完整覆盖的水位，不能把
		// 尚未读取的几分钟虚报为已同步。
		if kind == "tail" {
			row.UsageDataUntil = round.WindowTo
		} else if kind == "backfill" {
			row.UsageBackfillCursor = round.WindowTo
		}
		row.UsageAdapter = upstreamUsageAdapterAICodeWith
		if round.RecordMode {
			row.UsageAdapter = upstreamUsageAdapterAICodeWithRecord
		}
		return true, int64(round.TotalKeys), processed, nil
	}
	var done int64
	column := "tail_round_id"
	if kind == "backfill" {
		column = "backfill_round_id"
	}
	if err := m.storeDB.WithContext(ctx).Model(&AICodeWithKeySyncState{}).
		Where("domain = ? AND credential_set_version = ? AND "+column+" = ?", row.Domain, version, round.RoundID).Count(&done).Error; err != nil {
		return false, 0, processed, err
	}
	return false, done, processed, nil
}

// selectAICodeWithKeyStatesForTurn is deliberately pure. The durable state is
// ordered by Ordinal, so every process restart resumes at the first unfinished
// key while one worker turn remains strictly bounded. A large account can
// never expand one two-minute operation into N tail + N history requests.
func selectAICodeWithKeyStatesForTurn(states []AICodeWithKeySyncState, round AICodeWithUsageRound, kind string, now int64, budget int) []int {
	if budget <= 0 {
		return nil
	}
	selected := make([]int, 0, min(budget, len(states)))
	for i := range states {
		completedRound, nextAt := states[i].TailRoundID, states[i].NextSyncAt
		if kind == "backfill" {
			completedRound, nextAt = states[i].BackfillRoundID, states[i].BackfillNextSyncAt
		}
		if completedRound == round.RoundID || nextAt == upstreamAccountIsolatedUntil || nextAt > now {
			continue
		}
		selected = append(selected, i)
		if len(selected) == budget {
			break
		}
	}
	return selected
}

// aiCodeWithRoundWaitState summarizes only unfinished keys in the current
// durable round. When every unfinished key is auth-isolated, the account can
// never make progress with its current credential set and must leave the
// global due queue until an administrator replaces at least one key.
func (m *Monitor) aiCodeWithRoundWaitState(ctx context.Context, domain, version, kind string, now int64) (allIsolated bool, retryAt int64, err error) {
	var round AICodeWithUsageRound
	if err = m.storeDB.WithContext(ctx).First(&round, "domain = ? AND kind = ?", domain, kind).Error; err != nil {
		return false, 0, err
	}
	var states []AICodeWithKeySyncState
	if err = m.storeDB.WithContext(ctx).Where("domain = ? AND credential_set_version = ?", domain, version).Find(&states).Error; err != nil {
		return false, 0, err
	}
	pending := 0
	allIsolated = true
	for i := range states {
		completedRound, nextAt := states[i].TailRoundID, states[i].NextSyncAt
		if kind == "backfill" {
			completedRound, nextAt = states[i].BackfillRoundID, states[i].BackfillNextSyncAt
		}
		if completedRound == round.RoundID {
			continue
		}
		pending++
		if nextAt == upstreamAccountIsolatedUntil {
			continue
		}
		allIsolated = false
		candidate := nextAt
		if candidate == 0 || candidate <= now {
			candidate = now + 15
		}
		if retryAt == 0 || candidate < retryAt {
			retryAt = candidate
		}
	}
	if pending == 0 {
		return false, 0, nil
	}
	return allIsolated, retryAt, nil
}

func isolateAICodeWithUsageAccount(row *ChannelUpstreamAccount) error {
	err := &upstreamAuthError{err: errors.New("AICodeWith 所有未完成 Key 均已暂停，请检测恢复或更新失效凭据")}
	row.UsageStatus = upstreamStatusReconnect
	row.UsageLastError = err.Error()
	row.UsageNextSyncAt = upstreamAccountIsolatedUntil
	row.UsageBackfillLastError = err.Error()
	row.UsageBackfillNextSyncAt = upstreamAccountIsolatedUntil
	return err
}

func (m *Monitor) syncStoredAICodeWithUsage(ctx context.Context, row *ChannelUpstreamAccount, cred aiCodeWithCredential, now int64, lane upstreamUsageLane) error {
	normalized, err := normalizeAICodeWithCredential(cred)
	if err != nil {
		return err
	}
	version, err := aiCodeWithCredentialSetVersion(normalized)
	if err != nil {
		return err
	}
	total := len(normalized.Slots)
	budget := aiCodeWithKeysPerTurn
	today := cstDayStart(now)
	if m.cfg.UpstreamAICodeWithRecordsEnabled && row.RecordsStartedAt == 0 {
		row.RecordsStartedAt = now
		row.UsageBackfillCursor = today - min(aiCodeWithRecordMigrationDays, int64(upstreamUsageBackfillDays(m.cfg)))*86400
		row.UsageBackfillDone = false
		row.UsageBackfillNextSyncAt = 0
	}
	if lane != upstreamUsageLaneHistory && (row.UsageNextSyncAt == 0 || row.UsageNextSyncAt <= now) {
		to := now
		if m.cfg.UpstreamAICodeWithRecordsEnabled {
			to = now / 3600 * 3600
		}
		if to <= today {
			row.UsageNextSyncAt = today + 3600
			return nil
		}
		published, done, used, roundErr := m.processAICodeWithRound(ctx, row, normalized, version, "tail", today, to, now, budget)
		budget -= used
		row.UsageLastAttemptAt = now
		if roundErr != nil {
			if errors.Is(roundErr, context.Canceled) {
				return roundErr
			}
			row.UsageStatus, row.UsageLastError = upstreamStatusError, sanitizeUpstreamError(roundErr)
			row.UsageConsecutiveFails++
			row.UsageNextSyncAt = upstreamUsageFailureRetryAt(m.cfg, row.Domain, now, row.UsageConsecutiveFails, roundErr, "tail")
			return roundErr
		}
		if !published {
			allIsolated, retryAt, waitErr := m.aiCodeWithRoundWaitState(ctx, row.Domain, version, "tail", now)
			if waitErr != nil {
				return waitErr
			}
			if allIsolated {
				return isolateAICodeWithUsageAccount(row)
			}
			row.UsageStatus, row.UsageLastError = upstreamStatusPending, fmt.Sprintf("AICodeWith 当日 Key 进度 %d/%d，已完成 Key 不会重复请求", done, total)
			row.UsageNextSyncAt = retryAt
			if row.UsageNextSyncAt == 0 {
				row.UsageNextSyncAt = now + 15
			}
			if m.cfg.UpstreamAICodeWithRecordsEnabled && row.UsageNextSyncAt < now+aiCodeWithRecordResumeSeconds {
				row.UsageNextSyncAt = now + aiCodeWithRecordResumeSeconds
			}
			return nil
		}
		row.UsageStatus, row.UsageLastError = upstreamStatusOK, ""
		row.UsageLastSuccessAt, row.UsageConsecutiveFails = now, 0
		row.UsageNextSyncAt = nextUpstreamUsageSyncAtForProvider(m.cfg, row.Provider, row.Domain, now, 0)
	}
	if lane == upstreamUsageLaneTail {
		return nil
	}
	if row.UsageBackfillCursor == 0 {
		row.UsageBackfillCursor = cstDayStart(now - int64(upstreamUsageBackfillDays(m.cfg))*86400)
	}
	// Reconcile the last two closed days again after rollover, catching late
	// charges without restarting the full historical migration.
	if m.cfg.UpstreamAICodeWithRecordsEnabled && row.UsageBackfillDone && row.UsageBackfillCursor < today {
		row.UsageBackfillCursor = today - 2*86400
	}
	if row.UsageBackfillCursor >= today {
		row.UsageBackfillDone, row.UsageBackfillNextSyncAt = true, 0
		return nil
	}
	// Completion is relative to the last closed day, not a permanent switch.
	// Resume at the published cursor after midnight, retaining all per-key
	// checkpoints and the existing bounded round/retry budget.
	row.UsageBackfillDone = false
	if budget <= 0 || (row.UsageBackfillNextSyncAt > now && row.UsageBackfillNextSyncAt != upstreamAccountIsolatedUntil) || row.UsageBackfillNextSyncAt == upstreamAccountIsolatedUntil {
		return nil
	}
	to := row.UsageBackfillCursor + aiCodeWithUsageMaxDays*86400
	if m.cfg.UpstreamAICodeWithRecordsEnabled {
		to = row.UsageBackfillCursor + 86400
	}
	if to > today {
		to = today
	}
	published, done, _, roundErr := m.processAICodeWithRound(ctx, row, normalized, version, "backfill", row.UsageBackfillCursor, to, now, budget)
	row.UsageBackfillLastAttemptAt = now
	if roundErr != nil {
		if errors.Is(roundErr, context.Canceled) {
			return roundErr
		}
		row.UsageBackfillLastError = sanitizeUpstreamError(roundErr)
		row.UsageBackfillConsecutiveFails++
		row.UsageBackfillNextSyncAt = upstreamUsageFailureRetryAt(m.cfg, row.Domain, now, row.UsageBackfillConsecutiveFails, roundErr, "history")
		return roundErr
	}
	if !published {
		allIsolated, retryAt, waitErr := m.aiCodeWithRoundWaitState(ctx, row.Domain, version, "backfill", now)
		if waitErr != nil {
			return waitErr
		}
		if allIsolated {
			return isolateAICodeWithUsageAccount(row)
		}
		row.UsageBackfillLastError = fmt.Sprintf("AICodeWith 历史 Key 进度 %d/%d", done, total)
		row.UsageBackfillNextSyncAt = retryAt
		if row.UsageBackfillNextSyncAt == 0 {
			row.UsageBackfillNextSyncAt = now + 15
		}
		if m.cfg.UpstreamAICodeWithRecordsEnabled && row.UsageBackfillNextSyncAt < now+aiCodeWithRecordResumeSeconds {
			row.UsageBackfillNextSyncAt = now + aiCodeWithRecordResumeSeconds
		}
		return nil
	}
	// The round may have started before midnight; use its published cursor,
	// not the newly computed target, or an entire day could be skipped.
	row.UsageBackfillLastSuccessAt = now
	row.UsageBackfillConsecutiveFails, row.UsageBackfillLastError = 0, ""
	row.UsageBackfillDone = row.UsageBackfillCursor >= today
	if row.UsageBackfillDone {
		row.UsageBackfillNextSyncAt = 0
	} else {
		row.UsageBackfillNextSyncAt = now + 15
		if m.cfg.UpstreamAICodeWithRecordsEnabled {
			row.UsageBackfillNextSyncAt = now + aiCodeWithRecordResumeSeconds
		}
	}
	return nil
}

// persistUpstreamUsageWindow 仅在完整读取窗口后替换同一窗口的小时桶。事务失败时保留
// 原数据，确保页面既不会出现半窗口，也不会把上游故障解释为零消费。
func (m *Monitor) persistUpstreamUsageWindow(ctx context.Context, domain string, from, to int64, hours []ChannelUpstreamUsageHour, now int64) error {
	return m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return persistUpstreamUsageWindowTx(tx, domain, from, to, hours, now)
	})
}

func persistUpstreamUsageWindowTx(tx *gorm.DB, domain string, from, to int64, hours []ChannelUpstreamUsageHour, now int64) error {
	// A row with explicit conversion evidence is an immutable accounting fact.
	// Tail overlap and later backfills may refresh requests/tokens, but a newly
	// configured unit must not retroactively rewrite the bucket. When a unit is
	// changed during an open hour, that hour therefore keeps its original unit
	// while accepting the refreshed complete facts; the new unit starts with the
	// next bucket. This avoids both historical repricing and dropped requests.
	var existing []ChannelUpstreamUsageHour
	if err := tx.Where("domain = ? AND hour_ts >= ? AND hour_ts < ?", domain, from, to).Find(&existing).Error; err != nil {
		return err
	}
	hours, carriedFetchedAt := retainPreviousAccountSpend(existing, hours)
	retainedFetchedAt, err := retainSub2OmittedUsageHours(existing, hours)
	if err != nil {
		return err
	}
	for hour, fetchedAt := range carriedFetchedAt {
		retainedFetchedAt[hour] = fetchedAt
	}
	existingUnit := make(map[int64]float64, len(existing))
	for _, old := range existing {
		if _, kept := carriedFetchedAt[old.HourTs]; old.SourceKind == upstreamUsageSourcePreviousAccount && !kept {
			// The replaced account's unit says nothing about this account.
			continue
		}
		existingUnit[old.HourTs] = old.UnitPerUSD
	}
	var account ChannelUpstreamAccount
	accountErr := tx.First(&account, "domain = ?", domain).Error
	if accountErr != nil && !errors.Is(accountErr, gorm.ErrRecordNotFound) {
		return accountErr
	}
	for i := range hours {
		oldUnit, present := existingUnit[hours[i].HourTs]
		unit := hours[i].UnitPerUSD
		if present && validUpstreamEconomicUnit(oldUnit) {
			unit = oldUnit
		} else if accountErr == nil && account.Provider == upstreamProviderNewAPI {
			var known bool
			unit, known = upstreamEconomicUnitAt(account, hours[i].HourTs)
			if !known {
				// Retain requests/tokens/quota, but never guess a historical USD
				// amount after the unit was changed.
				hours[i].UnitPerUSD, hours[i].CostUSD = 0, 0
				continue
			}
		}
		if !validUpstreamEconomicUnit(unit) {
			continue
		}
		hours[i].UnitPerUSD = unit
		hours[i].CostUSD = hours[i].Quota / unit
		if math.IsNaN(hours[i].CostUSD) || math.IsInf(hours[i].CostUSD, 0) {
			return fmt.Errorf("按历史换算证据重算上游消费失败: domain=%s hour=%d", domain, hours[i].HourTs)
		}
	}
	if err := tx.Where("domain = ? AND hour_ts >= ? AND hour_ts < ?", domain, from, to).Delete(&ChannelUpstreamUsageHour{}).Error; err != nil {
		return err
	}
	for i := range hours {
		hours[i].FetchedAt = now
		if fetchedAt, retained := retainedFetchedAt[hours[i].HourTs]; retained {
			// The upstream did not return this hour. Do not make the old
			// amount look freshly measured or extend its covered interval.
			hours[i].FetchedAt = fetchedAt
		}
		if err := tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "domain"}, {Name: "hour_ts"}}, UpdateAll: true}).Create(&hours[i]).Error; err != nil {
			return err
		}
	}
	return nil
}

func (m *Monitor) persistNewAPIUsageBackfillWindow(ctx context.Context, domain string, from, to int64, hours []ChannelUpstreamUsageHour, now int64) error {
	return m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := persistUpstreamUsageWindowTx(tx, domain, from, to, hours, now); err != nil {
			return err
		}
		if err := tx.Where("domain = ?", domain).Delete(&NewAPIUsageBackfillCheckpoint{}).Error; err != nil {
			return err
		}
		return tx.Where("domain = ? AND hour_from = ?", domain, from).Delete(&NewAPIUsageBackfillSegment{}).Error
	})
}

func applyUpstreamUsageResult(row *ChannelUpstreamAccount, result upstreamUsageResult, err error, now int64, s Settings, secrets ...string) {
	if errors.Is(err, context.Canceled) {
		return
	}
	row.UsageLastAttemptAt = now
	// Hours an hourly run already published stay published when a later hour
	// fails or the run is paused; keep the watermark on them so the retry
	// resumes there instead of re-reading them (funnycode.cc, 2026-11-12).
	// Results of failed single-window reads carry no DataUntil and leave the
	// watermark unchanged.
	if err != nil && result.DataUntil > row.UsageDataUntil {
		row.UsageDataUntil = result.DataUntil
	}
	if next, paused := upstreamPauseRetryAt(err, now); paused {
		row.UsageNextSyncAt = next
		return
	}
	if err == nil {
		row.UsageStatus, row.UsageLastError = upstreamStatusOK, ""
		row.UsageLastSuccessAt, row.UsageDataUntil = now, result.DataUntil
		row.UsageReviewProgress = result.ReviewProgress
		if result.Adapter != "" {
			row.UsageAdapter = result.Adapter
		}
		row.UsageConsecutiveFails = 0
		row.UsageNextSyncAt = nextUpstreamUsageSyncAtForProvider(s, row.Provider, row.Domain, now, 0)
		return
	}
	row.UsageLastError = sanitizeUpstreamErrorWithSecrets(err, secrets...)
	if upstreamUsageRateLimited(err) {
		applyUpstreamUsageRateLimit(&row.UsageConsecutiveFails, &row.UsageStatus, &row.UsageNextSyncAt, err, now)
		return
	}
	row.UsageConsecutiveFails++
	var authErr *upstreamAuthError
	if errors.As(err, &authErr) {
		row.UsageStatus = upstreamStatusReconnect
		row.UsageNextSyncAt = upstreamAccountIsolatedUntil
	} else {
		row.UsageStatus = upstreamStatusError
		row.UsageNextSyncAt = upstreamUsageFailureRetryAt(s, row.Domain, now, row.UsageConsecutiveFails, err, "tail")
	}
	boundUpstreamFailure(err, now, &row.UsageConsecutiveFails, &row.UsageStatus, &row.UsageNextSyncAt)
}

type upstreamUsageSyncPlan struct {
	tailFrom     int64
	tailTo       int64
	backfillFrom int64
	backfillTo   int64
	// Repair yesterday without skipping the older historical cursor.
	recentOnly       bool
	closeoutResolved bool
}

// planUpstreamUsageSync treats the open-day tail and history as two due lanes.
// History may run by itself while a healthy tail is waiting for its normal
// interval, but it must never bypass a tail error/auth/rate-limit backoff.
func planUpstreamUsageSync(row ChannelUpstreamAccount, now int64, backfillDays int) upstreamUsageSyncPlan {
	today := cstDayStart(now)
	plan := upstreamUsageSyncPlan{}
	tailDue := row.UsageNextSyncAt == 0 || row.UsageNextSyncAt <= now
	if tailDue {
		plan.tailFrom, plan.tailTo = today, now
		if row.Provider == upstreamProviderOrion && row.UsageDataUntil > 0 && today-row.UsageDataUntil <= orionTailCatchUpSeconds {
			// Continue from the watermark hour, including one left on an
			// earlier day: restarting at today would leave the rest of that day
			// unread for good (history treats closed days as done).
			plan.tailFrom = row.UsageDataUntil - row.UsageDataUntil%3600
		} else if row.Provider == upstreamProviderNewAPI && row.UsageDataUntil > 0 && row.UsageDataUntil <= today && today-row.UsageDataUntil <= newAPITailStaleCatchUpSeconds {
			// The live watermark fell behind midnight. History is already done up
			// to its own cursor, so starting at today would leave the rest of the
			// earlier day(s) unread for good. Continue from the watermark hour;
			// the hourly incremental path moves forward within each run's budget.
			plan.tailFrom = row.UsageDataUntil - row.UsageDataUntil%3600
		} else if row.Provider != upstreamProviderAICodeWith && row.Provider != upstreamProviderSub2API && row.Provider != upstreamProviderVolcengine && row.Provider != upstreamProviderTencent && row.UsageDataUntil > today {
			overlap := int64(upstreamUsageTailOverlap / time.Second)
			plan.tailFrom = row.UsageDataUntil - overlap
			if plan.tailFrom < today {
				plan.tailFrom = today
			}
			plan.tailFrom -= plan.tailFrom % 3600
		}
		if row.Provider == upstreamProviderVolcengine {
			// Daily bills only, rated after the fact: always re-read whole recent
			// China days (never hour-aligned partial days).
			plan.tailFrom = today - volcengineTailDays*86400
		}
		if row.Provider == upstreamProviderTencent {
			plan.tailFrom = today - tencentTailDays*86400
		}
		if row.Provider == upstreamProviderOrion && plan.tailTo-plan.tailFrom > orionTailMaxSeconds {
			// Cursor pages are capped per run; a busy day read from midnight
			// in one window would never fit. Catch up in bounded windows: the
			// next run continues from the committed data watermark.
			plan.tailTo = plan.tailFrom + orionTailMaxSeconds
		}
		if row.Provider == upstreamProviderOpenOx && row.UsageDataUntil > 0 {
			// The provider only filters calendar days. Recheck yesterday and
			// today to pick up late settlement of estimated usage, within the
			// same bounded request budget; no synthetic hourly API requests.
			plan.tailFrom = today - 86400
		}
	}
	backfill := row.UsageBackfillCursor
	if backfill == 0 {
		backfill = cstDayStart(now - int64(backfillDays)*86400)
	}
	historyDue := !row.UsageBackfillDone && backfill < today &&
		(row.UsageBackfillNextSyncAt == 0 || row.UsageBackfillNextSyncAt <= now)
	tailBlocked := (row.UsageStatus == upstreamStatusError || row.UsageStatus == upstreamStatusReconnect) && !tailDue
	if historyDue && !tailBlocked {
		plan.backfillFrom = backfill
		plan.backfillTo = backfill + 86400
		if row.Provider == upstreamProviderNewAPI {
			// NewAPI exposes mutable OFFSET pages. Import one closed hour at a
			// time so a dense day can yield and resume without rescanning it.
			plan.backfillTo = backfill + 3600
		}
		if row.Provider == upstreamProviderTokenForce {
			// A busy whole day needs more pages than one run may request, so
			// the day never completed. Import closed one-hour windows; the
			// cursor advances after each.
			plan.backfillTo = backfill + tokenForceBackfillWindowSeconds
		}
		if row.Provider == upstreamProviderOrion {
			// One history run may request only a few cursor pages; import one
			// closed hour at a time so a busy day still completes.
			plan.backfillTo = backfill + 3600
		}
		if row.Provider == upstreamProviderTencent {
			// Before the charge delay expires, history must not mark unbilled
			// hours complete or replace their existing provisional rows.
			plan.backfillTo = min(tencentBackfillEnd(backfill, today), tencentPublishThrough(now))
		}
		if row.Provider == upstreamProviderAICodeWith {
			plan.backfillTo = backfill + aiCodeWithUsageMaxDays*86400
			if plan.backfillTo > today {
				plan.backfillTo = today
			}
		}
	}
	// Candidate only: the bounded local read below must prove yesterday exists
	// and remains unverified before making any upstream request.
	if row.Provider == upstreamProviderSub2API && (row.UsageBackfillDone || hasSub2PendingCloseout(row)) && row.UsageStatus == upstreamStatusOK &&
		(row.UsageBackfillNextSyncAt == 0 || row.UsageBackfillNextSyncAt <= now) {
		plan.backfillFrom, plan.backfillTo, plan.recentOnly = today-86400, today, true
	}
	return plan
}

func planUpstreamUsageSyncForLane(row ChannelUpstreamAccount, now int64, backfillDays int, lane upstreamUsageLane) upstreamUsageSyncPlan {
	plan := planUpstreamUsageSync(row, now, backfillDays)
	switch lane {
	case upstreamUsageLaneTail:
		plan.backfillFrom, plan.backfillTo = 0, 0
		plan.recentOnly = false
	case upstreamUsageLaneHistory:
		plan.tailFrom, plan.tailTo = 0, 0
	}
	return plan
}

func applyUpstreamUsageBackfillResult(row *ChannelUpstreamAccount, err error, now int64, s Settings, secrets ...string) {
	if errors.Is(err, context.Canceled) {
		return
	}
	row.UsageBackfillLastAttemptAt = now
	if next, paused := upstreamPauseRetryAt(err, now); paused {
		// Local queueing, local store contention or an open host circuit: the
		// history task is postponed without consuming its failure budget.
		row.UsageBackfillNextSyncAt = next
		return
	}
	if err == nil {
		row.UsageBackfillLastSuccessAt = now
		row.UsageBackfillLastError = ""
		row.UsageBackfillProgress = ""
		row.UsageBackfillConsecutiveFails = 0
		row.UsageBackfillNextSyncAt = nextUpstreamUsageBackfillAt(s, row.Domain, now, 0)
		return
	}
	row.UsageBackfillLastError = sanitizeUpstreamErrorWithSecrets(err, secrets...)
	if !hasSub2PendingCloseout(*row) {
		row.UsageBackfillProgress = ""
	}
	if upstreamUsageRateLimited(err) {
		historyStatus := upstreamStatusError
		applyUpstreamUsageRateLimit(&row.UsageBackfillConsecutiveFails, &historyStatus, &row.UsageBackfillNextSyncAt, err, now)
		return
	}
	row.UsageBackfillConsecutiveFails++
	if upstreamProvenAuthenticationFailure(err) {
		// Tail and history share one account credential. Once either lane proves
		// it invalid, isolate the whole account until an administrator replaces
		// the credential; otherwise a healthy-looking tail would retry a known
		// bad secret at its next normal deadline.
		row.UsageStatus = upstreamStatusReconnect
		row.UsageLastError = row.UsageBackfillLastError
		row.UsageNextSyncAt = upstreamAccountIsolatedUntil
		row.UsageBackfillNextSyncAt = upstreamAccountIsolatedUntil
	} else {
		row.UsageBackfillNextSyncAt = upstreamUsageFailureRetryAt(s, row.Domain, now, row.UsageBackfillConsecutiveFails, err, "history")
	}
	historyStatus := upstreamStatusError
	boundUpstreamFailure(err, now, &row.UsageBackfillConsecutiveFails, &historyStatus, &row.UsageBackfillNextSyncAt)
}

func applyUpstreamUsageBackfillYield(row *ChannelUpstreamAccount, progress string, now int64) {
	row.UsageBackfillLastAttemptAt = now
	row.UsageBackfillConsecutiveFails = 0
	row.UsageBackfillLastError = ""
	row.UsageBackfillProgress = progress
	// A budget yield is healthy progress, not an upstream failure. Continue
	// soon enough to drain history while still leaving a quiet gap between turns.
	row.UsageBackfillNextSyncAt = now + 15
}

func legacyNewAPIBackfillBudgetError() string {
	return (&upstreamUsageRunBudgetExhausted{max: upstreamUsageMaxRequestsPerRun}).Error()
}

// newAPITailYieldsAfterProgress reports whether a failure after this run
// already published hours is a quick resume (a transient timeout, network or
// 5xx error, or a local queue timeout) rather than a failure with its own
// status and backoff (authentication, rate limit, Retry-After, open circuit).
func newAPITailYieldsAfterProgress(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || upstreamRetryAt(err) > 0 {
		return false
	}
	var authErr *upstreamAuthError
	var circuit *upstreamCircuitOpenError
	if errors.As(err, &authErr) || errors.As(err, &circuit) {
		return false
	}
	var statusErr *upstreamHTTPError
	if errors.As(err, &statusErr) && statusErr.Status == http.StatusTooManyRequests {
		return false
	}
	return isUpstreamUsageTransientFailure(err) || isUpstreamLocalQueueTimeout(err)
}

func newAPITailNeedsIncrementalSync(row ChannelUpstreamAccount, now int64) bool {
	if row.UsageReviewProgress != "" || row.UsageTailMode == upstreamUsageTailModeHourly || row.UsageTailMode == upstreamUsageTailModePaged || row.UsageLastError == legacyNewAPIBackfillBudgetError() {
		return true
	}
	// A stale watermark needs forward-first hourly commits so one dense overlap
	// cannot prevent the current edge from advancing. This alone does not pin the
	// account to hourly mode; only an observed request-budget exhaustion does.
	return row.UsageDataUntil > 0 && now-row.UsageDataUntil > int64(upstreamUsageTailOverlap/time.Second)
}

func upstreamUsageRunBudgetWasExhausted(err error) bool {
	var exhausted *upstreamUsageRunBudgetExhausted
	return errors.As(err, &exhausted)
}

func normalizeLegacyNewAPIBackfillBudgetState(row *ChannelUpstreamAccount, now int64) {
	if row == nil || row.Provider != upstreamProviderNewAPI || row.UsageBackfillDone ||
		row.UsageBackfillLastError != legacyNewAPIBackfillBudgetError() {
		return
	}
	// Older images classified a healthy per-run request budget yield as a
	// failure and left the account behind exponential backoff. The checkpoint
	// implementation can safely resume that same hour, so make the inherited
	// state immediately eligible without weakening real upstream failures.
	row.UsageBackfillConsecutiveFails = 0
	row.UsageBackfillLastError = ""
	row.UsageBackfillProgress = "等待断点续传"
	row.UsageBackfillNextSyncAt = now
}

func coupleUpstreamUsageHistoryRetryToTail(row *ChannelUpstreamAccount) {
	if !row.UsageBackfillDone && row.UsageBackfillNextSyncAt < row.UsageNextSyncAt {
		row.UsageBackfillNextSyncAt = row.UsageNextSyncAt
	}
}

func (m *Monitor) persistUpstreamUsageTail(ctx context.Context, row ChannelUpstreamAccount, plan upstreamUsageSyncPlan, result *upstreamUsageResult, now int64) error {
	publishTo := plan.tailTo
	if row.Provider == upstreamProviderOrion || row.Provider == upstreamProviderTencent {
		publishTo = result.DataUntil // Do not replace hours outside the verified window.
	}
	if err := m.persistUpstreamUsageWindow(ctx, row.Domain, plan.tailFrom, publishTo, result.Hours, now); err != nil {
		result.DataUntil = 0 // Failed commit must never advance the watermark.
		return err
	}
	return nil
}

// switchNewAPITailToHourly handles a single-window NewAPI tail that no longer
// fits one bounded round: the account moves to hourly commits. That is a
// scheduling decision, not an upstream failure: counting it pushed the next
// (hourly) attempt behind the failure backoff for hours (xiaoyaoxx.cn,
// 2026-12-02). Nothing was published; the caller resumes shortly.
func switchNewAPITailToHourly(row *ChannelUpstreamAccount, err error) bool {
	if row.Provider != upstreamProviderNewAPI || newAPIUsesQuotaData(*row) || !upstreamUsageRunBudgetWasExhausted(err) {
		return false
	}
	row.UsageTailMode = upstreamUsageTailModeHourly
	return true
}

// applyUpstreamUsageTailOutcome records a tail run. A budget switch keeps the
// watermark, status and failure count exactly as they were; the hourly run
// moments from now reports the real outcome.
func (m *Monitor) applyUpstreamUsageTailOutcome(row *ChannelUpstreamAccount, result upstreamUsageResult, err error, yielded, budgetSwitch bool, now int64, secrets ...string) {
	if budgetSwitch {
		row.UsageLastAttemptAt = now
		row.UsageNextSyncAt = now + 15
		if row.Provider == upstreamProviderTencent {
			row.UsageReviewProgress = errTencentBillPending.Error()
		}
		return
	}
	m.applyUpstreamUsageTailProgress(row, result, err, yielded, now, secrets...)
}

func (m *Monitor) applyUpstreamUsageTailProgress(row *ChannelUpstreamAccount, result upstreamUsageResult, err error, yielded bool, now int64, secrets ...string) {
	if row.Provider == upstreamProviderOrion && yielded {
		// Durable staging is not a public success: retain the last watermark.
		row.UsageLastAttemptAt = now
		row.UsageStatus, row.UsageLastError = upstreamStatusPending, ""
		row.UsageConsecutiveFails = 0
	} else {
		applyUpstreamUsageResult(row, result, err, now, m.cfg, secrets...)
	}
	if yielded || (row.Provider == upstreamProviderOrion && err == nil && result.DataUntil < now-60) {
		row.UsageNextSyncAt = now + 15
	} else if err != nil {
		// Couple deadlines, not health counters; history cannot bypass tail.
		coupleUpstreamUsageHistoryRetryToTail(row)
	}
}

func (m *Monitor) syncStoredUpstreamUsage(ctx context.Context, domain string) (ChannelUpstreamAccount, error) {
	return m.syncStoredUpstreamUsageWithPriority(ctx, domain, false, upstreamUsageLaneAuto)
}

func (m *Monitor) syncStoredUpstreamUsageLaneBackground(ctx context.Context, domain string, lane upstreamUsageLane) (ChannelUpstreamAccount, error) {
	return m.syncStoredUpstreamUsageWithPriority(ctx, domain, true, lane)
}

// saveRotatedUpstreamCredential stores a refreshed Sub2API/TokenForce
// credential as soon as the refresh returns. The provider has already
// consumed the previous refresh token; the end-of-run write is skipped when the
// run is cancelled (release restart, closed admin page), which used to leave
// only the consumed token and isolate the account. Only the credential columns
// are written here, and row is updated in memory so a later full-row write
// keeps the new credential. The write is detached from cancellation and
// bounded, like the funds path.
// keepRotatedUpstreamCredential saves updated when the call rotated the
// credential and passes the call's own result through otherwise.
func (m *Monitor) keepRotatedUpstreamCredential(ctx context.Context, row *ChannelUpstreamAccount, previous, updated any, result upstreamUsageResult, syncErr error) (upstreamUsageResult, error) {
	if previous == updated {
		return result, syncErr
	}
	if err := m.saveRotatedUpstreamCredential(ctx, row, updated); err != nil {
		return upstreamUsageResult{}, err
	}
	return result, syncErr
}

func (m *Monitor) saveRotatedUpstreamCredential(ctx context.Context, row *ChannelUpstreamAccount, credential any) error {
	sealed, err := m.sealUpstreamCredential(row.Domain, row.Provider, credential)
	if err != nil {
		return err
	}
	row.Credential, row.CredentialVersion = sealed, upstreamCredentialVersion
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), upstreamCredentialLocalWriteTimeout)
	defer cancel()
	return m.queuedWriteStore().WithContext(writeCtx).Model(&ChannelUpstreamAccount{}).
		Where("domain = ? AND provider = ?", row.Domain, row.Provider).
		Updates(map[string]any{"credential": sealed, "credential_version": upstreamCredentialVersion}).Error
}

func upstreamUsageLocalCommitContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		// The read budget is exhausted, but durable checkpoints and the next local
		// schedule still need a bounded SQLite commit. This detached context is
		// local-only and must never be used for another upstream request.
		return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	}
	return ctx, func() {}
}

func (m *Monitor) syncStoredUpstreamUsageWithPriority(ctx context.Context, domain string, background bool, lane upstreamUsageLane) (ChannelUpstreamAccount, error) {
	var release func()
	var err error
	if background {
		release, err = m.tryAcquireUpstreamAccountBackground(domain)
	} else {
		release, err = m.acquireUpstreamAccountAdmin(ctx, domain)
	}
	if err != nil {
		return ChannelUpstreamAccount{Domain: domain}, err
	}
	defer release()
	var row ChannelUpstreamAccount
	if loadErr := m.storeDB.WithContext(ctx).First(&row, "domain = ?", domain).Error; loadErr != nil {
		return row, loadErr
	}
	if !row.Enabled || !row.UsageSyncEnabled {
		return row, fmt.Errorf("该上游账户未启用使用日志同步")
	}
	now := time.Now().Unix()
	normalizeLegacyNewAPIBackfillBudgetState(&row, now)
	selectNewAPIUsageAdapter(m.cfg, &row)
	if row.Provider != upstreamProviderNewAPI && row.Provider != upstreamProviderSub2API && row.Provider != upstreamProviderAICodeWith && row.Provider != upstreamProviderTokenForce && row.Provider != upstreamProviderOpenOx && row.Provider != upstreamProviderOrion && row.Provider != upstreamProviderVolcengine && row.Provider != upstreamProviderTencent {
		err := fmt.Errorf("%s 暂未验证公开使用日志接口，未自动读取日志", upstreamProviderName(row.Provider))
		row.UsageStatus = upstreamStatusUnsupported
		row.UsageLastAttemptAt = now
		row.UsageLastError = err.Error()
		row.UsageNextSyncAt = 0
		if persistErr := m.persistUpstreamAccount(ctx, &row); persistErr != nil {
			return row, fmt.Errorf("保存不支持状态失败: %w", persistErr)
		}
		return row, err
	}
	credential, err := m.credentialForAccount(row)
	if err != nil {
		applyUpstreamUsageResult(&row, upstreamUsageResult{}, &upstreamAuthError{err: err}, now, m.cfg)
		if persistErr := m.persistUpstreamAccount(ctx, &row); persistErr != nil {
			return row, fmt.Errorf("保存凭据错误状态失败: %w", persistErr)
		}
		return row, err
	}
	if cred, ok := credential.(aiCodeWithCredential); ok && row.Provider == upstreamProviderAICodeWith {
		err = m.syncStoredAICodeWithUsage(ctx, &row, cred, now, lane)
		if persistErr := m.persistUpstreamAccount(ctx, &row); persistErr != nil {
			return row, persistErr
		}
		if err != nil {
			return row, storedSyncError(sanitizeUpstreamErrorWithSecrets(err, upstreamCredentialSecrets(cred)...), upstreamRetryAt(err), err)
		}
		return row, nil
	}
	secrets := upstreamCredentialSecrets(credential)
	var syncUsage func(context.Context, int64, int64, *upstreamUsageRequestPacer) (upstreamUsageResult, error)
	switch cred := credential.(type) {
	case orionCredential:
		if row.Provider != upstreamProviderOrion {
			return row, fmt.Errorf("Orion 凭据与供应商不匹配")
		}
		syncUsage = func(callCtx context.Context, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
			return fetchOrionUsageWindow(callCtx, m.channelUpstreamUsageHTTPClient(), row, cred, from, to, pacer)
		}
	case volcengineCredential, tencentCredential:
		syncUsage, err = m.cloudBillUsageSync(row, cred)
		if err != nil {
			return row, err
		}
	case openOxCredential:
		if row.Provider != upstreamProviderOpenOx {
			return row, fmt.Errorf("OpenOx 凭据与供应商不匹配")
		}
		syncUsage = func(callCtx context.Context, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
			return fetchOpenOxUsageWindow(callCtx, m.channelUpstreamUsageHTTPClient(), row, cred, from, to, pacer)
		}
	case newAPICredential:
		if row.Provider != upstreamProviderNewAPI {
			return row, fmt.Errorf("%s 凭据与供应商不匹配", upstreamProviderName(row.Provider))
		}
		syncUsage = func(callCtx context.Context, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
			return m.syncNewAPIUsage(callCtx, row, cred, from, to, pacer)
		}
	case sub2APICredential:
		if row.Provider != upstreamProviderSub2API {
			return row, fmt.Errorf("%s 凭据与供应商不匹配", upstreamProviderName(row.Provider))
		}
		current := cred
		adapter := row.UsageAdapter
		syncUsage = func(callCtx context.Context, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
			result, updated, syncErr := syncSub2APIUsage(callCtx, m.channelUpstreamUsageHTTPClient(), row, current, from, to, pacer, adapter)
			result, syncErr = m.keepRotatedUpstreamCredential(callCtx, &row, current, updated, result, syncErr)
			current = updated
			credential = current
			secrets = upstreamCredentialSecrets(current)
			if syncErr == nil && result.Adapter != "" {
				adapter = result.Adapter
			}
			return result, syncErr
		}
	case tokenForceCredential:
		if row.Provider != upstreamProviderTokenForce {
			return row, fmt.Errorf("%s 凭据与供应商不匹配", upstreamProviderName(row.Provider))
		}
		current := cred
		syncUsage = func(callCtx context.Context, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
			result, updated, syncErr := syncTokenForceUsage(callCtx, m.channelUpstreamUsageHTTPClient(), row, current, from, to, pacer)
			result, syncErr = m.keepRotatedUpstreamCredential(callCtx, &row, current, updated, result, syncErr)
			current = updated
			credential = current
			secrets = upstreamCredentialSecrets(current)
			return result, syncErr
		}
	default:
		return row, fmt.Errorf("%s 凭据格式无效", upstreamProviderName(row.Provider))
	}
	backfillDays := upstreamUsageBackfillDays(m.cfg)
	if row.Provider == upstreamProviderTokenForce && backfillDays > 7 {
		// The console enforces a seven-day unfiltered query range. Until the
		// provider publishes a stable API contract, do not silently probe older
		// history or create a permanent retry loop.
		backfillDays = 7
	}
	if row.Provider == upstreamProviderOrion && lane != upstreamUsageLaneHistory && row.UsageDataUntil > 0 {
		// An hour the tail never committed (e.g. skipped before a fix) is
		// re-read by moving the watermark back to it; the tail then walks
		// forward one hour per run and republishes the following hours.
		gap, found, gapErr := m.orionEarliestMissingHour(ctx, row, now)
		if gapErr != nil {
			return row, gapErr
		}
		if found && gap < row.UsageDataUntil {
			row.UsageDataUntil = gap
		}
	}
	plan := planUpstreamUsageSyncForLane(row, now, backfillDays, lane)
	planNewAPIQuotaDataWindows(row, &plan, now)
	plan, err = m.prioritizeSub2RecentUsage(ctx, row, now, plan)
	if err == nil {
		plan, err = m.prioritizeCloudBillSettlement(ctx, row, now, plan)
	}
	if err != nil {
		if hasSub2PendingCloseout(row) && !errors.Is(err, context.Canceled) {
			applyUpstreamUsageBackfillResult(&row, err, now, m.cfg, secrets...)
			persistCtx, cancel := upstreamUsageLocalCommitContext(ctx)
			defer cancel()
			if saveErr := m.persistUpstreamAccount(persistCtx, &row); saveErr != nil {
				return row, saveErr
			}
		}
		return row, err
	}
	if plan.closeoutResolved {
		if err := m.setSub2CloseoutProgress(ctx, &row, ""); err != nil {
			return row, err
		}
	}
	if !background && plan.tailTo <= plan.tailFrom && plan.backfillTo <= plan.backfillFrom {
		// The admin action observes the same isolation/backoff as the worker.
		// Report a deferred check, not success; do not persist a no-op as a new
		// attempt or change the existing cursor and failure evidence.
		return row, deferredUpstreamUsageSync(row, now)
	}
	requestBudget := upstreamUsageRequestBudget(row.Provider, lane)
	pacer := newUpstreamUsageRequestPacer(requestBudget, upstreamUsageRequestInterval)
	operationRetryAt := int64(0)
	if row.UsageBackfillCursor == 0 {
		row.UsageBackfillCursor = cstDayStart(now - int64(backfillDays)*86400)
	}
	// Tail is the primary freshness contract. When both lanes are due it runs
	// first; only a successful, atomically persisted tail permits history.
	result := upstreamUsageResult{DataUntil: row.UsageDataUntil}
	tailRan := plan.tailTo > plan.tailFrom
	tailPersisted := false
	tailYielded := false
	tailBudgetSwitch := false
	historyRan := false
	if tailRan {
		// NewAPI 先用单窗口查询保持低流量账户每轮只请求一次。仅当水位
		// 已滞后，或该账户曾真实触发单轮请求上限，才按小时增量提交。
		// 预算耗尽会持久切换到 hourly 模式，避免高流量账户每轮在
		// 整段失败和增量恢复之间震荡。
		if probeErr := upstreamProbeBeforeRetry(ctx, m, row, "usage", row.UsageStatus, row.UsageConsecutiveFails); probeErr != nil {
			err = probeErr
		} else if orionCred, ok := credential.(orionCredential); ok && row.Provider == upstreamProviderOrion {
			result, tailYielded, err = m.syncOrionUsageCheckpoint(ctx, row, orionCred, "tail", plan.tailFrom, plan.tailTo, pacer)
		} else if newAPICred, ok := credential.(newAPICredential); ok && row.Provider == upstreamProviderNewAPI && !newAPIUsesQuotaData(row) && newAPITailNeedsIncrementalSync(row, now) {
			var enterPaged bool
			result, tailYielded, enterPaged, err = m.syncNewAPITailIncremental(ctx, row, newAPICred, plan.tailFrom, plan.tailTo, now, pacer)
			tailPersisted = err == nil
			if enterPaged {
				row.UsageTailMode = upstreamUsageTailModePaged
			}
		} else {
			result, err = syncUsage(ctx, plan.tailFrom, plan.tailTo, pacer)
			if err != nil {
				// A failed single-window read saved nothing; only the hourly
				// incremental path reports committed progress with an error.
				result.DataUntil = 0
			}
			if errors.Is(err, errTencentBillPending) || switchNewAPITailToHourly(&row, err) {
				err, tailBudgetSwitch = nil, true
			}
		}
		if errors.Is(err, context.Canceled) {
			return row, err
		}
		operationRetryAt = upstreamRetryAt(err)
		if err == nil && !tailPersisted && !tailYielded && !tailBudgetSwitch {
			err = m.persistUpstreamUsageTail(ctx, row, plan, &result, now)
		}
		if errors.Is(err, context.Canceled) {
			return row, err
		}
	}
	if tailRan {
		m.applyUpstreamUsageTailOutcome(&row, result, err, tailYielded, tailBudgetSwitch, now, secrets...)
	}
	if err == nil && !tailYielded && !tailBudgetSwitch && plan.backfillTo > plan.backfillFrom &&
		(pacer.maxRequests <= 0 || pacer.calls < pacer.maxRequests) {
		historyRan = true
		if row.Provider == upstreamProviderSub2API && plan.recentOnly {
			if err := m.pinSub2Closeout(ctx, &row, plan); err != nil {
				return row, err
			}
		}
		if probeErr := upstreamProbeBeforeRetry(ctx, m, row, "usage_history", upstreamStatusError, row.UsageBackfillConsecutiveFails); probeErr != nil {
			applyUpstreamUsageBackfillResult(&row, probeErr, now, m.cfg, secrets...)
			err = probeErr
		} else if row.Provider == upstreamProviderNewAPI && !newAPIUsesQuotaData(row) {
			cursor := plan.backfillFrom
			today := cstDayStart(now)
			for cursor < today {
				windowTo := cursor + 3600
				history, progress, complete, historyErr := m.syncNewAPIUsageBackfillWindow(ctx, row, credential.(newAPICredential), cursor, windowTo, pacer)
				if errors.Is(historyErr, context.Canceled) {
					return row, historyErr
				}
				if retryAt := upstreamRetryAt(historyErr); retryAt > operationRetryAt {
					operationRetryAt = retryAt
				}
				if historyErr != nil {
					applyUpstreamUsageBackfillResult(&row, historyErr, now, m.cfg, secrets...)
					err = historyErr
					break
				}
				if !complete {
					applyUpstreamUsageBackfillYield(&row, progress, now)
					break
				}
				if historyErr = m.persistNewAPIUsageBackfillWindow(ctx, row.Domain, cursor, windowTo, history.Hours, now); historyErr != nil {
					if errors.Is(historyErr, context.Canceled) {
						return row, historyErr
					}
					applyUpstreamUsageBackfillResult(&row, historyErr, now, m.cfg, secrets...)
					err = historyErr
					break
				}
				applyUpstreamUsageBackfillResult(&row, nil, now, m.cfg, secrets...)
				cursor = windowTo
				row.UsageBackfillCursor = cursor
				row.UsageBackfillDone = cursor >= today
				if row.UsageBackfillDone {
					row.UsageBackfillNextSyncAt = 0
					break
				}
			}
		} else if row.Provider == upstreamProviderTokenForce {
			err = m.syncTokenForceHistoryWindows(ctx, &row, plan, now, pacer, syncUsage, &operationRetryAt, func() []string { return secrets })
			if errors.Is(err, context.Canceled) {
				return row, err
			}
		} else if orionCred, ok := credential.(orionCredential); ok && row.Provider == upstreamProviderOrion {
			err = m.syncOrionHistoryCheckpoint(ctx, &row, orionCred, plan, now, pacer, &operationRetryAt, secrets...)
			if errors.Is(err, context.Canceled) {
				return row, err
			}
		} else {
			err = m.syncUsageHistoryWindow(ctx, &row, plan, now, pacer, syncUsage, &operationRetryAt, secrets...)
			if errors.Is(err, context.Canceled) {
				return row, err
			}
		}
	} else if err == nil && tailRan {
		row.UsageBackfillDone = row.UsageBackfillCursor >= cstDayStart(now)
	}
	persistCtx, persistCancel := upstreamUsageLocalCommitContext(ctx)
	defer persistCancel()
	var persistErr error
	if row.Provider == upstreamProviderSub2API || row.Provider == upstreamProviderTokenForce {
		// Sub2API rotates refresh tokens. Persist the newest token even when the
		// subsequent usage query fails, otherwise the next run may replay a
		// consumed refresh token and isolate an otherwise healthy account.
		persistErr = m.persistSyncedUpstreamAccount(persistCtx, &row, credential)
	} else {
		persistErr = m.persistUpstreamAccount(persistCtx, &row)
	}
	if persistErr != nil {
		return row, persistErr
	}
	if err != nil {
		message := row.UsageBackfillLastError
		if tailRan && !historyRan {
			message = row.UsageLastError
		}
		if message == "" {
			message = sanitizeUpstreamErrorWithSecrets(err, secrets...)
		}
		return row, storedSyncError(message, operationRetryAt, err)
	}
	return row, nil
}

func (m *Monitor) syncUsageHistoryWindow(ctx context.Context, row *ChannelUpstreamAccount, plan upstreamUsageSyncPlan, now int64, pacer *upstreamUsageRequestPacer, syncUsage upstreamUsageWindowFetch, operationRetryAt *int64, secrets ...string) error {
	history, historyErr := syncUsage(ctx, plan.backfillFrom, plan.backfillTo, pacer)
	if errors.Is(historyErr, context.Canceled) {
		return historyErr
	}
	if retryAt := upstreamRetryAt(historyErr); retryAt > *operationRetryAt {
		*operationRetryAt = retryAt
	}
	if historyErr == nil {
		if row.Provider == upstreamProviderTencent {
			plan.backfillTo = min(plan.backfillTo, history.DataUntil)
		}
		historyErr = m.persistUpstreamUsageWindow(ctx, row.Domain, plan.backfillFrom, plan.backfillTo, history.Hours, now)
	}
	if errors.Is(historyErr, context.Canceled) {
		return historyErr
	}
	if errors.Is(historyErr, errTencentBillPending) {
		applyUpstreamUsageBackfillYield(row, errTencentBillPending.Error(), now)
	} else if historyErr != nil {
		// Tail health and schedule remain successful. Only history receives an
		// independent exponential backoff, so today's spend stays fresh.
		applyUpstreamUsageBackfillResult(row, historyErr, now, m.cfg, secrets...)
		return historyErr
	} else {
		applyUpstreamUsageBackfillResult(row, nil, now, m.cfg, secrets...)
		if !plan.recentOnly {
			row.UsageBackfillCursor = plan.backfillTo
			row.UsageBackfillDone = row.UsageBackfillCursor >= cstDayStart(now)
		}
		if row.UsageBackfillDone {
			row.UsageBackfillNextSyncAt = 0
		}
	}
	return nil
}

func (m *Monitor) syncDueUpstreamUsage(ctx context.Context) {
	if !m.cfg.UpstreamUsageSyncEnabled {
		return
	}
	now := time.Now().Unix()
	limit := upstreamMaxConcurrency(m.cfg)
	// 读取较宽的本地候选集，真正发起的同步仍受 limit 严格限制。这样排序
	// 最前的账户若正被管理员保存/其他 lane 占用，可以跳过它继续服务后续
	// Tail，不会因为默认并发 1 而每 10 秒重复撞同一个 busy gate。
	const candidateLimit = 50
	// Tail 是新鲜度合同：默认先跑 Tail；只有连续批次配额已满且
	// 最老 Tail 仍在宽限内，才允许一个有界历史批次让路。
	rows, err := m.loadDueUpstreamUsageAccountsForLane(ctx, now, candidateLimit, upstreamUsageLaneTail)
	if err != nil {
		slog.Warn("读取待同步上游使用日志失败", "err", err)
		return
	}
	lane := upstreamUsageLaneTail
	if len(rows) > 0 && shouldRunUpstreamUsageHistoryFairness(now, rows[0], m.upstreamUsageTailBatches.Load()) {
		historyRows, historyErr := m.loadDueUpstreamUsageAccountsForLane(ctx, now, candidateLimit, upstreamUsageLaneHistory)
		if historyErr != nil {
			slog.Warn("读取待补全上游历史日志失败", "err", historyErr)
			return
		}
		if len(historyRows) > 0 {
			lane, rows = upstreamUsageLaneHistory, historyRows
		}
	}
	if len(rows) == 0 {
		lane = upstreamUsageLaneHistory
		rows, err = m.loadDueUpstreamUsageAccountsForLane(ctx, now, candidateLimit, lane)
		if err != nil {
			slog.Warn("读取待补全上游历史日志失败", "err", err)
			return
		}
	}
	attempted := m.runDueUpstreamUsageAccounts(ctx, rows, lane, limit)
	if lane == upstreamUsageLaneHistory {
		// 即使候选恰好 busy，也只消耗本次公平令牌；下轮先回到 Tail。
		m.upstreamUsageTailBatches.Store(0)
	} else if attempted > 0 {
		m.upstreamUsageTailBatches.Add(1)
	}
}

func shouldRunUpstreamUsageHistoryFairness(now int64, oldestTail ChannelUpstreamAccount, completedTailBatches uint64) bool {
	if completedTailBatches < upstreamUsageHistoryFairnessTailBatches || oldestTail.UsageNextSyncAt <= 0 {
		return false
	}
	return now-oldestTail.UsageNextSyncAt <= int64(upstreamUsageTailOverdueGuard/time.Second)
}

func (m *Monitor) loadDueUpstreamUsageAccounts(ctx context.Context, now int64, limit int) ([]ChannelUpstreamAccount, error) {
	// 兼容既有测试/调用者：合并视图仍按 Tail 优先；无 Tail 才返回历史。
	rows, err := m.loadDueUpstreamUsageAccountsForLane(ctx, now, limit, upstreamUsageLaneTail)
	if err != nil || len(rows) > 0 {
		return rows, err
	}
	return m.loadDueUpstreamUsageAccountsForLane(ctx, now, limit, upstreamUsageLaneHistory)
}

func (m *Monitor) loadDueUpstreamUsageAccountsForLane(ctx context.Context, now int64, limit int, lane upstreamUsageLane) ([]ChannelUpstreamAccount, error) {
	if limit <= 0 || limit > 50 {
		limit = 1
	}
	var rows []ChannelUpstreamAccount
	if lane == upstreamUsageLaneTail {
		err := m.storeDB.WithContext(ctx).Where(`enabled = ? AND usage_sync_enabled = ?
			AND (usage_next_sync_at = 0 OR usage_next_sync_at <= ?)`, true, true, now).Where(upstreamSyncNotPausedSQL).
			Order("usage_next_sync_at ASC, domain ASC").Limit(limit).Find(&rows).Error
		return rows, err
	}
	legacyBudgetError := legacyNewAPIBackfillBudgetError()
	err := m.storeDB.WithContext(ctx).Where(`enabled = ? AND usage_sync_enabled = ? AND (
		(usage_backfill_done = ? AND (usage_backfill_next_sync_at = 0 OR usage_backfill_next_sync_at <= ?)
			AND usage_status = ?)
		OR (provider = ? AND usage_backfill_done = ? AND usage_backfill_last_error = ?)
		OR (provider = ? AND usage_backfill_done = ? AND usage_backfill_cursor > 0
			AND usage_backfill_cursor < ? AND usage_status = ?
			AND (usage_backfill_next_sync_at = 0 OR usage_backfill_next_sync_at <= ?))
		OR (provider = ? AND usage_status = ?
			AND (usage_backfill_next_sync_at = 0 OR usage_backfill_next_sync_at <= ?)
			AND (usage_backfill_progress LIKE ? OR (usage_backfill_done = ? AND `+sub2UnverifiedYesterdaySQL+`)))
	)`, true, true, false, now, upstreamStatusOK,
		upstreamProviderNewAPI, false, legacyBudgetError,
		upstreamProviderAICodeWith, true, cstDayStart(now), upstreamStatusOK, now,
		upstreamProviderSub2API, upstreamStatusOK, now, sub2CloseoutProgressPrefix+"%", true,
		cstDayStart(now)-86400, cstDayStart(now), cstDayStart(now)-86400, cstDayStart(now),
		cstDayStart(now), cstDayStart(now)-86400).Where(upstreamSyncNotPausedSQL).
		Where("provider <> ? OR usage_backfill_cursor < ?", upstreamProviderTencent, tencentPublishThrough(now)).
		Order("usage_backfill_next_sync_at ASC, domain ASC").
		Limit(limit).Find(&rows).Error
	return rows, err
}

type dueUpstreamUsageResult struct {
	row    ChannelUpstreamAccount
	synced ChannelUpstreamAccount
	err    error
}

func (m *Monitor) runDueUpstreamUsageAccounts(ctx context.Context, rows []ChannelUpstreamAccount, lane upstreamUsageLane, limit int) int {
	if limit < 1 {
		limit = 1
	}
	if limit > 2 {
		limit = 2
	}
	results := make(chan dueUpstreamUsageResult, limit)
	next, active, attempted := 0, 0, 0
	launch := func(row ChannelUpstreamAccount) {
		active++
		go func() { // background-guard: body runs in runGuarded and always sends a result
			syncCtx, cancel := context.WithTimeout(ctx, upstreamUsageOperationTimeoutForAccount(m.cfg, lane, row.Provider))
			defer cancel()
			result := dueUpstreamUsageResult{row: row, err: errBackgroundTaskPanicked}
			m.runGuarded("upstream_usage_sync", func() { result.synced, result.err = m.syncStoredUpstreamUsageLaneBackground(syncCtx, row.Domain, lane) })
			results <- result
		}()
	}
	fill := func() {
		for next < len(rows) && attempted+active < limit && ctx.Err() == nil {
			launch(rows[next])
			next++
		}
	}
	fill()
	for active > 0 {
		result := <-results
		active--
		if errors.Is(result.err, errUpstreamAccountBusy) {
			// busy 是本地调度让路，不消耗本轮真实同步名额。
			fill()
			continue
		}
		attempted++
		if result.err != nil {
			if reason, yielded := upstreamSyncYieldReason(result.err); yielded {
				slog.Info("上游使用日志同步暂缓，稍后自动重试", "domain", result.row.Domain, "lane", lane, "reason", reason)
				fill()
				continue
			}
			message := result.synced.UsageLastError
			if lane == upstreamUsageLaneHistory || message == "" {
				message = result.synced.UsageBackfillLastError
			}
			if message == "" {
				message = sanitizeUpstreamError(result.err)
			}
			slog.Warn("上游使用日志同步失败", "domain", result.row.Domain, "provider", result.row.Provider, "lane", lane, "err", message)
		}
		fill()
	}
	return attempted
}

// syncChannelUpstreamUsageHandler 是管理员明确触发的单账户日志同步。它只请求
// 已开启日志同步且经过适配的 NewAPI/Sub2API/AICodeWith 账户；不接受任何 URL、凭据或时间范围，避免把该接口
// 变成任意外部请求代理。
func (m *Monitor) syncChannelUpstreamUsageHandler(c *gin.Context) {
	if !m.cfg.UpstreamUsageSyncEnabled {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "上游消费同步处于灰度关闭状态"})
		return
	}
	m.serveChannelUpstreamSync(c, upstreamUsageOperationTimeout(m.cfg), m.syncStoredUpstreamUsage,
		"同步上游使用日志失败", func(row ChannelUpstreamAccount) string {
			if row.UsageLastError != "" {
				return row.UsageLastError
			}
			return row.UsageBackfillLastError
		})
}
