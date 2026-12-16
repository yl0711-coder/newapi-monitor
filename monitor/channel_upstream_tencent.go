package monitor

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Tencent Cloud is a cloud vendor, not a relay panel. Balance and cost come
// from the billing API 3.0 (SecretId/SecretKey, TC3-HMAC-SHA256 signature).
//
// TokenHub pay-as-you-go usage is settled hourly: each bill row covers exactly
// one clock hour of one model and token kind, so usage is stored as real hours.
const (
	upstreamProviderTencent     = "tencent"
	upstreamUsageAdapterTencent = "tencent_bill_hour"
	// tencentTokenHubProduct is the BusinessCode of TokenHub in the bill; the
	// account's other cloud products are not upstream cost.
	tencentTokenHubProduct = "p_lmp"
	// An hour is charged up to about 4.5 hours after it ends (2026-11 bill).
	// Newer hours are left out instead of being published as zero cost.
	tencentBillDelaySeconds = 6 * 3600
	// Recent days are re-read and stay provisional until 24 hours after the hour.
	tencentTailDays      = 2
	tencentSettleSeconds = 86400
	// Every read costs a whole bill month and charges arrive once an hour.
	tencentUsageSyncMinutes = 60

	tencentBillingService = "billing"
	tencentBillingVersion = "2018-07-09"
	tencentBillPageSize   = 300 // Documented maximum.
	tencentBillMaxPages   = 55  // Must fit one sync run (upstreamUsageMaxRequestsPerRun).
	tencentSecretMaxLen   = 256
	tencentContentType    = "application/json; charset=utf-8"
	tencentSignedHeaders  = "content-type;host;x-tc-action"
)

type tencentCredential struct {
	SecretID  string `json:"secret_id"`
	SecretKey string `json:"secret_key"`
}

// Variables only so tests can point at a local server and pin the clock.
var (
	tencentBillingEndpoint = "https://billing.tencentcloudapi.com/"
	tencentNow             = func() time.Time { return time.Now().UTC() }
)

// tencentAuthorization implements the documented TC3-HMAC-SHA256 signature for
// a JSON POST to "/". The scope date is the UTC date of the timestamp.
func tencentAuthorization(cred tencentCredential, service, host, action string, payload []byte, at time.Time) string {
	date := at.UTC().Format("2006-01-02")
	canonical := strings.Join([]string{
		http.MethodPost, "/", "",
		"content-type:" + tencentContentType + "\nhost:" + host + "\nx-tc-action:" + strings.ToLower(action) + "\n",
		tencentSignedHeaders, volcengineHash(payload),
	}, "\n")
	scope := date + "/" + service + "/tc3_request"
	toSign := strings.Join([]string{"TC3-HMAC-SHA256", strconv.FormatInt(at.Unix(), 10), scope, volcengineHash([]byte(canonical))}, "\n")
	key := volcengineHMAC([]byte("TC3"+cred.SecretKey), date)
	key = volcengineHMAC(key, service)
	key = volcengineHMAC(key, "tc3_request")
	return "TC3-HMAC-SHA256 Credential=" + cred.SecretID + "/" + scope + ", SignedHeaders=" + tencentSignedHeaders +
		", Signature=" + hex.EncodeToString(volcengineHMAC(key, toSign))
}

// tencentAPIError classifies a documented error code. Only the code is kept:
// messages may echo request data. The API reports errors with HTTP 200.
func tencentAPIError(action, code string) error {
	err := fmt.Errorf("腾讯云 %s 返回错误 %s", action, sanitizeVolcengineCode(code))
	switch {
	case code == "AuthFailure.SignatureExpire":
		// The local clock is off; new keys would not help.
		return fmt.Errorf("%w（本机时间与腾讯云相差超过 5 分钟）", err)
	case code == "AuthFailure" || strings.HasPrefix(code, "AuthFailure."),
		code == "UnauthorizedOperation" || strings.HasPrefix(code, "UnauthorizedOperation."):
		return &upstreamAuthError{err: err}
	case code == "RequestLimitExceeded" || strings.HasPrefix(code, "RequestLimitExceeded."):
		return &upstreamHTTPError{Status: http.StatusTooManyRequests, Message: err.Error()}
	case code == "InternalError" || strings.HasPrefix(code, "InternalError."), code == "ServiceUnavailable":
		return &upstreamHTTPError{Status: http.StatusServiceUnavailable, Message: err.Error()}
	}
	return err
}

func tencentCall(ctx context.Context, client *http.Client, cred tencentCredential, action string, body, target any) error {
	if strings.TrimSpace(cred.SecretID) == "" || strings.TrimSpace(cred.SecretKey) == "" {
		return &upstreamAuthError{err: fmt.Errorf("腾讯云 SecretId/SecretKey 为空，请重新填写")}
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tencentBillingEndpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	now := tencentNow()
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "NexusAPI-Monitor/1.0")
	req.Header.Set("Content-Type", tencentContentType)
	req.Header.Set("X-TC-Action", action)
	req.Header.Set("X-TC-Version", tencentBillingVersion)
	req.Header.Set("X-TC-Timestamp", strconv.FormatInt(now.Unix(), 10))
	req.Header.Set("Authorization", tencentAuthorization(cred, tencentBillingService, req.URL.Host, action, payload, now))
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("连接上游失败: %w", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamResponseBody+1))
	if err != nil {
		return fmt.Errorf("读取上游响应失败: %w", err)
	}
	if len(data) > maxUpstreamResponseBody {
		return fmt.Errorf("上游响应超过安全上限")
	}
	var envelope struct {
		Response json.RawMessage `json:"Response"`
	}
	var failure struct {
		Error *struct {
			Code string `json:"Code"`
		} `json:"Error"`
	}
	valid := json.Unmarshal(data, &envelope) == nil && len(envelope.Response) > 0 && string(envelope.Response) != "null" &&
		json.Unmarshal(envelope.Response, &failure) == nil
	if valid && failure.Error != nil {
		return tencentAPIError(action, failure.Error.Code)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		httpErr := &upstreamHTTPError{Status: resp.StatusCode}
		if upstreamResponseHasRetryAfter(resp.StatusCode, resp.Header.Get("Retry-After")) {
			httpErr.RetryAt = parseUpstreamRetryAfter(resp.Header.Get("Retry-After"), time.Now()).Unix()
		}
		if resp.StatusCode == http.StatusUnauthorized {
			return &upstreamAuthError{err: httpErr}
		}
		return httpErr
	}
	if !valid {
		return fmt.Errorf("腾讯云 %s 响应结构无效", action)
	}
	if json.Unmarshal(envelope.Response, target) != nil {
		return fmt.Errorf("腾讯云 %s 响应字段无法解析", action)
	}
	return nil
}

// readTencentBalance reads the spendable balance. The API reports fen (1/100
// CNY); it is stored as CNY face value, unit 1. It may be negative in arrears.
func readTencentBalance(ctx context.Context, client *http.Client, cred tencentCredential) (upstreamBalanceResult, int64, error) {
	var result struct {
		Uin         int64    `json:"Uin"`
		RealBalance *float64 `json:"RealBalance"`
	}
	if err := tencentCall(ctx, client, cred, "DescribeAccountBalance", struct{}{}, &result); err != nil {
		return upstreamBalanceResult{}, 0, err
	}
	if result.RealBalance == nil {
		return upstreamBalanceResult{}, 0, fmt.Errorf("腾讯云可用余额缺失，未写入余额")
	}
	amount := math.Round(*result.RealBalance) / 100
	return upstreamBalanceResult{BalanceUSD: amount, BalanceRaw: amount, BalanceUnit: tokenForceLedgerUnit}, result.Uin, nil
}

// tencentBillComponent keeps amounts as the decimal strings in the bill.
type tencentBillComponent struct {
	RealCost       string `json:"RealCost"` // after discount, before vouchers
	UsedAmount     string `json:"UsedAmount"`
	UsedAmountUnit string `json:"UsedAmountUnit"`
}

type tencentBillItem struct {
	ID           string                 `json:"Id"`
	BusinessCode string                 `json:"BusinessCode"`
	FeeBeginTime string                 `json:"FeeBeginTime"`
	FeeEndTime   string                 `json:"FeeEndTime"`
	Components   []tencentBillComponent `json:"ComponentSet"`
}

type tencentBillPage struct {
	Items []tencentBillItem `json:"DetailSet"`
	Total *int              `json:"Total"`
}

func fetchTencentBillPage(ctx context.Context, client *http.Client, cred tencentCredential, month, businessCode string, offset int, pacer *upstreamUsageRequestPacer) (tencentBillPage, error) {
	page := tencentBillPage{}
	if err := pacer.beforeRequest(ctx); err != nil {
		return page, err
	}
	body := map[string]any{"Month": month, "Offset": offset, "Limit": tencentBillPageSize, "NeedRecordNum": 1}
	if businessCode != "" {
		body["BusinessCode"] = businessCode
	}
	if err := tencentCall(ctx, client, cred, "DescribeBillDetail", body, &page); err != nil {
		return page, err
	}
	if page.Items == nil || page.Total == nil || *page.Total < 0 || len(page.Items) > tencentBillPageSize {
		return page, fmt.Errorf("腾讯云账单分页字段缺失或不匹配，未发布部分账单")
	}
	return page, nil
}

// fetchTencentBillMonth reads one whole bill month: the API has no day filter.
// Total is cached for up to 24 hours and may be too low, so reading stops only
// at an empty page; fewer rows than Total, or a repeated row, means the bill
// moved while it was read and nothing is returned.
func fetchTencentBillMonth(ctx context.Context, client *http.Client, cred tencentCredential, month, businessCode string, pacer *upstreamUsageRequestPacer) ([]tencentBillItem, error) {
	if _, err := time.Parse("2006-01", month); err != nil {
		return nil, fmt.Errorf("腾讯云账单月份无效")
	}
	var items []tencentBillItem
	seen := make(map[string]bool)
	total := 0
	for range tencentBillMaxPages {
		page, err := fetchTencentBillPage(ctx, client, cred, month, businessCode, len(items), pacer)
		if err != nil {
			return nil, err
		}
		total = max(total, *page.Total)
		if len(page.Items) == 0 {
			if len(items) < total {
				return nil, fmt.Errorf("腾讯云账单分页提前结束，未发布部分账单")
			}
			return items, nil
		}
		for _, item := range page.Items {
			if item.ID == "" {
				return nil, fmt.Errorf("腾讯云账单行缺少记录 ID，未发布账单")
			}
			if seen[item.ID] {
				return nil, fmt.Errorf("腾讯云账单行重复，稍后重试")
			}
			seen[item.ID] = true
		}
		items = append(items, page.Items...)
	}
	return nil, fmt.Errorf("腾讯云 %s 账单行数超出单轮安全上限", month)
}

func validateTencentSecrets(secretID, secretKey string) error {
	if secretID == "" || secretKey == "" {
		return fmt.Errorf("腾讯云 SecretId 和 SecretKey 需要一起填写")
	}
	for _, value := range []string{secretID, secretKey} {
		if len(value) > tencentSecretMaxLen || strings.ContainsAny(value, "\r\n\t ") {
			return fmt.Errorf("腾讯云 SecretId/SecretKey 格式无效")
		}
	}
	return nil
}

// tencentTokenMultiplier recognizes token-measured usage only, e.g. "1000token".
func tencentTokenMultiplier(unit string) int64 {
	unit = strings.ToLower(strings.ReplaceAll(strings.TrimSpace(unit), " ", ""))
	if multiplier := volcengineTokenMultiplier(unit); multiplier > 0 {
		return multiplier
	}
	count, isToken := strings.CutSuffix(strings.TrimSuffix(unit, "s"), "token")
	if n, err := strconv.ParseInt(count, 10, 64); isToken && err == nil && n > 0 && n <= 1_000_000 {
		return n
	}
	return 0
}

// tencentBillHour returns the hour a row covers. Rows that do not cover
// exactly one clock hour (a prepaid plan, a daily settlement) cannot be placed
// in hours, so the caller publishes nothing.
func tencentBillHour(item tencentBillItem) (int64, error) {
	begin, beginErr := time.ParseInLocation("2006-01-02 15:04:05", item.FeeBeginTime, cstLocation)
	end, endErr := time.ParseInLocation("2006-01-02 15:04:05", item.FeeEndTime, cstLocation)
	if beginErr != nil || endErr != nil {
		return 0, fmt.Errorf("腾讯云账单使用时间无效，未发布账单")
	}
	span := end.Unix() - begin.Unix()
	if begin.Unix()%3600 != 0 || (span != 3599 && span != 3600) {
		return 0, fmt.Errorf("腾讯云账单含非小时结算的 TokenHub 费用，未发布账单")
	}
	return begin.Unix(), nil
}

type tencentHourSum struct {
	cost   int64 // 1e-8 CNY, the precision of the bill
	tokens int64
}

func (s *tencentHourSum) add(item tencentBillItem) error {
	if len(item.Components) == 0 {
		return fmt.Errorf("腾讯云账单行缺少金额明细，未发布账单")
	}
	for _, part := range item.Components {
		amount, err := volcengineAmount(part.RealCost)
		if err != nil || math.Abs(amount) > 1e9 {
			return fmt.Errorf("腾讯云账单优惠后总价无效，未发布账单")
		}
		s.cost += int64(math.Round(amount * 1e8))
		multiplier := tencentTokenMultiplier(part.UsedAmountUnit)
		if multiplier == 0 {
			continue
		}
		used, err := volcengineAmount(part.UsedAmount)
		if err != nil || used < 0 || used > 1e12 {
			return fmt.Errorf("腾讯云账单用量无效，未发布账单")
		}
		s.tokens += int64(math.Round(used * float64(multiplier)))
	}
	return nil
}

// tencentBillMonths lists the bill months holding the usage in [from, to).
// Depending on the account's statistics setting, the last hours of a month may
// be billed in the next one, so that month is read too once it has begun.
func tencentBillMonths(from, to, now int64) []string {
	var months []string
	first := time.Unix(from, 0).In(cstLocation)
	month := time.Date(first.Year(), first.Month(), 1, 0, 0, 0, 0, cstLocation)
	for month.Unix() < to+tencentBillDelaySeconds && month.Unix() <= now {
		months = append(months, month.Format("2006-01"))
		month = month.AddDate(0, 1, 0)
	}
	return months
}

// fetchTencentUsageWindow publishes every settled hour in [from, to). An hour
// without rows had no usage and is stored as zero; hours that may still be
// waiting for their charge are omitted, and DataUntil stops before them.
func fetchTencentUsageWindow(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tencentCredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
	if from <= 0 || from%3600 != 0 || to <= from {
		return upstreamUsageResult{}, fmt.Errorf("腾讯云账单必须按整点小时同步")
	}
	now := tencentNow().Unix()
	settled := now - tencentBillDelaySeconds
	end := min(to, settled-settled%3600)
	result := upstreamUsageResult{DataUntil: max(from, end), Adapter: upstreamUsageAdapterTencent}
	if end <= from {
		return result, nil
	}
	sums := make(map[int64]*tencentHourSum)
	seen := make(map[string]bool)
	for _, month := range tencentBillMonths(from, end, now) {
		items, err := fetchTencentBillMonth(ctx, client, cred, month, tencentTokenHubProduct, pacer)
		if err != nil {
			return upstreamUsageResult{}, err
		}
		for _, item := range items {
			if item.BusinessCode != tencentTokenHubProduct {
				return upstreamUsageResult{}, fmt.Errorf("腾讯云账单含其他产品，未发布账单")
			}
			hour, err := tencentBillHour(item)
			if err != nil {
				return upstreamUsageResult{}, err
			}
			if hour < from || hour >= end {
				continue
			}
			if seen[item.ID] {
				return upstreamUsageResult{}, fmt.Errorf("腾讯云账单行跨月重复，未发布账单")
			}
			seen[item.ID] = true
			if sums[hour] == nil {
				sums[hour] = &tencentHourSum{}
			}
			if err := sums[hour].add(item); err != nil {
				return upstreamUsageResult{}, err
			}
		}
	}
	for hour := from; hour < end; hour += 3600 {
		sum := sums[hour]
		if sum == nil {
			sum = &tencentHourSum{}
		}
		cost := float64(sum.cost) / 1e8
		result.Hours = append(result.Hours, ChannelUpstreamUsageHour{
			Domain: row.Domain, Provider: upstreamProviderTencent, SourceKind: upstreamUsageAdapterTencent,
			HourTs: hour, BucketSeconds: 3600, Tokens: sum.tokens,
			Quota: cost, CostUSD: cost, UnitPerUSD: tokenForceLedgerUnit,
			Provisional: hour+3600+tencentSettleSeconds > now,
		})
	}
	return result, nil
}

// tencentBackfillEnd extends a history window to the end of its bill month:
// one day costs as many requests as the whole month.
func tencentBackfillEnd(from, today int64) int64 {
	day := time.Unix(from, 0).In(cstLocation)
	return min(today, time.Date(day.Year(), day.Month()+1, 1, 0, 0, 0, 0, cstLocation).Unix())
}

func validateTencentInput(in *channelUpstreamSaveInput) error {
	if in.AccessKeyID != "" || in.SecretAccessKey != "" {
		if err := validateTencentSecrets(in.AccessKeyID, in.SecretAccessKey); err != nil {
			return err
		}
	}
	if in.AccessToken != "" || in.Password != "" || in.RefreshToken != "" || in.APIKey != "" || len(in.APIKeys) != 0 || in.SessionID != "" {
		return fmt.Errorf("腾讯云只使用账单只读子账号的 SecretId/SecretKey，不使用模型 API Key、密码或令牌")
	}
	return nil
}
