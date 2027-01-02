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
	"slices"
	"strconv"
	"strings"
	"time"
)

// Tencent Cloud is a cloud vendor, not a relay panel. Balance and cost come
// from the billing API 3.0 (SecretId/SecretKey, TC3-HMAC-SHA256 signature).
//
// TokenHub pay-as-you-go bill rows cover a clock hour or a clock minute.
// Both are stored by usage time in the existing hourly ledger.
const (
	upstreamProviderTencent     = "tencent"
	upstreamUsageAdapterTencent = "tencent_bill_hour"
	// tencentTokenHubProduct is the BusinessCode of TokenHub in the bill; the
	// account's other cloud products are not upstream cost.
	tencentTokenHubProduct = "p_lmp"
	// The December bill included charges more than seven hours after usage.
	// Wait eight hours before the first publish; recent hours can still change.
	tencentBillDelaySeconds = 8 * 3600
	// Hours are re-read and stay provisional until 24 hours after the hour.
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
	ItemCodeName   string `json:"ItemCodeName"` // only for error messages
}

type tencentBillItem struct {
	ID           string                 `json:"Id"`
	BusinessCode string                 `json:"BusinessCode"`
	FeeBeginTime string                 `json:"FeeBeginTime"`
	FeeEndTime   string                 `json:"FeeEndTime"`
	PayModeName  string                 `json:"PayModeName"`
	ActionType   string                 `json:"ActionTypeName"`
	Components   []tencentBillComponent `json:"ComponentSet"`
}

// describe names a row for an operator without amounts or account details.
func (item tencentBillItem) describe() string {
	var items []string
	for _, part := range item.Components {
		if name := strings.TrimSpace(part.ItemCodeName); name != "" && !slices.Contains(items, name) {
			items = append(items, name)
		}
	}
	text := fmt.Sprintf("使用时间 %s 至 %s", item.FeeBeginTime, item.FeeEndTime)
	for _, field := range [][2]string{{"计费模式", item.PayModeName}, {"交易类型", item.ActionType}, {"计费项", strings.Join(items, "、")}} {
		if value := strings.TrimSpace(field[1]); value != "" {
			text += "，" + field[0] + " " + value
		}
	}
	return text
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

// fetchTencentBillMonth is the single-round reader used for small diagnostic fixtures.
func fetchTencentBillMonth(ctx context.Context, client *http.Client, cred tencentCredential, month, businessCode string, pacer *upstreamUsageRequestPacer) ([]tencentBillItem, error) {
	if _, err := time.Parse("2006-01", month); err != nil {
		return nil, fmt.Errorf("腾讯云账单月份无效")
	}
	var items []tencentBillItem
	state := newTencentScan([]string{month}, 0, 0)
	for range tencentBillMaxPages {
		page, err := fetchTencentBillPage(ctx, client, cred, month, businessCode, state.Offset, pacer)
		if err != nil {
			return nil, err
		}
		if err := state.accept(page); err != nil {
			return nil, err
		}
		if len(page.Items) == 0 {
			return items, nil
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

// tencentBillBucket returns the containing usage hour and the row's grain.
// A minute requires an explicit real-time postpaid label as well as aligned
// timestamps. Never infer where to place other kinds of non-hourly charges.
func tencentBillBucket(item tencentBillItem) (hour int64, minute bool, err error) {
	begin, beginErr := time.ParseInLocation("2006-01-02 15:04:05", item.FeeBeginTime, cstLocation)
	end, endErr := time.ParseInLocation("2006-01-02 15:04:05", item.FeeEndTime, cstLocation)
	if beginErr != nil || endErr != nil {
		return 0, false, fmt.Errorf("腾讯云账单使用时间无效，未发布账单")
	}
	start := begin.Unix()
	span := end.Unix() - start
	aligned := start%60 == 0 && (span == 59 || span == 60)
	hourly := start%3600 == 0 && (span == 3599 || span == 3600)
	if item.adjustment() != 0 {
		// An adjustment repeats the usage time of the rows it corrects.
		if strings.TrimSpace(item.PayModeName) == "按量计费" && (aligned || hourly) {
			return start - start%3600, aligned, nil
		}
	} else if strings.TrimSpace(item.ActionType) == "按量计费实时结" {
		if strings.TrimSpace(item.PayModeName) == "按量计费" && aligned {
			return start - start%3600, true, nil
		}
	} else if hourly {
		return start, false, nil
	}
	return 0, false, fmt.Errorf("腾讯云账单含不支持的 TokenHub 计费时段（%s），未发布账单", item.describe())
}

type tencentHourSum struct {
	Cost   int64 // 1e-8 CNY, the precision of the bill
	Tokens int64
	Minute bool
	// Adjusted is reissued minus reversed usage. It is zero once both halves of
	// every adjustment have been read.
	Adjusted int64
}

// adjustment is -1 for a reversal, 1 for a reissue and 0 for an ordinary row.
// Tencent changes a price by reversing the old rows in full and charging the
// same usage again; the original rows stay in the bill.
func (item tencentBillItem) adjustment() int {
	switch strings.TrimSpace(item.ActionType) {
	case "调账补偿":
		return -1
	case "调账扣费":
		return 1
	}
	return 0
}

// complete refuses an hour whose adjustment is only half billed: publishing it
// would drop the cost or count it twice.
func (s *tencentHourSum) complete(hour int64) error {
	if s.Adjusted != 0 || s.Cost < 0 || s.Tokens < 0 {
		return fmt.Errorf("腾讯云调账的冲销与重出尚未配齐（%s 北京时间），未发布账单，稍后重试", time.Unix(hour, 0).In(cstLocation).Format("2006-01-02 15:04"))
	}
	return nil
}

func (s *tencentHourSum) add(item tencentBillItem) error {
	if len(item.Components) == 0 {
		return fmt.Errorf("腾讯云账单行缺少金额明细，未发布账单")
	}
	adjust := item.adjustment()
	for _, part := range item.Components {
		amount, err := volcengineAmount(part.RealCost)
		if err != nil || math.Abs(amount) > 1e9 {
			return fmt.Errorf("腾讯云账单优惠后总价无效，未发布账单")
		}
		if amount*float64(adjust) < 0 {
			return fmt.Errorf("腾讯云调账金额的正负号与交易类型不符（%s），未发布账单", item.describe())
		}
		delta := int64(math.Round(amount * 1e8))
		if (delta > 0 && s.Cost > math.MaxInt64-delta) || (delta < 0 && s.Cost < math.MinInt64-delta) {
			return fmt.Errorf("腾讯云小时金额超限")
		}
		s.Cost += delta
		multiplier := tencentTokenMultiplier(part.UsedAmountUnit)
		if multiplier == 0 {
			continue
		}
		used, err := volcengineAmount(part.UsedAmount)
		if adjust < 0 {
			used = math.Abs(used) // Subtracted below, however the bill signs it.
		}
		if err != nil || used < 0 || used > 1e12 {
			return fmt.Errorf("腾讯云账单用量无效，未发布账单")
		}
		units := math.Round(used * float64(multiplier))
		if units >= float64(math.MaxInt64) || s.Tokens > math.MaxInt64-int64(units) {
			return fmt.Errorf("腾讯云小时用量超限")
		}
		if adjust < 0 {
			units = -units
		}
		s.Tokens += int64(units)
		if adjust != 0 {
			s.Adjusted += int64(units)
		}
	}
	return nil
}

// tencentBillMonths lists the bill months holding the usage in [from, to).
// The charge month can differ from the usage month. Include the next bill
// month when the 24-hour provisional period could extend into it.
func tencentBillMonths(from, to, now int64) []string {
	var months []string
	first := time.Unix(from, 0).In(cstLocation)
	month := time.Date(first.Year(), first.Month(), 1, 0, 0, 0, 0, cstLocation)
	for month.Unix() < to+tencentSettleSeconds && month.Unix() <= now {
		months = append(months, month.Format("2006-01"))
		month = month.AddDate(0, 1, 0)
	}
	return months
}

// fetchTencentUsageWindow publishes complete clock hours in [from, to) once
// they pass the initial delay. Empty recent hours are provisional until the
// settlement horizon; newer hours are omitted from the watermark entirely.
func fetchTencentUsageWindow(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tencentCredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
	return (*Monitor)(nil).fetchTencentUsageWindow(ctx, client, row, cred, from, to, pacer)
}

func (m *Monitor) fetchTencentUsageWindow(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tencentCredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
	if from <= 0 || from%3600 != 0 || to <= from {
		return upstreamUsageResult{}, fmt.Errorf("腾讯云账单必须按整点小时同步")
	}
	now := tencentNow().Unix()
	end := min(to-to%3600, tencentPublishThrough(now))
	result := upstreamUsageResult{DataUntil: max(from, end), Adapter: upstreamUsageAdapterTencent}
	if end <= from {
		return result, nil
	}
	state, err := m.scanTencentBill(ctx, client, row, cred, from, end, now, to > cstDayStart(now), pacer)
	if err != nil {
		return upstreamUsageResult{}, err
	}
	sums, end := state.Sums, state.End
	result.DataUntil = end
	for hour := from; hour < end; hour += 3600 {
		sum := sums[hour]
		if sum == nil {
			sum = &tencentHourSum{}
		}
		if err := sum.complete(hour); err != nil {
			return upstreamUsageResult{}, err
		}
		cost := float64(sum.Cost) / 1e8
		result.Hours = append(result.Hours, ChannelUpstreamUsageHour{
			Domain: row.Domain, Provider: upstreamProviderTencent, SourceKind: upstreamUsageAdapterTencent,
			HourTs: hour, BucketSeconds: 3600, Tokens: sum.Tokens,
			Quota: cost, CostUSD: cost, UnitPerUSD: tokenForceLedgerUnit,
			Provisional: hour+3600+tencentSettleSeconds > now,
		})
	}
	return result, nil
}

func tencentPublishThrough(now int64) int64 {
	settled := now - tencentBillDelaySeconds
	return settled - settled%3600
}

// tencentTailFrom starts at the first day of the bill month being read. Tencent can
// reprice any earlier hour of the month, so all of them are refreshed; this
// costs no additional request. Last month stays in the tail only until this
// month's first hour can be published; prioritizeCloudBillSettlement then reads
// it once more when its last hour is settled.
func tencentTailFrom(now int64) int64 {
	month := tencentMonthStart(now)
	if tencentPublishThrough(now) <= month {
		month = tencentMonthStart(month - 1)
	}
	return month
}

func tencentMonthStart(ts int64) int64 {
	day := time.Unix(ts, 0).In(cstLocation)
	return time.Date(day.Year(), day.Month(), 1, 0, 0, 0, 0, cstLocation).Unix()
}

// tencentMonthClose returns last month while it still has provisional hours and
// its last hour has settled.
func (m *Monitor) tencentMonthClose(ctx context.Context, domain string, now int64) (from, to int64, due bool, err error) {
	to = tencentMonthStart(now)
	from = tencentMonthStart(to - 1)
	if now < to+tencentSettleSeconds {
		return from, to, false, nil
	}
	var hours []ChannelUpstreamUsageHour
	err = m.storeDB.WithContext(ctx).Where("domain = ? AND source_kind = ? AND provisional = ? AND hour_ts >= ? AND hour_ts < ?",
		domain, upstreamUsageAdapterTencent, true, from, to).
		Limit(1).Find(&hours).Error
	return from, to, len(hours) > 0, err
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
