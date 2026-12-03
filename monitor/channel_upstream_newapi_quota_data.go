package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
)

// Some NewAPI suppliers serve /api/log/self so slowly, and rate-limit it so
// hard, that per-entry reading cannot keep up with their traffic (jikesoft.com,
// 2026-12-02: 77 hours behind). NewAPI's own dashboard endpoint /api/data/self
// returns the same account's hourly per-model totals (quota_data) in a single
// request. It is opt-in per domain (MONITOR_UPSTREAM_NEWAPI_QUOTA_DATA_DOMAINS)
// because it depends on the supplier keeping DataExportEnabled on, and because
// its request count also includes zero-quota calls.
//
// Checked against per-entry data before adoption (jikesoft.com, 48 closed
// hours): quota and tokens identical for every hour; requests +0.5%.
const (
	upstreamUsageAdapterNewAPIQuotaData = "newapi_quota_data"
	// NewAPI flushes quota_data from memory every DataExportInterval (default
	// 5 minutes). Read no closer to now than this, so a closed hour is never
	// published from a stale in-memory snapshot without a later re-read.
	newAPIQuotaDataLagSeconds = 600
	// Upper bound of one window; the endpoint accepts up to one month, the
	// generic window check allows 26 hours. A stale tail catches up one day
	// per run with one request.
	newAPIQuotaDataMaxWindowSeconds = 24 * 3600
)

func newAPIQuotaDataDomain(s Settings, domain string) bool {
	return pricingLedgerDomainAllowed(s.UpstreamNewAPIQuotaDataDomains, domain)
}

func newAPIUsesQuotaData(row ChannelUpstreamAccount) bool {
	return row.Provider == upstreamProviderNewAPI && row.UsageAdapter == upstreamUsageAdapterNewAPIQuotaData
}

// selectNewAPIUsageAdapter pins the account's source before planning, so the
// planner and every lane agree on it. Removing the domain from the setting
// returns the account to per-entry logs on its next run.
func selectNewAPIUsageAdapter(s Settings, row *ChannelUpstreamAccount) {
	if row.Provider != upstreamProviderNewAPI {
		return
	}
	if newAPIQuotaDataDomain(s, row.Domain) {
		row.UsageAdapter = upstreamUsageAdapterNewAPIQuotaData
		// One request per window: the per-entry hourly/paged modes and their
		// checkpoints do not apply.
		row.UsageTailMode = ""
		return
	}
	if row.UsageAdapter == upstreamUsageAdapterNewAPIQuotaData {
		row.UsageAdapter = upstreamUsageAdapterNewAPILog
	}
}

type newAPIQuotaDataItem struct {
	ModelName string          `json:"model_name"`
	CreatedAt json.RawMessage `json:"created_at"`
	TokenUsed json.RawMessage `json:"token_used"`
	Count     json.RawMessage `json:"count"`
	Quota     json.RawMessage `json:"quota"`
}

func newAPIQuotaDataInt(raw json.RawMessage, field string) (int64, error) {
	value, err := rawJSONNumber(raw)
	if err != nil || value < 0 || value != math.Trunc(value) || value > math.MaxInt64/2 {
		return 0, fmt.Errorf("NewAPI 数据看板字段 %s 无效", field)
	}
	return int64(value), nil
}

func fetchNewAPIQuotaDataWindow(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential, from, to int64, pacer *upstreamUsageRequestPacer) (upstreamUsageResult, error) {
	if cred.AccessToken == "" {
		return upstreamUsageResult{}, &upstreamAuthError{err: fmt.Errorf("NewAPI 访问令牌为空，请重新连接")}
	}
	if from%3600 != 0 || to <= from || to-from > newAPIQuotaDataMaxWindowSeconds {
		return upstreamUsageResult{}, fmt.Errorf("NewAPI 数据看板同步窗口无效")
	}
	if err := pacer.beforeRequest(ctx); err != nil {
		return upstreamUsageResult{}, err
	}
	query := url.Values{}
	query.Set("start_timestamp", strconv.FormatInt(from, 10))
	// The endpoint filters created_at inclusively on both ends; rows are hour
	// stamped, so to-1 keeps the half-open [from,to) contract.
	query.Set("end_timestamp", strconv.FormatInt(to-1, 10))
	headers := map[string]string{"Authorization": "Bearer " + cred.AccessToken, "New-Api-User": strconv.FormatInt(row.UserID, 10)}
	body, err := doUpstreamJSON(ctx, client, http.MethodGet, upstreamEndpoint(row.BaseURL, "/api/data/self")+"?"+query.Encode(), headers, nil)
	if err != nil {
		var statusErr *upstreamHTTPError
		if errors.As(err, &statusErr) && (statusErr.Status == http.StatusUnauthorized || statusErr.Status == http.StatusForbidden) {
			return upstreamUsageResult{}, &upstreamAuthError{err: err}
		}
		return upstreamUsageResult{}, err
	}
	var items []newAPIQuotaDataItem
	if err := decodeNewAPIData(body, &items); err != nil {
		return upstreamUsageResult{}, err
	}
	// A supplier that turned DataExportEnabled off answers with an empty list.
	// For the busy accounts this source is enabled for, a window with a closed
	// hour and no rows at all is far likelier to be that than real silence:
	// fail visibly instead of publishing zero spend.
	if len(items) == 0 && to-from >= 3600 {
		return upstreamUsageResult{}, fmt.Errorf("NewAPI 数据看板在该时段没有任何记录，可能上游关闭了数据看板；未按零消费发布")
	}
	buckets := map[int64]*ChannelUpstreamUsageHour{}
	for hour := from; hour < to; hour += 3600 {
		buckets[hour] = &ChannelUpstreamUsageHour{Domain: row.Domain, HourTs: hour, BucketSeconds: 3600, Provider: row.Provider, SourceKind: upstreamUsageAdapterNewAPIQuotaData}
	}
	for _, item := range items {
		createdAt, err := newAPIQuotaDataInt(item.CreatedAt, "created_at")
		if err != nil {
			return upstreamUsageResult{}, err
		}
		count, err := newAPIQuotaDataInt(item.Count, "count")
		if err != nil {
			return upstreamUsageResult{}, err
		}
		quota, err := newAPIQuotaDataInt(item.Quota, "quota")
		if err != nil {
			return upstreamUsageResult{}, err
		}
		tokens, err := newAPIQuotaDataInt(item.TokenUsed, "token_used")
		if err != nil {
			return upstreamUsageResult{}, err
		}
		if createdAt < from || createdAt >= to {
			continue
		}
		bucket := buckets[createdAt-createdAt%3600]
		bucket.Requests += count
		bucket.Quota += float64(quota)
		bucket.Tokens += tokens
	}
	unit := row.BalanceUnit
	if unit <= 0 {
		unit = defaultNewAPIQuotaPerUSD
	}
	out := make([]ChannelUpstreamUsageHour, 0, len(buckets))
	for _, bucket := range buckets {
		bucket.UnitPerUSD = unit
		bucket.CostUSD = bucket.Quota / unit
		out = append(out, *bucket)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].HourTs < out[j].HourTs })
	return upstreamUsageResult{Hours: out, DataUntil: to, Adapter: upstreamUsageAdapterNewAPIQuotaData}, nil
}

// planNewAPIQuotaDataWindows bounds both lanes to closed-enough data: the tail
// stops newAPIQuotaDataLagSeconds before now and catches up at most one day
// per run; a history day is imported whole, once it is safely in the past.
func planNewAPIQuotaDataWindows(row ChannelUpstreamAccount, plan *upstreamUsageSyncPlan, now int64) {
	if !newAPIUsesQuotaData(row) {
		return
	}
	if plan.tailTo > plan.tailFrom {
		plan.tailTo = min(plan.tailTo, now-newAPIQuotaDataLagSeconds, plan.tailFrom+newAPIQuotaDataMaxWindowSeconds)
		if plan.tailTo <= plan.tailFrom {
			plan.tailFrom, plan.tailTo = 0, 0
		}
	}
	if plan.backfillTo > plan.backfillFrom {
		// The cursor of a former per-entry account may sit mid-day; stop at
		// today so history never re-reads hours the tail owns.
		plan.backfillTo = min(plan.backfillFrom+86400, cstDayStart(now))
		if plan.backfillTo <= plan.backfillFrom || plan.backfillTo > now-newAPIQuotaDataLagSeconds {
			plan.backfillFrom, plan.backfillTo = 0, 0
		}
	}
}
