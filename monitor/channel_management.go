package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

const (
	maxChannelManagementChannels = 2000
	maxChannelManagementRows     = 5000
)

// ChannelUsageMetrics 是渠道管理页的客观使用量口径。
// CostUSD 来自 NewAPI logs.quota，表示用户侧消费，不是上游账单或平台利润。
type ChannelUsageMetrics struct {
	Requests int64   `json:"requests"`
	Tokens   int64   `json:"tokens"`
	CostUSD  float64 `json:"cost_usd"`
}

type ChannelManagementGroup struct {
	Name    string                  `json:"name"`
	Usage   ChannelUsageMetrics     `json:"usage"`
	Finance ChannelGroupFinanceView `json:"finance"`
}

type ChannelManagementFinanceGroup struct {
	Name    string                  `json:"name"`
	Finance ChannelGroupFinanceView `json:"finance"`
}

// ChannelManagementRateConfig 只表达渠道倍率配置是否足以做上游成本对照，
// 不把“网站分组倍率”或财务利润结算混入该判断。
type ChannelManagementRateConfig struct {
	EnabledChannels    int  `json:"enabled_channels"`
	ManagedChannels    int  `json:"managed_channels"`
	ConfiguredChannels int  `json:"configured_channels"`
	Complete           bool `json:"complete"`
}

// ChannelUpstreamUsageMetrics 是上游账户使用数据的本地脱敏汇总。NewAPI 使用
// 小时日志，Sub2API 优先使用小时汇总且兼容单日汇总，AICodeWith 使用中国自然日账单；
// 它们均按主域名账户归集，不能推断为
// 某一条实际渠道的上游账单。
type ChannelUpstreamUsageMetrics struct {
	Provisional                   bool                          `json:"provisional,omitempty"`
	Available                     bool                          `json:"available"`
	Requests                      int64                         `json:"requests"`
	Tokens                        int64                         `json:"tokens"`
	CostUSD                       float64                       `json:"cost_usd"`
	AdjustedCostAvailable         bool                          `json:"adjusted_cost_available"`
	AdjustedCostUSD               float64                       `json:"adjusted_cost_usd"`
	AdjustedCostStatus            string                        `json:"adjusted_cost_status,omitempty"`
	AdjustedCostBreakdown         *ChannelAdjustedCostBreakdown `json:"adjusted_cost_breakdown,omitempty"`
	RechargeRatio                 float64                       `json:"recharge_ratio"`
	RechargeRatioVaries           bool                          `json:"recharge_ratio_varies,omitempty"`
	ExpectedHours                 int64                         `json:"expected_hours"`
	CompletedHours                int64                         `json:"completed_hours"`
	Complete                      bool                          `json:"complete"`
	DataUntil                     int64                         `json:"data_until"`
	Granularity                   string                        `json:"granularity,omitempty"`
	IntegrityStatus               string                        `json:"integrity_status,omitempty"` // complete / overlapping_buckets / invalid_amount / window_mismatch
	BusinessCostAvailable         bool                          `json:"business_cost_available"`
	BusinessCostUSD               float64                       `json:"business_cost_usd"`
	BusinessAdjustedCostAvailable bool                          `json:"business_adjusted_cost_available"`
	BusinessAdjustedCostUSD       float64                       `json:"business_adjusted_cost_usd"`
	InternalExcludedCostUSD       float64                       `json:"internal_excluded_cost_usd,omitempty"`
	InternalExcludedAdjustedUSD   float64                       `json:"internal_excluded_adjusted_usd,omitempty"`
	InternalFilterStatus          string                        `json:"internal_filter_status,omitempty"`
	InternalFilterReasons         []string                      `json:"internal_filter_reasons,omitempty"`
}

// ChannelAdjustedCostBreakdown is presentation-only evidence for accepted bill
// buckets, not a replacement for AdjustedCostAvailable or complete time coverage.
// Unknown bill face value cannot be added to corrected cost without valid terms.
type ChannelAdjustedCostBreakdown struct {
	KnownCostUSD      float64 `json:"known_cost_usd"`
	UnresolvedBillUSD float64 `json:"unresolved_bill_usd"`
	KnownBuckets      int64   `json:"known_buckets"`
	UnresolvedBuckets int64   `json:"unresolved_buckets"`
}

const (
	upstreamAdjustedCostComplete         = "complete"
	upstreamAdjustedCostMissingHistory   = "missing_history"
	upstreamAdjustedCostBucketAmbiguous  = "bucket_boundary_ambiguous"
	upstreamUsageIntegrityComplete       = "complete"
	upstreamUsageIntegrityOverlap        = "overlapping_buckets"
	upstreamUsageIntegrityInvalidAmount  = "invalid_amount"
	upstreamUsageIntegrityWindowMismatch = "window_mismatch"
)

// 仅供倍率编辑器回显，不能用于成本计算。即使统计范围内没有任何业务分组，
// 也要让管理员看到该物理渠道已经保存的配置。
type channelEditorRate struct {
	UpstreamGroupName      string  `json:"upstream_group_name"`
	UpstreamMultiplier     float64 `json:"upstream_multiplier"`
	UpstreamDiscountFactor float64 `json:"upstream_discount_factor"`
	PreviousGroupsOnly     bool    `json:"previous_groups_only,omitempty"`
	Conflict               bool    `json:"conflict,omitempty"`
}

func (s channelFinanceSnapshot) editorRate(channelID int) *channelEditorRate {
	if s.channelCostConflict[channelID] {
		return &channelEditorRate{Conflict: true}
	}
	// 优先使用当前关联分组的一致值，忽略已移除分组遗留的不同值。
	rate, current := s.channelCanonicalCost[channelID]
	if !current {
		// 所有关联分组都已换掉时，仅允许回显唯一一致的旧配置。
		found := false
		for _, saved := range s.channelGroupCost[channelID] {
			if found && !sameChannelFinanceCost(rate, saved) {
				return &channelEditorRate{Conflict: true}
			}
			rate, found = saved, true
		}
		if !found {
			return nil
		}
	}
	return &channelEditorRate{
		UpstreamGroupName:      strings.TrimSpace(rate.UpstreamGroupName),
		UpstreamMultiplier:     rate.Multiplier,
		UpstreamDiscountFactor: normalizedUpstreamDiscountFactor(rate.DiscountFactor),
		PreviousGroupsOnly:     !current,
	}
}

type ChannelManagementChannel struct {
	ID               int                      `json:"id"`
	Name             string                   `json:"name"`
	Host             string                   `json:"host"`
	Vendor           string                   `json:"vendor"`
	Status           int                      `json:"status"` // -1: Hong Kong channel whose status is not synced yet
	Current          bool                     `json:"current"`
	ConfiguredGroups []string                 `json:"configured_groups"`
	SavedRate        *channelEditorRate       `json:"saved_rate,omitempty"`
	ModelCount       int                      `json:"model_count"`
	Stability        *float64                 `json:"stability"`
	StabilityBasis   string                   `json:"stability_basis,omitempty"`
	Usage            ChannelUsageMetrics      `json:"usage"`
	Groups           []ChannelManagementGroup `json:"groups"`
}

type ChannelManagementVendor struct {
	Name     string                     `json:"name"`
	Usage    ChannelUsageMetrics        `json:"usage"`
	Channels []ChannelManagementChannel `json:"channels"`
}

type ChannelManagementDomain struct {
	Key               string `json:"key"`
	Domain            string `json:"domain"`
	Configured        bool   `json:"configured"`
	ManuallyDisabled  bool   `json:"manually_disabled"`
	Retiring          bool   `json:"retiring"`
	RetiringUpdatedAt int64  `json:"retiring_updated_at,omitempty"`
	// RetiringReasons are the codes chosen when marking 停止使用 (see
	// retirementReasonCodes); RetiringReasonNote is the "other" text.
	RetiringReasons    []string `json:"retiring_reasons,omitempty"`
	RetiringReasonNote string   `json:"retiring_reason_note,omitempty"`
	// Aliases are other channel addresses attributed to this domain.
	Aliases        []string                        `json:"aliases,omitempty"`
	Usage          ChannelUsageMetrics             `json:"usage"`
	Finance        ChannelDomainFinanceView        `json:"finance"`
	Upstream       ChannelUpstreamAccountView      `json:"upstream"`
	RateConfig     ChannelManagementRateConfig     `json:"rate_config"`
	UpstreamUsage  ChannelUpstreamUsageMetrics     `json:"upstream_usage"`
	NaturalDayBill *ChannelUpstreamNaturalDayBill  `json:"natural_day_bill,omitempty"`
	FinanceGroups  []ChannelManagementFinanceGroup `json:"finance_groups"`
	Groups         []ChannelManagementGroup        `json:"groups"`
	Vendors        []ChannelManagementVendor       `json:"vendors"`
	// HKChannels stay out of Vendors: channel IDs repeat across sites, and
	// every cost and rate calculation above is main-site only.
	HKChannels []ChannelManagementChannel `json:"hk_channels,omitempty"`
	HKOnly     bool                       `json:"hk_only,omitempty"`
}

type ChannelManagementFilters struct {
	Domains []string `json:"domains"`
	Vendors []string `json:"vendors"`
	Groups  []string `json:"groups"`
}

type ChannelManagementSummary struct {
	ConfiguredDomains  int                 `json:"configured_domains"`
	CurrentChannels    int                 `json:"current_channels"`
	EnabledChannels    int                 `json:"enabled_channels"`
	Unconfigured       int                 `json:"unconfigured_channels"`
	HistoricalChannels int                 `json:"historical_channels"`
	Usage              ChannelUsageMetrics `json:"usage"`
}

type ChannelManagementMeta struct {
	FromTs                 int64                 `json:"from_ts"`
	ToTs                   int64                 `json:"to_ts"` // exclusive
	From                   string                `json:"from"`
	To                     string                `json:"to"`
	GeneratedAt            int64                 `json:"generated_at"`
	DataUntil              int64                 `json:"data_until"`
	LatestDataUntil        int64                 `json:"latest_data_until"`
	ChannelConfigUpdatedAt int64                 `json:"channel_config_updated_at"`
	TimeZone               string                `json:"time_zone"`
	Source                 string                `json:"source"`
	DataCoverage           StabilityDataCoverage `json:"data_coverage"`
}

type ChannelManagementReport struct {
	Enabled               bool                           `json:"enabled"`
	Meta                  ChannelManagementMeta          `json:"meta"`
	Finance               ChannelFinanceSettingsView     `json:"finance"`
	CostClosure           ChannelCostClosureCapability   `json:"cost_closure"`
	WebsiteGroups         []ChannelWebsiteGroupRateView  `json:"website_groups"`
	WebsiteGroupsSyncedAt int64                          `json:"website_groups_synced_at"`
	Summary               ChannelManagementSummary       `json:"summary"`
	Filters               ChannelManagementFilters       `json:"filters"`
	Domains               []ChannelManagementDomain      `json:"domains"`
	InternalAccounts      financeInternalFactStatus      `json:"internal_accounts"`
	InternalScopeComplete bool                           `json:"internal_scope_complete"`
	DataWarnings          []ChannelManagementDataWarning `json:"data_warnings,omitempty"`
	// AliasTargets lists every domain with a configured upstream account,
	// including suppliers whose channels all use another address (the
	// typical domain alias target), which are absent from Domains.
	AliasTargets []string `json:"alias_targets,omitempty"`
	// HK is absent where no Hong Kong data is imported.
	HK *hkChannelSummary `json:"hk,omitempty"`
}

// ChannelCostClosureCapability is an explicit, read-only UI capability. The
// pricing ledger is default-off and domain allowlisted independently from the
// economics report, so the browser must not infer this state from finance edit
// permission or another feature flag.
type ChannelCostClosureCapability struct {
	Enabled         bool     `json:"enabled"`
	Domains         []string `json:"domains"`
	RecoveryDomains []string `json:"recovery_domains"`
}

type channelUsageAgg struct {
	requests         int64
	success, anomaly int64
	failed           int64
	tokens           int64
	quota            int64
	deliveryMin      int
	deliveryMax      int
}

type channelManagementUsageRow struct {
	ChannelID   int
	Grp         string
	Requests    int64
	Success     int64
	Anomaly     int64
	Failed      int64
	Tokens      int64
	Quota       int64
	DeliveryMin int
	DeliveryMax int
}

func (a *channelUsageAgg) add(other channelUsageAgg) {
	a.requests += other.requests
	a.success += other.success
	a.anomaly += other.anomaly
	a.failed += other.failed
	a.tokens += other.tokens
	a.quota += other.quota
	if other.deliveryMin > 0 && (a.deliveryMin == 0 || other.deliveryMin < a.deliveryMin) {
		a.deliveryMin = other.deliveryMin
	}
	a.deliveryMax = max(a.deliveryMax, other.deliveryMax)
}

func (a channelUsageAgg) metrics() ChannelUsageMetrics {
	return ChannelUsageMetrics{Requests: a.requests, Tokens: a.tokens, CostUSD: float64(a.quota) / quotaPerUSD}
}

func (a channelUsageAgg) stability() *float64 {
	if a.stabilityBasis() == "mixed" {
		return nil
	}
	total := a.success + a.anomaly + a.failed
	if total == 0 {
		return nil
	}
	value := rate(a.success, total)
	return &value
}

func (a channelUsageAgg) stabilityBasis() string {
	if a.deliveryMin != a.deliveryMax {
		return "mixed"
	}
	if a.deliveryMin == 6 {
		return "legacy"
	}
	return ""
}

type channelManagementBuild struct {
	ID                int
	Name              string
	Vendor            string
	Status            int
	Current           bool
	BaseDomain        string
	BaseHost          string
	ConfiguredGroups  []string
	BusinessGroupOnly bool
	ModelCount        int
	Usage             channelUsageAgg
	Groups            map[string]*channelUsageAgg
}

type channelVendorBuild struct {
	Name     string
	Usage    channelUsageAgg
	Channels []*channelManagementBuild
}

// channelManagementStatusRank 保证维护页优先呈现仍启用的真实渠道；停用/自动
// 禁用渠道保留用于核对，但统一置后，已删除历史快照最后显示。
func channelManagementStatusRank(ch *channelManagementBuild) int {
	if !ch.Current {
		return 2
	}
	if ch.Status == 1 {
		return 0
	}
	return 1
}

// channelRequiresRateConfiguration reports whether a current channel may
// carry user traffic without an operator changing its configuration. NewAPI
// status 3 is auto-disabled rather than administratively retired: the channel
// can be enabled again by the health checker, so its rate configuration must
// remain complete while it is temporarily out of rotation.
func channelRequiresRateConfiguration(ch *channelManagementBuild) bool {
	return ch != nil && ch.Current && (ch.Status == 1 || ch.Status == 3)
}

type channelDomainBuild struct {
	Key           string
	Domain        string
	Configured    bool
	Usage         channelUsageAgg
	Groups        map[string]*channelUsageAgg
	FinanceGroups map[string]bool
	Vendors       map[string]*channelVendorBuild
}

// channelDomainManuallyDisabled only marks an upstream when it still has at
// least one current local channel and every current channel was explicitly
// disabled by an operator (NewAPI status=2). Auto-disabled channels remain
// recoverable and therefore keep the upstream in the normal ordering.
func channelDomainManuallyDisabled(domain *channelDomainBuild) bool {
	if domain == nil {
		return false
	}
	current := 0
	for _, vendor := range domain.Vendors {
		for _, channel := range vendor.Channels {
			if channel == nil || !channel.Current {
				continue
			}
			current++
			if channel.Status != 2 {
				return false
			}
		}
	}
	return current > 0
}

func sortedUnique(items []string) []string {
	set := make(map[string]bool, len(items))
	for _, item := range items {
		if item = strings.TrimSpace(item); item != "" {
			set[item] = true
		}
	}
	out := make([]string, 0, len(set))
	for item := range set {
		out = append(out, item)
	}
	sort.Strings(out)
	return out
}

func usageAggLess(a, b channelUsageAgg) bool {
	if a.quota != b.quota {
		return a.quota > b.quota
	}
	if a.requests != b.requests {
		return a.requests > b.requests
	}
	return a.tokens > b.tokens
}

func managementGroups(rows map[string]*channelUsageAgg, configuredGroups []string, domain string, channelID int, finance channelFinanceSnapshot) []ChannelManagementGroup {
	type groupBuild struct {
		name  string
		usage channelUsageAgg
	}
	// 渠道倍率属于渠道配置，不依赖当前查询范围内是否已经产生用量。
	// 新渠道或低频渠道可能只有 channel_snaps.groups 而没有小时汇总；若只
	// 返回有用量的分组，前端只能补出空壳分组，已保存的倍率会被误显示为空。
	groupNames := make(map[string]bool, len(rows)+len(configuredGroups))
	for name := range rows {
		if strings.TrimSpace(name) == "" {
			name = "未标记服务分组"
		}
		groupNames[name] = true
	}
	for _, name := range configuredGroups {
		if name = strings.TrimSpace(name); name != "" {
			groupNames[name] = true
		}
	}
	build := make([]groupBuild, 0, len(groupNames))
	for name := range groupNames {
		usage := channelUsageAgg{}
		if row := rows[name]; row != nil {
			usage = *row
		} else if name == "未标记服务分组" {
			if row := rows[""]; row != nil {
				usage = *row
			}
		}
		build = append(build, groupBuild{name: name, usage: usage})
	}
	sort.Slice(build, func(i, j int) bool {
		if usageAggLess(build[i].usage, build[j].usage) {
			return true
		}
		if usageAggLess(build[j].usage, build[i].usage) {
			return false
		}
		return build[i].name < build[j].name
	})
	out := make([]ChannelManagementGroup, 0, len(build))
	for _, group := range build {
		out = append(out, ChannelManagementGroup{
			Name: group.name, Usage: group.usage.metrics(), Finance: finance.groupViewForChannel(domain, channelID, group.name),
		})
	}
	return out
}

func managementFinanceGroups(names map[string]bool, domain string, finance channelFinanceSnapshot) []ChannelManagementFinanceGroup {
	out := make([]ChannelManagementFinanceGroup, 0, len(names))
	for name := range names {
		name = strings.TrimSpace(name)
		if name == "" || name == "未标记服务分组" {
			continue
		}
		out = append(out, ChannelManagementFinanceGroup{Name: name, Finance: finance.groupView(domain, name)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func managementRateConfig(domain *channelDomainBuild, finance channelFinanceSnapshot) ChannelManagementRateConfig {
	view := ChannelManagementRateConfig{}
	for _, vendor := range domain.Vendors {
		for _, channel := range vendor.Channels {
			if !channelRequiresRateConfiguration(channel) {
				continue
			}
			view.ManagedChannels++
			if channel.Status == 1 {
				view.EnabledChannels++
			}
			if finance.channelRateConfigured(domain.Domain, channel.ID) {
				view.ConfiguredChannels++
			}
		}
	}
	view.Complete = view.ManagedChannels > 0 && view.ManagedChannels == view.ConfiguredChannels
	return view
}

func expectedUpstreamUsageHours(scope stabilityScope, now int64) int64 {
	end := scope.ToTs
	completeUntil := now - now%3600
	if end > completeUntil {
		end = completeUntil
	}
	if end <= scope.FromTs {
		return 0
	}
	return (end - scope.FromTs) / 3600
}

// Only call after the shared source-bucket validation. An observed zero has
// zero corrected cost under every valid recharge ratio; it does not prove a
// historical ratio, and must not turn an absent/provisional bill into proof.
func upstreamBillHasZeroFaceValue(row ChannelUpstreamUsageHour) bool {
	return row.CostUSD == 0 && row.Quota == 0
}

func adjustedUpstreamUsageCost(cost float64, domainCost ChannelDomainCost, configured bool) (float64, float64, bool) {
	if !configured || cost < 0 || !validChannelFinanceNumber(domainCost.RechargePaid) || !validChannelFinanceNumber(domainCost.RechargeCredit) {
		return 0, 0, false
	}
	// 平台成本只按配置的“充值支付 ÷ 充值到账”换算，不根据上游
	// 的币种标签额外换汇。例如 1:10 时账面消费 100，修正成本为 10。
	ratio := domainCost.RechargeCredit / domainCost.RechargePaid
	adjusted := cost * domainCost.RechargePaid / domainCost.RechargeCredit
	if math.IsNaN(adjusted) || math.IsInf(adjusted, 0) || adjusted < 0 || math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio <= 0 {
		return 0, 0, false
	}
	return adjusted, ratio, true
}

type channelRechargeVersion struct {
	Version     int64
	EffectiveAt int64
	Paid        float64
	Credit      float64
	Valid       bool
}

func rechargeTermsForBucket(versions []channelRechargeVersion, start, end int64) (float64, float64, string) {
	selected := -1
	for i := range versions {
		if versions[i].EffectiveAt > start {
			break
		}
		selected = i
	}
	if selected < 0 || !versions[selected].Valid {
		return 0, 0, upstreamAdjustedCostMissingHistory
	}
	paid, credit := versions[selected].Paid, versions[selected].Credit
	if !validChannelFinanceNumber(paid) || !validChannelFinanceNumber(credit) {
		return 0, 0, upstreamAdjustedCostMissingHistory
	}
	for i := selected + 1; i < len(versions) && versions[i].EffectiveAt < end; i++ {
		if versions[i].EffectiveAt <= start {
			continue
		}
		// History is ordered by effective time, then version. Only the last
		// version at an instant takes effect; older entries remain as audit
		// evidence and for immutable publications that reference their IDs.
		if i+1 < len(versions) && versions[i+1].EffectiveAt == versions[i].EffectiveAt {
			continue
		}
		if !versions[i].Valid || !sameFinanceRechargeRatio(paid, credit, versions[i].Paid, versions[i].Credit) {
			// 上游账单表只保留小时/自然日聚合。充值比例在桶中途变化时，
			// 无法把该桶的账面消费精确拆到变化前后，因此必须停止修正而不是猜测。
			return 0, 0, upstreamAdjustedCostBucketAmbiguous
		}
	}
	return paid, credit, upstreamAdjustedCostComplete
}

func (m *Monitor) loadChannelRechargeVersions(ctx context.Context, accounts map[string]ChannelUpstreamAccountView, finance channelFinanceSnapshot) (map[string][]channelRechargeVersion, error) {
	domains := make([]string, 0, len(accounts))
	for domain, account := range accounts {
		if account.Configured && account.UsageSyncEnabled {
			domains = append(domains, domain)
		}
	}
	result := make(map[string][]channelRechargeVersion, len(domains))
	if len(domains) == 0 {
		return result, nil
	}
	var rows []ChannelFinanceVersion
	if err := m.storeDB.WithContext(ctx).Where("domain IN ?", domains).Order("domain ASC, effective_at ASC, version ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		var snapshot channelFinanceVersionSnapshot
		err := json.Unmarshal([]byte(row.SnapshotJSON), &snapshot)
		valid := err == nil && validChannelFinanceNumber(snapshot.UpstreamRechargePaid) && validChannelFinanceNumber(snapshot.UpstreamRechargeCredit)
		result[row.Domain] = append(result[row.Domain], channelRechargeVersion{
			Version: row.Version, EffectiveAt: row.EffectiveAt,
			Paid: snapshot.UpstreamRechargePaid, Credit: snapshot.UpstreamRechargeCredit, Valid: valid,
		})
	}
	// 兼容极早期仅有当前状态、尚未来得及生成版本的数据库。只有明确记录了
	// EffectiveAt 的当前配置，才允许从该时刻起参与计算；绝不追溯套用到更早账单。
	for _, domain := range domains {
		if len(result[domain]) > 0 {
			continue
		}
		cost, ok := finance.domainCosts[domain]
		if !ok || cost.EffectiveAt <= 0 {
			continue
		}
		result[domain] = []channelRechargeVersion{{
			Version: 1, EffectiveAt: cost.EffectiveAt, Paid: cost.RechargePaid, Credit: cost.RechargeCredit,
			Valid: validChannelFinanceNumber(cost.RechargePaid) && validChannelFinanceNumber(cost.RechargeCredit),
		}}
	}
	return result, nil
}

func (m *Monitor) loadChannelUpstreamUsage(ctx context.Context, scope stabilityScope, now int64, accounts map[string]ChannelUpstreamAccountView, finance channelFinanceSnapshot) (map[string]ChannelUpstreamUsageMetrics, error) {
	result, err := m.loadChannelUpstreamUsageWindow(ctx, scope, now, accounts, finance)
	if err != nil {
		return nil, err
	}
	restrictUpstreamUsageToWholeDays(result, scope)
	return result, nil
}

func restrictUpstreamUsageToWholeDays(result map[string]ChannelUpstreamUsageMetrics, scope stabilityScope) {
	for domain, metrics := range result {
		// Even if one whole day fits, it is not the bill for a partial-day
		// query. Keep such source bills in NaturalDayBill, outside exact totals.
		if metrics.Granularity == "day" && (scope.FromTs != cstDayStart(scope.FromTs) || scope.ToTs != cstDayStart(scope.ToTs)) &&
			(metrics.IntegrityStatus == "" || metrics.IntegrityStatus == upstreamUsageIntegrityComplete) {
			result[domain] = ChannelUpstreamUsageMetrics{Available: metrics.Available, Granularity: "day", ExpectedHours: metrics.ExpectedHours,
				IntegrityStatus: upstreamUsageIntegrityWindowMismatch, AdjustedCostStatus: upstreamUsageIntegrityWindowMismatch}
		}
	}
}

func (m *Monitor) loadChannelUpstreamUsageRows(ctx context.Context, scope stabilityScope) ([]ChannelUpstreamUsageHour, error) {
	// Include an overlapping daily bucket so a mixed day/hour migration cannot
	// silently drop the first partial day and pass the remainder as exact.
	dbRows, err := m.storeDB.WithContext(ctx).Raw(`SELECT COALESCE(domain,''),COALESCE(hour_ts,0),COALESCE(bucket_seconds,0),
		COALESCE(requests,0),COALESCE(tokens,0),COALESCE(quota,0),COALESCE(cost_usd,0),COALESCE(unit_per_usd,0),
		COALESCE(fetched_at,0),COALESCE(provider,''),COALESCE(source_kind,''),COALESCE(provisional,0)
		FROM channel_upstream_usage_hours
		WHERE hour_ts >= ? AND hour_ts < ?
		ORDER BY domain ASC,hour_ts ASC`, cstDayStart(scope.FromTs), scope.ToTs).Rows()
	if err != nil {
		return nil, err
	}
	defer dbRows.Close()
	rows := make([]ChannelUpstreamUsageHour, 0, 4096)
	for dbRows.Next() {
		var row ChannelUpstreamUsageHour
		if err := dbRows.Scan(&row.Domain, &row.HourTs, &row.BucketSeconds, &row.Requests, &row.Tokens, &row.Quota,
			&row.CostUSD, &row.UnitPerUSD, &row.FetchedAt, &row.Provider, &row.SourceKind, &row.Provisional); err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	if err := dbRows.Err(); err != nil {
		return nil, err
	}
	return rows, nil
}

func (m *Monitor) loadChannelUpstreamUsageWindow(ctx context.Context, scope stabilityScope, now int64, accounts map[string]ChannelUpstreamAccountView, finance channelFinanceSnapshot) (map[string]ChannelUpstreamUsageMetrics, error) {
	rows, err := m.loadChannelUpstreamUsageRows(ctx, scope)
	if err != nil {
		return nil, err
	}
	versions, err := m.loadChannelRechargeVersions(ctx, accounts, finance)
	if err != nil {
		return nil, err
	}
	return projectChannelUpstreamUsageWindow(rows, scope, now, accounts, versions)
}

// The same bucket validation is used by channel totals and daily finance bills.
// Callers provide rows in domain/hour order; this projection performs no I/O.
func projectChannelUpstreamUsageWindow(rows []ChannelUpstreamUsageHour, scope stabilityScope, now int64, accounts map[string]ChannelUpstreamAccountView, versions map[string][]channelRechargeVersion) (map[string]ChannelUpstreamUsageMetrics, error) {
	return projectUpstreamUsageBuckets(rows, scope, now, accounts, versions, nil)
}

// accepted observes only validated buckets. Callers must still check the final
// domain integrity: a later overlap or invalid bucket invalidates its total.
func projectUpstreamUsageBuckets(rows []ChannelUpstreamUsageHour, scope stabilityScope, now int64, accounts map[string]ChannelUpstreamAccountView, versions map[string][]channelRechargeVersion, accepted func(ChannelUpstreamUsageHour)) (map[string]ChannelUpstreamUsageMetrics, error) {
	type aggregate struct {
		metrics        ChannelUpstreamUsageMetrics
		completed      int64
		adjusted       float64
		adjustedOK     bool
		adjustedStatus string
		ratio          float64
		ratioSet       bool
		ratioVaries    bool
		lastEnd        int64
		integrity      string
		breakdown      ChannelAdjustedCostBreakdown
	}
	aggregates := make(map[string]*aggregate)
	for _, row := range rows {
		// Configuration evidence must not count as a zero bill, coverage, or
		// freshness. Real collection replaces this marker while keeping its unit.
		if row.SourceKind == upstreamUsageSourceUnitBoundary {
			continue
		}
		account, configured := accounts[row.Domain]
		if !configured || !account.UsageSyncEnabled || row.Provider != account.Provider {
			continue
		}
		accountFrom := scope.FromTs
		if account.FinanceRequiredFrom > accountFrom {
			accountFrom = account.FinanceRequiredFrom
		}
		expected := expectedUpstreamUsageHours(stabilityScope{FromTs: accountFrom, ToTs: scope.ToTs}, now)
		seconds := row.BucketSeconds
		if seconds <= 0 {
			seconds = 3600
		}
		end := row.HourTs + seconds
		granularity := account.UsageGranularity
		if granularity == "" {
			granularity = upstreamUsageGranularity(account.Provider, account.UsageAdapter)
		}
		if row.Provider == upstreamProviderAICodeWith {
			if row.SourceKind == upstreamUsageAdapterAICodeWithRecord {
				granularity = "hour"
			} else {
				granularity = "day"
			}
		}
		if end <= accountFrom || (granularity == "hour" && (row.HourTs < accountFrom || end > scope.ToTs)) {
			continue
		}
		a := aggregates[row.Domain]
		if a == nil {
			a = &aggregate{metrics: ChannelUpstreamUsageMetrics{Available: true, ExpectedHours: expected, Granularity: granularity}, adjustedOK: true, adjustedStatus: upstreamAdjustedCostComplete, integrity: upstreamUsageIntegrityComplete}
			aggregates[row.Domain] = a
		} else if a.metrics.Granularity != granularity {
			a.metrics.Granularity = "mixed"
		}
		if end > scope.ToTs || row.HourTs < accountFrom {
			a.integrity = upstreamUsageIntegrityWindowMismatch
			continue
		}
		if a.lastEnd > row.HourTs {
			a.integrity = upstreamUsageIntegrityOverlap
			continue
		}
		a.lastEnd = end
		if row.Provider == upstreamProviderTokenForce {
			var valid bool
			row, valid = tokenForceBillFaceValue(row)
			if !valid {
				a.integrity = upstreamUsageIntegrityInvalidAmount
				continue
			}
		}
		unitBased := row.Provider == upstreamProviderNewAPI || row.Provider == upstreamProviderTokenForce
		expectedCost := 0.0
		if unitBased && validUpstreamEconomicUnit(row.UnitPerUSD) {
			expectedCost = row.Quota / row.UnitPerUSD
		}
		costTolerance := math.Max(1e-9, math.Abs(expectedCost)*1e-9)
		if math.IsNaN(row.CostUSD) || math.IsInf(row.CostUSD, 0) || row.CostUSD < 0 ||
			(row.Quota != 0 && unitBased && (!validUpstreamEconomicUnit(row.UnitPerUSD) || math.Abs(row.CostUSD-expectedCost) > costTolerance)) {
			a.integrity = upstreamUsageIntegrityInvalidAmount
			continue
		}
		a.metrics.Requests += row.Requests
		a.metrics.Tokens += row.Tokens
		a.metrics.CostUSD += row.CostUSD
		if accepted != nil {
			accepted(row)
		}
		a.metrics.Provisional = a.metrics.Provisional || row.Provisional
		a.completed += seconds
		if until := end; until > a.metrics.DataUntil {
			a.metrics.DataUntil = until
		}
		if row.Provider == upstreamProviderOpenOx {
			a.adjustedOK, a.adjustedStatus = false, openOxSubscriptionCostUnknown
			continue
		}
		if upstreamBillHasZeroFaceValue(row) {
			a.breakdown.KnownBuckets++
			continue // No fabricated paid:credit terms or displayed ratio.
		}
		paid, credit, status := rechargeTermsForBucket(versions[row.Domain], row.HourTs, row.HourTs+seconds)
		if status != upstreamAdjustedCostComplete {
			a.breakdown.UnresolvedBuckets++
			a.breakdown.UnresolvedBillUSD += row.CostUSD
			a.adjustedOK = false
			if a.adjustedStatus == upstreamAdjustedCostComplete || status == upstreamAdjustedCostBucketAmbiguous {
				a.adjustedStatus = status
			}
			continue
		}
		adjusted, ratio, ok := adjustedUpstreamUsageCost(row.CostUSD, ChannelDomainCost{RechargePaid: paid, RechargeCredit: credit}, true)
		if !ok {
			a.breakdown.UnresolvedBuckets++
			a.breakdown.UnresolvedBillUSD += row.CostUSD
			a.adjustedOK = false
			a.adjustedStatus = upstreamAdjustedCostMissingHistory
			continue
		}
		a.adjusted += adjusted
		a.breakdown.KnownBuckets++
		if !a.ratioSet {
			a.ratio, a.ratioSet = ratio, true
		} else if math.Abs(a.ratio-ratio) > 1e-12 {
			a.ratioVaries = true
		}
	}
	result := make(map[string]ChannelUpstreamUsageMetrics, len(aggregates))
	for domain, a := range aggregates {
		a.metrics.IntegrityStatus = a.integrity
		if a.integrity != upstreamUsageIntegrityComplete {
			// 有重叠或非法金额时，任何部分合计都可能误导财务判断；保留“有数据”
			// 和明确错误状态，但金额/请求/覆盖一律 fail closed。
			a.metrics.Requests = 0
			a.metrics.Tokens = 0
			a.metrics.CostUSD = 0
			a.metrics.CompletedHours = 0
			a.metrics.Complete = false
			a.metrics.AdjustedCostAvailable = false
			a.metrics.AdjustedCostUSD = 0
			a.metrics.AdjustedCostStatus = a.integrity
			result[domain] = a.metrics
			continue
		}
		a.metrics.CompletedHours = a.completed / 3600
		a.metrics.Complete = (a.metrics.ExpectedHours == 0 || a.completed >= a.metrics.ExpectedHours*3600) && !a.metrics.Provisional
		a.metrics.AdjustedCostAvailable = a.adjustedOK && (a.ratioSet || a.metrics.CostUSD == 0)
		a.metrics.AdjustedCostStatus = a.adjustedStatus
		// Publish a separate subtotal only after whole-domain integrity checks.
		// Do not make subscription usage look like a partially known cash cost.
		if accounts[domain].Provider != upstreamProviderOpenOx &&
			!math.IsNaN(a.adjusted) && !math.IsInf(a.adjusted, 0) &&
			!math.IsNaN(a.breakdown.UnresolvedBillUSD) && !math.IsInf(a.breakdown.UnresolvedBillUSD, 0) {
			a.breakdown.KnownCostUSD = a.adjusted
			a.metrics.AdjustedCostBreakdown = &a.breakdown
		}
		if a.metrics.AdjustedCostAvailable {
			a.metrics.AdjustedCostUSD = a.adjusted
			a.metrics.RechargeRatioVaries = a.ratioVaries
			if !a.ratioVaries {
				a.metrics.RechargeRatio = a.ratio
			}
		}
		result[domain] = a.metrics
	}
	// A daily-only provider cannot supply a precise rolling-hour bill. Report
	// that unsupported boundary even when no complete bucket fits the range;
	// an empty selection is not evidence of zero consumption or failed capture.
	for domain, account := range accounts {
		granularity := account.UsageGranularity
		if granularity == "" {
			granularity = upstreamUsageGranularity(account.Provider, account.UsageAdapter)
		}
		if !account.UsageSyncEnabled {
			continue
		}
		if _, found := result[domain]; !found {
			accountFrom := scope.FromTs
			if account.FinanceRequiredFrom > accountFrom {
				accountFrom = account.FinanceRequiredFrom
			}
			expected := expectedUpstreamUsageHours(stabilityScope{FromTs: accountFrom, ToTs: scope.ToTs}, now)
			missing := ChannelUpstreamUsageMetrics{ExpectedHours: expected, Granularity: granularity}
			if granularity == "day" && (scope.FromTs != cstDayStart(scope.FromTs) || scope.ToTs != cstDayStart(scope.ToTs)) {
				missing.IntegrityStatus = upstreamUsageIntegrityWindowMismatch
			}
			// No rows means unknown consumption, not a zero-hour requested range.
			result[domain] = missing
		}
	}
	return result, nil
}

func managementVendors(domain *channelDomainBuild, finance channelFinanceSnapshot, canEdit bool) []ChannelManagementVendor {
	vendors := make([]ChannelManagementVendor, 0, len(domain.Vendors))
	for _, vendor := range domain.Vendors {
		sort.Slice(vendor.Channels, func(i, j int) bool {
			leftRank, rightRank := channelManagementStatusRank(vendor.Channels[i]), channelManagementStatusRank(vendor.Channels[j])
			if leftRank != rightRank {
				return leftRank < rightRank
			}
			if usageAggLess(vendor.Channels[i].Usage, vendor.Channels[j].Usage) {
				return true
			}
			if usageAggLess(vendor.Channels[j].Usage, vendor.Channels[i].Usage) {
				return false
			}
			return vendor.Channels[i].ID < vendor.Channels[j].ID
		})
		outChannels := make([]ChannelManagementChannel, 0, len(vendor.Channels))
		for _, ch := range vendor.Channels {
			var savedRate *channelEditorRate
			if canEdit && ch.Current {
				savedRate = finance.editorRate(ch.ID)
			}
			outChannels = append(outChannels, ChannelManagementChannel{
				ID: ch.ID, Name: ch.Name, Host: ch.BaseHost, Vendor: ch.Vendor, Status: ch.Status, Current: ch.Current,
				ConfiguredGroups: ch.ConfiguredGroups, ModelCount: ch.ModelCount, SavedRate: savedRate,
				Stability: ch.Usage.stability(), StabilityBasis: ch.Usage.stabilityBasis(), Usage: ch.Usage.metrics(), Groups: managementGroups(ch.Groups, ch.ConfiguredGroups, ch.BaseDomain, ch.ID, finance),
			})
		}
		vendors = append(vendors, ChannelManagementVendor{Name: vendor.Name, Usage: vendor.Usage.metrics(), Channels: outChannels})
	}
	sort.Slice(vendors, func(i, j int) bool {
		a := domain.Vendors[vendors[i].Name].Usage
		b := domain.Vendors[vendors[j].Name].Usage
		if usageAggLess(a, b) {
			return true
		}
		if usageAggLess(b, a) {
			return false
		}
		return vendors[i].Name < vendors[j].Name
	})
	return vendors
}

func (m *Monitor) buildChannelManagementReport(ctx context.Context, scope stabilityScope, now int64, canEdit bool) (*ChannelManagementReport, error) {
	scope = channelFinalizedScope(scope, now)
	if scope.FromTs >= scope.ToTs {
		return nil, fmt.Errorf("所选范围尚无可定稿的完整小时，请稍后查询或选择更早的区间")
	}
	finance, err := m.loadChannelFinanceSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	websiteGroups, websiteGroupsSyncedAt, err := m.loadWebsiteGroupRates(ctx, finance)
	if err != nil {
		return nil, err
	}
	businessGroupPolicies, err := loadChannelBusinessGroupPolicies(ctx, m.storeDB)
	if err != nil {
		return nil, fmt.Errorf("读取分组业务统计范围: %w", err)
	}
	internalAccounts, err := m.loadFinanceConfiguredInternalEvidence(ctx, scope, businessGroupPolicies)
	if err != nil {
		return nil, fmt.Errorf("读取内部账号渠道事实: %w", err)
	}
	internalUsage, err := channelInternalUsageByChannelGroup(internalAccounts)
	if err != nil {
		return nil, fmt.Errorf("汇总内部账号渠道用量: %w", err)
	}
	upstreamAccounts, err := m.loadChannelUpstreamViews(ctx)
	if err != nil {
		return nil, fmt.Errorf("读取上游账户状态: %w", err)
	}
	retirements, err := m.loadChannelUpstreamRetirements(ctx)
	if err != nil {
		return nil, fmt.Errorf("读取停止使用标记: %w", err)
	}
	domainAliases, err := loadChannelDomainAliases(ctx, m.storeDB)
	if err != nil {
		return nil, fmt.Errorf("读取域名归并: %w", err)
	}
	aliasesByTarget := channelDomainAliasesByTarget(domainAliases)
	upstreamUsage, err := m.loadChannelUpstreamUsage(ctx, scope, now, upstreamAccounts, finance)
	if err != nil {
		return nil, fmt.Errorf("读取上游使用日志汇总: %w", err)
	}
	naturalDayBills, err := m.loadChannelUpstreamNaturalDayBills(ctx, scope, now, upstreamAccounts, finance)
	if err != nil {
		return nil, fmt.Errorf("读取自然日上游账单: %w", err)
	}
	if err := m.applyChannelInternalCostViews(ctx, scope, now, businessGroupPolicies, internalAccounts, upstreamUsage, naturalDayBills); err != nil {
		return nil, err
	}
	assessments, assessmentErr := m.upstreamBalanceAssessments(ctx, now, upstreamAccounts, m.loadAlertConfig())
	if assessmentErr != nil {
		// 动态余额评估是增强信息；本地评估异常不能让渠道用量主报表不可用。
		slog.Warn("计算渠道余额可用天数失败", "err", assessmentErr)
		assessments = map[string]ChannelUpstreamBalanceAssessment{}
	}
	var snaps []struct {
		ID, Type, Status int
		Name             string
		Vendor           string
		BaseDomain       string
		BaseHost         string
		Groups           string
		Models           string
		UpdatedAt        int64
		DeletedAt        int64
	}
	tx := m.storeDB.WithContext(ctx).Raw(`SELECT id,type,status,COALESCE(name,'') name,
		COALESCE(vendor,'') vendor,COALESCE(base_domain,'') base_domain,COALESCE(base_host,'') base_host,
		COALESCE(groups,'') groups,COALESCE(models,'') models,updated_at,deleted_at
		FROM channel_snaps ORDER BY id LIMIT ?`, maxChannelManagementChannels+1).Scan(&snaps)
	if tx.Error != nil {
		return nil, fmt.Errorf("读取渠道快照: %w", tx.Error)
	}
	if len(snaps) > maxChannelManagementChannels {
		return nil, fmt.Errorf("渠道数超过安全上限 %d，为保证准确性已拒绝返回部分结果", maxChannelManagementChannels)
	}

	channels := make(map[int]*channelManagementBuild, len(snaps))
	configuredDomainSet := map[string]bool{}
	vendorSet, groupSet := map[string]bool{}, map[string]bool{}
	var configUpdatedAt int64
	currentChannels, enabledChannels, unconfiguredChannels := 0, 0, 0
	for _, snap := range snaps {
		vendor := strings.TrimSpace(snap.Vendor)
		if vendor == "" {
			vendor = newAPIChannelTypeName(snap.Type)
		}
		if vendor == "" {
			vendor = "未识别厂商"
		}
		name := strings.TrimSpace(snap.Name)
		if name == "" {
			name = fmt.Sprintf("渠道 #%d", snap.ID)
		}
		allConfiguredGroups := sortedUnique(splitList(snap.Groups))
		configuredGroups := make([]string, 0, len(allConfiguredGroups))
		for _, group := range allConfiguredGroups {
			if channelBusinessGroupIncluded(businessGroupPolicies, group) {
				configuredGroups = append(configuredGroups, group)
			}
		}
		current := snap.DeletedAt == 0
		channels[snap.ID] = &channelManagementBuild{
			ID: snap.ID, Name: name, Vendor: vendor, Status: snap.Status, Current: current,
			BaseDomain: strings.TrimSpace(snap.BaseDomain), BaseHost: strings.TrimSpace(snap.BaseHost),
			ConfiguredGroups: configuredGroups, BusinessGroupOnly: len(allConfiguredGroups) > 0 && len(configuredGroups) == 0,
			ModelCount: len(sortedUnique(splitList(snap.Models))), Groups: map[string]*channelUsageAgg{},
		}
		if snap.UpdatedAt > configUpdatedAt {
			configUpdatedAt = snap.UpdatedAt
		}
	}

	var usageRows []channelManagementUsageRow
	tx = m.storeDB.WithContext(ctx).Raw(`SELECT channel_id,COALESCE(grp,'') grp,
		MIN(traffic_class_version) delivery_min, MAX(traffic_class_version) delivery_max,
		COALESCE(SUM(success+anomaly+failed),0) requests,
		COALESCE(SUM(success),0) success,COALESCE(SUM(anomaly),0) anomaly,
		COALESCE(SUM(failed),0) failed,
		COALESCE(SUM(tokens),0) tokens,COALESCE(SUM(quota),0) quota
		FROM stability_hour_samples WHERE hour_ts>=? AND hour_ts<? AND traffic_class_version IN ?
		GROUP BY channel_id,grp LIMIT ?`, scope.FromTs, scope.ToTs, accountingTrafficVersions(), maxChannelManagementRows+1).Scan(&usageRows)
	if tx.Error != nil {
		return nil, fmt.Errorf("读取渠道用量汇总: %w", tx.Error)
	}
	if len(usageRows) > maxChannelManagementRows {
		return nil, fmt.Errorf("渠道×服务分组维度超过安全上限 %d，为保证准确性已拒绝返回部分结果", maxChannelManagementRows)
	}
	var dataWarnings []ChannelManagementDataWarning
	sampledKeys := make(map[channelInternalUsageKey]bool, len(usageRows))
	for _, row := range usageRows {
		groupName := strings.TrimSpace(row.Grp)
		if groupName != "" && !channelBusinessGroupIncluded(businessGroupPolicies, groupName) {
			continue
		}
		sampledKeys[channelInternalUsageKey{ChannelID: row.ChannelID, Group: groupName}] = true
		if fact, ok := internalUsage[channelInternalUsageKey{ChannelID: row.ChannelID, Group: groupName}]; ok {
			if shortfall, short := subtractChannelInternalUsage(&row, fact); short {
				dataWarnings = append(dataWarnings, ChannelManagementDataWarning{
					Kind: channelDataWarningInternalExceedsSampled, ChannelID: row.ChannelID, Group: groupName,
					MissingRequests: shortfall.Requests, MissingTokens: shortfall.Tokens, MissingQuota: shortfall.Quota,
				})
			}
		}
		ch := channels[row.ChannelID]
		if ch == nil {
			// 小时汇总可能仍保留已删除渠道的历史使用量。为保证总数守恒，
			// 显式列为历史未知渠道，不把它猜到任何当前域名/厂商。
			ch = &channelManagementBuild{
				ID: row.ChannelID, Name: fmt.Sprintf("历史渠道 #%d", row.ChannelID), Vendor: "历史未知",
				Current: false, Groups: map[string]*channelUsageAgg{},
			}
			channels[row.ChannelID] = ch
		}
		usage := channelUsageAgg{requests: row.Requests, success: row.Success, anomaly: row.Anomaly, failed: row.Failed, tokens: row.Tokens, quota: row.Quota,
			deliveryMin: row.DeliveryMin, deliveryMax: row.DeliveryMax}
		ch.Usage.add(usage)
		if groupName == "" {
			groupName = "未标记服务分组"
		}
		if ch.Groups[groupName] == nil {
			ch.Groups[groupName] = &channelUsageAgg{}
		}
		ch.Groups[groupName].add(usage)
		groupSet[groupName] = true
	}
	// Internal usage on a channel×group with no sampled row at all is the same
	// defect (sampled hours missing); report it rather than dropping it.
	for key, fact := range internalUsage {
		if sampledKeys[key] || (key.Group != "" && !channelBusinessGroupIncluded(businessGroupPolicies, key.Group)) {
			continue
		}
		if fact.Requests > 0 || fact.Tokens > 0 || fact.Quota > 0 {
			dataWarnings = append(dataWarnings, ChannelManagementDataWarning{
				Kind: channelDataWarningInternalExceedsSampled, ChannelID: key.ChannelID, Group: key.Group,
				MissingRequests: fact.Requests, MissingTokens: fact.Tokens, MissingQuota: fact.Quota,
			})
		}
	}
	if err := m.locateChannelDataWarningHours(ctx, scope, internalAccounts, dataWarnings); err != nil {
		// Locating hours is diagnostic detail only; the report stays available.
		slog.Warn("定位渠道采样缺口小时失败", "err", err)
	}
	sort.Slice(dataWarnings, func(i, j int) bool {
		if dataWarnings[i].ChannelID != dataWarnings[j].ChannelID {
			return dataWarnings[i].ChannelID < dataWarnings[j].ChannelID
		}
		return dataWarnings[i].Group < dataWarnings[j].Group
	})

	domains := map[string]*channelDomainBuild{}
	var total channelUsageAgg
	historicalChannels := 0
	for _, ch := range channels {
		// 当前渠道只关联了明确排除的测试分组，且没有其他业务
		// 分组用量时，不进入渠道管理的面向经营视图。原始快照和日志仍保留。
		// 但已配置上游账户的主域名必须可见，否则无法管理其同步、标记停止使用。
		if ch.BusinessGroupOnly && len(ch.Groups) == 0 && !upstreamAccounts[ch.BaseDomain].Configured {
			continue
		}
		vendorSet[ch.Vendor] = true
		for _, group := range ch.ConfiguredGroups {
			groupSet[group] = true
		}
		for group := range ch.Groups {
			groupSet[group] = true
		}
		if ch.Current {
			currentChannels++
			if ch.Status == 1 {
				enabledChannels++
			}
			if ch.BaseDomain != "" {
				configuredDomainSet[ch.BaseDomain] = true
			} else {
				unconfiguredChannels++
			}
		}
		key, label, configured := "domain:"+ch.BaseDomain, ch.BaseDomain, ch.BaseDomain != ""
		if !ch.Current {
			historicalChannels++
			// 已删除渠道保留最后快照；有主域名时仍归入原渠道，便于查看历史。
			if ch.BaseDomain == "" {
				key, label, configured = "special:historical", "历史未知渠道", false
			}
		} else if ch.BaseDomain == "" {
			key, label, configured = "special:unconfigured", "未配置主地址", false
		}
		domain := domains[key]
		if domain == nil {
			domain = &channelDomainBuild{Key: key, Domain: label, Configured: configured, Groups: map[string]*channelUsageAgg{}, FinanceGroups: map[string]bool{}, Vendors: map[string]*channelVendorBuild{}}
			domains[key] = domain
		}
		domain.Usage.add(ch.Usage)
		total.add(ch.Usage)
		for group, usage := range ch.Groups {
			domain.FinanceGroups[group] = true
			if domain.Groups[group] == nil {
				domain.Groups[group] = &channelUsageAgg{}
			}
			domain.Groups[group].add(*usage)
		}
		for _, group := range ch.ConfiguredGroups {
			domain.FinanceGroups[group] = true
		}
		vendor := domain.Vendors[ch.Vendor]
		if vendor == nil {
			vendor = &channelVendorBuild{Name: ch.Vendor}
			domain.Vendors[ch.Vendor] = vendor
		}
		vendor.Usage.add(ch.Usage)
		vendor.Channels = append(vendor.Channels, ch)
	}

	responseDomains := make([]ChannelManagementDomain, 0, len(domains))
	for _, domain := range domains {
		vendors := managementVendors(domain, finance, canEdit)
		upstream := upstreamAccounts[domain.Domain]
		if assessment, ok := assessments[domain.Domain]; ok {
			upstream.Assessment = &assessment
		}
		responseDomains = append(responseDomains, ChannelManagementDomain{
			Key: domain.Key, Domain: domain.Domain, Configured: domain.Configured, ManuallyDisabled: channelDomainManuallyDisabled(domain),
			Retiring: retirements[domain.Domain].Retiring, RetiringUpdatedAt: retirements[domain.Domain].UpdatedAt,
			RetiringReasons: retirementReasonList(retirements[domain.Domain].Reasons), RetiringReasonNote: retirements[domain.Domain].ReasonNote,
			Aliases: aliasesByTarget[domain.Domain],
			Usage:   domain.Usage.metrics(), Finance: finance.domainView(domain.Domain),
			Upstream:       upstream,
			RateConfig:     managementRateConfig(domain, finance),
			UpstreamUsage:  upstreamUsage[domain.Domain],
			NaturalDayBill: naturalDayBills[domain.Domain],
			FinanceGroups:  managementFinanceGroups(domain.FinanceGroups, domain.Domain, finance),
			Groups:         managementGroups(domain.Groups, nil, domain.Domain, 0, finance), Vendors: vendors,
		})
	}
	sort.Slice(responseDomains, func(i, j int) bool {
		if responseDomains[i].ManuallyDisabled != responseDomains[j].ManuallyDisabled {
			return !responseDomains[i].ManuallyDisabled
		}
		if responseDomains[i].Configured != responseDomains[j].Configured {
			return responseDomains[i].Configured
		}
		a, b := domains[responseDomains[i].Key].Usage, domains[responseDomains[j].Key].Usage
		if usageAggLess(a, b) {
			return true
		}
		if usageAggLess(b, a) {
			return false
		}
		return responseDomains[i].Domain < responseDomains[j].Domain
	})

	var coverage struct{ Max int64 }
	if tx := m.storeDB.WithContext(ctx).Raw("SELECT COALESCE(MAX(hour_ts),0) max FROM stability_hour_samples WHERE hour_ts>=? AND hour_ts<? AND traffic_class_version IN ?",
		scope.FromTs, scope.ToTs, accountingTrafficVersions()).Scan(&coverage); tx.Error != nil {
		return nil, fmt.Errorf("读取渠道用量新鲜度: %w", tx.Error)
	}
	dataUntil := coverage.Max
	if dataUntil > 0 {
		dataUntil += 3600
		if dataUntil > now {
			dataUntil = now
		}
	}
	var latestCoverage struct{ Max int64 }
	if tx := m.storeDB.WithContext(ctx).Raw("SELECT COALESCE(MAX(hour_ts),0) max FROM stability_hour_samples WHERE traffic_class_version IN ?",
		accountingTrafficVersions()).Scan(&latestCoverage); tx.Error != nil {
		return nil, fmt.Errorf("读取渠道用量全局新鲜度: %w", tx.Error)
	}
	latestDataUntil := latestCoverage.Max
	if latestDataUntil > 0 {
		latestDataUntil += 3600
		if latestDataUntil > now {
			latestDataUntil = now
		}
	}

	filterDomains := make([]string, 0, len(configuredDomainSet))
	for domain := range configuredDomainSet {
		filterDomains = append(filterDomains, domain)
	}
	filterVendors := make([]string, 0, len(vendorSet))
	for vendor := range vendorSet {
		filterVendors = append(filterVendors, vendor)
	}
	filterGroups := make([]string, 0, len(groupSet))
	for group := range groupSet {
		filterGroups = append(filterGroups, group)
	}
	sort.Strings(filterDomains)
	sort.Strings(filterVendors)
	sort.Strings(filterGroups)

	// Always expose the actual exclusive cutoff, including partial date ranges.
	const rangeFormat = "2006-01-02 15:04"
	aliasTargets := make([]string, 0, len(upstreamAccounts))
	for domain, account := range upstreamAccounts {
		if account.Configured && domainAliases[domain] == "" {
			aliasTargets = append(aliasTargets, domain)
		}
	}
	sort.Strings(aliasTargets)
	return &ChannelManagementReport{
		Enabled:       true,
		AliasTargets:  aliasTargets,
		Finance:       finance.settingsView(),
		WebsiteGroups: websiteGroups, WebsiteGroupsSyncedAt: websiteGroupsSyncedAt,
		Meta: ChannelManagementMeta{
			FromTs: scope.FromTs, ToTs: scope.ToTs,
			From: time.Unix(scope.FromTs, 0).In(cstLocation).Format(rangeFormat),
			To:   time.Unix(scope.ToTs, 0).In(cstLocation).Format(rangeFormat), GeneratedAt: now,
			DataUntil: dataUntil, LatestDataUntil: latestDataUntil, ChannelConfigUpdatedAt: configUpdatedAt,
			TimeZone: "Asia/Shanghai", Source: "monitor_local_hourly_rollup",
			DataCoverage: m.accountingDataCoverage(ctx, scope.FromTs, scope.ToTs, now),
		},
		Summary: ChannelManagementSummary{
			ConfiguredDomains: len(configuredDomainSet), CurrentChannels: currentChannels,
			EnabledChannels: enabledChannels, Unconfigured: unconfiguredChannels,
			HistoricalChannels: historicalChannels, Usage: total.metrics(),
		},
		Filters: ChannelManagementFilters{Domains: filterDomains, Vendors: filterVendors, Groups: filterGroups},
		Domains: responseDomains, InternalAccounts: internalAccounts.SyncState, InternalScopeComplete: internalAccounts.Complete,
		DataWarnings: dataWarnings,
	}, nil
}

// locateChannelDataWarningHours fills in which hours are short for each warned
// channel×group, using one bounded per-hour read of the sampled rollup.
func (m *Monitor) locateChannelDataWarningHours(ctx context.Context, scope stabilityScope, internal financeConfiguredInternalEvidence, warnings []ChannelManagementDataWarning) error {
	if len(warnings) == 0 {
		return nil
	}
	ids := make([]int, 0, len(warnings))
	seen := map[int]bool{}
	for _, w := range warnings {
		if !seen[w.ChannelID] {
			seen[w.ChannelID] = true
			ids = append(ids, w.ChannelID)
		}
	}
	var rows []struct {
		HourTs    int64
		ChannelID int
		Grp       string
		Requests  int64
		Tokens    int64
		Quota     int64
	}
	if err := m.storeDB.WithContext(ctx).Raw(`SELECT hour_ts,channel_id,COALESCE(grp,'') grp,
		COALESCE(SUM(success+anomaly+failed),0) requests,COALESCE(SUM(tokens),0) tokens,COALESCE(SUM(quota),0) quota
		FROM stability_hour_samples WHERE hour_ts>=? AND hour_ts<? AND traffic_class_version IN ? AND channel_id IN ?
		GROUP BY hour_ts,channel_id,grp LIMIT ?`, scope.FromTs, scope.ToTs, accountingTrafficVersions(), ids, maxChannelManagementRows+1).Scan(&rows).Error; err != nil {
		return err
	}
	if len(rows) > maxChannelManagementRows {
		// Too many hours to locate exactly: list none rather than a partial,
		// misleading set. The totals in each warning are still exact.
		for i := range warnings {
			warnings[i].Hours, warnings[i].HoursTruncated = nil, true
		}
		return nil
	}
	sampled := map[channelInternalUsageKey]map[int64]channelInternalUsageFact{}
	for _, row := range rows {
		key := channelInternalUsageKey{ChannelID: row.ChannelID, Group: strings.TrimSpace(row.Grp)}
		if sampled[key] == nil {
			sampled[key] = map[int64]channelInternalUsageFact{}
		}
		// Groups that differ only by surrounding spaces are one group.
		f := sampled[key][row.HourTs]
		f.Requests, f.Tokens, f.Quota = f.Requests+row.Requests, f.Tokens+row.Tokens, f.Quota+row.Quota
		sampled[key][row.HourTs] = f
	}
	for i := range warnings {
		key := channelInternalUsageKey{ChannelID: warnings[i].ChannelID, Group: warnings[i].Group}
		warnings[i].Hours, warnings[i].HoursTruncated = channelInternalShortfallHours(internal, sampled[key], key.ChannelID, key.Group)
	}
	return nil
}

func (m *Monitor) serveChannelManagementReport(c *gin.Context) {
	// 报表包含刚保存的本地倍率配置，禁止浏览器复用同 URL 的旧响应。
	c.Header("Cache-Control", "no-store")
	if !m.cfg.StabilityEnabled {
		c.JSON(200, gin.H{"enabled": false})
		return
	}
	maxDays := m.cfg.stabilityQueryDays()
	scope, err := channelManagementRange(c, time.Now(), maxDays)
	if err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	// 渠道管理页只接受日期范围；不复用稳定性页的其他维度查询参数。
	scope.Group, scope.Model, scope.Vendor, scope.ChannelID = "", "", "", 0
	ctx, cancel := context.WithTimeout(c.Request.Context(), 6*time.Second)
	defer cancel()
	canEdit := c.GetInt("urole") >= roleRoot
	report, err := m.buildChannelManagementReport(ctx, scope, time.Now().Unix(), canEdit)
	if err != nil {
		writeStabilityReadError(c, err)
		return
	}
	m.addHKChannels(c.Request.Context(), report, time.Now())
	report.Finance.CanEdit = canEdit
	report.CostClosure = ChannelCostClosureCapability{
		Enabled: m.cfg.ChannelCostClosureEnabled,
		Domains: append([]string(nil), m.cfg.ChannelCostClosureDomains...),
	}
	if report.Finance.CanEdit {
		recoveryDomains, err := m.channelCostRecoveryDomains(c.Request.Context())
		if err != nil {
			c.JSON(503, gin.H{"error": "读取待生效计价任务失败"})
			return
		}
		report.CostClosure.RecoveryDomains = recoveryDomains
	}
	c.JSON(200, report)
}

// channelManagementRange keeps the channel report's date shortcuts compatible
// with stabilityRange, while adding a rolling-hour option scoped to this page.
// Hourly reports use completed buckets only, so an in-progress hour is never
// presented as final usage.
func channelManagementRange(c *gin.Context, now time.Time, maxDays int) (stabilityScope, error) {
	rawHours := strings.TrimSpace(c.Query("hours"))
	if rawHours == "" {
		scope, err := stabilityRange(c, now, maxDays)
		if err != nil {
			return stabilityScope{}, err
		}
		scope = channelFinalizedScope(scope, now.Unix())
		if scope.FromTs >= scope.ToTs {
			return stabilityScope{}, fmt.Errorf("所选范围尚无可定稿的完整小时，请稍后查询或选择更早的区间")
		}
		return scope, nil
	}
	if strings.TrimSpace(c.Query("from")) != "" || strings.TrimSpace(c.Query("to")) != "" || strings.TrimSpace(c.Query("days")) != "" {
		return stabilityScope{}, fmt.Errorf("hours 不能与 days、from 或 to 同时提供")
	}
	hours, err := strconv.Atoi(rawHours)
	if err != nil || hours < 1 {
		return stabilityScope{}, fmt.Errorf("hours 必须为正整数")
	}
	if maxDays <= 0 {
		maxDays = 90
	}
	if hours > maxDays*24 {
		return stabilityScope{}, fmt.Errorf("查询范围不能超过 %d 天", maxDays)
	}
	end := time.Unix(finalizedStabilityHourTo(now.Unix()), 0)
	start := end.Add(-time.Duration(hours) * time.Hour)
	return stabilityScope{FromTs: start.Unix(), ToTs: end.Unix(), RangeHours: hours}, nil
}

// Use the same closed-hour boundary for facts, upstream bills and coverage.
// Rolling windows keep their full duration; date selections keep their start.
func channelFinalizedScope(scope stabilityScope, now int64) stabilityScope {
	scope.ToTs = min(scope.ToTs, finalizedStabilityHourTo(now)) / 3600 * 3600
	if scope.RangeHours > 0 {
		scope.FromTs = scope.ToTs - int64(scope.RangeHours)*3600
	}
	if scope.FromTs > scope.ToTs {
		scope.FromTs = scope.ToTs
	}
	return scope
}
