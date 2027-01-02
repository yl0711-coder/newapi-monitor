package monitor

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/mail"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	upstreamProviderNewAPI     = "newapi"
	upstreamProviderSub2API    = "sub2api"
	upstreamProviderAICodeWith = "aicodewith"
	upstreamProviderTokenForce = "tokenforce"

	upstreamStatusPending     = "pending"
	upstreamStatusOK          = "ok"
	upstreamStatusError       = "error"
	upstreamStatusReconnect   = "reconnect"
	upstreamStatusDisabled    = "disabled"
	upstreamStatusUnsupported = "unsupported"

	maxChannelUpstreamBody    = 128 << 10
	maxUpstreamResponseBody   = 1 << 20
	maxAICodeWithKeyNameRunes = 64
	defaultNewAPIQuotaPerUSD  = 500000.0
	upstreamCredentialVersion = 1
	// 配置页面按行动态添加 Key，不以业务套餐数作人为限制。
	// 这里的 64 只是请求体/密文和单轮上游访问的安全边界，而不是 UI 固定槽位。
	maxAICodeWithAPIKeys = 64
	// 管理端一次只验证少量新增/替换 Key。更大的集合通过多次原子保存逐步加入，
	// 避免一个浏览器请求为了账户级 8 秒节流持续数分钟。
	maxAICodeWithKeyChangesPerSave = 4
)

// ChannelUpstreamAccount 是归并主域名对应的上游面板账户。
// Credential 只保存 AES-256-GCM 密文；任何 API 响应都不会返回该字段。
// BalanceKnown 明确区分“真实余额为 0”和“从未成功读取”，同步失败不会把旧余额覆盖成 0。
type ChannelUpstreamAccount struct {
	Domain            string  `gorm:"primaryKey;size:253;column:domain"`
	Provider          string  `gorm:"size:24;index"`
	BaseURL           string  `gorm:"size:512;column:base_url"`
	Account           string  `gorm:"size:320"`
	UserID            int64   `gorm:"column:user_id"`
	Credential        string  `gorm:"type:text"`
	CredentialVersion int     `gorm:"column:credential_version"`
	Enabled           bool    `gorm:"column:enabled"`
	BalanceUSD        float64 `gorm:"column:balance_usd"`
	BalanceKnown      bool    `gorm:"column:balance_known"`
	BalanceRaw        float64 `gorm:"column:balance_raw"`
	BalanceUnit       float64 `gorm:"column:balance_unit"`
	// A unit edit is effective at the next UTC accounting hour. The immediately
	// preceding open hour can still be decoded with BalanceUnitPrevious; older
	// unseen history is retained as unpriced evidence rather than guessed using
	// today's unit. Published buckets/events carry their own immutable unit.
	BalanceUnitPrevious     float64 `gorm:"column:balance_unit_previous"`
	BalanceUnitEffectiveAt  int64   `gorm:"column:balance_unit_effective_at"`
	EconomicUnitUnavailable bool    `gorm:"-" json:"-"`
	UnitAssumed             bool    `gorm:"column:unit_assumed"`
	Status                  string  `gorm:"size:24;index"`
	LastError               string  `gorm:"size:512;column:last_error"`
	LastAttemptAt           int64   `gorm:"column:last_attempt_at"`
	LastSuccessAt           int64   `gorm:"column:last_success_at;index"`
	NextSyncAt              int64   `gorm:"column:next_sync_at;index"`
	ConsecutiveFails        int     `gorm:"column:consecutive_fails"`
	CreatedAt               int64   `gorm:"column:created_at"`
	UpdatedAt               int64   `gorm:"column:updated_at;index"`
	UpdatedBy               string  `gorm:"size:128;column:updated_by"`
	// 使用日志同步必须由管理员显式打开。它和余额快照独立：余额可用于预警，
	// 使用日志才可用于某个日期范围内的上游消费汇总。
	UsageSyncEnabled      bool   `gorm:"column:usage_sync_enabled"`
	UsageStatus           string `gorm:"size:24;column:usage_status"`
	UsageLastError        string `gorm:"size:512;column:usage_last_error"`
	UsageLastAttemptAt    int64  `gorm:"column:usage_last_attempt_at"`
	UsageLastSuccessAt    int64  `gorm:"column:usage_last_success_at;index"`
	UsageNextSyncAt       int64  `gorm:"column:usage_next_sync_at;index"`
	UsageConsecutiveFails int    `gorm:"column:usage_consecutive_fails"`
	// UsageAdapter records the verified provider capability selected for this
	// account. In particular, older Sub2API releases may only expose the daily
	// stats endpoint; remembering the fallback prevents probing a missing route
	// on every low-frequency sync.
	UsageAdapter string `gorm:"size:32;column:usage_adapter"`
	// UsageTailMode is a durable scheduling strategy, not provider capability.
	// Empty keeps the one-window low-request path; "hourly" is learned only
	// after this account exhausts a bounded NewAPI tail request budget; "paged"
	// after one closed hour needed more pages than a round allows (see
	// NewAPIUsageTailCheckpoint).
	UsageTailMode       string `gorm:"size:16;column:usage_tail_mode"`
	UsageReviewProgress string `gorm:"size:160;column:usage_review_progress"`
	// 当天尾部刷新与历史回填分别退避。历史某一天异常不能拖慢当天数据，
	// 也不能在每次尾部刷新时无节制重试同一个高流量窗口。
	UsageBackfillLastAttemptAt    int64  `gorm:"column:usage_backfill_last_attempt_at"`
	UsageBackfillLastSuccessAt    int64  `gorm:"column:usage_backfill_last_success_at"`
	UsageBackfillNextSyncAt       int64  `gorm:"column:usage_backfill_next_sync_at;index"`
	UsageBackfillConsecutiveFails int    `gorm:"column:usage_backfill_consecutive_fails"`
	UsageBackfillLastError        string `gorm:"size:512;column:usage_backfill_last_error"`
	UsageBackfillProgress         string `gorm:"size:256;column:usage_backfill_progress"`
	// UsageBackfillCursor 是尚待补齐的时间窗口起点；0 表示初始化。NewAPI
	// 使用小时游标，只有完整小时原子发布后才前移；按日提供账单的供应商仍使用自然日游标。
	// UsageBackfillDone 只说明配置范围内的历史已完成，不表示今天的实时性。
	UsageBackfillCursor int64 `gorm:"column:usage_backfill_cursor"`
	UsageBackfillDone   bool  `gorm:"column:usage_backfill_done"`
	UsageDataUntil      int64 `gorm:"column:usage_data_until"`
	RecordsStartedAt    int64 `gorm:"column:records_started_at"`
}

// ChannelUpstreamUsageHour 是上游账户账单的本地脱敏汇总。BucketSeconds=3600
// 表示小时级聚合；AICodeWith 以及旧版 Sub2API 兼容接口只给出中国自然日聚合，
// 因此用 BucketSeconds=86400（当天尾部为已覆盖秒数）保留真实粒度，不伪造小时分布。
// 不保留 API Key、Cookie、请求体、响应体、用户内容或远端原始日志 ID；页面按日期范围
// 仅查询这里，绝不因用户刷新而访问上游。按供应商真实粒度重算能处理延迟入账，
// 又不依赖不可靠的跨版本日志 ID 去重。
type ChannelUpstreamUsageHour struct {
	SourceCostUnits int64   `gorm:"column:source_cost_units"`
	SourceKind      string  `gorm:"size:24;column:source_kind"`
	Provisional     bool    `gorm:"column:provisional"`
	Domain          string  `gorm:"primaryKey;size:253;column:domain"`
	HourTs          int64   `gorm:"primaryKey;column:hour_ts"`
	BucketSeconds   int64   `gorm:"column:bucket_seconds"`
	Requests        int64   `gorm:"column:requests"`
	Tokens          int64   `gorm:"column:tokens"`
	Quota           float64 `gorm:"column:quota"`
	CostUSD         float64 `gorm:"column:cost_usd"`
	// UnitPerUSD records the conversion evidence used to derive CostUSD from
	// Quota. It is intentionally stored on every converted bucket so an account
	// unit change cannot silently mix two monetary bases in one report.
	UnitPerUSD float64 `gorm:"column:unit_per_usd"`
	FetchedAt  int64   `gorm:"column:fetched_at;index"`
	Provider   string  `gorm:"size:24;column:provider"`
}

// NewAPIUsageBackfillCheckpoint 是 NewAPI 高密度历史小时的脱敏分页断点。
// 它只保存累计计数和首页指纹，不保存上游原始日志、用户内容或凭据。每页完成后
// 与 NextPage 一起原子落库；达到单轮请求预算或进程重启后可从下一页继续。
// 公共 ChannelUpstreamUsageHour 仍只会在整个小时复核完成后一次性发布。
type NewAPIUsageBackfillCheckpoint struct {
	Domain               string  `gorm:"primaryKey;size:253;column:domain"`
	WindowFrom           int64   `gorm:"column:window_from"`
	WindowTo             int64   `gorm:"column:window_to"`
	NextPage             int     `gorm:"column:next_page"`
	Total                int64   `gorm:"column:total"`
	SourceRows           int64   `gorm:"column:source_rows"`
	Requests             int64   `gorm:"column:requests"`
	Tokens               int64   `gorm:"column:tokens"`
	Quota                float64 `gorm:"column:quota"`
	FirstPageFingerprint string  `gorm:"size:64;column:first_page_fingerprint"`
	UpdatedAt            int64   `gorm:"column:updated_at;index"`
}

// NewAPIUsageTailCheckpoint is the live-lane counterpart of
// NewAPIUsageBackfillCheckpoint. A closed hour of a busy account may need more
// pages than one bounded tail round allows; its verified page accumulation is
// kept here (one row per domain, independent of the history lane cursor) and
// the hour is published only after every page and the first-page probe agree.
type NewAPIUsageTailCheckpoint struct {
	NewAPIUsageBackfillCheckpoint
}

func (NewAPIUsageTailCheckpoint) TableName() string { return newAPIUsageTailCheckpointTable }

const (
	newAPIUsageBackfillCheckpointTable = "new_api_usage_backfill_checkpoints"
	newAPIUsageTailCheckpointTable     = "new_api_usage_tail_checkpoints"
)

// NewAPIUsageBackfillSegment records one fully verified child window of a
// historical hour. Slow upstreams can time out while evaluating a whole hour;
// the worker then reads bounded five-minute children, but the public hourly
// aggregate is still published only after these rows form one continuous,
// gap-free cover of the parent hour. No source log or credential is retained.
type NewAPIUsageBackfillSegment struct {
	Domain               string  `gorm:"primaryKey;size:253;column:domain"`
	HourFrom             int64   `gorm:"primaryKey;column:hour_from"`
	SegmentFrom          int64   `gorm:"primaryKey;column:segment_from"`
	SegmentTo            int64   `gorm:"column:segment_to"`
	Status               string  `gorm:"size:16;column:status;index"`
	Total                int64   `gorm:"column:total"`
	SourceRows           int64   `gorm:"column:source_rows"`
	Requests             int64   `gorm:"column:requests"`
	Tokens               int64   `gorm:"column:tokens"`
	Quota                float64 `gorm:"column:quota"`
	FirstPageFingerprint string  `gorm:"size:64;column:first_page_fingerprint"`
	UpdatedAt            int64   `gorm:"column:updated_at;index"`
}

// AICodeWithKeySyncState keeps scheduling and health isolated per credential.
// The secret remains inside ChannelUpstreamAccount.Credential; this table only
// stores the opaque local slot and the remote numeric identity returned by the
// usage endpoint.
type AICodeWithKeySyncState struct {
	Domain                   string `gorm:"primaryKey;size:253;column:domain"`
	SlotID                   string `gorm:"primaryKey;size:96;column:slot_id"`
	CredentialSetVersion     string `gorm:"size:64;column:credential_set_version;index"`
	Ordinal                  int    `gorm:"column:ordinal"`
	Status                   string `gorm:"size:24;column:status;index"`
	SourceKeyID              int64  `gorm:"column:source_key_id"`
	LastError                string `gorm:"size:512;column:last_error"`
	LastAttemptAt            int64  `gorm:"column:last_attempt_at"`
	LastSuccessAt            int64  `gorm:"column:last_success_at"`
	NextSyncAt               int64  `gorm:"column:next_sync_at;index"`
	ConsecutiveFails         int    `gorm:"column:consecutive_fails"`
	TailRoundID              string `gorm:"size:96;column:tail_round_id;index"`
	BackfillCursor           int64  `gorm:"column:backfill_cursor"`
	BackfillRoundID          string `gorm:"size:96;column:backfill_round_id;index"`
	BackfillDone             bool   `gorm:"column:backfill_done"`
	BackfillLastSuccessAt    int64  `gorm:"column:backfill_last_success_at"`
	BackfillNextSyncAt       int64  `gorm:"column:backfill_next_sync_at;index"`
	BackfillConsecutiveFails int    `gorm:"column:backfill_consecutive_fails"`
	BackfillLastError        string `gorm:"size:512;column:backfill_last_error"`
	UpdatedAt                int64  `gorm:"column:updated_at;index"`
}

// AICodeWithUsageStage contains one key's result for an account-level round.
// Public ChannelUpstreamUsageHour rows are replaced only after every key in
// the frozen credential-set version has completed the same round.
type AICodeWithUsageStage struct {
	SourceCostUnits      int64
	SourceKind           string
	Provisional          bool
	UnitPerUSD           float64
	Domain               string  `gorm:"primaryKey;size:253;column:domain"`
	RoundID              string  `gorm:"primaryKey;size:96;column:round_id"`
	SlotID               string  `gorm:"primaryKey;size:96;column:slot_id"`
	HourTs               int64   `gorm:"primaryKey;column:hour_ts"`
	CredentialSetVersion string  `gorm:"size:64;column:credential_set_version;index"`
	BucketSeconds        int64   `gorm:"column:bucket_seconds"`
	Requests             int64   `gorm:"column:requests"`
	Tokens               int64   `gorm:"column:tokens"`
	Quota                float64 `gorm:"column:quota"`
	CostUSD              float64 `gorm:"column:cost_usd"`
	FetchedAt            int64   `gorm:"column:fetched_at"`
}

type AICodeWithUsageRound struct {
	UnitPerUSD           float64
	SourceEpoch          string
	RecordMode           bool   `gorm:"column:record_mode"`
	Domain               string `gorm:"primaryKey;size:253;column:domain"`
	Kind                 string `gorm:"primaryKey;size:16;column:kind"`
	RoundID              string `gorm:"size:96;column:round_id;uniqueIndex"`
	CredentialSetVersion string `gorm:"size:64;column:credential_set_version;index"`
	WindowFrom           int64  `gorm:"column:window_from"`
	WindowTo             int64  `gorm:"column:window_to"`
	CompletedKeys        int    `gorm:"column:completed_keys"`
	TotalKeys            int    `gorm:"column:total_keys"`
	Status               string `gorm:"size:24;column:status;index"`
	CreatedAt            int64  `gorm:"column:created_at"`
	UpdatedAt            int64  `gorm:"column:updated_at;index"`
}

// ChannelUpstreamAccountView 是渠道管理页可见的脱敏状态。
type ChannelUpstreamAccountView struct {
	Configured bool `json:"configured"`
	Enabled    bool `json:"enabled"`
	// SyncPaused: marked 停止使用 with no enabled channel; automatic sync skips it.
	SyncPaused                    bool                              `json:"sync_paused,omitempty"`
	Provider                      string                            `json:"provider,omitempty"`
	ProviderName                  string                            `json:"provider_name,omitempty"`
	BaseURL                       string                            `json:"base_url,omitempty"`
	AccountMasked                 string                            `json:"account_masked,omitempty"`
	APIKeyCount                   int                               `json:"api_key_count,omitempty"`
	APIKeySlots                   []AICodeWithKeySlotView           `json:"api_key_slots,omitempty"`
	BalanceUSD                    *float64                          `json:"balance_usd,omitempty"`
	BalanceWorkerEnabled          bool                              `json:"balance_worker_enabled"`
	BalanceEffectiveStatus        string                            `json:"balance_effective_status,omitempty"`
	BalanceFresh                  bool                              `json:"balance_fresh"`
	BalanceFreshnessLimitSeconds  int64                             `json:"balance_freshness_limit_seconds,omitempty"`
	ExcludeFromBalanceSummary     bool                              `json:"exclude_from_balance_summary"`
	BalanceRaw                    *float64                          `json:"balance_raw,omitempty"`
	Currency                      string                            `json:"currency,omitempty"`
	NativeCurrency                string                            `json:"native_currency,omitempty"`
	UnitPerUSD                    float64                           `json:"unit_per_usd,omitempty"`
	UnitAssumed                   bool                              `json:"unit_assumed,omitempty"`
	Status                        string                            `json:"status,omitempty"`
	LastError                     string                            `json:"last_error,omitempty"`
	LastAttemptAt                 int64                             `json:"last_attempt_at,omitempty"`
	LastSuccessAt                 int64                             `json:"last_success_at,omitempty"`
	NextSyncAt                    int64                             `json:"next_sync_at,omitempty"`
	Assessment                    *ChannelUpstreamBalanceAssessment `json:"assessment,omitempty"`
	UsageSyncEnabled              bool                              `json:"usage_sync_enabled,omitempty"`
	UsageWorkerEnabled            bool                              `json:"usage_worker_enabled"`
	UsageStatus                   string                            `json:"usage_status,omitempty"`
	UsageEffectiveStatus          string                            `json:"usage_effective_status,omitempty"`
	UsageTailPhase                string                            `json:"usage_tail_phase,omitempty"`
	UsageHistoryPhase             string                            `json:"usage_history_phase,omitempty"`
	UsageFresh                    bool                              `json:"usage_fresh"`
	UsageLagSeconds               int64                             `json:"usage_lag_seconds,omitempty"`
	UsageFreshnessLimitSeconds    int64                             `json:"usage_freshness_limit_seconds,omitempty"`
	UsageLastError                string                            `json:"usage_last_error,omitempty"`
	UsageLastSuccessAt            int64                             `json:"usage_last_success_at,omitempty"`
	UsageNextSyncAt               int64                             `json:"usage_next_sync_at,omitempty"`
	UsageDataUntil                int64                             `json:"usage_data_until,omitempty"`
	UsageBackfillDone             bool                              `json:"usage_backfill_done,omitempty"`
	UsageConsecutiveFails         int                               `json:"usage_consecutive_fails,omitempty"`
	UsageBackfillLastSuccessAt    int64                             `json:"usage_backfill_last_success_at,omitempty"`
	UsageBackfillNextSyncAt       int64                             `json:"usage_backfill_next_sync_at,omitempty"`
	UsageBackfillConsecutiveFails int                               `json:"usage_backfill_consecutive_fails,omitempty"`
	UsageBackfillLastError        string                            `json:"usage_backfill_last_error,omitempty"`
	UsageBackfillProgress         string                            `json:"usage_backfill_progress,omitempty"`
	UsageLastAttemptAt            int64                             `json:"usage_last_attempt_at,omitempty"`
	UsageBackfillLastAttemptAt    int64                             `json:"usage_backfill_last_attempt_at,omitempty"`
	UsageBackfillCursor           int64                             `json:"usage_backfill_cursor,omitempty"`
	UsageAdapter                  string                            `json:"usage_adapter,omitempty"`
	UsageAdapterName              string                            `json:"usage_adapter_name,omitempty"`
	UsageTailMode                 string                            `json:"usage_tail_mode,omitempty"`
	UsageReviewProgress           string                            `json:"usage_review_progress,omitempty"`
	UsageGranularity              string                            `json:"usage_granularity,omitempty"`
	// FinanceRequiredFrom is an internal, report-scoped lower bound. Channel
	// management leaves it zero and therefore continues to verify the exact
	// operator-requested window. Finance sets it to the first local customer,
	// internal-test, or non-zero upstream activity so an unused account does not
	// create a fictional pre-activation gap. It is never persisted or exposed.
	FinanceRequiredFrom        int64  `json:"-"`
	PricingLedgerWorkerEnabled bool   `json:"pricing_ledger_worker_enabled"`
	PricingLedgerEligible      bool   `json:"pricing_ledger_eligible"`
	PricingLedgerCapability    string `json:"pricing_ledger_capability,omitempty"`
	PricingLedgerStatus        string `json:"pricing_ledger_status,omitempty"`
	PricingTailThroughHour     int64  `json:"pricing_tail_through_hour,omitempty"`
	PricingBackfillStartHour   int64  `json:"pricing_backfill_start_hour,omitempty"`
	PricingBackfillNextHour    int64  `json:"pricing_backfill_next_hour,omitempty"`
	PricingBackfillTargetHour  int64  `json:"pricing_backfill_target_hour,omitempty"`
	PricingBackfillTotalHours  int64  `json:"pricing_backfill_total_hours,omitempty"`
	PricingBackfillDone        bool   `json:"pricing_backfill_done,omitempty"`
	PricingTailNextSyncAt      int64  `json:"pricing_tail_next_sync_at,omitempty"`
	PricingBackfillNextSyncAt  int64  `json:"pricing_backfill_next_sync_at,omitempty"`
	PricingLastAttemptAt       int64  `json:"pricing_last_attempt_at,omitempty"`
	PricingLastSuccessAt       int64  `json:"pricing_last_success_at,omitempty"`
	PricingLastError           string `json:"pricing_last_error,omitempty"`
	PricingProgress            string `json:"pricing_progress,omitempty"`
	PricingVerifiedHours       int64  `json:"pricing_verified_hours,omitempty"`
	PricingPendingHours        int64  `json:"pricing_pending_hours,omitempty"`
	PricingMismatchHours       int64  `json:"pricing_mismatch_hours,omitempty"`
	ErrorLogWorkerEnabled      bool   `json:"error_log_worker_enabled"`
	ErrorLogSelected           bool   `json:"error_log_selected"`
	ErrorLogStatus             string `json:"error_log_status,omitempty"`
	ErrorLogLastAttemptAt      int64  `json:"error_log_last_attempt_at,omitempty"`
	ErrorLogLastSuccessAt      int64  `json:"error_log_last_success_at,omitempty"`
	ErrorLogNextSyncAt         int64  `json:"error_log_next_sync_at,omitempty"`
	ErrorLogCoverageFrom       int64  `json:"error_log_coverage_from,omitempty"`
	ErrorLogSyncedUntil        int64  `json:"error_log_synced_until,omitempty"`
	ErrorLogWindowFrom         int64  `json:"error_log_window_from,omitempty"`
	ErrorLogWindowTo           int64  `json:"error_log_window_to,omitempty"`
	ErrorLogRowsTotal          int64  `json:"error_log_rows_total,omitempty"`
	ErrorLogConsecutiveFails   int    `json:"error_log_consecutive_fails,omitempty"`
	ErrorLogLastError          string `json:"error_log_last_error,omitempty"`
	ErrorLogUnresolvedFields   string `json:"error_log_unresolved_fields,omitempty"`
}

// AICodeWithKeySlotView is the non-secret identity of one configured key.
// SlotID is generated locally and is safe to round-trip through the UI; the
// actual key and the upstream api_key_id are never returned by an API.
type AICodeWithKeySlotView struct {
	SlotID                   string `json:"slot_id"`
	Name                     string `json:"name,omitempty"`
	Label                    string `json:"label"`
	Status                   string `json:"status,omitempty"`
	LastError                string `json:"last_error,omitempty"`
	LastSuccessAt            int64  `json:"last_success_at,omitempty"`
	NextSyncAt               int64  `json:"next_sync_at,omitempty"`
	ConsecutiveFails         int    `json:"consecutive_fails,omitempty"`
	BackfillDone             bool   `json:"backfill_done,omitempty"`
	BackfillPaused           bool   `json:"backfill_paused,omitempty"`
	BackfillLastError        string `json:"backfill_last_error,omitempty"`
	BackfillLastSuccessAt    int64  `json:"backfill_last_success_at,omitempty"`
	BackfillNextSyncAt       int64  `json:"backfill_next_sync_at,omitempty"`
	BackfillConsecutiveFails int    `json:"backfill_consecutive_fails,omitempty"`
}

type channelUpstreamSaveInput struct {
	Domain   string `json:"domain"`
	Provider string `json:"provider"`
	BaseURL  string `json:"base_url"`
	// CrossDomainBaseURL confirms a console address outside the channel's
	// registrable domain (a supplier that moved its panel, e.g. a6api.com ->
	// a6api.vip). Credentials are then sent to that host, so it is explicit.
	CrossDomainBaseURL bool   `json:"cross_domain_base_url"`
	Enabled            *bool  `json:"enabled"`
	UserID             int64  `json:"user_id"`
	AccessToken        string `json:"access_token"`
	SessionID          string `json:"session_id"`
	// ClearSessionID drops a stored renewal session. Leaving session_id empty
	// otherwise keeps it, which cannot remove a session that no longer applies.
	ClearSessionID    bool                         `json:"clear_session_id"`
	APIKey            string                       `json:"api_key"`
	APIKeys           []string                     `json:"api_keys"`
	AddAPIKeys        []string                     `json:"add_api_keys"`
	AddAPIKeySlots    []aicodeWithKeyAdditionInput `json:"add_api_key_slots"`
	RenameAPIKeySlots []aicodeWithKeyRenameInput   `json:"rename_api_key_slots"`
	RemoveAPIKeyIDs   []string                     `json:"remove_api_key_ids"`
	Email             string                       `json:"email"`
	Password          string                       `json:"password"`
	RefreshToken      string                       `json:"refresh_token"`
	AccessKeyID       string                       `json:"access_key_id"`
	SecretAccessKey   string                       `json:"secret_access_key"`
	UnitPerUSD        float64                      `json:"unit_per_usd"`
	UsageSyncEnabled  *bool                        `json:"usage_sync_enabled"`
}

type channelUpstreamSyncInput struct {
	Domain string `json:"domain"`
}

type channelUpstreamConfigView struct {
	Domain           string                     `json:"domain"`
	Provider         string                     `json:"provider,omitempty"`
	BaseURL          string                     `json:"base_url,omitempty"`
	Enabled          bool                       `json:"enabled"`
	UsageSyncEnabled bool                       `json:"usage_sync_enabled"`
	UserID           int64                      `json:"user_id,omitempty"`
	Email            string                     `json:"email,omitempty"`
	UnitPerUSD       float64                    `json:"unit_per_usd,omitempty"`
	Account          ChannelUpstreamAccountView `json:"account"`
	// CrossDomainBaseURL reports a saved console outside the channel domain.
	CrossDomainBaseURL bool `json:"cross_domain_base_url,omitempty"`
}

type newAPICredential struct {
	AccessToken string `json:"access_token"`
	SessionID   string `json:"session_id,omitempty"`
	ExpiresAt   int64  `json:"expires_at,omitempty"`
}

type sub2APICredential struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresAt    int64  `json:"expires_at"`
}

type tokenForceCredential struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresAt    int64  `json:"expires_at"`
	// APIKey is an organization-admin API key for the documented
	// /api/open-apis endpoints. When set, the console session fields are
	// unused and nothing is ever refreshed.
	APIKey string `json:"api_key,omitempty"`
}

// usesOpenAPI reports the API-key mode (/api/open-apis, no session refresh).
func (c tokenForceCredential) usesOpenAPI() bool { return strings.TrimSpace(c.APIKey) != "" }

// bearer is the Authorization token for either mode.
func (c tokenForceCredential) bearer() string {
	if c.usesOpenAPI() {
		return strings.TrimSpace(c.APIKey)
	}
	return c.AccessToken
}

// tokenForceOpenAPIAuthError marks a rejected API key as a credential error:
// the open APIs answer 401 (missing), 403 (not an org admin) or 422 with
// {"status":20012,"message":"请设置有效的ApiKey","error":{"code":"APIKEY_ERROR"}}
// (invalid). 422 is also a generic validation status, so only a 422 whose
// message names the API key isolates the account; any other 422 stays an
// ordinary failure (backoff, error shown) instead of demanding a new key.
func tokenForceOpenAPIAuthError(err error) error {
	var statusErr *upstreamHTTPError
	if !errors.As(err, &statusErr) {
		return err
	}
	switch statusErr.Status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return &upstreamAuthError{err: err}
	case http.StatusUnprocessableEntity:
		if strings.Contains(strings.ToLower(statusErr.Message), "apikey") {
			return &upstreamAuthError{err: err}
		}
	}
	return err
}

type aiCodeWithCredential struct {
	APIKey  string                    `json:"api_key,omitempty"` // 只用于兼容早期单 Key 凭据。
	APIKeys []string                  `json:"api_keys,omitempty"`
	Slots   []aiCodeWithKeyCredential `json:"slots,omitempty"`
}

type aiCodeWithKeyCredential struct {
	SlotID string `json:"slot_id"`
	Name   string `json:"name,omitempty"`
	Secret string `json:"secret"`
}

type aicodeWithKeyAdditionInput struct {
	Name   string `json:"name"`
	APIKey string `json:"api_key"`
}

type aicodeWithKeyRenameInput struct {
	SlotID string `json:"slot_id"`
	Name   string `json:"name"`
}

type upstreamBalanceResult struct {
	BalanceUSD  float64
	BalanceRaw  float64
	BalanceUnit float64
	UnitAssumed bool
}

type upstreamHTTPError struct {
	Status  int
	Message string
	RetryAt int64
}

func (e *upstreamHTTPError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("上游返回 HTTP %d", e.Status)
	}
	return fmt.Sprintf("上游返回 HTTP %d：%s", e.Status, e.Message)
}

// upstreamRemoteError carries an error message taken from an upstream
// response body (the upstream's own failure, not ours).
type upstreamRemoteError struct{ message string }

func (e *upstreamRemoteError) Error() string { return e.message }

const (
	sqliteCodeBusy   = 5
	sqliteCodeLocked = 6
)

type upstreamStoredSyncError struct {
	message string
	retryAt int64
	// yield names a local postponement (queueing, local store busy, open
	// circuit); the stored status and error were deliberately left unchanged.
	yield string
}

// storedSyncError wraps a sync outcome for callers, keeping a local
// postponement recognisable and describing it instead of the stale error.
func storedSyncError(message string, retryAt int64, err error) *upstreamStoredSyncError {
	if reason, yielded := upstreamSyncYieldReason(err); yielded {
		return &upstreamStoredSyncError{message: "同步暂缓：" + reason + "，稍后自动重试", retryAt: retryAt, yield: reason}
	}
	return &upstreamStoredSyncError{message: message, retryAt: retryAt}
}

func (e *upstreamStoredSyncError) Error() string { return e.message }

type upstreamAuthError struct{ err error }

func (e *upstreamAuthError) Error() string { return e.err.Error() }
func (e *upstreamAuthError) Unwrap() error { return e.err }

func upstreamProviderName(provider string) string {
	switch provider {
	case upstreamProviderOpenOx:
		return "OpenOx"
	case upstreamProviderNewAPI:
		return "NewAPI"
	case upstreamProviderSub2API:
		return "Sub2API"
	case upstreamProviderAICodeWith:
		return "AICodeWith（春秋）"
	case upstreamProviderTokenForce:
		return "海南海纳（TokenForce MaaS）"
	case upstreamProviderOrion:
		return "Orion"
	case upstreamProviderVolcengine:
		return "火山引擎（方舟）"
	case upstreamProviderTencent:
		return "腾讯云（TokenHub）"
	default:
		return provider
	}
}

func upstreamUsageAdapterName(provider, adapter string) string {
	if provider == upstreamProviderOpenOx {
		return "OpenOx 账面用量（含订阅抵扣，非现金成本）"
	}
	switch adapter {
	case upstreamUsageAdapterNewAPILog:
		return "NewAPI 分页日志"
	case upstreamUsageAdapterNewAPIQuotaData:
		return "NewAPI 数据看板小时汇总（请求数含 0 额度调用）"
	case upstreamUsageAdapterSub2Trend:
		return "Sub2API 小时汇总"
	case upstreamUsageAdapterSub2Stats:
		return "Sub2API 单日汇总（兼容模式）"
	case upstreamUsageAdapterAICodeWith:
		return "AICodeWith 按 Key 日账单"
	case upstreamUsageAdapterAICodeWithRecord:
		return "AICodeWith 分页明细小时汇总"
	case upstreamUsageAdapterTokenForce:
		return "TokenForce 分页调用明细"
	case upstreamUsageAdapterOrion:
		return "Orion 分页请求明细"
	case upstreamUsageAdapterVolcengine:
		return "火山引擎按日账单（应付金额）"
	case upstreamUsageAdapterTencent:
		return "腾讯云按小时账单（优惠后总价）"
	}
	switch provider {
	case upstreamProviderNewAPI:
		return "NewAPI 分页日志"
	case upstreamProviderSub2API:
		return "Sub2API 账户用量"
	case upstreamProviderAICodeWith:
		return "AICodeWith 按 Key 日账单"
	case upstreamProviderTokenForce:
		return "TokenForce 分页调用明细"
	case upstreamProviderOrion:
		return "Orion 分页请求明细"
	case upstreamProviderVolcengine:
		return "火山引擎按日账单（应付金额）"
	case upstreamProviderTencent:
		return "腾讯云按小时账单（优惠后总价）"
	default:
		return ""
	}
}

func upstreamUsageGranularity(provider, adapter string) string {
	if adapter == upstreamUsageAdapterAICodeWithRecord {
		return "hour"
	}
	if provider == upstreamProviderAICodeWith || adapter == upstreamUsageAdapterSub2Stats || provider == upstreamProviderVolcengine {
		return "day"
	}
	return "hour"
}

func upstreamSyncMinutes(s Settings) int {
	if s.UpstreamSyncMinutes <= 0 {
		return 5
	}
	if s.UpstreamSyncMinutes > 1440 {
		return 1440
	}
	return s.UpstreamSyncMinutes
}

func upstreamUsageSyncMinutes(s Settings) int {
	minutes := s.UpstreamUsageSyncMinutes
	if minutes <= 0 {
		minutes = 20
	}
	if minutes < 15 {
		minutes = 15
	}
	if minutes > 1440 {
		minutes = 1440
	}
	return minutes
}

func upstreamUsageBackfillDays(s Settings) int {
	days := s.UpstreamUsageBackfillDays
	if days <= 0 {
		days = 90
	}
	if days > 180 {
		days = 180
	}
	return days
}

func upstreamMaxConcurrency(s Settings) int {
	if s.UpstreamMaxConcurrency < 1 {
		return 1
	}
	if s.UpstreamMaxConcurrency > 2 {
		return 2
	}
	return s.UpstreamMaxConcurrency
}

func upstreamSyncTimeout(s Settings) time.Duration {
	seconds := s.UpstreamSyncTimeoutSec
	if seconds <= 0 {
		seconds = 15
	}
	if seconds < 3 {
		seconds = 3
	}
	if seconds > 60 {
		seconds = 60
	}
	return time.Duration(seconds) * time.Second
}

func upstreamSaveTimeout(s Settings, provider string, keyCount int) time.Duration {
	timeout := upstreamSyncTimeout(s) + 5*time.Second
	if provider == upstreamProviderAICodeWith && keyCount > 1 {
		// 保存只验证一把旧基准 Key 和最多四把变更 Key，并遵守
		// AICodeWith 账户级请求间隔；把可预知的等待纳入管理请求 deadline。
		timeout += time.Duration(keyCount-1) * aiCodeWithUsageRequestInterval
	}
	if timeout > 2*time.Minute {
		return 2 * time.Minute
	}
	return timeout
}

func sanitizeUpstreamError(err error) string {
	if err == nil {
		return ""
	}
	s := strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(err.Error(), "\r", " "), "\n", " "))
	if len([]rune(s)) > 240 {
		s = string([]rune(s)[:240]) + "…"
	}
	return s
}

// sanitizeUpstreamErrorWithSecrets 在错误进入日志、本地库或 API 响应前移除凭据。
// 部分异常上游会把请求中的 token 或密码原样拼回错误消息，不能信任其错误正文。
func sanitizeUpstreamErrorWithSecrets(err error, secrets ...string) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	for _, secret := range secrets {
		if secret != "" {
			message = strings.ReplaceAll(message, secret, "[REDACTED]")
		}
	}
	return sanitizeUpstreamError(errors.New(message))
}

func normalizeAICodeWithAPIKeys(single string, values []string) ([]string, error) {
	all := append([]string(nil), values...)
	if strings.TrimSpace(single) != "" {
		all = append(all, single)
	}
	seen := make(map[string]bool, len(all))
	out := make([]string, 0, len(all))
	for _, value := range all {
		key := strings.TrimSpace(value)
		if key == "" || seen[key] {
			continue
		}
		if !strings.HasPrefix(key, "sk-acw-") || len(key) > 2048 {
			return nil, fmt.Errorf("AICodeWith API Key 格式应为 sk-acw-...")
		}
		seen[key] = true
		out = append(out, key)
	}
	if len(out) > maxAICodeWithAPIKeys {
		return nil, fmt.Errorf("AICodeWith API Key 最多配置 %d 把", maxAICodeWithAPIKeys)
	}
	sort.Strings(out)
	return out, nil
}

func newAICodeWithSlotID() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return "acw_" + base64.RawURLEncoding.EncodeToString(buf), nil
}

func normalizeAICodeWithKeyName(value string) (string, error) {
	name := strings.TrimSpace(value)
	if !utf8.ValidString(name) || utf8.RuneCountInString(name) > maxAICodeWithKeyNameRunes {
		return "", fmt.Errorf("AICodeWith Key 名称最多 %d 个字符", maxAICodeWithKeyNameRunes)
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return "", fmt.Errorf("AICodeWith Key 名称不能包含控制字符")
		}
	}
	if strings.HasPrefix(strings.ToLower(name), "sk-acw-") {
		return "", fmt.Errorf("AICodeWith Key 名称不能填写密钥内容")
	}
	return name, nil
}

func normalizeAICodeWithKeyAdditions(values []aicodeWithKeyAdditionInput) ([]aicodeWithKeyAdditionInput, error) {
	out := make([]aicodeWithKeyAdditionInput, 0, len(values))
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		keys, err := normalizeAICodeWithAPIKeys("", []string{value.APIKey})
		if err != nil {
			return nil, err
		}
		if len(keys) == 0 {
			return nil, fmt.Errorf("新增 AICodeWith Key 时必须填写密钥")
		}
		if seen[keys[0]] {
			return nil, fmt.Errorf("新增的 AICodeWith Key 重复")
		}
		name, err := normalizeAICodeWithKeyName(value.Name)
		if err != nil {
			return nil, err
		}
		seen[keys[0]] = true
		out = append(out, aicodeWithKeyAdditionInput{Name: name, APIKey: keys[0]})
	}
	return out, nil
}

func normalizeAICodeWithKeyRenames(values []aicodeWithKeyRenameInput) ([]aicodeWithKeyRenameInput, error) {
	out := make([]aicodeWithKeyRenameInput, 0, len(values))
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		id := strings.TrimSpace(value.SlotID)
		if id == "" || len(id) > 96 || !strings.HasPrefix(id, "acw_") {
			return nil, fmt.Errorf("待改名的 AICodeWith Key 标识无效")
		}
		if seen[id] {
			return nil, fmt.Errorf("AICodeWith Key 名称更新重复")
		}
		name, err := normalizeAICodeWithKeyName(value.Name)
		if err != nil {
			return nil, err
		}
		seen[id] = true
		out = append(out, aicodeWithKeyRenameInput{SlotID: id, Name: name})
	}
	return out, nil
}

func normalizeAICodeWithCredential(cred aiCodeWithCredential) (aiCodeWithCredential, error) {
	seenIDs := make(map[string]bool)
	seenSecrets := make(map[string]bool)
	slots := make([]aiCodeWithKeyCredential, 0, len(cred.Slots)+len(cred.APIKeys)+1)
	appendSlot := func(slot aiCodeWithKeyCredential) error {
		secret := strings.TrimSpace(slot.Secret)
		if secret == "" {
			return nil
		}
		if !strings.HasPrefix(secret, "sk-acw-") || len(secret) > 2048 {
			return fmt.Errorf("AICodeWith API Key 格式应为 sk-acw-...")
		}
		if seenSecrets[secret] {
			return nil
		}
		id := strings.TrimSpace(slot.SlotID)
		if id == "" {
			var err error
			id, err = newAICodeWithSlotID()
			if err != nil {
				return fmt.Errorf("生成 Key 标识失败: %w", err)
			}
		}
		if len(id) > 96 || !strings.HasPrefix(id, "acw_") || seenIDs[id] {
			return fmt.Errorf("AICodeWith Key 标识无效")
		}
		name, err := normalizeAICodeWithKeyName(slot.Name)
		if err != nil {
			return err
		}
		seenIDs[id], seenSecrets[secret] = true, true
		slots = append(slots, aiCodeWithKeyCredential{SlotID: id, Name: name, Secret: secret})
		return nil
	}
	for _, slot := range cred.Slots {
		if err := appendSlot(slot); err != nil {
			return aiCodeWithCredential{}, err
		}
	}
	legacy, err := normalizeAICodeWithAPIKeys(cred.APIKey, cred.APIKeys)
	if err != nil {
		return aiCodeWithCredential{}, err
	}
	for _, secret := range legacy {
		if err := appendSlot(aiCodeWithKeyCredential{Secret: secret}); err != nil {
			return aiCodeWithCredential{}, err
		}
	}
	if len(slots) > maxAICodeWithAPIKeys {
		return aiCodeWithCredential{}, fmt.Errorf("AICodeWith API Key 最多配置 %d 把", maxAICodeWithAPIKeys)
	}
	sort.Slice(slots, func(i, j int) bool { return slots[i].SlotID < slots[j].SlotID })
	return aiCodeWithCredential{Slots: slots}, nil
}

func aiCodeWithCredentialKeys(cred aiCodeWithCredential) ([]string, error) {
	normalized, err := normalizeAICodeWithCredential(cred)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(normalized.Slots))
	for _, slot := range normalized.Slots {
		keys = append(keys, slot.Secret)
	}
	return keys, nil
}

func applyAICodeWithKeyChanges(existing aiCodeWithCredential, additions, removals []string) (aiCodeWithCredential, error) {
	structured := make([]aicodeWithKeyAdditionInput, 0, len(additions))
	for _, secret := range additions {
		structured = append(structured, aicodeWithKeyAdditionInput{APIKey: secret})
	}
	return applyAICodeWithSlotChanges(existing, structured, nil, removals)
}

func applyAICodeWithSlotChanges(existing aiCodeWithCredential, additions []aicodeWithKeyAdditionInput, renames []aicodeWithKeyRenameInput, removals []string) (aiCodeWithCredential, error) {
	current, err := normalizeAICodeWithCredential(existing)
	if err != nil {
		return aiCodeWithCredential{}, err
	}
	remove := make(map[string]bool, len(removals))
	for _, id := range removals {
		id = strings.TrimSpace(id)
		if id == "" || len(id) > 96 || !strings.HasPrefix(id, "acw_") {
			return aiCodeWithCredential{}, fmt.Errorf("待删除的 AICodeWith Key 标识无效")
		}
		remove[id] = true
	}
	rename := make(map[string]string, len(renames))
	for _, update := range renames {
		id := strings.TrimSpace(update.SlotID)
		if id == "" || len(id) > 96 || !strings.HasPrefix(id, "acw_") {
			return aiCodeWithCredential{}, fmt.Errorf("待改名的 AICodeWith Key 标识无效")
		}
		if _, exists := rename[id]; exists {
			return aiCodeWithCredential{}, fmt.Errorf("AICodeWith Key 名称更新重复")
		}
		name, nameErr := normalizeAICodeWithKeyName(update.Name)
		if nameErr != nil {
			return aiCodeWithCredential{}, nameErr
		}
		rename[id] = name
	}
	remaining := make([]aiCodeWithKeyCredential, 0, len(current.Slots)+len(additions))
	found := make(map[string]bool, len(remove))
	renamed := make(map[string]bool, len(rename))
	for _, slot := range current.Slots {
		if remove[slot.SlotID] {
			found[slot.SlotID] = true
			continue
		}
		if name, ok := rename[slot.SlotID]; ok {
			slot.Name = name
			renamed[slot.SlotID] = true
		}
		remaining = append(remaining, slot)
	}
	for id := range remove {
		if !found[id] {
			return aiCodeWithCredential{}, fmt.Errorf("待删除的 AICodeWith Key 不存在")
		}
	}
	for id := range rename {
		if remove[id] {
			return aiCodeWithCredential{}, fmt.Errorf("不能同时删除并改名同一把 AICodeWith Key")
		}
		if !renamed[id] {
			return aiCodeWithCredential{}, fmt.Errorf("待改名的 AICodeWith Key 不存在")
		}
	}
	for _, addition := range additions {
		keys, keyErr := normalizeAICodeWithAPIKeys("", []string{addition.APIKey})
		if keyErr != nil {
			return aiCodeWithCredential{}, keyErr
		}
		if len(keys) == 0 {
			continue
		}
		name, nameErr := normalizeAICodeWithKeyName(addition.Name)
		if nameErr != nil {
			return aiCodeWithCredential{}, nameErr
		}
		remaining = append(remaining, aiCodeWithKeyCredential{Name: name, Secret: keys[0]})
	}
	result, err := normalizeAICodeWithCredential(aiCodeWithCredential{Slots: remaining})
	if err != nil {
		return aiCodeWithCredential{}, err
	}
	if len(result.Slots) == 0 {
		return aiCodeWithCredential{}, fmt.Errorf("AICodeWith 账户至少保留一把 API Key")
	}
	return result, nil
}

func upstreamCredentialSecrets(credential any) []string {
	switch cred := credential.(type) {
	case orionCredential:
		return []string{cred.AccessToken}
	case *orionCredential:
		if cred != nil {
			return []string{cred.AccessToken}
		}
	case volcengineCredential:
		return []string{cred.AccessKeyID, cred.SecretAccessKey}
	case *volcengineCredential:
		if cred != nil {
			return []string{cred.AccessKeyID, cred.SecretAccessKey}
		}
	case tencentCredential:
		return []string{cred.SecretID, cred.SecretKey}
	case *tencentCredential:
		if cred != nil {
			return []string{cred.SecretID, cred.SecretKey}
		}
	case openOxCredential:
		return []string{cred.AccessToken}
	case *openOxCredential:
		if cred != nil {
			return []string{cred.AccessToken}
		}
	case newAPICredential:
		return []string{cred.AccessToken, cred.SessionID}
	case *newAPICredential:
		if cred != nil {
			return []string{cred.AccessToken, cred.SessionID}
		}
	case sub2APICredential:
		return []string{cred.AccessToken, cred.RefreshToken}
	case *sub2APICredential:
		if cred != nil {
			return []string{cred.AccessToken, cred.RefreshToken}
		}
	case tokenForceCredential:
		return []string{cred.AccessToken, cred.RefreshToken, cred.APIKey}
	case *tokenForceCredential:
		if cred != nil {
			return []string{cred.AccessToken, cred.RefreshToken, cred.APIKey}
		}
	case aiCodeWithCredential:
		keys, _ := aiCodeWithCredentialKeys(cred)
		return keys
	case *aiCodeWithCredential:
		if cred != nil {
			keys, _ := aiCodeWithCredentialKeys(*cred)
			return keys
		}
	}
	return nil
}

func maskUpstreamAccount(provider, account string, userID int64) string {
	switch provider {
	case upstreamProviderOpenOx:
		return fmt.Sprintf("用户 ID %d · 可用钱包（不含订阅额度）", userID)
	case upstreamProviderNewAPI:
		if userID > 0 {
			return fmt.Sprintf("用户 ID %d", userID)
		}
	case upstreamProviderSub2API:
		parts := strings.Split(strings.TrimSpace(account), "@")
		if len(parts) == 2 {
			name := []rune(parts[0])
			if len(name) > 2 {
				return string(name[:2]) + "***@" + parts[1]
			}
			return "***@" + parts[1]
		}
	case upstreamProviderAICodeWith:
		parts := strings.Split(account, ":")
		if len(parts) == 3 && parts[0] == "keys" {
			if count, err := strconv.Atoi(parts[1]); err == nil && count > 0 {
				return fmt.Sprintf("%d 把 API Key", count)
			}
		}
		return "API Key 已配置"
	case upstreamProviderTokenForce:
		if userID > 0 {
			return fmt.Sprintf("组织 ID %d", userID)
		}
	case upstreamProviderOrion:
		if userID > 0 {
			return fmt.Sprintf("用户 ID %d · 管理密钥", userID)
		}
	case upstreamProviderVolcengine:
		if userID > 0 {
			return fmt.Sprintf("火山账号 ID %d · 费用中心只读 AK", userID)
		}
		return "费用中心只读 AK"
	case upstreamProviderTencent:
		if userID > 0 {
			return fmt.Sprintf("腾讯云账号 ID %d · 账单只读密钥", userID)
		}
		return "账单只读密钥"
	}
	return "已配置"
}

func aiCodeWithAccountKeyCount(account string) int {
	parts := strings.Split(account, ":")
	if len(parts) != 3 || parts[0] != "keys" {
		return 0
	}
	count, err := strconv.Atoi(parts[1])
	if err != nil || count <= 0 || count > maxAICodeWithAPIKeys {
		return 0
	}
	return count
}

func aiCodeWithKeyIdentity(apiKeys []string) string {
	canonical := append([]string(nil), apiKeys...)
	sort.Strings(canonical)
	sum := sha256.Sum256([]byte(strings.Join(canonical, "\x00")))
	return fmt.Sprintf("keys:%d:%x", len(canonical), sum[:8])
}

func aiCodeWithCredentialIdentity(cred aiCodeWithCredential) (string, error) {
	keys, err := aiCodeWithCredentialKeys(cred)
	if err != nil {
		return "", err
	}
	if len(keys) == 0 {
		return "", fmt.Errorf("AICodeWith API Key 为空")
	}
	return aiCodeWithKeyIdentity(keys), nil
}

func aiCodeWithCredentialSetVersion(cred aiCodeWithCredential) (string, error) {
	normalized, err := normalizeAICodeWithCredential(cred)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	for _, slot := range normalized.Slots {
		_, _ = h.Write([]byte(slot.SlotID))
		_, _ = h.Write([]byte{0})
		sum := sha256.Sum256([]byte(slot.Secret))
		_, _ = h.Write(sum[:])
	}
	return fmt.Sprintf("acwv1-%x", h.Sum(nil)[:12]), nil
}

func (m *Monitor) aicodeWithSlotViews(ctx context.Context, row ChannelUpstreamAccount) []AICodeWithKeySlotView {
	if row.Provider != upstreamProviderAICodeWith {
		return nil
	}
	var states []AICodeWithKeySyncState
	_ = m.storeDB.WithContext(ctx).Where("domain = ?", row.Domain).Find(&states).Error
	return m.aicodeWithSlotViewsFromStates(row, states)
}

func (m *Monitor) aicodeWithSlotViewsFromStates(row ChannelUpstreamAccount, states []AICodeWithKeySyncState) []AICodeWithKeySlotView {
	if row.Provider != upstreamProviderAICodeWith {
		return nil
	}
	credential, err := m.credentialForAccount(row)
	if err != nil {
		return nil
	}
	cred, ok := credential.(aiCodeWithCredential)
	if !ok {
		return nil
	}
	normalized, err := normalizeAICodeWithCredential(cred)
	if err != nil {
		return nil
	}
	byID := make(map[string]AICodeWithKeySyncState, len(states))
	for _, state := range states {
		byID[state.SlotID] = state
	}
	views := make([]AICodeWithKeySlotView, 0, len(normalized.Slots))
	for i, slot := range normalized.Slots {
		state := byID[slot.SlotID]
		label := slot.Name
		if label == "" {
			label = fmt.Sprintf("Key %d", i+1)
		}
		// UsageBackfillDone is the authoritative, atomically published account
		// watermark. Older images completed the account-level history without
		// copying that terminal state to the per-key diagnostic rows. Do not let
		// those legacy rows keep a healthy account displayed as "backfilling".
		// A credential-set change resets UsageBackfillDone before the new keys
		// become visible, so this compatibility projection cannot hide work that
		// is genuinely due for a newly added or replaced key.
		backfillDone := state.BackfillDone || row.UsageBackfillDone
		backfillLastError := state.BackfillLastError
		backfillNextSyncAt := state.BackfillNextSyncAt
		backfillConsecutiveFails := state.BackfillConsecutiveFails
		if row.UsageBackfillDone {
			backfillLastError = ""
			backfillNextSyncAt = 0
			backfillConsecutiveFails = 0
		}
		views = append(views, AICodeWithKeySlotView{
			SlotID: slot.SlotID, Name: slot.Name, Label: label, Status: state.Status,
			LastError: state.LastError, LastSuccessAt: state.LastSuccessAt, NextSyncAt: state.NextSyncAt,
			ConsecutiveFails: state.ConsecutiveFails, BackfillDone: backfillDone,
			BackfillPaused:    !backfillDone && backfillNextSyncAt == upstreamAccountIsolatedUntil,
			BackfillLastError: backfillLastError, BackfillLastSuccessAt: state.BackfillLastSuccessAt,
			BackfillNextSyncAt: backfillNextSyncAt, BackfillConsecutiveFails: backfillConsecutiveFails,
		})
	}
	return views
}

func upstreamAccountView(row ChannelUpstreamAccount) ChannelUpstreamAccountView {
	view := ChannelUpstreamAccountView{
		// Owned test platform credit is not money held by an external supplier.
		// Keep its actual balance/details intact; only exclude the summary.
		ExcludeFromBalanceSummary: normalizeChannelBaseDomain(row.Domain) == "modelapi.link",
		Configured:                true, Enabled: row.Enabled, Provider: row.Provider,
		ProviderName: upstreamProviderName(row.Provider), BaseURL: row.BaseURL,
		AccountMasked: maskUpstreamAccount(row.Provider, row.Account, row.UserID),
		Currency:      "USD", UnitAssumed: row.UnitAssumed, Status: row.Status,
		LastError: row.LastError, LastAttemptAt: row.LastAttemptAt,
		LastSuccessAt: row.LastSuccessAt, NextSyncAt: row.NextSyncAt,
		UsageSyncEnabled: row.UsageSyncEnabled, UsageStatus: row.UsageStatus,
		UsageLastError: row.UsageLastError, UsageLastSuccessAt: row.UsageLastSuccessAt,
		UsageNextSyncAt: row.UsageNextSyncAt,
		UsageDataUntil:  row.UsageDataUntil, UsageBackfillDone: row.UsageBackfillDone,
		UsageLastAttemptAt:            row.UsageLastAttemptAt,
		UsageBackfillLastAttemptAt:    row.UsageBackfillLastAttemptAt,
		UsageBackfillCursor:           row.UsageBackfillCursor,
		UsageAdapter:                  row.UsageAdapter,
		UsageAdapterName:              upstreamUsageAdapterName(row.Provider, row.UsageAdapter),
		UsageTailMode:                 row.UsageTailMode,
		UsageReviewProgress:           row.UsageReviewProgress,
		UsageGranularity:              upstreamUsageGranularity(row.Provider, row.UsageAdapter),
		UsageConsecutiveFails:         row.UsageConsecutiveFails,
		UsageBackfillLastSuccessAt:    row.UsageBackfillLastSuccessAt,
		UsageBackfillNextSyncAt:       row.UsageBackfillNextSyncAt,
		UsageBackfillConsecutiveFails: row.UsageBackfillConsecutiveFails,
		UsageBackfillLastError:        row.UsageBackfillLastError,
		UsageBackfillProgress:         row.UsageBackfillProgress,
	}
	if row.Provider == upstreamProviderAICodeWith {
		view.APIKeyCount = aiCodeWithAccountKeyCount(row.Account)
	}
	if row.BalanceKnown {
		balance := row.BalanceUSD
		if upstreamProviderUsesCNYLedger(row.Provider) {
			balance = row.BalanceRaw
		}
		view.BalanceUSD = &balance
		if upstreamProviderUsesCNYLedger(row.Provider) {
			raw := row.BalanceRaw
			view.BalanceRaw = &raw
		}
	}
	if upstreamProviderUsesCNYLedger(row.Provider) {
		view.NativeCurrency = "CNY"
		view.UnitPerUSD = tokenForceLedgerUnit
	}
	return view
}

// decorateUpstreamUsageHealth turns persisted worker state into an
// authoritative presentation state. A successful run is not green forever:
// once its published watermark exceeds the bounded freshness window it is
// explicitly stale. The global gray switch is also visible instead of being
// mistaken for an account-level failure.
func decorateUpstreamUsageHealth(view *ChannelUpstreamAccountView, row ChannelUpstreamAccount, s Settings, now int64) {
	view.UsageWorkerEnabled = s.UpstreamUsageSyncEnabled
	limit := int64((2*upstreamUsageSyncMinutes(s) + 5) * 60)
	if row.Provider == upstreamProviderTencent {
		// The watermark stops before hours still waiting for their charge.
		limit = int64((2*max(upstreamUsageSyncMinutes(s), tencentUsageSyncMinutes)+5)*60) + tencentBillDelaySeconds + 3600
	}
	view.UsageFreshnessLimitSeconds = limit
	if row.UsageDataUntil > 0 && now > row.UsageDataUntil {
		view.UsageLagSeconds = now - row.UsageDataUntil
	}
	view.UsageFresh = row.UsageDataUntil > 0 && view.UsageLagSeconds <= limit
	switch {
	case !s.UpstreamUsageSyncEnabled:
		view.UsageEffectiveStatus = "global_off"
	case !row.Enabled || !row.UsageSyncEnabled:
		view.UsageEffectiveStatus = upstreamStatusDisabled
	case row.UsageStatus == upstreamStatusError || row.UsageStatus == upstreamStatusReconnect || row.UsageStatus == upstreamStatusUnsupported:
		view.UsageEffectiveStatus = row.UsageStatus
	case row.UsageLastAttemptAt == 0 && row.UsageLastSuccessAt == 0:
		// A newly enabled account can still carry the persisted legacy value
		// "disabled" until the scheduler selects it for the first time. Expose
		// that as a queue state instead of incorrectly telling operators that
		// the account is not enabled.
		view.UsageEffectiveStatus = "queued"
	case row.UsageStatus == upstreamStatusOK && !view.UsageFresh:
		view.UsageEffectiveStatus = "stale"
	default:
		view.UsageEffectiveStatus = row.UsageStatus
	}
	view.UsageTailPhase = view.UsageEffectiveStatus
	view.UsageHistoryPhase = upstreamUsageHistoryPhase(row, s)
	if row.Provider == upstreamProviderAICodeWith && row.UsageBackfillDone &&
		row.UsageBackfillCursor > 0 && row.UsageBackfillCursor < cstDayStart(now) {
		view.UsageBackfillDone = false
		if view.UsageHistoryPhase == "complete" {
			view.UsageHistoryPhase = "backfilling"
		}
	}
}

// upstreamUsageHistoryPhase is deliberately independent from the realtime
// usage Tail. A historical page timeout must not make a fresh current-day
// watermark look unavailable, and a never-scheduled account must not be
// presented as if it were already backfilling.
func upstreamUsageHistoryPhase(row ChannelUpstreamAccount, s Settings) string {
	switch {
	case !s.UpstreamUsageSyncEnabled:
		return "global_off"
	case !row.Enabled || !row.UsageSyncEnabled:
		return upstreamStatusDisabled
	case row.UsageStatus == upstreamStatusError || row.UsageStatus == upstreamStatusReconnect || row.UsageStatus == upstreamStatusUnsupported:
		return "blocked"
	case row.UsageBackfillDone && !hasSub2PendingCloseout(row):
		return "complete"
	case row.UsageBackfillNextSyncAt == upstreamAccountIsolatedUntil:
		return "paused"
	case row.UsageBackfillLastError != "":
		return "retry"
	case row.UsageBackfillLastAttemptAt == 0 && row.UsageBackfillLastSuccessAt == 0:
		return "queued"
	case hasSub2PendingCloseout(row):
		return "queued"
	case row.UsageBackfillProgress != "":
		return "paging"
	default:
		return "backfilling"
	}
}

func (m *Monitor) channelUpstreamAccountView(row ChannelUpstreamAccount) ChannelUpstreamAccountView {
	view := upstreamAccountView(row)
	now := time.Now().Unix()
	decorateUpstreamBalanceHealth(&view, row, m.cfg, now)
	decorateUpstreamUsageHealth(&view, row, m.cfg, now)
	return view
}

// syncAICodeWithBalanceSnapshot 用一把已经在保存时逐把验证过的 Key 读取账户级余额。
// AICodeWith 的 balance 是账户级快照，后台每 5 分钟重复请求所有 Key 不会增加信息量，
// 却会让同步耗时随 Key 数线性增长。首选 Key 若明确失效(401/403)，才依次尝试后续
// Key；网络、限流等账户级故障不会放大成最多 64 次请求。每把 Key 的独立有效性和
// 账单仍由使用量任务校验。
func syncAICodeWithBalanceSnapshot(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred aiCodeWithCredential) (upstreamBalanceResult, aiCodeWithCredential, error) {
	normalized, err := normalizeAICodeWithCredential(cred)
	keys, keyErr := aiCodeWithCredentialKeys(normalized)
	if err == nil {
		err = keyErr
	}
	if err != nil || len(keys) == 0 {
		if err == nil {
			err = fmt.Errorf("AICodeWith API Key 为空，请重新连接")
		}
		return upstreamBalanceResult{}, cred, &upstreamAuthError{err: err}
	}
	pacer := newUpstreamUsageRequestPacer(len(normalized.Slots), aiCodeWithUsageRequestInterval)
	// Only all-401 failures prove that every configured Key is invalid. A
	// 403 may be a temporary WAF/permission rejection, even alongside a 401.
	// Preserve that distinction without retaining provider response bodies.
	failureStatus := http.StatusUnauthorized
	for index := range normalized.Slots {
		if paceErr := pacer.beforeRequest(ctx); paceErr != nil {
			return upstreamBalanceResult{}, normalized, paceErr
		}
		result, _, syncErr := syncAICodeWithBalance(ctx, client, row, aiCodeWithCredential{Slots: normalized.Slots[index : index+1]})
		if syncErr == nil {
			return result, normalized, nil
		}
		var authErr *upstreamAuthError
		if !errors.As(syncErr, &authErr) {
			return upstreamBalanceResult{}, normalized, syncErr
		}
		var httpErr *upstreamHTTPError
		if !errors.As(syncErr, &httpErr) || (httpErr.Status != http.StatusUnauthorized && httpErr.Status != http.StatusForbidden) {
			return upstreamBalanceResult{}, normalized, syncErr
		}
		if httpErr.Status == http.StatusForbidden {
			failureStatus = http.StatusForbidden
		}
	}
	return upstreamBalanceResult{}, normalized, &upstreamAuthError{err: fmt.Errorf("AICodeWith 已配置的 %d 把 API Key 均无法读取余额，请检查访问权限或凭据: %w", len(normalized.Slots), &upstreamHTTPError{Status: failureStatus})}
}

func (m *Monitor) loadChannelUpstreamViews(ctx context.Context) (map[string]ChannelUpstreamAccountView, error) {
	var rows []ChannelUpstreamAccount
	if err := m.storeDB.WithContext(ctx).Find(&rows).Error; err != nil {
		return nil, err
	}
	var pricingStates []ChannelUpstreamPricingSyncState
	if m.cfg.UpstreamPricingLedgerEnabled {
		if err := m.storeDB.WithContext(ctx).Find(&pricingStates).Error; err != nil {
			return nil, err
		}
	}
	stateByAccount := make(map[string]ChannelUpstreamPricingSyncState, len(pricingStates))
	for _, state := range pricingStates {
		stateByAccount[state.Domain+"\x00"+state.AccountEpoch] = state
	}
	var keyStates []AICodeWithKeySyncState
	if err := m.storeDB.WithContext(ctx).Find(&keyStates).Error; err != nil {
		return nil, err
	}
	keyStatesByDomain := make(map[string][]AICodeWithKeySyncState)
	for _, state := range keyStates {
		keyStatesByDomain[state.Domain] = append(keyStatesByDomain[state.Domain], state)
	}
	var errorLogStates []UpstreamErrorLogSyncState
	if m.cfg.UpstreamErrorLogSyncEnabled {
		if err := m.storeDB.WithContext(ctx).Find(&errorLogStates).Error; err != nil {
			return nil, err
		}
	}
	errorLogStateByDomain := make(map[string]UpstreamErrorLogSyncState, len(errorLogStates))
	for _, state := range errorLogStates {
		errorLogStateByDomain[state.Domain] = state
	}
	paused, err := m.upstreamSyncPausedDomains(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]ChannelUpstreamAccountView, len(rows))
	now := time.Now().Unix()
	for _, row := range rows {
		view := m.channelUpstreamAccountView(row)
		// Key names and per-key checkpoints are local, non-secret operational
		// state. Including them here lets the unified sync page explain which
		// AICodeWith key is waiting or retrying without contacting the upstream.
		view.APIKeySlots = m.aicodeWithSlotViewsFromStates(row, keyStatesByDomain[row.Domain])
		view.PricingLedgerWorkerEnabled = m.cfg.UpstreamPricingLedgerEnabled
		view.PricingLedgerEligible = pricingLedgerAccountSupported(row) && pricingLedgerDomainAllowed(m.cfg.UpstreamPricingLedgerDomains, row.Domain)
		view.PricingLedgerCapability = pricingLedgerCapabilityLabel(row.Provider)
		key := row.Domain + "\x00" + newAPIUpstreamAccountEpoch(row)
		state, hasState := stateByAccount[key]
		switch {
		case !m.cfg.UpstreamPricingLedgerEnabled:
			view.PricingLedgerStatus = "global_off"
		case !view.PricingLedgerEligible:
			view.PricingLedgerStatus = "not_selected"
		case !row.Enabled || !row.UsageSyncEnabled:
			view.PricingLedgerStatus = upstreamStatusDisabled
		case !hasState:
			view.PricingLedgerStatus = upstreamStatusPending
		default:
			view.PricingLedgerStatus = state.Status
			if pricingLedgerSyncStateStale(state, now, len(m.cfg.UpstreamPricingLedgerDomains)) {
				view.PricingLedgerStatus = "stale"
			}
		}
		if hasState {
			view.PricingTailThroughHour = state.TailThroughHour
			view.PricingBackfillStartHour = state.BackfillStartHour
			view.PricingBackfillNextHour = state.BackfillNextHour
			view.PricingBackfillTargetHour = state.BackfillTargetHour
			if state.BackfillTargetHour > state.BackfillStartHour {
				view.PricingBackfillTotalHours = (state.BackfillTargetHour - state.BackfillStartHour) / 3600
			}
			view.PricingBackfillDone = state.BackfillDone
			view.PricingTailNextSyncAt = state.TailNextSyncAt
			view.PricingBackfillNextSyncAt = state.BackfillNextSyncAt
			view.PricingLastAttemptAt = state.LastAttemptAt
			view.PricingLastSuccessAt = state.LastSuccessAt
			view.PricingLastError = state.LastError
			view.PricingProgress = state.Progress
			view.PricingVerifiedHours = state.VerifiedHours
			view.PricingPendingHours = state.PendingHours
			view.PricingMismatchHours = state.MismatchHours
		}
		view.ErrorLogWorkerEnabled = m.cfg.UpstreamErrorLogSyncEnabled
		view.ErrorLogSelected = upstreamErrorLogDomainAllowed(m.cfg.UpstreamErrorLogDomains, row.Domain)
		errorState, hasErrorState := errorLogStateByDomain[row.Domain]
		switch {
		case !view.ErrorLogWorkerEnabled:
			view.ErrorLogStatus = "global_off"
		case !view.ErrorLogSelected:
			view.ErrorLogStatus = "not_selected"
		case !row.Enabled || !row.UsageSyncEnabled:
			view.ErrorLogStatus = upstreamStatusDisabled
		case !hasErrorState:
			view.ErrorLogStatus = upstreamStatusPending
		default:
			view.ErrorLogStatus = errorState.Status
		}
		if hasErrorState {
			view.ErrorLogLastAttemptAt = errorState.LastAttemptAt
			view.ErrorLogLastSuccessAt = errorState.LastSuccessAt
			view.ErrorLogNextSyncAt = errorState.NextSyncAt
			view.ErrorLogCoverageFrom = errorState.CoverageFrom
			view.ErrorLogSyncedUntil = errorState.SyncedUntil
			view.ErrorLogWindowFrom = errorState.WindowFrom
			view.ErrorLogWindowTo = errorState.WindowTo
			view.ErrorLogRowsTotal = errorState.RowsTotal
			view.ErrorLogConsecutiveFails = errorState.ConsecutiveFails
			view.ErrorLogLastError = errorState.LastError
			view.ErrorLogUnresolvedFields = errorState.UnresolvedFields
		}
		view.SyncPaused = paused[row.Domain]
		out[row.Domain] = view
	}
	return out, nil
}

func (m *Monitor) upstreamCredentialSecret() (string, error) {
	secret := strings.TrimSpace(m.cfg.UpstreamCredentialSecret)
	if secret == "" {
		secret = strings.TrimSpace(m.cfg.SessionSecret)
	}
	if secret == "" {
		return "", fmt.Errorf("未配置凭据加密密钥")
	}
	return secret, nil
}

func (m *Monitor) upstreamAEAD() (cipher.AEAD, error) {
	secret, err := m.upstreamCredentialSecret()
	if err != nil {
		return nil, err
	}
	return upstreamAEADForSecret(secret)
}

func upstreamAEADForSecret(secret string) (cipher.AEAD, error) {
	key := sha256.Sum256([]byte("newapi-monitor/channel-upstream/v1\x00" + secret))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// migrateLegacyUpstreamCredentialEncryption preserves accounts created before
// MONITOR_UPSTREAM_CREDENTIAL_SECRET was split from MONITOR_SESSION_SECRET.
// A row already decryptable by the new key is left untouched. Otherwise the
// complete set is decrypted with the legacy session key and re-sealed with the
// new key in one SQLite transaction; any ambiguous/corrupt row aborts startup
// instead of silently turning configured upstreams into reconnect state.
func (m *Monitor) migrateLegacyUpstreamCredentialEncryption() error {
	newSecret := strings.TrimSpace(m.cfg.UpstreamCredentialSecret)
	legacySecret := strings.TrimSpace(m.cfg.SessionSecret)
	if newSecret == "" || legacySecret == "" || newSecret == legacySecret || m.storeDB == nil {
		return nil
	}
	newAEAD, err := upstreamAEADForSecret(newSecret)
	if err != nil {
		return err
	}
	legacyAEAD, err := upstreamAEADForSecret(legacySecret)
	if err != nil {
		return err
	}
	return m.storeDB.Transaction(func(tx *gorm.DB) error {
		var rows []ChannelUpstreamAccount
		if err := tx.Where("credential_version = ? AND credential <> ''", upstreamCredentialVersion).Find(&rows).Error; err != nil {
			return err
		}
		for _, row := range rows {
			payload, err := base64.RawURLEncoding.DecodeString(row.Credential)
			if err != nil || len(payload) <= newAEAD.NonceSize() || newAEAD.NonceSize() != legacyAEAD.NonceSize() {
				return fmt.Errorf("上游 %s 的凭据密文无效，拒绝自动换钥", row.Domain)
			}
			aad := upstreamCredentialAAD(row.Domain, row.Provider)
			if _, err := newAEAD.Open(nil, payload[:newAEAD.NonceSize()], payload[newAEAD.NonceSize():], aad); err == nil {
				continue
			}
			plain, err := legacyAEAD.Open(nil, payload[:legacyAEAD.NonceSize()], payload[legacyAEAD.NonceSize():], aad)
			if err != nil {
				return fmt.Errorf("上游 %s 的凭据既不能用新密钥也不能用旧会话密钥解密，拒绝启动", row.Domain)
			}
			nonce := make([]byte, newAEAD.NonceSize())
			if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
				return err
			}
			sealed := newAEAD.Seal(nil, nonce, plain, aad)
			for i := range plain {
				plain[i] = 0
			}
			rotated := make([]byte, 0, len(nonce)+len(sealed))
			rotated = append(rotated, nonce...)
			rotated = append(rotated, sealed...)
			encoded := base64.RawURLEncoding.EncodeToString(rotated)
			result := tx.Model(&ChannelUpstreamAccount{}).
				Where("domain = ? AND credential = ?", row.Domain, row.Credential).
				Updates(map[string]any{"credential": encoded, "updated_at": time.Now().Unix()})
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 1 {
				return fmt.Errorf("上游 %s 凭据换钥发生并发修改，拒绝提交", row.Domain)
			}
		}
		return nil
	})
}

// migrateAICodeWithCredentialSlots turns the legacy anonymous key array into
// stable opaque slots before the UI or scheduler can observe it. It is local,
// transactional per account, and performs no upstream request.
func (m *Monitor) migrateAICodeWithCredentialSlots() error {
	var rows []ChannelUpstreamAccount
	if err := m.storeDB.Where("provider = ?", upstreamProviderAICodeWith).Find(&rows).Error; err != nil {
		return err
	}
	for i := range rows {
		row := rows[i]
		var raw aiCodeWithCredential
		if err := m.openUpstreamCredential(row, &raw); err != nil {
			return fmt.Errorf("%s 凭据无法迁移为 Key 槽位: %w", row.Domain, err)
		}
		normalized, err := normalizeAICodeWithCredential(raw)
		if err != nil {
			return fmt.Errorf("%s 凭据无法迁移为 Key 槽位: %w", row.Domain, err)
		}
		identity, err := aiCodeWithCredentialIdentity(normalized)
		if err != nil {
			return err
		}
		row.Account = identity
		if err := m.sealUpstreamAccountCredential(&row, normalized); err != nil {
			return err
		}
		if err := m.persistAICodeWithAccountChange(context.Background(), &row, normalized, false, false); err != nil {
			return fmt.Errorf("%s Key 槽位迁移失败: %w", row.Domain, err)
		}
	}
	return nil
}

// reconcileAICodeWithPublishedBackfillStates repairs the diagnostic rows left
// by releases that atomically published account history completion without
// copying the terminal state to each active key. It is a local, idempotent
// migration: current credentials determine the exact set version and slot IDs,
// so stale/removed keys can never be marked complete by accident.
func (m *Monitor) reconcileAICodeWithPublishedBackfillStates() error {
	var rows []ChannelUpstreamAccount
	if err := m.storeDB.Where("provider = ? AND usage_backfill_done = ?", upstreamProviderAICodeWith, true).Find(&rows).Error; err != nil {
		return err
	}
	for i := range rows {
		row := rows[i]
		credential, err := m.credentialForAccount(row)
		if err != nil {
			return fmt.Errorf("%s 无法核对已完成的 Key 历史状态: %w", row.Domain, err)
		}
		cred, ok := credential.(aiCodeWithCredential)
		if !ok {
			return fmt.Errorf("%s 无法核对已完成的 Key 历史状态: 凭据类型不匹配", row.Domain)
		}
		normalized, err := normalizeAICodeWithCredential(cred)
		if err != nil {
			return fmt.Errorf("%s 无法核对已完成的 Key 历史状态: %w", row.Domain, err)
		}
		setVersion, err := aiCodeWithCredentialSetVersion(normalized)
		if err != nil {
			return err
		}
		slotIDs := make([]string, 0, len(normalized.Slots))
		for _, slot := range normalized.Slots {
			slotIDs = append(slotIDs, slot.SlotID)
		}
		if len(slotIDs) == 0 {
			continue
		}
		now := time.Now().Unix()
		if err := m.storeDB.Model(&AICodeWithKeySyncState{}).
			Where("domain = ? AND credential_set_version = ? AND slot_id IN ? AND backfill_done = ?", row.Domain, setVersion, slotIDs, false).
			Updates(map[string]any{
				"backfill_done":              true,
				"backfill_cursor":            row.UsageBackfillCursor,
				"backfill_round_id":          "",
				"backfill_last_success_at":   row.UsageBackfillLastSuccessAt,
				"backfill_last_error":        "",
				"backfill_next_sync_at":      int64(0),
				"backfill_consecutive_fails": 0,
				"updated_at":                 now,
			}).Error; err != nil {
			return fmt.Errorf("%s Key 历史完成状态修复失败: %w", row.Domain, err)
		}
	}
	return nil
}

// migrateAICodeWithContractLedgerUnit reverses the short-lived CNY/7 rollout.
// AICodeWith's CNY field names its internal ledger currency, while the agreed
// business accounting basis is 1:1. The predicate on balance_unit makes the
// correction idempotent and confines it to rows written by that rollout.
func (m *Monitor) migrateAICodeWithContractLedgerUnit() error {
	var rows []ChannelUpstreamAccount
	if err := m.storeDB.Where("provider = ? AND balance_unit > ? AND balance_unit < ?", upstreamProviderAICodeWith, 6.999, 7.001).Find(&rows).Error; err != nil {
		return err
	}
	for i := range rows {
		row := rows[i]
		if err := m.storeDB.Transaction(func(tx *gorm.DB) error {
			if err := tx.Model(&ChannelUpstreamUsageHour{}).
				Where("domain = ? AND (unit_per_usd = 0 OR (unit_per_usd > ? AND unit_per_usd < ?))", row.Domain, 6.999, 7.001).
				Updates(map[string]any{"cost_usd": gorm.Expr("cost_usd * ?", row.BalanceUnit), "unit_per_usd": 1.0}).Error; err != nil {
				return err
			}
			if err := tx.Model(&AICodeWithUsageStage{}).Where("domain = ?", row.Domain).
				UpdateColumn("cost_usd", gorm.Expr("cost_usd * ?", row.BalanceUnit)).Error; err != nil {
				return err
			}
			updates := map[string]any{"balance_unit": 1.0, "unit_assumed": false}
			if row.BalanceKnown {
				updates["balance_usd"] = row.BalanceRaw
			}
			return tx.Model(&ChannelUpstreamAccount{}).
				Where("domain = ? AND provider = ? AND balance_unit > ? AND balance_unit < ?", row.Domain, upstreamProviderAICodeWith, 6.999, 7.001).
				Updates(updates).Error
		}); err != nil {
			return fmt.Errorf("%s AICodeWith 1:1 账面单位修正失败: %w", row.Domain, err)
		}
	}
	return nil
}

func upstreamCredentialAAD(domain, provider string) []byte {
	return []byte("channel-upstream:" + domain + ":" + provider + ":v1")
}

func (m *Monitor) sealUpstreamCredential(domain, provider string, credential any) (string, error) {
	plain, err := json.Marshal(credential)
	if err != nil {
		return "", err
	}
	aead, err := m.upstreamAEAD()
	if err != nil {
		return "", err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := aead.Seal(nil, nonce, plain, upstreamCredentialAAD(domain, provider))
	payload := make([]byte, 0, len(nonce)+len(sealed))
	payload = append(payload, nonce...)
	payload = append(payload, sealed...)
	return base64.RawURLEncoding.EncodeToString(payload), nil
}

func (m *Monitor) openUpstreamCredential(row ChannelUpstreamAccount, out any) error {
	if row.CredentialVersion != upstreamCredentialVersion || row.Credential == "" {
		return fmt.Errorf("凭据版本无效，请重新连接")
	}
	payload, err := base64.RawURLEncoding.DecodeString(row.Credential)
	if err != nil {
		return fmt.Errorf("凭据密文无效，请重新连接")
	}
	aead, err := m.upstreamAEAD()
	if err != nil {
		return err
	}
	if len(payload) <= aead.NonceSize() {
		return fmt.Errorf("凭据密文无效，请重新连接")
	}
	plain, err := aead.Open(nil, payload[:aead.NonceSize()], payload[aead.NonceSize():], upstreamCredentialAAD(row.Domain, row.Provider))
	if err != nil {
		return fmt.Errorf("无法解密凭据，请检查 MONITOR_UPSTREAM_CREDENTIAL_SECRET 或重新连接")
	}
	if err := json.Unmarshal(plain, out); err != nil {
		return fmt.Errorf("凭据内容无效，请重新连接")
	}
	return nil
}

func normalizeUpstreamBaseURL(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > 512 {
		return "", fmt.Errorf("上游地址无效")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("上游地址必须是完整且不含账号、查询参数或片段的 URL")
	}
	if u.Scheme != "https" {
		ip := net.ParseIP(u.Hostname())
		if u.Scheme != "http" || !(strings.EqualFold(u.Hostname(), "localhost") || ip != nil && ip.IsLoopback()) {
			return "", fmt.Errorf("上游地址必须使用 HTTPS")
		}
	}
	u.Path = strings.TrimRight(u.Path, "/")
	u.RawPath = ""
	return strings.TrimRight(u.String(), "/"), nil
}

func upstreamEndpoint(baseURL, endpoint string) string {
	return strings.TrimRight(baseURL, "/") + "/" + strings.TrimLeft(endpoint, "/")
}

// aicodeWithEndpoint keeps legacy account records working after AICodeWith
// moved its console API from aicodewith.com to aicodewith.ai. The rewrite is
// deliberately limited to the exact former official host; the shared HTTP
// client must continue rejecting redirects so credentials are never forwarded
// to a host selected by an upstream response.
func aicodeWithEndpoint(baseURL, endpoint string) string {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err == nil && strings.EqualFold(u.Hostname(), "aicodewith.com") {
		if port := u.Port(); port != "" {
			u.Host = net.JoinHostPort("aicodewith.ai", port)
		} else {
			u.Host = "aicodewith.ai"
		}
		baseURL = u.String()
	}
	return upstreamEndpoint(baseURL, endpoint)
}

func newUpstreamHTTPClient(timeout time.Duration) *http.Client {
	return newUpstreamHTTPClientWithHeaderTimeout(timeout, timeout)
}

// newMonitorUpstreamHTTPClient is the shared pool for balance and usage calls.
// Balance requests keep the short total timeout; the usage copy raises only
// Client.Timeout, so the transport's header wait must allow the usage timeout
// too, or slow log queries still fail at the balance timeout.
func newMonitorUpstreamHTTPClient(s Settings) *http.Client {
	return newUpstreamHTTPClientWithHeaderTimeout(upstreamSyncTimeout(s), upstreamUsageRequestTimeout(s))
}

func newUpstreamHTTPClientWithHeaderTimeout(timeout, headerTimeout time.Duration) *http.Client {
	if headerTimeout < timeout {
		headerTimeout = timeout
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 8
	transport.MaxIdleConnsPerHost = 2
	transport.IdleConnTimeout = 60 * time.Second
	transport.TLSHandshakeTimeout = 8 * time.Second
	transport.ResponseHeaderTimeout = headerTimeout
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			// API 端点不应重定向；禁止携带令牌跟随跳转，避免跨主机泄露 Authorization。
			return http.ErrUseLastResponse
		},
	}
}

// upstreamUsageRequestTimeout bounds one usage/log request. Log queries scan
// the upstream's database and are often slower than a balance read; with the
// balance timeout they failed repeatedly on slow but healthy upstreams.
func upstreamUsageRequestTimeout(s Settings) time.Duration {
	seconds := s.UpstreamUsageTimeoutSec
	if seconds <= 0 {
		seconds = 45
	}
	floor := int(upstreamSyncTimeout(s) / time.Second)
	seconds = min(max(seconds, floor), 120)
	return time.Duration(seconds) * time.Second
}

// channelUpstreamUsageHTTPClient is channelUpstreamHTTPClient with the usage
// request timeout. It shares the guarded transport (connection pool, host
// pacing and circuits); only the per-request timeout differs.
func (m *Monitor) channelUpstreamUsageHTTPClient() *http.Client {
	return withUpstreamRequestTimeout(m.sharedUpstreamHTTPClient(), upstreamUsageRequestTimeout(m.cfg))
}

// upstreamUsageHistoryRequestTimeout bounds one NewAPI history page request.
// It must stay well below upstreamUsageHistoryOperationTimeout: when the two
// were equal (45 s), a slow source page always ran into the lane deadline
// first, so it was booked as a cooperative budget yield instead of a
// request-local timeout. The hour then never switched to five-minute children
// and the same first page was retried forever (fastrelay.org and last-api.ai,
// 2026-11). With the shorter request timeout a slow page fails on its own
// clock while the lane still has budget, and the adaptive split can run.
// 35 s plus the guard's 5 s minimum send budget still ends before the 45 s
// lane deadline, while leaving healthy 30-35 s pages unsplit. When queueing
// consumed most of the lane, the guard requires up to 15 s instead and yields
// below it (upstreamGuardSendBudget), which only ends a round earlier.
var upstreamUsageHistoryRequestTimeout = 35 * time.Second

// channelUpstreamUsageHistoryHTTPClient is the usage client for the history
// lane, with the request timeout capped below the lane budget.
func (m *Monitor) channelUpstreamUsageHistoryHTTPClient() *http.Client {
	return withUpstreamRequestTimeout(m.sharedUpstreamHTTPClient(), min(upstreamUsageRequestTimeout(m.cfg), upstreamUsageHistoryRequestTimeout))
}

// upstreamBalanceQueueAllowance is how long a background balance sync may
// wait for an upstream request slot before it yields.
const upstreamBalanceQueueAllowance = time.Minute

// channelUpstreamHTTPClient is the guarded client for balance-class calls.
// Its timeout covers only the request itself; queueing behind other upstream
// requests is bounded separately and reported as a local yield.
func (m *Monitor) channelUpstreamHTTPClient() *http.Client {
	shared := m.sharedUpstreamHTTPClient()
	return withUpstreamRequestTimeout(shared, shared.Timeout)
}

func (m *Monitor) sharedUpstreamHTTPClient() *http.Client {
	client := m.upstreamClient
	if client == nil {
		// 仅兼容直接构造 Monitor 的单元测试；生产实例均由 New 初始化并复用连接池。
		client = newMonitorUpstreamHTTPClient(m.cfg)
	}
	return installUpstreamHostGuardWithConcurrency(client, m.storeDB, upstreamMaxConcurrency(m.cfg))
}

func upstreamResponseMessage(body []byte) string {
	// Sub2API returns a numeric code with a string reason; NewAPI returns a
	// string code. A numeric code must not make the whole message disappear.
	var payload struct {
		Code    json.RawMessage `json:"code"`
		Reason  string          `json:"reason"`
		Message string          `json:"message"`
		Error   json.RawMessage `json:"error"`
		Detail  string          `json:"detail"`
	}
	if json.Unmarshal(body, &payload) != nil {
		return ""
	}
	var code string
	_ = json.Unmarshal(payload.Code, &code)
	message := payload.Message
	if hint := newAPIAccessTokenHint(code); hint != "" {
		return sanitizeUpstreamError(errors.New(strings.TrimSpace(message + " " + hint)))
	}
	if hint := sub2APIAuthHint(payload.Reason); hint != "" {
		return sanitizeUpstreamError(errors.New(strings.TrimSpace(message + " " + hint)))
	}
	if message == "" && len(payload.Error) > 0 && string(payload.Error) != "null" {
		if payload.Error[0] == '"' {
			_ = json.Unmarshal(payload.Error, &message)
		} else {
			var nested struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			}
			if json.Unmarshal(payload.Error, &nested) == nil {
				message = nested.Message
				if message == "" {
					message = nested.Type
				}
			}
		}
	}
	if message == "" {
		message = payload.Detail
	}
	return sanitizeUpstreamError(errors.New(message))
}

func doUpstreamJSON(ctx context.Context, client *http.Client, method, endpoint string, headers map[string]string, body any) ([]byte, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "NexusAPI-Monitor/1.0")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("连接上游失败: %w", err)
	}
	defer resp.Body.Close()
	limited := io.LimitReader(resp.Body, maxUpstreamResponseBody+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("读取上游响应失败: %w", err)
	}
	if len(data) > maxUpstreamResponseBody {
		return nil, fmt.Errorf("上游响应超过安全上限")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		retryAt := int64(0)
		if upstreamResponseHasRetryAfter(resp.StatusCode, resp.Header.Get("Retry-After")) {
			retryAt = parseUpstreamRetryAfter(resp.Header.Get("Retry-After"), time.Now()).Unix()
		}
		return nil, &upstreamHTTPError{Status: resp.StatusCode, Message: upstreamResponseMessage(data), RetryAt: retryAt}
	}
	return data, nil
}

func rawJSONNumber(raw json.RawMessage) (float64, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, fmt.Errorf("缺少数值")
	}
	var number json.Number
	if raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0, err
		}
		number = json.Number(strings.TrimSpace(s))
	} else {
		if err := json.Unmarshal(raw, &number); err != nil {
			return 0, err
		}
	}
	value, err := number.Float64()
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, fmt.Errorf("数值无效")
	}
	return value, nil
}

func decodeNewAPIData(body []byte, out any) error {
	var envelope struct {
		Success bool            `json:"success"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return fmt.Errorf("NewAPI 响应格式无效")
	}
	if !envelope.Success {
		message := strings.TrimSpace(envelope.Message)
		if message == "" {
			message = "请求失败"
		}
		return &upstreamRemoteError{message: fmt.Sprintf("NewAPI：%s", sanitizeUpstreamError(errors.New(message)))}
	}
	if err := json.Unmarshal(envelope.Data, out); err != nil {
		return fmt.Errorf("NewAPI 数据格式无效")
	}
	return nil
}

func syncNewAPIBalance(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential) (upstreamBalanceResult, newAPICredential, error) {
	refreshed := false
	if strings.TrimSpace(cred.AccessToken) == "" || (cred.ExpiresAt > 0 && cred.ExpiresAt <= time.Now().Add(2*time.Minute).Unix()) {
		if strings.TrimSpace(cred.SessionID) == "" {
			return upstreamBalanceResult{}, cred, &upstreamAuthError{err: fmt.Errorf("NewAPI 访问令牌为空或已过期，请重新连接")}
		}
		updated, err := refreshNewAPICredential(ctx, client, row, cred)
		if err != nil {
			return upstreamBalanceResult{}, cred, err
		}
		cred, refreshed = updated, true
	}
	result, err := fetchNewAPIBalance(ctx, client, row, cred)
	if err == nil {
		return result, cred, nil
	}
	if refreshed || strings.TrimSpace(cred.SessionID) == "" || newAPIPersonalAccessToken(cred.AccessToken) || !upstreamProvenAuthenticationFailure(err) {
		return upstreamBalanceResult{}, cred, err
	}
	updated, refreshErr := refreshNewAPICredential(ctx, client, row, cred)
	if refreshErr != nil {
		// Report why the access token was rejected; the renewal's own
		// error (often a bare "Unauthorized") would otherwise hide it.
		return upstreamBalanceResult{}, cred, fmt.Errorf("访问令牌验证失败（%s）；会话续期也失败：%w", sanitizeUpstreamError(err), refreshErr)
	}
	cred = updated
	result, err = fetchNewAPIBalance(ctx, client, row, cred)
	return result, cred, err
}

func fetchNewAPIBalance(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential) (upstreamBalanceResult, error) {
	headers := map[string]string{
		"Authorization": "Bearer " + cred.AccessToken,
		"New-Api-User":  strconv.FormatInt(row.UserID, 10),
	}
	body, err := doUpstreamJSON(ctx, client, http.MethodGet, upstreamEndpoint(row.BaseURL, "/api/user/self"), headers, nil)
	if err != nil {
		var statusErr *upstreamHTTPError
		if errors.As(err, &statusErr) && (statusErr.Status == http.StatusUnauthorized || statusErr.Status == http.StatusForbidden) {
			return upstreamBalanceResult{}, &upstreamAuthError{err: err}
		}
		return upstreamBalanceResult{}, err
	}
	var profile struct {
		Quota json.RawMessage `json:"quota"`
	}
	if err := decodeNewAPIData(body, &profile); err != nil {
		return upstreamBalanceResult{}, err
	}
	quota, err := rawJSONNumber(profile.Quota)
	if err != nil {
		return upstreamBalanceResult{}, fmt.Errorf("NewAPI 未返回有效账户余额")
	}
	// A transient /api/status failure must not replace a previously verified
	// conversion unit with the fallback. Mixing units across adjacent usage
	// buckets silently corrupts historical cost and fund totals.
	unit, assumed := row.BalanceUnit, row.UnitAssumed
	if unit <= 0 || math.IsNaN(unit) || math.IsInf(unit, 0) {
		unit, assumed = defaultNewAPIQuotaPerUSD, true
	}
	if statusBody, statusErr := doUpstreamJSON(ctx, client, http.MethodGet, upstreamEndpoint(row.BaseURL, "/api/status"), nil, nil); statusErr == nil {
		var status struct {
			QuotaPerUnit json.RawMessage `json:"quota_per_unit"`
		}
		if decodeNewAPIData(statusBody, &status) == nil {
			if parsed, parseErr := rawJSONNumber(status.QuotaPerUnit); parseErr == nil && parsed > 0 {
				unit, assumed = parsed, false
			}
		}
	}
	if unit <= 0 {
		return upstreamBalanceResult{}, fmt.Errorf("NewAPI 额度换算单位无效")
	}
	return upstreamBalanceResult{BalanceUSD: quota / unit, BalanceRaw: quota, BalanceUnit: unit, UnitAssumed: assumed}, nil
}

func newAPIAccessExpiry(raw json.RawMessage) int64 {
	value, err := rawJSONNumber(raw)
	if err != nil || value <= 0 || value > math.MaxInt64 {
		return 0
	}
	expires := int64(value)
	// Browser stores commonly expose epoch milliseconds; Monitor stores seconds.
	if expires > 10_000_000_000 {
		expires /= 1000
	}
	return expires
}

func newAPIRefreshSessionID(raw json.RawMessage, fallback string) string {
	if len(raw) == 0 || string(raw) == "null" {
		return fallback
	}
	var session string
	if raw[0] == '"' {
		if json.Unmarshal(raw, &session) == nil && strings.TrimSpace(session) != "" {
			return strings.TrimSpace(session)
		}
		return fallback
	}
	var value struct {
		SID       string `json:"sid"`
		SessionID string `json:"session_id"`
	}
	if json.Unmarshal(raw, &value) != nil {
		return fallback
	}
	if session = strings.TrimSpace(value.SID); session != "" {
		return session
	}
	if session = strings.TrimSpace(value.SessionID); session != "" {
		return session
	}
	return fallback
}

// newAPIAccessTokenHint explains NewAPI's personal access token errors, which
// arrive as English messages with a stable code.
// sub2APIAuthHint explains Sub2API login/refresh rejections that otherwise
// all surface as the same HTTP 401.
func sub2APIAuthHint(reason string) string {
	switch reason {
	case "SESSION_BINDING_MISMATCH":
		return "（上游开启了会话绑定：令牌只能在登录时的 IP 和浏览器使用，Monitor 无法接入，需上游关闭会话绑定）"
	case "REFRESH_TOKEN_INVALID":
		return "（Refresh Token 无效或已被使用：每个令牌只能用一次，请重新登录后复制新的 data.refresh_token）"
	case "REFRESH_TOKEN_EXPIRED":
		return "（Refresh Token 已过期，请重新登录后导入）"
	case "REFRESH_TOKEN_REUSED", "TOKEN_REVOKED":
		return "（上游已撤销这次登录，请重新登录后导入新的 Refresh Token）"
	}
	return ""
}

func newAPIAccessTokenHint(code string) string {
	switch code {
	case "ACCESS_TOKEN_LEGACY_RETIRED":
		return "（上游已升级 NewAPI，旧访问令牌失效：请在上游安全设置新建 nap_ 开头的个人访问令牌，勾选 profile:read 与 usage:read，填入「用户访问令牌」）"
	case "ACCESS_TOKEN_SCOPE_DENIED":
		return "（个人访问令牌缺少权限：读余额需 profile:read，读日志需 usage:read）"
	case "ACCESS_TOKEN_EXPIRED":
		return "（个人访问令牌已过期，请在上游新建后更新）"
	}
	return ""
}

// newAPIPersonalAccessToken reports a NewAPI personal access token (prefix
// "nap_"), introduced when NewAPI retired legacy access tokens. It is long
// lived and scoped; a browser session never renews it.
func newAPIPersonalAccessToken(token string) bool {
	return strings.HasPrefix(strings.TrimSpace(token), "nap_")
}

func refreshNewAPICredential(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred newAPICredential) (newAPICredential, error) {
	if strings.TrimSpace(cred.SessionID) == "" {
		return cred, &upstreamAuthError{err: fmt.Errorf("NewAPI 站点未配置可续期会话，请重新连接")}
	}
	body, err := doUpstreamJSON(ctx, client, http.MethodPost, upstreamEndpoint(row.BaseURL, "/api/user/auth/refresh"), map[string]string{
		"X-Auth-Session": cred.SessionID,
	}, nil)
	if err != nil {
		return cred, upstreamRefreshFailure(err)
	}
	var refreshed struct {
		AccessToken     string          `json:"access_token"`
		AccessExpiresAt json.RawMessage `json:"access_expires_at"`
		Session         json.RawMessage `json:"session"`
	}
	if err := decodeNewAPIData(body, &refreshed); err != nil {
		return cred, err
	}
	refreshed.AccessToken = strings.TrimSpace(refreshed.AccessToken)
	if refreshed.AccessToken == "" {
		return cred, fmt.Errorf("NewAPI 续期接口未返回访问令牌")
	}
	updated := newAPICredential{
		AccessToken: refreshed.AccessToken,
		SessionID:   newAPIRefreshSessionID(refreshed.Session, cred.SessionID),
		ExpiresAt:   newAPIAccessExpiry(refreshed.AccessExpiresAt),
	}
	return updated, nil
}

func decodeAICodeWithBalance(body []byte) (float64, string, error) {
	var envelope struct {
		Balance          json.RawMessage `json:"balance"`
		AvailableBalance json.RawMessage `json:"available_balance"`
		RemainingBalance json.RawMessage `json:"remaining_balance"`
		Currency         string          `json:"currency"`
		Data             json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return 0, "", fmt.Errorf("AICodeWith 余额响应格式无效")
	}
	if len(envelope.Data) > 0 && string(envelope.Data) != "null" {
		var nested struct {
			Balance          json.RawMessage `json:"balance"`
			AvailableBalance json.RawMessage `json:"available_balance"`
			RemainingBalance json.RawMessage `json:"remaining_balance"`
			Currency         string          `json:"currency"`
		}
		if err := json.Unmarshal(envelope.Data, &nested); err != nil {
			return 0, "", fmt.Errorf("AICodeWith 余额数据格式无效")
		}
		if len(nested.Balance) > 0 {
			envelope.Balance = nested.Balance
		}
		if len(envelope.Balance) == 0 && len(nested.AvailableBalance) > 0 {
			envelope.AvailableBalance = nested.AvailableBalance
		}
		if len(envelope.Balance) == 0 && len(envelope.AvailableBalance) == 0 && len(nested.RemainingBalance) > 0 {
			envelope.RemainingBalance = nested.RemainingBalance
		}
		if nested.Currency != "" {
			envelope.Currency = nested.Currency
		}
	}
	currency := strings.ToUpper(strings.TrimSpace(envelope.Currency))
	if currency == "" {
		// 兼容春秋早期未返回 currency 的响应；当时接口金额口径为 USD。
		currency = "USD"
	}
	if currency != "USD" && currency != "CNY" {
		return 0, "", fmt.Errorf("AICodeWith 余额币种不受支持（%s）", sanitizeUpstreamError(errors.New(currency)))
	}
	raw := envelope.Balance
	if len(raw) == 0 {
		raw = envelope.AvailableBalance
	}
	if len(raw) == 0 {
		raw = envelope.RemainingBalance
	}
	balance, err := rawJSONNumber(raw)
	if err != nil {
		return 0, "", fmt.Errorf("AICodeWith 未返回有效余额")
	}
	return balance, currency, nil
}

func syncAICodeWithBalance(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred aiCodeWithCredential) (upstreamBalanceResult, aiCodeWithCredential, error) {
	return syncAICodeWithBalanceWithPacer(ctx, client, row, cred, nil)
}

func syncAICodeWithBalanceWithPacer(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred aiCodeWithCredential, pacer *upstreamUsageRequestPacer) (upstreamBalanceResult, aiCodeWithCredential, error) {
	normalized, keyErr := normalizeAICodeWithCredential(cred)
	keys, keysErr := aiCodeWithCredentialKeys(normalized)
	if keyErr == nil {
		keyErr = keysErr
	}
	if keyErr != nil {
		return upstreamBalanceResult{}, cred, &upstreamAuthError{err: keyErr}
	}
	if len(keys) == 0 {
		return upstreamBalanceResult{}, cred, &upstreamAuthError{err: fmt.Errorf("AICodeWith API Key 为空，请重新连接")}
	}
	var balanceRaw, balanceUnit float64
	var balanceCurrency string
	for index, apiKey := range keys {
		if err := pacer.beforeRequest(ctx); err != nil {
			return upstreamBalanceResult{}, cred, err
		}
		body, err := doUpstreamJSON(ctx, client, http.MethodGet, aicodeWithEndpoint(row.BaseURL, "/api/v1/balance"), map[string]string{
			"Authorization": "Bearer " + apiKey,
		}, nil)
		// Only save validation passes a pacer. Connection setup can consume
		// the whole interval, leaving consecutive requests back-to-back
		// at the provider. Start the next gap after this response.
		if pacer != nil {
			pacer.next = time.Now().Add(pacer.interval)
		}
		if err != nil {
			var statusErr *upstreamHTTPError
			if errors.As(err, &statusErr) && (statusErr.Status == http.StatusUnauthorized || statusErr.Status == http.StatusForbidden) {
				return upstreamBalanceResult{}, cred, &upstreamAuthError{err: fmt.Errorf("第 %d 把 AICodeWith API Key: %w", index+1, err)}
			}
			return upstreamBalanceResult{}, cred, fmt.Errorf("第 %d 把 AICodeWith API Key: %w", index+1, err)
		}
		currentRaw, currentCurrency, err := decodeAICodeWithBalance(body)
		if err != nil {
			return upstreamBalanceResult{}, cred, fmt.Errorf("第 %d 把 AICodeWith API Key: %w", index+1, err)
		}
		// AICodeWith 的 CNY 是其站内账面额度币种。业务计价合同按 1:1
		// 对账，不能把它当作人民币兑美元再除以汇率；币种仍严格校验，
		// 余额与按 Key 使用金额则都以相同的 1:1 单位持久化。
		currentUnit := 1.0
		if index == 0 {
			balanceRaw, balanceUnit, balanceCurrency = currentRaw, currentUnit, currentCurrency
		} else if currentCurrency != balanceCurrency || math.Abs(currentRaw-balanceRaw) > 0.0001 {
			return upstreamBalanceResult{}, cred, fmt.Errorf("多把 AICodeWith API Key 返回的账户余额不一致，不能合并为同一主域名账户")
		}
	}
	return upstreamBalanceResult{
		BalanceUSD: balanceRaw / balanceUnit, BalanceRaw: balanceRaw, BalanceUnit: balanceUnit,
	}, normalized, nil
}

func aicodeWithSaveValidationCredential(existing *aiCodeWithCredential, next aiCodeWithCredential) (aiCodeWithCredential, int, error) {
	normalizedNext, err := normalizeAICodeWithCredential(next)
	if err != nil {
		return aiCodeWithCredential{}, 0, err
	}
	existingBySlot := make(map[string]aiCodeWithKeyCredential)
	if existing != nil {
		normalizedExisting, normalizeErr := normalizeAICodeWithCredential(*existing)
		if normalizeErr != nil {
			return aiCodeWithCredential{}, 0, normalizeErr
		}
		for _, slot := range normalizedExisting.Slots {
			existingBySlot[slot.SlotID] = slot
		}
	}
	changed := make([]aiCodeWithKeyCredential, 0, len(normalizedNext.Slots))
	unchanged := make([]aiCodeWithKeyCredential, 0, len(normalizedNext.Slots))
	for _, slot := range normalizedNext.Slots {
		previous, ok := existingBySlot[slot.SlotID]
		if ok && previous.Secret == slot.Secret {
			unchanged = append(unchanged, slot)
			continue
		}
		changed = append(changed, slot)
	}
	if len(changed) > maxAICodeWithKeyChangesPerSave {
		return aiCodeWithCredential{}, 0, fmt.Errorf("每次最多新增或替换 %d 把 AICodeWith API Key，请分批保存", maxAICodeWithKeyChangesPerSave)
	}
	if len(changed) == 0 {
		return aiCodeWithCredential{}, 0, nil
	}
	validation := make([]aiCodeWithKeyCredential, 0, len(changed)+1)
	// 用一把仍保留的已验证 Key 作为账户余额基准；不重扫其余旧 Key。
	if len(unchanged) > 0 {
		validation = append(validation, unchanged[0])
	}
	validation = append(validation, changed...)
	return aiCodeWithCredential{Slots: validation}, len(validation), nil
}

func decodeSub2APIData(body []byte, out any) error {
	var envelope struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return fmt.Errorf("Sub2API 响应格式无效")
	}
	if envelope.Code != 0 {
		message := strings.TrimSpace(envelope.Message)
		if message == "" {
			message = fmt.Sprintf("错误码 %d", envelope.Code)
		}
		return &upstreamRemoteError{message: fmt.Sprintf("Sub2API：%s", sanitizeUpstreamError(errors.New(message)))}
	}
	if err := json.Unmarshal(envelope.Data, out); err != nil {
		return fmt.Errorf("Sub2API 数据格式无效")
	}
	return nil
}

func loginSub2API(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, password string) (sub2APICredential, error) {
	body, err := doUpstreamJSON(ctx, client, http.MethodPost, upstreamEndpoint(row.BaseURL, "/api/v1/auth/login"), nil, map[string]string{
		"email": row.Account, "password": password,
	})
	if err != nil {
		return sub2APICredential{}, err
	}
	var auth struct {
		AccessToken  string          `json:"access_token"`
		RefreshToken string          `json:"refresh_token"`
		ExpiresIn    json.RawMessage `json:"expires_in"`
		Requires2FA  bool            `json:"requires_2fa"`
	}
	if err := decodeSub2APIData(body, &auth); err != nil {
		return sub2APICredential{}, err
	}
	if auth.Requires2FA {
		return sub2APICredential{}, fmt.Errorf("Sub2API 账号启用了二次验证，当前连接方式暂不支持")
	}
	if auth.AccessToken == "" || auth.RefreshToken == "" {
		return sub2APICredential{}, fmt.Errorf("Sub2API 登录未返回完整令牌")
	}
	expiresIn, err := rawJSONNumber(auth.ExpiresIn)
	if err != nil || expiresIn <= 0 {
		expiresIn = 3600
	}
	return sub2APICredential{AccessToken: auth.AccessToken, RefreshToken: auth.RefreshToken, ExpiresAt: time.Now().Unix() + int64(expiresIn)}, nil
}

func refreshSub2API(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred sub2APICredential) (sub2APICredential, error) {
	if cred.RefreshToken == "" {
		return cred, &upstreamAuthError{err: fmt.Errorf("Sub2API 刷新令牌为空，请重新连接")}
	}
	body, err := doUpstreamJSON(ctx, client, http.MethodPost, upstreamEndpoint(row.BaseURL, "/api/v1/auth/refresh"), nil, map[string]string{
		"refresh_token": cred.RefreshToken,
	})
	if err != nil {
		return cred, upstreamRefreshFailure(err)
	}
	var auth struct {
		AccessToken  string          `json:"access_token"`
		RefreshToken string          `json:"refresh_token"`
		ExpiresIn    json.RawMessage `json:"expires_in"`
	}
	if err := decodeSub2APIData(body, &auth); err != nil {
		return cred, err
	}
	if auth.AccessToken == "" || auth.RefreshToken == "" {
		return cred, fmt.Errorf("Sub2API 刷新未返回完整令牌")
	}
	expiresIn, err := rawJSONNumber(auth.ExpiresIn)
	if err != nil || expiresIn <= 0 {
		expiresIn = 3600
	}
	return sub2APICredential{AccessToken: auth.AccessToken, RefreshToken: auth.RefreshToken, ExpiresAt: time.Now().Unix() + int64(expiresIn)}, nil
}

// importSub2APISession supports Sub2API deployments whose interactive login is
// protected by Turnstile or another browser-only challenge. The administrator
// completes that challenge on the upstream site and imports only its refresh
// token; Monitor immediately rotates it through the upstream's official refresh
// endpoint and never persists the supplied token verbatim.
func importSub2APISession(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, refreshToken string) (sub2APICredential, error) {
	refreshToken = strings.TrimSpace(refreshToken)
	if refreshToken == "" {
		return sub2APICredential{}, fmt.Errorf("Sub2API Refresh Token 为空")
	}
	return refreshSub2API(ctx, client, row, sub2APICredential{RefreshToken: refreshToken})
}

func sub2APIProfile(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred sub2APICredential) (upstreamBalanceResult, error) {
	body, err := doUpstreamJSON(ctx, client, http.MethodGet, upstreamEndpoint(row.BaseURL, "/api/v1/user/profile"), map[string]string{
		"Authorization": "Bearer " + cred.AccessToken,
	}, nil)
	if err != nil {
		return upstreamBalanceResult{}, err
	}
	var profile struct {
		Balance json.RawMessage `json:"balance"`
	}
	if err := decodeSub2APIData(body, &profile); err != nil {
		return upstreamBalanceResult{}, err
	}
	balance, err := rawJSONNumber(profile.Balance)
	if err != nil {
		return upstreamBalanceResult{}, fmt.Errorf("Sub2API 未返回有效账户余额")
	}
	return upstreamBalanceResult{BalanceUSD: balance, BalanceRaw: balance, BalanceUnit: 1}, nil
}

func syncSub2APIBalance(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred sub2APICredential) (upstreamBalanceResult, sub2APICredential, error) {
	refreshed := false
	if cred.AccessToken == "" || cred.ExpiresAt <= time.Now().Add(2*time.Minute).Unix() {
		var err error
		cred, err = refreshSub2API(ctx, client, row, cred)
		if err != nil {
			return upstreamBalanceResult{}, cred, err
		}
		refreshed = true
	}
	result, err := sub2APIProfile(ctx, client, row, cred)
	if err == nil {
		return result, cred, nil
	}
	var statusErr *upstreamHTTPError
	if !refreshed && errors.As(err, &statusErr) && statusErr.Status == http.StatusUnauthorized {
		updated, refreshErr := refreshSub2API(ctx, client, row, cred)
		if refreshErr != nil {
			return upstreamBalanceResult{}, cred, refreshErr
		}
		cred = updated
		result, err = sub2APIProfile(ctx, client, row, cred)
		if err == nil {
			return result, cred, nil
		}
	}
	if errors.As(err, &statusErr) && (statusErr.Status == http.StatusUnauthorized || statusErr.Status == http.StatusForbidden) {
		return upstreamBalanceResult{}, cred, &upstreamAuthError{err: err}
	}
	return upstreamBalanceResult{}, cred, err
}

type tokenForceAPIError struct {
	Status  int
	Code    string
	Message string
}

func (e *tokenForceAPIError) Error() string {
	message := strings.TrimSpace(e.Message)
	if message == "" {
		message = strings.TrimSpace(e.Code)
	}
	if message == "" {
		message = fmt.Sprintf("错误码 %d", e.Status)
	}
	return "TokenForce：" + sanitizeUpstreamError(errors.New(message))
}

func (e *tokenForceAPIError) authenticationFailure() bool {
	if e == nil {
		return false
	}
	code := strings.ToUpper(strings.TrimSpace(e.Code))
	return e.Status == 10023 || e.Status == 10025 || strings.Contains(code, "TOKEN_EXPIRED") || strings.Contains(code, "UNAUTHORIZED")
}

func decodeTokenForceData(body []byte, out any) error {
	var envelope struct {
		Status  int             `json:"status"`
		Message string          `json:"message"`
		Result  json.RawMessage `json:"result"`
		Error   struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return fmt.Errorf("TokenForce 响应格式无效")
	}
	if envelope.Status != 0 {
		return &tokenForceAPIError{Status: envelope.Status, Code: envelope.Error.Code, Message: envelope.Message}
	}
	if len(envelope.Result) == 0 || string(envelope.Result) == "null" {
		return fmt.Errorf("TokenForce 响应缺少 result")
	}
	if err := json.Unmarshal(envelope.Result, out); err != nil {
		return fmt.Errorf("TokenForce 数据格式无效")
	}
	return nil
}

func tokenForceAccessTokenExpiry(raw json.RawMessage, accessToken string, now int64) int64 {
	parseNumber := func(value float64) int64 {
		if value <= 0 || value > math.MaxInt64 || math.IsNaN(value) || math.IsInf(value, 0) {
			return 0
		}
		if value > 1e12 { // Unix milliseconds.
			return int64(value / 1000)
		}
		if value > float64(now-86400) { // Unix seconds.
			return int64(value)
		}
		if value <= 31*86400 { // Relative lifetime in seconds.
			return now + int64(value)
		}
		return 0
	}
	if len(raw) > 0 && string(raw) != "null" {
		if value, err := rawJSONNumber(raw); err == nil {
			if expiry := parseNumber(value); expiry > 0 {
				return expiry
			}
		}
		var text string
		if json.Unmarshal(raw, &text) == nil {
			if value, err := strconv.ParseFloat(strings.TrimSpace(text), 64); err == nil {
				if expiry := parseNumber(value); expiry > 0 {
					return expiry
				}
			}
			for _, layout := range []string{time.RFC3339, "2006/01/02 15:04:05", "2006-01-02 15:04:05"} {
				var parsed time.Time
				var err error
				if strings.Contains(layout, "Z07") {
					parsed, err = time.Parse(layout, strings.TrimSpace(text))
				} else {
					parsed, err = time.ParseInLocation(layout, strings.TrimSpace(text), cstLocation)
				}
				if err == nil {
					return parsed.Unix()
				}
			}
		}
	}
	parts := strings.Split(accessToken, ".")
	if len(parts) == 3 {
		if payload, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil {
			var claims struct {
				Exp json.RawMessage `json:"exp"`
			}
			if json.Unmarshal(payload, &claims) == nil {
				if value, err := rawJSONNumber(claims.Exp); err == nil {
					if expiry := parseNumber(value); expiry > 0 {
						return expiry
					}
				}
			}
		}
	}
	// Unknown formats are not trusted as long-lived. The access token can be
	// used briefly; the next run refreshes it again instead of assuming expiry.
	return now + 5*60
}

func refreshTokenForce(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tokenForceCredential) (tokenForceCredential, error) {
	if strings.TrimSpace(cred.RefreshToken) == "" {
		return cred, &upstreamAuthError{err: fmt.Errorf("TokenForce Refresh Token 为空，请重新连接")}
	}
	body, err := doUpstreamJSON(ctx, client, http.MethodPost, upstreamEndpoint(row.BaseURL, "/api/sys/login/refresh"), nil, map[string]string{
		"refreshToken": cred.RefreshToken,
	})
	if err != nil {
		return cred, upstreamRefreshFailure(err)
	}
	var auth struct {
		Token        string          `json:"token"`
		AccessToken  string          `json:"accessToken"`
		RefreshToken string          `json:"refreshToken"`
		Expires      json.RawMessage `json:"expires"`
		ExpiresIn    json.RawMessage `json:"expiresIn"`
	}
	if err := decodeTokenForceData(body, &auth); err != nil {
		var apiErr *tokenForceAPIError
		if errors.As(err, &apiErr) && apiErr.authenticationFailure() {
			return cred, &upstreamAuthError{err: err}
		}
		return cred, err
	}
	accessToken := strings.TrimSpace(auth.Token)
	if accessToken == "" {
		// Some white-label tenants name the same response field accessToken.
		// Accept the explicit alias, but never guess any other credential field.
		accessToken = strings.TrimSpace(auth.AccessToken)
	}
	if accessToken == "" || strings.TrimSpace(auth.RefreshToken) == "" {
		return cred, fmt.Errorf("TokenForce 刷新未返回完整令牌")
	}
	now := time.Now().Unix()
	expires := auth.Expires
	if len(expires) == 0 {
		expires = auth.ExpiresIn
	}
	return tokenForceCredential{
		AccessToken: accessToken, RefreshToken: auth.RefreshToken,
		ExpiresAt: tokenForceAccessTokenExpiry(expires, accessToken, now),
	}, nil
}

// upstreamLaneStartRetry spaces retries of the startup account count.
var upstreamLaneStartRetry = 15 * time.Second

// countUpstreamAccountsWithRetry counts configured accounts for the lane
// start check. The lanes start once per source epoch (days to weeks), so one
// failed local read used to leave every upstream lane stopped for the whole
// epoch. It retries until the read succeeds and returns false only when the
// epoch ends.
func (m *Monitor) countUpstreamAccountsWithRetry(ctx context.Context) (int64, bool) {
	for {
		var configured int64
		err := m.storeDB.WithContext(ctx).Model(&ChannelUpstreamAccount{}).Count(&configured).Error
		if err == nil {
			return configured, true
		}
		slog.Warn("读取上游账户配置失败，稍后重试启动上游同步", "err", err)
		if !waitSourceLifecycle(ctx, upstreamLaneStartRetry) {
			return 0, false
		}
	}
}

// upstreamSaveSubmitsCredential reports a save that carries new credential
// material. Only such a save, once verified, reopens isolated sync tasks.
// in.APIKey counts only for TokenForce: AICodeWith moves it into APIKeys
// during validation and the other providers reject it.
func upstreamSaveSubmitsCredential(in *channelUpstreamSaveInput) bool {
	return in.AccessToken != "" || in.SessionID != "" || len(in.APIKeys) > 0 || len(in.AddAPIKeys) > 0 ||
		len(in.AddAPIKeySlots) > 0 || len(in.RemoveAPIKeyIDs) > 0 || in.Password != "" || in.RefreshToken != "" ||
		in.AccessKeyID != "" || (in.Provider == upstreamProviderTokenForce && in.APIKey != "")
}

// newTokenForceCredential builds a submitted TokenForce credential. An API
// key is stored as is (no request; the first sync verifies it); a refresh
// token is exchanged for a console session.
func (m *Monitor) newTokenForceCredential(ctx context.Context, row ChannelUpstreamAccount, apiKey, refreshToken string) (tokenForceCredential, error) {
	if apiKey != "" {
		return tokenForceCredential{APIKey: apiKey}, nil
	}
	return importTokenForceSession(ctx, m.channelUpstreamHTTPClient(), row, refreshToken)
}

func importTokenForceSession(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, refreshToken string) (tokenForceCredential, error) {
	refreshToken = strings.TrimSpace(refreshToken)
	if refreshToken == "" {
		return tokenForceCredential{}, fmt.Errorf("TokenForce Refresh Token 为空")
	}
	return refreshTokenForce(ctx, client, row, tokenForceCredential{RefreshToken: refreshToken})
}

func tokenForceBalance(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tokenForceCredential) (upstreamBalanceResult, error) {
	if row.UserID <= 0 {
		return upstreamBalanceResult{}, fmt.Errorf("TokenForce 组织 ID 无效")
	}
	path := fmt.Sprintf("/api/orgs/%d/balance", row.UserID)
	if cred.usesOpenAPI() {
		path = "/api/open-apis/projects/balance"
	}
	body, err := doUpstreamJSON(ctx, client, http.MethodGet, upstreamEndpoint(row.BaseURL, path),
		map[string]string{"Authorization": "Bearer " + cred.bearer()}, nil)
	if err != nil {
		if cred.usesOpenAPI() {
			return upstreamBalanceResult{}, tokenForceOpenAPIAuthError(err)
		}
		return upstreamBalanceResult{}, err
	}
	var balance struct {
		CurrentBalance json.RawMessage `json:"currentBalance"`
	}
	if err := decodeTokenForceData(body, &balance); err != nil {
		var apiErr *tokenForceAPIError
		if errors.As(err, &apiErr) && apiErr.authenticationFailure() {
			return upstreamBalanceResult{}, &upstreamAuthError{err: err}
		}
		return upstreamBalanceResult{}, err
	}
	raw, err := rawJSONNumber(balance.CurrentBalance)
	if err != nil || math.IsNaN(raw) || math.IsInf(raw, 0) {
		return upstreamBalanceResult{}, fmt.Errorf("TokenForce 未返回有效 currentBalance")
	}
	return upstreamBalanceResult{BalanceUSD: raw, BalanceRaw: raw, BalanceUnit: tokenForceLedgerUnit}, nil
}

func syncTokenForceBalance(ctx context.Context, client *http.Client, row ChannelUpstreamAccount, cred tokenForceCredential) (upstreamBalanceResult, tokenForceCredential, error) {
	if cred.usesOpenAPI() {
		result, err := tokenForceBalance(ctx, client, row, cred)
		return result, cred, err
	}
	refreshed := false
	if cred.AccessToken == "" || cred.ExpiresAt <= time.Now().Add(2*time.Minute).Unix() {
		var err error
		cred, err = refreshTokenForce(ctx, client, row, cred)
		if err != nil {
			return upstreamBalanceResult{}, cred, err
		}
		refreshed = true
	}
	result, err := tokenForceBalance(ctx, client, row, cred)
	if err == nil {
		return result, cred, nil
	}
	var authErr *upstreamAuthError
	var statusErr *upstreamHTTPError
	if !refreshed && errors.As(err, &authErr) {
		updated, refreshErr := refreshTokenForce(ctx, client, row, cred)
		if refreshErr != nil {
			return upstreamBalanceResult{}, cred, refreshErr
		}
		cred = updated
		result, err = tokenForceBalance(ctx, client, row, cred)
		if err == nil {
			return result, cred, nil
		}
	}
	if errors.As(err, &authErr) {
		return upstreamBalanceResult{}, cred, err
	}
	if errors.As(err, &statusErr) && (statusErr.Status == http.StatusUnauthorized || statusErr.Status == http.StatusForbidden) {
		return upstreamBalanceResult{}, cred, &upstreamAuthError{err: err}
	}
	return upstreamBalanceResult{}, cred, err
}

func (m *Monitor) syncUpstreamCredential(ctx context.Context, row ChannelUpstreamAccount, credential any) (upstreamBalanceResult, any, error) {
	client := m.channelUpstreamHTTPClient()
	switch row.Provider {
	case upstreamProviderOpenOx:
		cred, ok := credential.(openOxCredential)
		if !ok {
			return upstreamBalanceResult{}, credential, fmt.Errorf("OpenOx 凭据格式无效")
		}
		result, _, err := readOpenOxProfile(ctx, client, row, cred)
		return result, cred, err
	case upstreamProviderNewAPI:
		cred, ok := credential.(newAPICredential)
		if !ok {
			return upstreamBalanceResult{}, credential, fmt.Errorf("NewAPI 凭据格式无效")
		}
		result, updated, err := syncNewAPIBalance(ctx, client, row, cred)
		return result, updated, err
	case upstreamProviderSub2API:
		cred, ok := credential.(sub2APICredential)
		if !ok {
			return upstreamBalanceResult{}, credential, fmt.Errorf("Sub2API 凭据格式无效")
		}
		result, updated, err := syncSub2APIBalance(ctx, client, row, cred)
		return result, updated, err
	case upstreamProviderAICodeWith:
		cred, ok := credential.(aiCodeWithCredential)
		if !ok {
			return upstreamBalanceResult{}, credential, fmt.Errorf("AICodeWith 凭据格式无效")
		}
		result, updated, err := syncAICodeWithBalance(ctx, client, row, cred)
		return result, updated, err
	case upstreamProviderTokenForce:
		cred, ok := credential.(tokenForceCredential)
		if !ok {
			return upstreamBalanceResult{}, credential, fmt.Errorf("TokenForce 凭据格式无效")
		}
		result, updated, err := syncTokenForceBalance(ctx, client, row, cred)
		return result, updated, err
	case upstreamProviderOrion:
		cred, ok := credential.(orionCredential)
		if !ok {
			return upstreamBalanceResult{}, credential, fmt.Errorf("Orion 凭据格式无效")
		}
		result, _, err := readOrionProfile(ctx, client, row, cred)
		return result, cred, err
	case upstreamProviderVolcengine:
		cred, ok := credential.(volcengineCredential)
		if !ok {
			return upstreamBalanceResult{}, credential, fmt.Errorf("火山引擎凭据格式无效")
		}
		result, _, err := readVolcengineBalance(ctx, client, cred)
		return result, cred, err
	case upstreamProviderTencent:
		cred, ok := credential.(tencentCredential)
		if !ok {
			return upstreamBalanceResult{}, credential, fmt.Errorf("腾讯云凭据格式无效")
		}
		result, _, err := readTencentBalance(ctx, client, cred)
		return result, cred, err
	default:
		return upstreamBalanceResult{}, credential, fmt.Errorf("不支持的中转站类型")
	}
}

func nextUpstreamSyncAt(s Settings, domain string, now int64, failures int) int64 {
	minutes := upstreamSyncMinutes(s)
	if failures > 0 {
		shift := failures
		if shift > 4 {
			shift = 4
		}
		minutes *= 1 << shift
		if minutes > 60 {
			minutes = 60
		}
	}
	base := int64(minutes * 60)
	hash := sha256.Sum256([]byte(domain + ":" + strconv.FormatInt(now/base, 10)))
	jitterMax := base / 10
	if jitterMax > 30 {
		jitterMax = 30
	}
	var jitter int64
	if jitterMax > 0 {
		// The configured interval is a safety floor. Jitter may spread due
		// accounts later, but must never make an upstream request due early.
		jitter = int64(hash[0]) % (jitterMax + 1)
	}
	return now + base + jitter
}

func upstreamBalanceFailureRetryAt(s Settings, domain string, now int64, failures int, err error) int64 {
	// 明确的上游限流优先服从 Retry-After；没有返回该头时沿用普通退避，
	// 避免在对方已经限流时主动加压。
	if retryAt := upstreamRetryAt(err); retryAt > now {
		return retryAt
	}
	if isUpstreamUsageLocalStoreBusy(err) {
		return now + int64(upstreamUsageRetryDelay(upstreamUsageLocalStoreRetryDelays[:], failures)/time.Second)
	}
	if isUpstreamUsageTransientFailure(err) {
		return now + int64(upstreamUsageRetryDelay(upstreamUsageTransientRetryDelays[:], failures)/time.Second)
	}
	return nextUpstreamSyncAt(s, domain, now, failures)
}

func applyUpstreamSyncResult(row *ChannelUpstreamAccount, result upstreamBalanceResult, err error, now int64, s Settings, secrets ...string) {
	if errors.Is(err, context.Canceled) {
		return
	}
	row.LastAttemptAt = now
	if next, paused := upstreamPauseRetryAt(err, now); paused {
		row.NextSyncAt = next
		return
	}
	if err == nil {
		row.BalanceUSD = result.BalanceUSD
		row.BalanceRaw = result.BalanceRaw
		row.BalanceUnit = result.BalanceUnit
		row.UnitAssumed = result.UnitAssumed
		row.BalanceKnown = true
		row.Status = upstreamStatusOK
		row.LastError = ""
		row.LastSuccessAt = now
		row.ConsecutiveFails = 0
		row.NextSyncAt = nextUpstreamSyncAt(s, row.Domain, now, 0)
		return
	}
	row.ConsecutiveFails++
	row.LastError = sanitizeUpstreamErrorWithSecrets(err, secrets...)
	var authErr *upstreamAuthError
	if errors.As(err, &authErr) {
		row.Status = upstreamStatusReconnect
		row.NextSyncAt = upstreamAccountIsolatedUntil
	} else {
		row.Status = upstreamStatusError
		row.NextSyncAt = upstreamBalanceFailureRetryAt(s, row.Domain, now, row.ConsecutiveFails, err)
	}
	boundUpstreamFailure(err, now, &row.ConsecutiveFails, &row.Status, &row.NextSyncAt)
}

func (m *Monitor) credentialForAccount(row ChannelUpstreamAccount) (any, error) {
	switch row.Provider {
	case upstreamProviderOpenOx:
		var cred openOxCredential
		return cred, m.openUpstreamCredential(row, &cred)
	case upstreamProviderNewAPI:
		var cred newAPICredential
		return cred, m.openUpstreamCredential(row, &cred)
	case upstreamProviderSub2API:
		var cred sub2APICredential
		return cred, m.openUpstreamCredential(row, &cred)
	case upstreamProviderAICodeWith:
		var cred aiCodeWithCredential
		return cred, m.openUpstreamCredential(row, &cred)
	case upstreamProviderTokenForce:
		var cred tokenForceCredential
		return cred, m.openUpstreamCredential(row, &cred)
	case upstreamProviderOrion:
		var cred orionCredential
		return cred, m.openUpstreamCredential(row, &cred)
	case upstreamProviderVolcengine:
		var cred volcengineCredential
		return cred, m.openUpstreamCredential(row, &cred)
	case upstreamProviderTencent:
		var cred tencentCredential
		return cred, m.openUpstreamCredential(row, &cred)
	default:
		return nil, fmt.Errorf("不支持的中转站类型")
	}
}

const upstreamCredentialLocalWriteTimeout = 20 * time.Second

func (m *Monitor) persistSyncedUpstreamAccount(ctx context.Context, row *ChannelUpstreamAccount, credential any) error {
	sealed, err := m.sealUpstreamCredential(row.Domain, row.Provider, credential)
	if err != nil {
		return err
	}
	row.Credential = sealed
	row.CredentialVersion = upstreamCredentialVersion
	// A rotated refresh token is single-use: losing this write leaves the
	// account unable to sync. Give it its own bounded deadline, longer than
	// the queued writer's busy timeout, whatever the caller has left.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), upstreamCredentialLocalWriteTimeout)
	defer cancel()
	return m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var previous ChannelUpstreamAccount
		loadErr := tx.First(&previous, "domain = ?", row.Domain).Error
		if loadErr != nil && !errors.Is(loadErr, gorm.ErrRecordNotFound) {
			return loadErr
		}
		if loadErr == nil {
			if err := reconcileUpstreamEconomicUnitTx(tx, previous, row); err != nil {
				return err
			}
		}
		return tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "domain"}},
			UpdateAll: true,
		}).Create(row).Error
	})
}

func validUpstreamEconomicUnit(unit float64) bool {
	return unit > 0 && !math.IsNaN(unit) && !math.IsInf(unit, 0)
}

// migrateLegacyUpstreamEconomicUnitEvidence upgrades rows created before the
// per-bucket unit column existed. quota/cost_usd is the exact conversion used
// when those rows were originally published, so deriving the unit from that
// immutable pair preserves the historical amount without consulting today's
// account configuration. Ambiguous rows remain unit=0 and fail closed.
func migrateLegacyUpstreamEconomicUnitEvidence(db *gorm.DB) error {
	return db.Exec(`UPDATE channel_upstream_usage_hours
		SET unit_per_usd = quota / cost_usd
		WHERE COALESCE(unit_per_usd, 0) = 0
		  AND quota > 0 AND cost_usd > 0
		  AND quota / cost_usd > 0
		  AND quota / cost_usd <= 1000000000000000000`).Error
}

// This row preserves a conversion boundary, not a collected usage bucket.
const upstreamUsageSourceUnitBoundary = "newapi_unit_boundary"

// reconcileUpstreamEconomicUnitTx preserves the conversion evidence already
// attached to historical rows. A newly observed account unit is forward
// effective: it must not rewrite amounts that were derived under an older
// contract. Legacy rows without provable evidence remain unknown/fail-closed;
// explicit historical corrections require a separate, audited repair flow.
func reconcileUpstreamEconomicUnitTx(tx *gorm.DB, previous ChannelUpstreamAccount, next *ChannelUpstreamAccount) error {
	if next == nil || previous.Provider != next.Provider || newAPIUpstreamAccountEpoch(previous) != newAPIUpstreamAccountEpoch(*next) {
		return nil
	}
	if next.Provider != upstreamProviderNewAPI {
		return nil
	}
	if !validUpstreamEconomicUnit(previous.BalanceUnit) || !validUpstreamEconomicUnit(next.BalanceUnit) ||
		math.Abs(previous.BalanceUnit-next.BalanceUnit) <= 1e-12 {
		return nil
	}
	// Freeze the currently open accounting hour on the old unit even when no
	// usage sample has been published yet. Subsequent tail refreshes can replace
	// its counters, while persistUpstreamUsageWindowTx keeps this unit evidence.
	// The newly configured unit consequently becomes effective at the next hour.
	effectiveAt := next.UpdatedAt
	if effectiveAt <= 0 {
		effectiveAt = time.Now().Unix()
	}
	openHour := effectiveAt - effectiveAt%3600
	previousEffectiveUnit := previous.BalanceUnit
	// Multiple edits inside the same still-open hour must keep the unit that was
	// actually effective before that hour. The intermediate configured value has
	// not become an accounting fact yet.
	if previous.BalanceUnitEffectiveAt > effectiveAt && validUpstreamEconomicUnit(previous.BalanceUnitPrevious) {
		previousEffectiveUnit = previous.BalanceUnitPrevious
	}
	marker := ChannelUpstreamUsageHour{
		Domain: next.Domain, HourTs: openHour, BucketSeconds: 3600,
		Provider: next.Provider, UnitPerUSD: previousEffectiveUnit, FetchedAt: effectiveAt,
		SourceKind: upstreamUsageSourceUnitBoundary, Provisional: true,
	}
	if err := tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "domain"}, {Name: "hour_ts"}},
		DoNothing: true,
	}).Create(&marker).Error; err != nil {
		return fmt.Errorf("固化当前小时上游换算边界失败: %w", err)
	}
	next.BalanceUnitPrevious = previousEffectiveUnit
	next.BalanceUnitEffectiveAt = openHour + 3600
	return nil
}

// upstreamProviderUsesCNYLedger marks providers whose balance and bills are
// CNY face values with unit 1 (no panel quota conversion).
func upstreamProviderUsesCNYLedger(provider string) bool {
	return provider == upstreamProviderTokenForce || provider == upstreamProviderVolcengine || provider == upstreamProviderTencent
}

func upstreamEconomicUnitAt(row ChannelUpstreamAccount, ts int64) (float64, bool) {
	if upstreamProviderUsesCNYLedger(row.Provider) {
		return tokenForceLedgerUnit, true
	}
	if !validUpstreamEconomicUnit(row.BalanceUnit) {
		return 0, false
	}
	if row.BalanceUnitEffectiveAt <= 0 || ts >= row.BalanceUnitEffectiveAt {
		return row.BalanceUnit, true
	}
	if ts >= row.BalanceUnitEffectiveAt-3600 && validUpstreamEconomicUnit(row.BalanceUnitPrevious) {
		return row.BalanceUnitPrevious, true
	}
	return 0, false
}

// persistUpstreamAccountIdentityChange makes the account identity and its local
// usage namespace one SQLite commit. A provider/base URL/account change first
// archives the previous identity's finalized rows, then resets the live
// namespace. The new identity must never become visible while rows attributed
// to the previous identity remain or before their archive is durable.
// The caller prepares (or preserves) the sealed credential before entering the
// transaction; no network access or secret handling occurs while SQLite is held.
func (m *Monitor) persistUpstreamAccountIdentityChange(ctx context.Context, row *ChannelUpstreamAccount, clearUsage, recoverErrorLogAuth bool) error {
	if row.UpdatedAt <= 0 {
		row.UpdatedAt = time.Now().Unix()
	}
	return m.retryUpstreamAccountWrite(ctx, row, func(tx *gorm.DB) error {
		var previous ChannelUpstreamAccount
		loadErr := tx.First(&previous, "domain = ?", row.Domain).Error
		if loadErr != nil && !errors.Is(loadErr, gorm.ErrRecordNotFound) {
			return loadErr
		}
		if clearUsage {
			if err := archiveUpstreamIdentityDataTx(tx, *row, row.UpdatedAt); err != nil {
				return err
			}
		} else if loadErr == nil {
			if err := reconcileUpstreamEconomicUnitTx(tx, previous, row); err != nil {
				return err
			}
		}
		if err := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "domain"}},
			UpdateAll: true,
		}).Create(row).Error; err != nil {
			return err
		}
		if clearUsage {
			if err := tx.Where("domain = ?", row.Domain).Delete(&ChannelUpstreamUsageHour{}).Error; err != nil {
				return err
			}
			if err := tx.Where("domain = ?", row.Domain).Delete(&NewAPIUsageBackfillCheckpoint{}).Error; err != nil {
				return err
			}
			if err := tx.Where("domain = ?", row.Domain).Delete(&NewAPIUsageTailCheckpoint{}).Error; err != nil {
				return err
			}
			if err := tx.Where("domain = ?", row.Domain).Delete(&NewAPIUsageBackfillSegment{}).Error; err != nil {
				return err
			}
			if err := clearUsageResumeTx(tx, row.Domain); err != nil {
				return err
			}
			if err := carryUpstreamUsageAfterIdentityChangeTx(tx, *row); err != nil {
				return err
			}
		}
		if err := reconcileUpstreamErrorLogAccountChange(tx, row.Domain, clearUsage, recoverErrorLogAuth, row.UpdatedAt); err != nil {
			return err
		}
		if recoverErrorLogAuth && !clearUsage {
			return reactivateUpstreamAuxiliaryTasks(tx, *row)
		}
		return nil
	})
}

func (m *Monitor) persistAICodeWithAccountChange(ctx context.Context, row *ChannelUpstreamAccount, cred aiCodeWithCredential, clearUsage, recoverErrorLogAuth bool) error {
	normalized, err := normalizeAICodeWithCredential(cred)
	if err != nil {
		return err
	}
	setVersion, err := aiCodeWithCredentialSetVersion(normalized)
	if err != nil {
		return err
	}
	now := time.Now().Unix()
	if row.UpdatedAt <= 0 {
		row.UpdatedAt = now
	}
	return m.retryUpstreamAccountWrite(ctx, row, func(tx *gorm.DB) error {
		if clearUsage {
			if err := archiveUpstreamIdentityDataTx(tx, *row, row.UpdatedAt); err != nil {
				return err
			}
		}
		if err := tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "domain"}}, UpdateAll: true}).Create(row).Error; err != nil {
			return err
		}
		var oldStates []AICodeWithKeySyncState
		if err := tx.Where("domain = ?", row.Domain).Find(&oldStates).Error; err != nil {
			return err
		}
		oldByID := make(map[string]AICodeWithKeySyncState, len(oldStates))
		oldVersion := ""
		for _, state := range oldStates {
			oldByID[state.SlotID] = state
			if oldVersion == "" {
				oldVersion = state.CredentialSetVersion
			}
		}
		versionChanged := oldVersion != "" && oldVersion != setVersion
		activeIDs := make([]string, 0, len(normalized.Slots))
		for i, slot := range normalized.Slots {
			activeIDs = append(activeIDs, slot.SlotID)
			state, exists := oldByID[slot.SlotID]
			if !exists || versionChanged || clearUsage {
				state = AICodeWithKeySyncState{Domain: row.Domain, SlotID: slot.SlotID, Status: upstreamStatusPending}
			}
			state.CredentialSetVersion, state.Ordinal, state.UpdatedAt = setVersion, i+1, now
			if err := tx.Clauses(clause.OnConflict{
				Columns: []clause.Column{{Name: "domain"}, {Name: "slot_id"}}, UpdateAll: true,
			}).Create(&state).Error; err != nil {
				return err
			}
		}
		deleteQuery := tx.Where("domain = ?", row.Domain)
		if len(activeIDs) > 0 {
			deleteQuery = deleteQuery.Where("slot_id NOT IN ?", activeIDs)
		}
		if err := deleteQuery.Delete(&AICodeWithKeySyncState{}).Error; err != nil {
			return err
		}
		if versionChanged || clearUsage || len(oldStates) == 0 {
			if err := clearAICodeWithRecordCheckpoint(tx, row.Domain, "", ""); err != nil {
				return err
			}
			if versionChanged || clearUsage {
				row.RecordsStartedAt = 0
				if err := tx.Model(row).Update("records_started_at", 0).Error; err != nil {
					return err
				}
			}
			if err := tx.Where("domain = ?", row.Domain).Delete(&AICodeWithUsageStage{}).Error; err != nil {
				return err
			}
			if err := tx.Where("domain = ?", row.Domain).Delete(&AICodeWithUsageRound{}).Error; err != nil {
				return err
			}
		}
		if clearUsage {
			if err := tx.Where("domain = ?", row.Domain).Delete(&ChannelUpstreamUsageHour{}).Error; err != nil {
				return err
			}
			if err := tx.Where("domain = ?", row.Domain).Delete(&NewAPIUsageBackfillCheckpoint{}).Error; err != nil {
				return err
			}
			if err := tx.Where("domain = ?", row.Domain).Delete(&NewAPIUsageTailCheckpoint{}).Error; err != nil {
				return err
			}
			if err := tx.Where("domain = ?", row.Domain).Delete(&NewAPIUsageBackfillSegment{}).Error; err != nil {
				return err
			}
			if err := clearUsageResumeTx(tx, row.Domain); err != nil {
				return err
			}
		}
		return reconcileUpstreamErrorLogAccountChange(tx, row.Domain, clearUsage, recoverErrorLogAuth, row.UpdatedAt)
	})
}

// reconcileUpstreamErrorLogAccountChange keeps the independently scheduled
// error-evidence lane consistent with an administrator's account change.
//
// A provider/base URL/account identity change invalidates both the cursor and
// live evidence rows after those rows have been archived: retaining either in
// the live namespace would mix two upstream accounts under one domain. A
// replacement credential for the same NewAPI identity is different:
// it is the explicit recovery action after a 401/403, so preserve the cursor
// and evidence but reopen the isolated scheduler gate. This runs in the same
// SQLite transaction as the account update; the UI can never observe a new
// credential with an old permanent isolation state.
func reconcileUpstreamErrorLogAccountChange(tx *gorm.DB, domain string, clearIdentity, recoverAuth bool, now int64) error {
	if clearIdentity {
		if err := tx.Where("domain = ?", domain).Delete(&ChannelUpstreamErrorLog{}).Error; err != nil {
			return err
		}
		return tx.Where("domain = ?", domain).Delete(&UpstreamErrorLogSyncState{}).Error
	}
	if !recoverAuth {
		return nil
	}
	return tx.Model(&UpstreamErrorLogSyncState{}).
		Where("domain = ? AND (status = ? OR next_sync_at = ?)", domain, upstreamStatusReconnect, upstreamAccountIsolatedUntil).
		Updates(map[string]any{
			"status": upstreamStatusPending, "next_sync_at": int64(0),
			"consecutive_fails": 0, "last_error": "", "updated_at": now,
		}).Error
}

func (m *Monitor) sealUpstreamAccountCredential(row *ChannelUpstreamAccount, credential any) error {
	sealed, err := m.sealUpstreamCredential(row.Domain, row.Provider, credential)
	if err != nil {
		return err
	}
	row.Credential = sealed
	row.CredentialVersion = upstreamCredentialVersion
	return nil
}

func (m *Monitor) persistUpstreamAccount(ctx context.Context, row *ChannelUpstreamAccount) error {
	return m.storeDB.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "domain"}},
		UpdateAll: true,
	}).Create(row).Error
}

func (m *Monitor) syncStoredUpstreamAccount(ctx context.Context, domain string) (ChannelUpstreamAccount, error) {
	return m.syncStoredUpstreamAccountWithPriority(ctx, domain, false)
}

func (m *Monitor) syncStoredUpstreamAccountBackground(ctx context.Context, domain string) (ChannelUpstreamAccount, error) {
	return m.syncStoredUpstreamAccountWithPriority(ctx, domain, true)
}

func (m *Monitor) syncStoredUpstreamAccountWithPriority(ctx context.Context, domain string, background bool) (ChannelUpstreamAccount, error) {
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
	if !row.Enabled {
		return row, fmt.Errorf("该上游账户已停用自动同步")
	}
	observed := row
	credential, err := m.credentialForAccount(row)
	now := time.Now().Unix()
	if err != nil {
		err = &upstreamAuthError{err: err}
		applyUpstreamSyncResult(&row, upstreamBalanceResult{}, err, now, m.cfg)
		// 解密失败时保留原密文，避免临时密钥配置错误把可恢复凭据覆盖成空值。
		if persistErr := m.persistUpstreamBalanceResult(ctx, observed, &row); persistErr != nil {
			return row, persistErr
		}
		return row, &upstreamStoredSyncError{message: row.LastError}
	}
	if (row.Status == upstreamStatusError || row.Status == upstreamStatusReconnect) && row.NextSyncAt > now {
		return row, &upstreamStoredSyncError{message: "余额同步处于冷却或暂停状态，请等待或使用检测并恢复"}
	}
	originalSecrets := upstreamCredentialSecrets(credential)
	var result upstreamBalanceResult
	if probeErr := upstreamProbeBeforeRetry(ctx, m, row, "balance", row.Status, row.ConsecutiveFails); probeErr != nil {
		err = probeErr
	} else if cred, ok := credential.(aiCodeWithCredential); ok && row.Provider == upstreamProviderAICodeWith {
		// 保存配置时已逐把验证；周期余额是账户级快照，只需一把 Key。
		result, credential, err = syncAICodeWithBalanceSnapshot(ctx, m.channelUpstreamHTTPClient(), row, cred)
	} else {
		result, credential, err = m.syncUpstreamCredential(ctx, row, credential)
	}
	allSecrets := append([]string{}, originalSecrets...)
	allSecrets = append(allSecrets, upstreamCredentialSecrets(credential)...)
	applyUpstreamSyncResult(&row, result, err, now, m.cfg, allSecrets...)
	if sealErr := m.sealUpstreamAccountCredential(&row, credential); sealErr != nil {
		return row, sealErr
	}
	commitCtx, commitCancel := upstreamUsageLocalCommitContext(ctx)
	defer commitCancel()
	if persistErr := m.persistUpstreamBalanceResult(commitCtx, observed, &row); persistErr != nil {
		return row, persistErr
	}
	if err != nil {
		return row, storedSyncError(row.LastError, upstreamRetryAt(err), err)
	}
	return row, nil
}

func validateChannelUpstreamInput(in *channelUpstreamSaveInput) error {
	in.Domain = strings.ToLower(strings.TrimSpace(in.Domain))
	in.Provider = strings.ToLower(strings.TrimSpace(in.Provider))
	in.Email = strings.TrimSpace(in.Email)
	in.AccessToken = strings.TrimSpace(in.AccessToken)
	var err error
	in.SessionID, err = normalizeNewAPISessionID(in.SessionID)
	if err != nil {
		return err
	}
	in.APIKey = strings.TrimSpace(in.APIKey)
	in.RefreshToken = strings.TrimSpace(in.RefreshToken)
	in.AccessKeyID = strings.TrimSpace(in.AccessKeyID)
	in.SecretAccessKey = strings.TrimSpace(in.SecretAccessKey)
	if in.Provider != upstreamProviderVolcengine && in.Provider != upstreamProviderTencent && (in.AccessKeyID != "" || in.SecretAccessKey != "") {
		return fmt.Errorf("AccessKey ID / Secret Access Key 只适用于火山引擎和腾讯云")
	}
	if in.Provider != upstreamProviderNewAPI && in.SessionID != "" {
		return fmt.Errorf("NewAPI 会话 SID 不适用于当前中转站类型")
	}
	if in.Domain == "" || len(in.Domain) > 253 || normalizeChannelBaseDomain(in.Domain) != in.Domain {
		return fmt.Errorf("主域名无效")
	}
	baseURL, err := normalizeUpstreamBaseURL(in.BaseURL)
	if err != nil {
		return err
	}
	in.BaseURL = baseURL
	parsedURL, _ := url.Parse(baseURL)
	if normalizeChannelBaseDomain(parsedURL.Hostname()) != in.Domain && !in.CrossDomainBaseURL {
		return fmt.Errorf("站点地址不属于渠道主域名 %s；如已核实是同一供应商的控制台，请勾选「站点地址与渠道域名不同」后保存", in.Domain)
	}
	switch in.Provider {
	case upstreamProviderOpenOx:
		return validateOpenOxInput(in)
	case upstreamProviderOrion:
		return validateOrionInput(in)
	case upstreamProviderVolcengine:
		return validateVolcengineInput(in)
	case upstreamProviderTencent:
		return validateTencentInput(in)
	case upstreamProviderNewAPI:
		if in.UserID <= 0 {
			return fmt.Errorf("NewAPI 用户 ID 必须大于 0")
		}
	case upstreamProviderSub2API:
		address, err := mail.ParseAddress(in.Email)
		if err != nil || !strings.EqualFold(address.Address, in.Email) || len(in.Email) > 320 {
			return fmt.Errorf("Sub2API 登录邮箱无效")
		}
		if in.Password != "" && in.RefreshToken != "" {
			return fmt.Errorf("Sub2API 登录密码和 Refresh Token 只能填写一种")
		}
		if len(in.RefreshToken) > 16<<10 {
			return fmt.Errorf("Sub2API Refresh Token 过长")
		}
	case upstreamProviderAICodeWith:
		keys, err := normalizeAICodeWithAPIKeys(in.APIKey, in.APIKeys)
		if err != nil {
			return err
		}
		additions, err := normalizeAICodeWithAPIKeys("", in.AddAPIKeys)
		if err != nil {
			return err
		}
		structuredAdditions, err := normalizeAICodeWithKeyAdditions(in.AddAPIKeySlots)
		if err != nil {
			return err
		}
		renames, err := normalizeAICodeWithKeyRenames(in.RenameAPIKeySlots)
		if err != nil {
			return err
		}
		seenRemoval := make(map[string]bool, len(in.RemoveAPIKeyIDs))
		removals := make([]string, 0, len(in.RemoveAPIKeyIDs))
		for _, id := range in.RemoveAPIKeyIDs {
			id = strings.TrimSpace(id)
			if id == "" || len(id) > 96 || !strings.HasPrefix(id, "acw_") {
				return fmt.Errorf("待删除的 AICodeWith Key 标识无效")
			}
			if !seenRemoval[id] {
				seenRemoval[id] = true
				removals = append(removals, id)
			}
		}
		in.APIKey = ""
		in.APIKeys = keys
		in.AddAPIKeys = additions
		in.AddAPIKeySlots = structuredAdditions
		in.RenameAPIKeySlots = renames
		in.RemoveAPIKeyIDs = removals
	case upstreamProviderTokenForce:
		if in.UserID <= 0 {
			return fmt.Errorf("TokenForce 组织 ID 必须大于 0")
		}
		if in.RefreshToken == "" && in.AccessToken != "" {
			return fmt.Errorf("TokenForce 只接受可轮换的 Refresh Token，不接受短期 Access Token")
		}
		if in.APIKey != "" && in.RefreshToken != "" {
			return fmt.Errorf("TokenForce 请只填写 API Key 或 Refresh Token 其中一项")
		}
		if len(in.APIKey) > 4096 {
			return fmt.Errorf("TokenForce API Key 过长")
		}
		if len(in.RefreshToken) > 16<<10 {
			return fmt.Errorf("TokenForce Refresh Token 过长")
		}
		// Accept old clients' field for compatibility, but it is no longer an
		// independent FX setting. Cost correction belongs to paid/credit terms.
		in.UnitPerUSD = tokenForceLedgerUnit
	default:
		return fmt.Errorf("当前只支持 NewAPI、Sub2API、AICodeWith、TokenForce MaaS 和 OpenOx")
	}
	return nil
}

func normalizeNewAPISessionID(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil
	}
	if strings.HasPrefix(raw, "{") {
		var session struct {
			SID       string `json:"sid"`
			SessionID string `json:"session_id"`
		}
		if err := json.Unmarshal([]byte(raw), &session); err != nil {
			return "", fmt.Errorf("NewAPI 会话 JSON 无效")
		}
		raw = strings.TrimSpace(session.SID)
		if raw == "" {
			raw = strings.TrimSpace(session.SessionID)
		}
	}
	if raw == "" || len(raw) > 2048 || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return "", fmt.Errorf("NewAPI 会话 SID 无效")
	}
	return raw, nil
}

func (m *Monitor) channelDomainExists(ctx context.Context, domain string) (bool, error) {
	var count int64
	err := m.storeDB.WithContext(ctx).Model(&ChannelSnap{}).Where("base_domain = ?", domain).Count(&count).Error
	return count > 0, err
}

func (m *Monitor) getChannelUpstreamHandler(c *gin.Context) {
	// 后台 worker 会持续推进同步水位；配置页必须每次读取
	// SQLite 当前状态，不能被浏览器的旧 GET 响应固定为“等待同步”。
	c.Header("Cache-Control", "no-store")
	domain := strings.ToLower(strings.TrimSpace(c.Query("domain")))
	if domain == "" || len(domain) > 253 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "主域名无效"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	var row ChannelUpstreamAccount
	err := m.storeDB.WithContext(ctx).First(&row, "domain = ?", domain).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		c.JSON(http.StatusOK, channelUpstreamConfigView{Domain: domain, Enabled: true})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "读取上游账户配置失败"})
		return
	}
	view := channelUpstreamConfigView{
		Domain: domain, Provider: row.Provider, BaseURL: row.BaseURL, Enabled: row.Enabled,
		UsageSyncEnabled: row.UsageSyncEnabled, UserID: row.UserID, Account: m.channelUpstreamAccountView(row),
	}
	if upstreamProviderUsesCNYLedger(row.Provider) {
		view.UnitPerUSD = tokenForceLedgerUnit
	}
	if parsed, err := url.Parse(row.BaseURL); err == nil && parsed.Hostname() != "" {
		view.CrossDomainBaseURL = normalizeChannelBaseDomain(parsed.Hostname()) != domain
	}
	view.Account.APIKeySlots = m.aicodeWithSlotViews(ctx, row)
	if row.Provider == upstreamProviderSub2API {
		view.Email = row.Account
	}
	c.JSON(http.StatusOK, view)
}

func (m *Monitor) saveChannelUpstreamHandler(c *gin.Context) {
	if !m.upstreamCredentialPersistent {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "生产环境必须固定配置 MONITOR_SESSION_SECRET 或 MONITOR_UPSTREAM_CREDENTIAL_SECRET 后才能保存上游凭据"})
		return
	}
	if c.Request.ContentLength > maxChannelUpstreamBody {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "配置内容过大"})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxChannelUpstreamBody)
	var in channelUpstreamSaveInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "配置格式无效"})
		return
	}
	if err := validateChannelUpstreamInput(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	requestSecrets := []string{in.AccessToken, in.SessionID, in.APIKey, in.Password, in.RefreshToken, in.AccessKeyID, in.SecretAccessKey}
	requestSecrets = append(requestSecrets, in.APIKeys...)
	requestSecrets = append(requestSecrets, in.AddAPIKeys...)
	for _, addition := range in.AddAPIKeySlots {
		requestSecrets = append(requestSecrets, addition.APIKey)
	}
	validationKeyBudget := len(in.APIKeys) + len(in.AddAPIKeys) + len(in.AddAPIKeySlots)
	if in.Provider == upstreamProviderAICodeWith {
		// 一把旧 Key 基准 + 每次最多四把变更 Key。
		validationKeyBudget = maxAICodeWithKeyChangesPerSave + 1
	}
	exists, err := m.channelDomainExists(c.Request.Context(), in.Domain)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "核对主域名失败"})
		return
	}
	if !exists {
		c.JSON(http.StatusBadRequest, gin.H{"error": "该主域名不属于当前渠道快照"})
		return
	}

	releaseAccount, err := m.acquireUpstreamAccountAdmin(c.Request.Context(), in.Domain)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "该上游账户正在执行其他操作，请稍后重试"})
		return
	}
	defer releaseAccount()
	// Waiting for an unrelated account no longer consumes this operation's
	// validation deadline. The timeout starts only after this domain is ours.
	ctx, cancel := context.WithTimeout(c.Request.Context(), upstreamSaveTimeout(m.cfg, in.Provider, validationKeyBudget))
	defer cancel()
	var existing ChannelUpstreamAccount
	existingErr := m.storeDB.WithContext(ctx).First(&existing, "domain = ?", in.Domain).Error
	if existingErr != nil && !errors.Is(existingErr, gorm.ErrRecordNotFound) {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "读取现有配置失败"})
		return
	}
	enabled := true
	if in.Enabled != nil {
		enabled = *in.Enabled
	}
	now := time.Now().Unix()
	row := ChannelUpstreamAccount{
		Domain: in.Domain, Provider: in.Provider, BaseURL: in.BaseURL, Enabled: enabled,
		Status: upstreamStatusPending, CreatedAt: now, UpdatedAt: now, UpdatedBy: c.GetString("uname"),
	}
	if existingErr == nil {
		// CreatedAt 属于主域名配置本身；余额和最近成功时间属于具体账户身份，
		// 必须等 provider/base URL/账号全部确认相同后才能继承。
		row.CreatedAt = existing.CreatedAt
	}
	if in.UsageSyncEnabled != nil {
		row.UsageSyncEnabled = *in.UsageSyncEnabled
	} else if existingErr == nil {
		row.UsageSyncEnabled = existing.UsageSyncEnabled
	}
	var credential any
	var existingAICodeWithCredential *aiCodeWithCredential
	preserveSealedCredential := false
	credentialUpdated := upstreamSaveSubmitsCredential(&in)
	credentialMetadataChanged := len(in.RenameAPIKeySlots) > 0
	sameIdentity := existingErr == nil && existing.Provider == in.Provider && existing.BaseURL == in.BaseURL
	credentialSetChanged := false
	switch in.Provider {
	case upstreamProviderOpenOx:
		if in.AccessToken != "" {
			cred := openOxCredential{AccessToken: in.AccessToken}
			// Validate identity before retaining any old cursor or balance. The
			// supplied user_id is intentionally ignored; /profile is authoritative.
			var userID int64
			_, userID, err = readOpenOxProfile(ctx, m.channelUpstreamHTTPClient(), row, cred)
			row.UserID = userID
			credential = cred
			sameIdentity = sameIdentity && userID == existing.UserID
		} else if sameIdentity {
			row.UserID = existing.UserID
			if !row.Enabled {
				row.Credential, row.CredentialVersion = existing.Credential, existing.CredentialVersion
				preserveSealedCredential = true
			} else {
				credential, err = m.credentialForAccount(existing)
			}
		} else {
			err = fmt.Errorf("首次连接或变更 OpenOx 站点时必须填写后台 auth_token")
		}
		row.Account = strconv.FormatInt(row.UserID, 10)
	case upstreamProviderOrion:
		if in.AccessToken != "" {
			cred := orionCredential{AccessToken: in.AccessToken}
			// /api/v1/console/me is authoritative for the account identity.
			var userID int64
			_, userID, err = readOrionProfile(ctx, m.channelUpstreamHTTPClient(), row, cred)
			row.UserID = userID
			credential = cred
			sameIdentity = sameIdentity && userID == existing.UserID
		} else if sameIdentity {
			row.UserID = existing.UserID
			if !row.Enabled {
				row.Credential, row.CredentialVersion = existing.Credential, existing.CredentialVersion
				preserveSealedCredential = true
			} else {
				credential, err = m.credentialForAccount(existing)
			}
		} else {
			err = fmt.Errorf("首次连接或变更 Orion 站点时必须填写管理密钥")
		}
		row.Account = strconv.FormatInt(row.UserID, 10)
	case upstreamProviderVolcengine, upstreamProviderTencent:
		if in.AccessKeyID != "" {
			var accountID int64
			credential, accountID, err = connectCloudBill(ctx, m.channelUpstreamHTTPClient(), in)
			row.UserID = accountID
			sameIdentity = sameIdentity && accountID == existing.UserID
		} else if sameIdentity {
			row.UserID = existing.UserID
			if !row.Enabled {
				row.Credential, row.CredentialVersion = existing.Credential, existing.CredentialVersion
				preserveSealedCredential = true
			} else {
				credential, err = m.credentialForAccount(existing)
			}
		} else {
			err = fmt.Errorf("首次连接%s时必须填写账单只读子用户的密钥对", upstreamProviderName(in.Provider))
		}
		row.Account = cloudBillAccountPrefix(in.Provider) + strconv.FormatInt(row.UserID, 10)
	case upstreamProviderNewAPI:
		row.UserID = in.UserID
		row.Account = strconv.FormatInt(in.UserID, 10)
		sameIdentity = sameIdentity && existing.UserID == in.UserID
		if in.AccessToken != "" || in.SessionID != "" {
			current := newAPICredential{}
			if sameIdentity {
				if loaded, loadErr := m.credentialForAccount(existing); loadErr == nil {
					current, _ = loaded.(newAPICredential)
				}
			}
			if in.AccessToken != "" {
				current.AccessToken, current.ExpiresAt = in.AccessToken, 0
			}
			if in.SessionID != "" {
				current.SessionID = in.SessionID
			}
			if in.ClearSessionID && in.SessionID == "" {
				current.SessionID = ""
			}
			credential = current
		} else if in.ClearSessionID && sameIdentity {
			loaded, loadErr := m.credentialForAccount(existing)
			current, _ := loaded.(newAPICredential)
			if loadErr != nil || strings.TrimSpace(current.AccessToken) == "" {
				err = fmt.Errorf("清除会话 SID 需要同时填写用户访问令牌")
			} else {
				current.SessionID = ""
				credential = current
			}
		} else if sameIdentity && !row.Enabled {
			row.Credential, row.CredentialVersion = existing.Credential, existing.CredentialVersion
			preserveSealedCredential = true
		} else if sameIdentity {
			credential, err = m.credentialForAccount(existing)
		} else {
			err = fmt.Errorf("首次连接或变更 NewAPI 账户时必须填写用户访问令牌")
		}
	case upstreamProviderSub2API:
		row.Account = strings.ToLower(in.Email)
		sameIdentity = sameIdentity && strings.EqualFold(existing.Account, row.Account)
		if in.RefreshToken != "" {
			client := m.channelUpstreamHTTPClient()
			credential, err = importSub2APISession(ctx, client, row, in.RefreshToken)
		} else if in.Password != "" {
			client := m.channelUpstreamHTTPClient()
			credential, err = loginSub2API(ctx, client, row, in.Password)
		} else if sameIdentity && !row.Enabled {
			row.Credential, row.CredentialVersion = existing.Credential, existing.CredentialVersion
			preserveSealedCredential = true
		} else if sameIdentity {
			credential, err = m.credentialForAccount(existing)
		} else {
			err = fmt.Errorf("首次连接或变更 Sub2API 账户时必须填写登录密码或 Refresh Token")
		}
	case upstreamProviderAICodeWith:
		additions := make([]aicodeWithKeyAdditionInput, 0, len(in.APIKeys)+len(in.AddAPIKeys)+len(in.AddAPIKeySlots))
		for _, secret := range in.APIKeys {
			additions = append(additions, aicodeWithKeyAdditionInput{APIKey: secret})
		}
		for _, secret := range in.AddAPIKeys {
			additions = append(additions, aicodeWithKeyAdditionInput{APIKey: secret})
		}
		additions = append(additions, in.AddAPIKeySlots...)
		if sameIdentity && existing.Account != "" {
			var currentAny any
			currentAny, err = m.credentialForAccount(existing)
			if err == nil {
				current, ok := currentAny.(aiCodeWithCredential)
				if !ok {
					err = fmt.Errorf("AICodeWith 凭据格式无效")
				} else {
					existingCopy := current
					existingAICodeWithCredential = &existingCopy
				}
				if err == nil && (len(additions) > 0 || len(in.RenameAPIKeySlots) > 0 || len(in.RemoveAPIKeyIDs) > 0) {
					var changed aiCodeWithCredential
					changed, err = applyAICodeWithSlotChanges(current, additions, in.RenameAPIKeySlots, in.RemoveAPIKeyIDs)
					credential = changed
					credentialSetChanged = err == nil && (len(additions) > 0 || len(in.RemoveAPIKeyIDs) > 0)
				} else if err == nil {
					credential, err = normalizeAICodeWithCredential(current)
				}
			}
		} else if len(additions) > 0 && len(in.RemoveAPIKeyIDs) == 0 {
			credential, err = applyAICodeWithSlotChanges(aiCodeWithCredential{}, additions, nil, nil)
			credentialSetChanged = err == nil
			sameIdentity = false
		} else {
			sameIdentity = false
			err = fmt.Errorf("首次连接或变更 AICodeWith 账户时必须填写 API Key")
		}
		if err == nil {
			var identity string
			identity, err = aiCodeWithCredentialIdentity(credential.(aiCodeWithCredential))
			row.Account = identity
			if credentialSetChanged {
				row.UsageStatus = upstreamStatusPending
				row.UsageLastError = ""
				row.UsageNextSyncAt = 0
				row.UsageBackfillCursor = 0
				row.UsageBackfillDone = false
				row.UsageBackfillNextSyncAt = 0
			}
		}
	case upstreamProviderTokenForce:
		row.UserID = in.UserID
		row.Account = "org:" + strconv.FormatInt(in.UserID, 10)
		row.BalanceUnit = in.UnitPerUSD
		sameIdentity = sameIdentity && existing.UserID == in.UserID
		if in.APIKey != "" || in.RefreshToken != "" {
			credential, err = m.newTokenForceCredential(ctx, row, in.APIKey, in.RefreshToken)
		} else if sameIdentity && !row.Enabled {
			row.Credential, row.CredentialVersion = existing.Credential, existing.CredentialVersion
			preserveSealedCredential = true
		} else if sameIdentity {
			credential, err = m.credentialForAccount(existing)
		} else {
			err = fmt.Errorf("首次连接或变更 TokenForce 组织时必须填写 API Key 或 Refresh Token")
		}
	}
	if sameIdentity {
		row.BalanceUSD, row.BalanceKnown, row.BalanceRaw = existing.BalanceUSD, existing.BalanceKnown, existing.BalanceRaw
		row.BalanceUnit, row.UnitAssumed = existing.BalanceUnit, existing.UnitAssumed
		row.BalanceUnitPrevious, row.BalanceUnitEffectiveAt = existing.BalanceUnitPrevious, existing.BalanceUnitEffectiveAt
		row.LastSuccessAt = existing.LastSuccessAt
		row.UsageStatus, row.UsageLastError = existing.UsageStatus, existing.UsageLastError
		row.UsageLastAttemptAt, row.UsageLastSuccessAt = existing.UsageLastAttemptAt, existing.UsageLastSuccessAt
		row.UsageNextSyncAt, row.UsageBackfillCursor, row.UsageBackfillDone, row.UsageDataUntil = existing.UsageNextSyncAt, existing.UsageBackfillCursor, existing.UsageBackfillDone, existing.UsageDataUntil
		row.UsageAdapter, row.UsageTailMode = existing.UsageAdapter, existing.UsageTailMode
		row.UsageReviewProgress = existing.UsageReviewProgress
		row.UsageConsecutiveFails = existing.UsageConsecutiveFails
		row.UsageBackfillLastAttemptAt, row.UsageBackfillLastSuccessAt = existing.UsageBackfillLastAttemptAt, existing.UsageBackfillLastSuccessAt
		row.UsageBackfillNextSyncAt, row.UsageBackfillConsecutiveFails = existing.UsageBackfillNextSyncAt, existing.UsageBackfillConsecutiveFails
		row.UsageBackfillLastError = existing.UsageBackfillLastError
		row.UsageBackfillProgress = existing.UsageBackfillProgress
	}
	if upstreamProviderUsesCNYLedger(row.Provider) {
		// Keep account identity, credentials and all usage/cursor history.
		// The source's CNY label is metadata, not an additional conversion.
		row.BalanceUnit, row.UnitAssumed = tokenForceLedgerUnit, false
		if row.BalanceKnown {
			row.BalanceUSD = row.BalanceRaw
		}
	}
	if credentialSetChanged {
		row.UsageStatus, row.UsageLastError = upstreamStatusPending, ""
		row.UsageNextSyncAt, row.UsageConsecutiveFails = 0, 0
		row.UsageBackfillCursor, row.UsageBackfillDone = 0, false
		row.UsageBackfillNextSyncAt, row.UsageBackfillConsecutiveFails = 0, 0
		row.UsageBackfillLastError = ""
		row.UsageBackfillProgress = ""
		row.UsageReviewProgress = ""
	}
	if !row.UsageSyncEnabled {
		row.UsageStatus, row.UsageNextSyncAt = upstreamStatusDisabled, 0
	}
	// 密码从这里起不再被引用；它从未进入持久化模型、日志或响应。
	in.Password = ""
	in.RefreshToken = ""
	in.AccessToken = ""
	in.SessionID = ""
	in.APIKey = ""
	in.APIKeys = nil
	in.AddAPIKeys = nil
	in.AddAPIKeySlots = nil
	in.RenameAPIKeySlots = nil
	in.RemoveAPIKeyIDs = nil
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": sanitizeUpstreamErrorWithSecrets(err, requestSecrets...)})
		return
	}
	labelOnlyChange := row.Provider == upstreamProviderAICodeWith && sameIdentity && credentialMetadataChanged && !credentialSetChanged &&
		row.Enabled == existing.Enabled && row.UsageSyncEnabled == existing.UsageSyncEnabled
	if labelOnlyChange {
		updated := existing
		updated.UpdatedAt, updated.UpdatedBy = now, row.UpdatedBy
		cred := credential.(aiCodeWithCredential)
		if sealErr := m.sealUpstreamAccountCredential(&updated, cred); sealErr != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "保存 Key 名称失败"})
			return
		}
		if persistErr := m.persistAICodeWithAccountChange(ctx, &updated, cred, false, false); persistErr != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "保存 Key 名称失败"})
			return
		}
		view := m.channelUpstreamAccountView(updated)
		view.APIKeySlots = m.aicodeWithSlotViews(ctx, updated)
		c.JSON(http.StatusOK, gin.H{"account": view})
		return
	}
	if !row.Enabled {
		row.Status, row.NextSyncAt = upstreamStatusDisabled, 0
		if !preserveSealedCredential {
			if sealErr := m.sealUpstreamAccountCredential(&row, credential); sealErr != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "保存上游配置失败"})
				return
			}
		}
		clearUsage := existingErr == nil && !sameIdentity && !(in.Provider == upstreamProviderAICodeWith && existing.Provider == upstreamProviderAICodeWith && existing.BaseURL == in.BaseURL)
		var persistErr error
		recoverErrorLogAuth := false // Disabling never activates a paused task.
		if cred, ok := credential.(aiCodeWithCredential); ok && row.Provider == upstreamProviderAICodeWith && !preserveSealedCredential {
			persistErr = m.persistAICodeWithAccountChange(ctx, &row, cred, clearUsage, false)
		} else {
			persistErr = m.persistUpstreamAccountIdentityChange(ctx, &row, clearUsage, recoverErrorLogAuth)
		}
		if persistErr != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "保存上游配置失败"})
			return
		}
		view := m.channelUpstreamAccountView(row)
		view.APIKeySlots = m.aicodeWithSlotViews(ctx, row)
		c.JSON(http.StatusOK, gin.H{"account": view})
		return
	}
	var result upstreamBalanceResult
	updatedCredential := credential
	var syncErr error
	if row.Provider == upstreamProviderAICodeWith {
		fullCredential := credential.(aiCodeWithCredential)
		validationCredential, validationCount, validationErr := aicodeWithSaveValidationCredential(existingAICodeWithCredential, fullCredential)
		if validationErr != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": sanitizeUpstreamErrorWithSecrets(validationErr, requestSecrets...)})
			return
		}
		if validationCount == 0 {
			// 删除、改名或开关操作沿用最近完整余额；后台余额快照会按原频率更新。
			result = upstreamBalanceResult{BalanceUSD: row.BalanceUSD, BalanceRaw: row.BalanceRaw, BalanceUnit: row.BalanceUnit, UnitAssumed: row.UnitAssumed}
		} else {
			pacer := newUpstreamUsageRequestPacer(validationCount, m.aiCodeWithRequestInterval())
			result, _, syncErr = syncAICodeWithBalanceWithPacer(ctx, m.channelUpstreamHTTPClient(), row, validationCredential, pacer)
		}
	} else {
		result, updatedCredential, syncErr = m.syncUpstreamCredential(ctx, row, credential)
	}
	credentialSecrets := append([]string{}, requestSecrets...)
	credentialSecrets = append(credentialSecrets, upstreamCredentialSecrets(credential)...)
	credential = updatedCredential
	credentialSecrets = append(credentialSecrets, upstreamCredentialSecrets(credential)...)
	// Adding/removing an AICodeWith key is an atomic credential-set change.
	// A failed validation must not persist a poisoned set that would prevent all
	// keys from completing the same publish round.
	if row.Provider == upstreamProviderAICodeWith && credentialSetChanged && syncErr != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": "AICodeWith Key 验证失败，原配置未修改: " + sanitizeUpstreamErrorWithSecrets(syncErr, credentialSecrets...)})
		return
	}
	applyUpstreamSyncResult(&row, result, syncErr, now, m.cfg, credentialSecrets...)
	// Only a successfully verified replacement credential reopens existing
	// task schedules. Preserve facts and checkpoints; failed saves must not
	// start another retry series with the same invalid credentials.
	recoverCredentialTasks := sameIdentity && credentialUpdated && syncErr == nil
	if recoverCredentialTasks && (row.UsageStatus == upstreamStatusReconnect || row.UsageStatus == upstreamStatusError || row.UsageNextSyncAt == upstreamAccountIsolatedUntil || row.UsageBackfillNextSyncAt == upstreamAccountIsolatedUntil) {
		row.UsageStatus, row.UsageLastError = upstreamStatusPending, ""
		if !row.UsageSyncEnabled {
			row.UsageStatus = upstreamStatusDisabled
		}
		row.UsageNextSyncAt, row.UsageConsecutiveFails = 0, 0
		row.UsageBackfillNextSyncAt, row.UsageBackfillConsecutiveFails = 0, 0
		row.UsageBackfillLastError = ""
		// Reauthorizing the same identity resumes its original closed-day
		// verification; it must not silently move that task to a newer day.
		if !hasSub2PendingCloseout(row) {
			row.UsageBackfillProgress = ""
		}
	}
	if err := m.sealUpstreamAccountCredential(&row, credential); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "保存上游配置失败"})
		return
	}
	clearUsage := existingErr == nil && !sameIdentity && !(in.Provider == upstreamProviderAICodeWith && existing.Provider == upstreamProviderAICodeWith && existing.BaseURL == in.BaseURL)
	var persistErr error
	recoverErrorLogAuth := recoverCredentialTasks
	if cred, ok := credential.(aiCodeWithCredential); ok && row.Provider == upstreamProviderAICodeWith {
		persistErr = m.persistAICodeWithAccountChange(ctx, &row, cred, clearUsage, false)
	} else {
		persistErr = m.persistUpstreamAccountIdentityChange(ctx, &row, clearUsage, recoverErrorLogAuth)
	}
	if persistErr != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "保存上游配置失败"})
		return
	}
	view := m.channelUpstreamAccountView(row)
	view.APIKeySlots = m.aicodeWithSlotViews(ctx, row)
	response := gin.H{"account": view}
	if syncErr != nil {
		response["sync_error"] = row.LastError
	}
	c.JSON(http.StatusOK, response)
}

type channelUpstreamSyncOperation func(context.Context, string) (ChannelUpstreamAccount, error)

func (m *Monitor) serveChannelUpstreamSync(c *gin.Context, timeout time.Duration, operation channelUpstreamSyncOperation, emptyResultError string, lastError func(ChannelUpstreamAccount) string) {
	if c.Request.ContentLength > maxChannelUpstreamBody {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "请求内容过大"})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxChannelUpstreamBody)
	var in channelUpstreamSyncInput
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请求格式无效"})
		return
	}
	in.Domain = strings.ToLower(strings.TrimSpace(in.Domain))
	ctx, cancel := context.WithTimeout(c.Request.Context(), timeout)
	defer cancel()
	row, err := operation(ctx, in.Domain)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "该主域名尚未配置上游账户"})
		return
	}
	if err != nil && row.Domain == "" {
		c.JSON(http.StatusInternalServerError, gin.H{"error": emptyResultError})
		return
	}
	response := gin.H{"account": m.channelUpstreamAccountView(row)}
	var deferred *upstreamUsageDeferredError
	if errors.As(err, &deferred) {
		response["sync_skipped"] = true
		response["sync_warning"] = deferred.warning
		// Older clients also must not interpret an unexecuted check as success.
		response["sync_error"] = deferred.Error()
		if deferred.retryAt > 0 {
			response["retry_at"] = deferred.retryAt
		}
	} else if err != nil {
		message := strings.TrimSpace(lastError(row))
		if message == "" {
			// Local failures (for example, a busy account gate) may not have a
			// persisted provider error. Never send an empty, falsy sync_error.
			message = emptyResultError
		}
		response["sync_error"] = message
		if retryAt := upstreamRetryAt(err); retryAt > 0 {
			response["retry_at"] = retryAt
		}
	}
	c.JSON(http.StatusOK, response)
}

func (m *Monitor) syncChannelUpstreamHandler(c *gin.Context) {
	m.serveChannelUpstreamSync(c, upstreamSyncTimeout(m.cfg)+3*time.Second, m.syncStoredUpstreamAccount,
		"同步上游余额失败", func(row ChannelUpstreamAccount) string { return row.LastError })
}

func (m *Monitor) startChannelUpstreamSync(ctx context.Context) {
	// 已审批的倍率版本是本地持久化承诺，必须在到点后生效。
	// 这条 lane 只读写 Monitor SQLite，无上游 I/O，因此先于余额、日志和
	// 计价采集闸门启动；上游全部停采时也不会丢失已排程任务。
	m.startChannelFinanceActivationLane(ctx, 7*time.Second)
	if m.cfg.ChannelCostClosureEnabled {
		// Only local verified facts are used. A stalled or disabled upstream
		// pricing lane must not prevent the already queued economic ledger from
		// draining; no provider credentials or network calls are made here.
		goSourceEpoch(ctx, func(laneCtx context.Context) {
			runUpstreamPeriodicLane(laneCtx, 20*time.Second, time.Minute, m.syncDueChannelCostPipeline)
		})
	}
	if !m.cfg.UpstreamSyncEnabled && !m.cfg.UpstreamUsageSyncEnabled && !m.cfg.UpstreamPricingLedgerEnabled && !m.cfg.UpstreamErrorLogSyncEnabled && !m.cfg.UpstreamFundsSyncEnabled {
		slog.Info("上游余额、消费账单、计价证据、错误日志与资金流水采集均已关闭")
		return
	}
	releaseCtx, releaseCancel := context.WithTimeout(ctx, 20*time.Second)
	if released, err := m.releaseNonCredentialUpstreamIsolation(releaseCtx, time.Now().Unix()); err != nil {
		slog.Warn("恢复非凭证原因暂停的上游同步任务失败，下次启动重试", "err", err)
	} else if released > 0 {
		slog.Info("已将非凭证原因永久暂停的上游同步任务改为低频自动重试", "tasks", released)
	}
	releaseCancel()

	configured, ok := m.countUpstreamAccountsWithRetry(ctx)
	if !ok {
		return
	}
	if configured > 0 && !m.upstreamCredentialPersistent {
		slog.Error("上游同步未启动：凭据密钥未固定，请配置 MONITOR_SESSION_SECRET 或 MONITOR_UPSTREAM_CREDENTIAL_SECRET")
		return
	}
	if !m.cfg.UpstreamSyncEnabled {
		slog.Info("上游余额同步已关闭，消费账单同步不受影响")
	}
	if !m.cfg.UpstreamUsageSyncEnabled {
		slog.Info("上游使用日志同步处于灰度关闭状态，余额同步不受影响")
	}
	if !m.cfg.UpstreamErrorLogSyncEnabled {
		slog.Info("上游错误日志采集处于灰度关闭状态，其余同步不受影响")
	}
	if !m.cfg.UpstreamFundsSyncEnabled {
		slog.Info("上游资金流水采集处于灰度关闭状态，其余同步不受影响")
	}
	// Keep the lanes independent. A slow balance provider must not delay usage
	// freshness or pricing evidence until the whole balance batch finishes.
	// Request-level host/global protection still bounds aggregate traffic, and
	// account gates serialize operations that share one credential.
	if m.cfg.UpstreamSyncEnabled {
		goSourceEpoch(ctx, func(laneCtx context.Context) {
			runUpstreamPeriodicLane(laneCtx, 8*time.Second, time.Minute, m.syncDueUpstreamAccounts)
		})
	}
	if m.cfg.UpstreamUsageSyncEnabled {
		goSourceEpoch(ctx, func(laneCtx context.Context) {
			runUpstreamPeriodicLane(laneCtx, 9*time.Second, upstreamUsageSchedulerInterval, m.syncDueUpstreamUsage)
		})
	}
	if m.cfg.UpstreamPricingLedgerEnabled {
		goSourceEpoch(ctx, func(laneCtx context.Context) {
			runUpstreamPeriodicLane(laneCtx, 10*time.Second, time.Minute, m.syncDueUpstreamPricing)
		})
	}
	if m.cfg.UpstreamErrorLogSyncEnabled {
		goSourceEpoch(ctx, func(laneCtx context.Context) {
			// 同步器内部仍有 5 分钟节流和失败退避；每分钟只做到期检查。
			runUpstreamPeriodicLane(laneCtx, 11*time.Second, time.Minute, m.syncDueUpstreamErrorLogs)
		})
	}
	if m.cfg.UpstreamFundsSyncEnabled {
		goSourceEpoch(ctx, func(laneCtx context.Context) {
			runUpstreamPeriodicLane(laneCtx, 12*time.Second, time.Minute, m.syncDueUpstreamFunds)
		})
	}
	goSourceEpoch(ctx, func(cleanupCtx context.Context) {
		<-cleanupCtx.Done()
		m.channelUpstreamHTTPClient().CloseIdleConnections()
	})
}

func (m *Monitor) startChannelFinanceActivationLane(ctx context.Context, initialDelay time.Duration) bool {
	if !m.cfg.ChannelCostClosureEnabled {
		return false
	}
	return goSourceEpoch(ctx, func(laneCtx context.Context) {
		runUpstreamPeriodicLane(laneCtx, initialDelay, time.Minute, m.syncDueChannelFinanceActivations)
	})
}

func (m *Monitor) syncDueChannelFinanceActivations(ctx context.Context) {
	if !m.cfg.ChannelCostClosureEnabled {
		return
	}
	const maxPerTick = 8
	now := time.Now().Unix()
	for i := 0; i < maxPerTick; i++ {
		applied, err := m.applyOneDueChannelFinanceActivation(ctx, now)
		if err != nil {
			// SQLite busy/临时错误不消耗持久化槽位，下一分钟继续。
			slog.Warn("待生效渠道倍率本轮未应用，将自动重试", "err", err)
			return
		}
		if applied {
			continue
		}
		// A false result can mean either an empty queue, or that one corrupt /
		// orphan head was isolated. Continue only when another due slot exists;
		// this prevents one bad domain from delaying healthy domains by a minute.
		var due int64
		if err := m.storeDB.WithContext(ctx).Model(&ChannelFinanceActivationSlot{}).
			Where("effective_at <= ?", now).Limit(1).Count(&due).Error; err != nil {
			slog.Warn("读取待生效渠道倍率队列失败，将自动重试", "err", err)
			return
		}
		if due == 0 {
			return
		}
	}
}

func runUpstreamPeriodicLane(ctx context.Context, initialDelay, interval time.Duration, run func(context.Context)) {
	if initialDelay < 0 {
		initialDelay = 0
	}
	if interval <= 0 {
		interval = time.Minute
	}
	timer := time.NewTimer(initialDelay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-timer.C:
		run(ctx)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			run(ctx)
		}
	}
}

func (m *Monitor) syncDueUpstreamAccounts(ctx context.Context) {
	now := time.Now().Unix()
	var rows []ChannelUpstreamAccount
	if err := m.storeDB.WithContext(ctx).Where("enabled = ? AND (next_sync_at = 0 OR next_sync_at <= ?)", true, now).Where(upstreamSyncNotPausedSQL).
		Order("next_sync_at ASC").Limit(50).Find(&rows).Error; err != nil {
		slog.Warn("读取待同步上游账户失败", "err", err)
		return
	}
	for _, row := range rows {
		if ctx.Err() != nil {
			return
		}
		// The request timeout starts once the request may be sent; the extra
		// allowance covers queueing behind other upstream requests.
		syncCtx, cancel := context.WithTimeout(ctx, upstreamSyncTimeout(m.cfg)+2*time.Second+upstreamBalanceQueueAllowance)
		synced, err := m.syncStoredUpstreamAccountBackground(syncCtx, row.Domain)
		cancel()
		if err != nil {
			if errors.Is(err, errUpstreamAccountBusy) {
				continue
			}
			if reason, yielded := upstreamSyncYieldReason(err); yielded {
				slog.Info("上游余额同步暂缓，稍后自动重试", "domain", row.Domain, "reason", reason)
				continue
			}
			message := synced.LastError
			if message == "" {
				// 只有本地读取/持久化失败时可能没有上游错误正文；该错误不含明文凭据。
				message = sanitizeUpstreamError(err)
			}
			slog.Warn("上游余额同步失败", "domain", row.Domain, "provider", row.Provider, "err", message)
		}
	}
}
