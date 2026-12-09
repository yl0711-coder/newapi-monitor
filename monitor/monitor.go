// Package monitor 是一个【独立的】上游稳定性监控服务,完全自包含:
// 自带配置(settings.go,读环境变量)、自带本地采样库(store.go,独立 sqlite)、
// 自带页面(server.go + page.html)。运行时只按配置连接只读生产库、可选 Redis、
// 上游公开面板 API 及基础设施 API；入口见 main.go。
//
// 架构(关键:不给生产库带来负担):
//   - 采样器(sampler.go)每 N 秒对 new-api 生产 MySQL 做有界小窗口只读聚合，
//     按"分钟桶 × 渠道 × 模型 × 分组"写入本地 SQLite；原始错误低频增量采样。
//   - 监控页面只读本地库,与访问量/刷新/窗口解耦；页面刷新不会触发生产查询。
//   - 全程只读、不改 new-api;并本地留存历史,扛日志清理、为后续告警备数据。
//
// 状态由 Monitor 持有(无包级全局):用 New 创建、Start 起采样、RegisterRoutes 挂页面。
//
// logs 表关键列(对照 new-api model/log.go):type 2=成功 5=错误;channel_id/model_name/
// `group`/use_time(整秒)/prompt_tokens/completion_tokens/quota(1USD=500000)/created_at(unix,有索引)。
package monitor

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/go-sql-driver/mysql" // MySQL 驱动(database/sql 注册用)
	"gorm.io/gorm"
)

const quotaPerUSD = 500000.0

// 稳定性样本不足阈值:窗口内请求数低于此值标"样本不足"而非红灯,避免偶发请求误报。
const minSample = 20

// Monitor 是一个监控实例:持有配置、生产库只读连接、本地采样库与采样心跳。
// 用 New 创建,Start 启动后台采样,RegisterRoutes 挂载页面与接口。零包级全局,可多实例、易测。
type Monitor struct {
	tokenDetectionCapacityReady   atomic.Bool
	ecsLogPolicies                []ECSLogPolicy
	ecsLogOwnershipActive         atomic.Bool
	ecsLogVerify                  func(context.Context, ecsLogRegistration, ECSLogPolicy) (ECSLogSource, error)
	ecsLogVerifications           atomic.Int32
	ecsLogRequests                atomic.Int32
	cfg                           Settings
	prodDB                        *sql.DB              // new-api 生产库【只读】连接(采样器周期查询 + 用户用量按需查询);nil = 未连接
	portalLogColumns              portalLogColumnCache // Usage 可选来源列元数据缓存；不迁移业务表
	storeDB                       *gorm.DB             // 本地采样库
	modelReportReads              modelReportReadGate  // Model statistics and FRT share one heavy local read.
	queuedWriteMu                 sync.Mutex           // guards queuedWriteDB
	queuedWriteDB                 *gorm.DB             // 后台排队写连接(BEGIN IMMEDIATE，单连接)
	queuedWriteClosed             bool                 // set by Close; no reopen afterwards
	queuedWriteRetryAt            time.Time            // after a failed open, fall back until then
	tokenDB                       *gorm.DB             // Optional isolated Token facts/results store.
	tokenReadDB                   *gorm.DB             // Bounded WAL readers, independent of the Token writer.
	tokenBackgroundReadOnce       sync.Once
	tokenBackgroundReadGate       chan struct{} // Long background read phases share one of the existing readers.
	tokenMeteringRounds           atomic.Uint64 // Rotate the first lane when a round can finish only one page.
	tokenMeteringMigrationTurns   atomic.Uint64 // Fair turns; each migration keeps its own durable checkpoint.
	tokenProjectionMigrationTurns atomic.Uint64
	tokenMeteringPartialPage      atomic.Bool              // A durable local prefix still has already-read source rows to resume.
	tokenMeteringCommitRows       atomic.Int64             // Reuse measured local write size across partially committed source pages.
	tokenCleanupCommitRows        atomic.Int64             // Retain the measured cleanup size across bounded sweeps.
	tokenDetectionCleanupRows     atomic.Int64             // Expired results share fixed commit cost within the same cleanup budget.
	tokenLinkCommitRows           atomic.Int64             // Retain association batch size without repeating writer warmup.
	tokenMeteringMu               sync.Mutex               // A remembered completed lease never authorizes overlapping rounds.
	tokenMeteringFinishedLease    string                   // Guarded by tokenMeteringMu; only the most recently finished owner.
	tokenMeteringReadCache        *tokenMeteringCachedRead // Guarded by tokenMeteringMu; at most one bounded already-read page.
	// Contract migration walks the immutable (source_epoch, log_id) key in
	// order. Keeping the cursor in memory avoids rescanning the retained facts
	// table for every bounded batch; a restart safely resumes at zero.
	tokenDetectionMu            sync.Mutex
	tokenDetectionFinishedLease string        // Guarded by tokenDetectionMu; never authorizes a different worker.
	tokenDetectionCommitRows    int           // Guarded by tokenDetectionMu; measured SQL work, excluding fixed commit cost.
	tokenDetectionWorkBudget    time.Duration // Guarded by tokenDetectionMu; cheap rows may share fixed commit cost.
	// Collection and association publish durable queue work through this
	// coalescing signal. It only shortens an idle detection wait; the detector
	// still takes its normal lease and round budget before doing any writes.
	tokenDetectionWakeOnce   sync.Once
	tokenDetectionWake       chan struct{}
	tokenAssociationWakeOnce sync.Once
	tokenAssociationWake     chan struct{}
	// SQLite has one writer even though the isolated Token store has separate
	// reader and writer handles.  Serialise the background Token write lanes so
	// contract migration, evidence linking, collection and detection do not
	// repeatedly collide on the one-second busy timeout and turn durable work
	// into an apparent backlog.
	tokenLocalWriteMu       tokenLocalWriter
	tokenReportSummaryCache tokenSummaryCache
	// 使用日志页独立的从库查询闸门（容量 usageLogsGateCapacity），不占 usageDetailGate。
	usageLogsGateOnce       sync.Once
	usageLogsGate           chan struct{}
	usageLogsBackgroundGate chan struct{}
	// Test seams for the replica thread id and KILL QUERY; nil uses MySQL.
	usageLogsThreadIDFn func(context.Context, *sql.Conn) int64
	usageLogsKillFn     func(context.Context, int64) error
	usageLogsKillOnce   sync.Once
	usageLogsKillDB     *sql.DB
	// usageFactsDB 独立承载高增长的用量小时/日事实、同步水位和资料快照。
	// 生产通过 New 创建时默认与 storeDB 分文件，避免补数、WAL 膨胀、损坏或
	// 写锁把告警配置、渠道配置和其他 Monitor 页面一起拖垮。测试直接调用
	// openStore 且未配置路径时仍可共用 storeDB，保持轻量构造兼容。
	usageFactsDB *gorm.DB
	// Only long-running finance fact reads use this optional, single-connection
	// read-only WAL handle. It cannot write or consume the facts writer's pool.
	financeFactsReadDB   atomic.Pointer[gorm.DB]
	financeFactsReadOnce sync.Once
	usageFactsReadDB     atomic.Pointer[gorm.DB]
	usageFactsReadOnce   sync.Once
	// nginxEvidenceDB 是短期、高基数的入口请求证据库。它与主库、用量事实库
	// 分离；损坏、锁或满盘只会关闭 evidence lane，不影响现有 Monitor 页面。
	nginxEvidenceDB *gorm.DB
	// cloudWatchLogs 是独立、惰性初始化的只读证据 lane。默认关闭且不从
	// New/Start/现有路由触发；它不复用生产 MySQL 或 Usage 的查询闸门。
	cloudWatchLogs *cloudWatchLogsRuntime
	// CloudWatch 前置拒绝连续采集只把已完整覆盖的分钟窗口
	// 发布到 rejection_samples，供模型统计读取。
	cloudWatchPreRouteRunning     atomic.Bool
	cloudWatchPreRouteFrom        atomic.Int64
	cloudWatchPreRouteThrough     atomic.Int64
	cloudWatchPreRouteLastSuccess atomic.Int64
	cloudWatchPreRouteLastFailure atomic.Int64
	// CloudWatch Nginx 连续来源使用独立水位；任何查询、解析或发布失败都不
	// 推进水位。页面只读已经原子发布的分钟事实。
	cloudWatchNginxRunning             atomic.Bool
	cloudWatchNginxFrom                atomic.Int64
	cloudWatchNginxThrough             atomic.Int64
	cloudWatchNginxLastSuccess         atomic.Int64
	cloudWatchNginxLastFailure         atomic.Int64
	cloudWatchNginxFastWindows         atomic.Int64
	cloudWatchNginxRepairFastWindows   atomic.Int64
	cloudWatchNginxEvidenceFastWindows atomic.Int64
	cloudWatchNginxReplayFastWindows   atomic.Int64
	// 请求级 Nginx evidence 的覆盖水位独立于分钟聚合水位。它用于让
	// /ready 和排障页面明确知道“入口证据还在补扫”，而不是把未关联
	// 误报成“请求没有到达”。
	cloudWatchNginxEvidenceFrom        atomic.Int64
	cloudWatchNginxEvidenceThrough     atomic.Int64
	cloudWatchNginxEvidenceLastSuccess atomic.Int64
	cloudWatchNginxEvidenceLastFailure atomic.Int64
	// Coverage proof is checked by the collector, never by /ready HTTP reads.
	cloudWatchNginxEvidenceRecoveryCache atomic.Pointer[cloudWatchNginxEvidenceRecoveryStatus]
	// CloudWatch 排障任务只在管理员明确创建后运行。任务结果与短缓存留在内存，
	// 本地 SQLite 仅保存不含原始 Request ID/IP 的追加式审计摘要。
	investigationMu      sync.Mutex
	investigationTasks   map[string]*logChainInvestigationTask
	investigationCache   map[string]logChainInvestigationCacheEntry
	investigationByOwner map[string]string
	investigationWG      sync.WaitGroup
	// nginxSourceV2SchemaReady records whether the isolated v2 ledger exists.
	// It stays true after a persisted cutover even if the rollout flag is later
	// turned off, so a restart can never reopen the legacy writer by accident.
	nginxSourceV2SchemaReady atomic.Bool
	// nginxSourceV2Active is derived from durable protocol state. Once any lane
	// has cut over, CUTOVER_ENABLED becomes only a permission for new lanes;
	// existing v2 lanes must keep ingesting after that permission is closed.
	nginxSourceV2Active atomic.Bool
	// nginxSourceV2RuntimeConfigOK is computed once during store open so /ready
	// can expose an accidentally disabled or de-whitelisted persisted lane
	// without querying SQLite from the health endpoint.
	nginxSourceV2RuntimeConfigOK atomic.Bool

	lastRun atomic.Int64 // 采样心跳:最近一次成功采样的 Unix 秒(0=从未)
	// sourceWorkerCoverage* describe the last continuous range proved by the
	// ordinary source worker.  They are deliberately separate from lastRun:
	// a successful heartbeat alone does not prove that a requested range was
	// covered without gaps.
	sourceWorkerCoverageFrom        atomic.Int64
	sourceWorkerCoverageThrough     atomic.Int64
	sourceWorkerCoverageTarget      atomic.Int64
	metricFinalizeThrough           atomic.Int64 // 模型/token 迟到日志已定稿到的右水位
	metricFinalizeFrom              atomic.Int64 // 迟到日志定稿连续覆盖左水位
	metricFinalizeTarget            atomic.Int64 // 当前延迟定稿目标水位
	metricFinalizeLastSuccess       atomic.Int64
	metricFinalizeLastFailure       atomic.Int64
	problemLastSuccess              atomic.Int64 // 原始错误采集器最近一次成功执行
	problemLastFailure              atomic.Int64 // 原始错误采集器最近一次失败
	egressTimeout                   egressTimeoutWatchState
	startupTimer                    *startupTimer
	alerts                          *alertOutbox // 告警发送队列;nil=同步发送(测试)
	usageFactRecentControlVerified  atomic.Int64 // 近期审计由控制数预检直接通过的成员日数(进程内累计)
	problemLiveThrough              atomic.Int64 // 原始错误实时 lane 已确认到的分钟右水位
	problemSourceFrom               atomic.Int64 // 当前问题采集请求窗口左水位
	problemSourceTarget             atomic.Int64 // 当前问题采集请求窗口目标右水位
	problemSourceRunning            atomic.Bool  // logchain-only 独立问题签名只读 lane 是否正在运行
	customerHealthSourceRunning     atomic.Bool  // logchain-only 客户维护只读 lane 是否正在运行
	customerHealthSourceReadSeconds atomic.Int64 // adaptive read width, survives source epoch restarts
	customerHealthSourceFrom        atomic.Int64 // 当天连续覆盖左水位（CST 日起点）
	customerHealthSourceThrough     atomic.Int64 // 当天连续覆盖右水位（不含）
	customerHealthSourceTarget      atomic.Int64 // 客户维护当前采集目标右水位
	customerHealthSourceLastSuccess atomic.Int64
	customerHealthSourceLastFailure atomic.Int64
	// Last whole-day history cutoff pruned during an idle history turn. This
	// avoids repeating the same DELETE transaction during each worker poll.
	customerHealthHistoryPrunedBefore atomic.Int64
	// customerHealthCursorMu serializes the read/merge/write of the durable
	// customer-maintenance coverage cursor.  The standard realtime sampler and
	// the policy backfill can both publish overlapping windows; without this
	// lock a stale read could overwrite a newer TTFT watermark.
	customerHealthCursorMu    sync.Mutex
	stabilityBackfillRunning  atomic.Bool  // 长期小时补数串行闸门；人工任务与自动修洞共用
	stabilityFRTRepairAfter   atomic.Int64 // 本地 FRT 修复轮转游标；重启只会重复核验，不会重复计数
	metricBackfillMu          sync.RWMutex
	metricBackfillStatus      MetricBackfillStatus
	usageFactsHistoryRestarts atomic.Int64 // 全历史持久 worker panic/意外退出后的守护重启次数
	ctxMu                     sync.RWMutex
	backgroundCtx             context.Context // Start 注入；后台任务不绑定浏览器请求生命周期
	shutdownInitOnce          sync.Once
	closeOnce                 sync.Once
	portalGCOnce              sync.Once
	portalBillMu              sync.Mutex
	portalBillService         *portalBillTasks
	shutdown                  chan struct{}
	processStartedAt          atomic.Int64
	shuttingDown              atomic.Bool
	// 来源库生命周期与 Web/SQLite 服务解耦。这些状态只由
	// supervisor 写、健康接口原子读，绝不在 /ready 请求中探测 MySQL。
	sourceLifecycleInitialized atomic.Bool
	sourceState                atomic.Int32
	sourceLastSuccessAt        atomic.Int64
	// Completed workload reads can prove liveness without a second connection.
	// Health probes never refresh this timestamp; it expires within one check.
	sourceReadLastSuccess     atomic.Pointer[time.Time]
	sourceLastFailureAt       atomic.Int64
	sourceNextRetryAt         atomic.Int64
	sourceFailureStreak       atomic.Int64
	sourceRuntimeFailureClass atomic.Int32 // 0=none,1=transient,2=permanent；permanent 不会被覆盖
	sourceFailureNotify       chan struct{}
	sourceLeaseHeld           atomic.Bool
	sourceLeaseName           string // 由配置名 + DBName 稳定摘要组成，不含 host/凭据
	sourceWorkerRunning       atomic.Bool
	sourceSupervisorOnce      sync.Once
	sourceSupervisorCancelMu  sync.Mutex
	sourceSupervisorCancel    context.CancelFunc
	sourceSupervisorDone      chan struct{}
	sourceEpochMu             sync.RWMutex
	sourceEpochCtx            context.Context
	sourceQuarantineMu        sync.Mutex
	sourceQuarantinedLease    sourceLeaseHandle
	sourceQuarantineDone      <-chan struct{}
	sourceDrainTimedOut       atomic.Bool
	// 本地探针在后台低频更新。/ready 本身只读这些原子值。
	localProbeOnce    sync.Once
	localStoreProbeOK atomic.Bool
	localStoreProbeAt atomic.Int64
	localFactsProbeOK atomic.Bool
	localFactsProbeAt atomic.Int64
	// 稳定性覆盖/问题采集也由后台本地探针归纳，避免
	// /ready 为了观测自己去扫 SQLite 或来源库。
	stabilityCoverageCheckedAt atomic.Int64
	stabilityCoverageBPS       atomic.Int64 // 0..10000
	stabilityBackfillStalled   atomic.Bool
	stabilityProblemCoverageTo atomic.Int64
	stabilityProblemPending    atomic.Int64
	// Raw problem classification history has its own durable cold cursor.  It
	// must remain visible to /ready even when the execution flag is switched
	// off; otherwise a paused/incomplete v5 migration can be hidden behind a
	// healthy recent live cursor.
	stabilityProblemMigrationIncomplete atomic.Bool

	chMu                           sync.RWMutex
	chNames                        map[string]string // 渠道 id->name 映射缓存
	channelSnapshotSyncFailed      atomic.Bool       // Latest existing channel sync attempt; no additional source query.
	groupGovernanceWakeOnce        sync.Once
	groupGovernanceWake            chan struct{}
	groupGovernanceWaitingChannels atomic.Bool

	snapMu    sync.Mutex
	snapCache map[snapshotCacheKey]cachedSnap // 按窗口和视图隔离缓存
	// 基础设施最新快照与容量时序都会在本地 SQLite 上执行聚合。生产容器的
	// /tmp 只有 16 MiB；把这两类管理页重查询串行化，避免并发临时表互相
	// 挤占空间。它不参与采集/写入，也不改变任何业务或稳定性口径。
	infraAggregateMu sync.Mutex
	// 来源映射是版本化半开区间；SQLite 没有可表达“区间不重叠”的唯一约束，
	// 因此同一进程内的检查+追加必须串行。生产仅一个 source lease 实例可写。
	channelCostBindingMu sync.Mutex
	// 同步状态是现有领域状态的只读投影，不是第二份任务真值。短缓存只用于
	// 合并多个管理员的页面轮询；失效或进程重启后可从本地领域表重建。
	syncStatusMu       sync.Mutex
	syncStatusCachedAt time.Time
	syncStatusCached   *syncStatusSnapshot
	// 经营核算会同时扫描多个月、每日明细和渠道证据。结果只来自本地已发布事实，
	// 因此按日期区间做短时、有界缓存，避免同一小时内每次打开页面都重复扫描
	// SQLite。缓存只保存序列化后的只读响应；手动刷新可以显式绕过。
	financeReportCacheOnce sync.Once
	financeReportCache     *boundedByteCache
	financeReportFlight    cacheFlightGroup
	// A moving source fingerprint must not spawn concurrent full-report scans
	// while stale snapshots are being polled by multiple browsers.
	financeReportRefreshRunning  atomic.Bool
	financeAsyncQueue            financeReportQueue
	financeSnapshotWriteMu       sync.RWMutex
	financeGiftPreviewMu         sync.Mutex
	financeGiftTask              financeGiftTaskControl
	financeGiftPreviewNextAt     time.Time
	financePeriodCacheOnce       sync.Once
	financePeriodCache           *boundedByteCache
	financeGiftEvidenceCacheOnce sync.Once
	financeGiftEvidenceCache     *boundedByteCache
	financeGiftEvidenceGuard     financeGiftCacheGuard

	usageGateOnce         sync.Once // 聚合/后台来源查询泳道，容量 1
	usageGate             chan struct{}
	usageDetailGateOnce   sync.Once // 浏览器日志分页/计数泳道，容量 1
	usageDetailGate       chan struct{}
	usageExportGateOnce   sync.Once // CSV 流式导出泳道，容量 1
	usageExportGate       chan struct{}
	usageSourceBudgetOnce sync.Once // 三条泳道共享的来源库预算，容量 2；连接池另留采样/身份查询余量
	usageSourceBudget     chan struct{}
	usageSourceInUse      atomic.Int64
	// 所有来源库后台重查询共用单槽：分钟采样、facts、稳定性补数不会
	// 同时占连接/IO。交互查询仍使用独立预算并优先获得服务。
	// 后台来源查询除了单并发，还共享全局最小启动间隔。Stability range
	// 结束后按 SQL 占用时长另外推进 low-only duty 水位；Tail/sampler 可在
	// 下一个全局间隔获得槽位，不被批量补数的 2–32s cooldown 饿死。
	backgroundSourceScheduleMu      sync.Mutex
	stabilitySourceNotBefore        time.Time // Stability low lane duty waterline; high-priority Tail/sampler bypass it.
	backgroundSourceActive          bool
	backgroundSourceNotify          chan struct{}
	backgroundSourceCriticalWaiters int
	backgroundSourceHighWaiters     int
	backgroundSourceLowWaiters      int
	backgroundSourceLowQueue        []uint64
	// backgroundSourceLowSince[i] is when backgroundSourceLowQueue[i] queued.
	backgroundSourceLowSince   []time.Time
	backgroundSourceNextTicket uint64
	backgroundSourceLastStart  atomic.Int64
	backgroundSourceStarts     atomic.Uint64
	// 用户名缓存只是展示增强；异步走低优先来源槽且禁止重叠，不能延迟主采样。
	userDirectorySyncing atomic.Bool
	// 正在等待任一来源库泳道/预算的交互请求数；后台事实采集见到后主动让路。
	usageInteractiveWaiters atomic.Int64
	usageAggregateMetrics   usageQueryLaneMetrics
	usageDetailMetrics      usageQueryLaneMetrics
	usageExportMetrics      usageQueryLaneMetrics
	usageDayExpr            string // 日桶 SQL 表达式覆盖(仅测试用;生产走 MySQL 默认,见 usage.go dayExpr)
	// 用量事实同步与读取开关相互独立：先后台慢速补齐/校验，再显式切读本地事实。
	// syncMu 让近期修订、历史补数、资料快照严格串行；每次实际生产库读取还会
	// 进入 usageGate，避免与前台旧读路径并发扫描来源库。
	usageFactsSyncMu          sync.Mutex
	usageFactsLeaseSeq        atomic.Uint64
	usageFactsRevision        atomic.Int64
	usageFactsServingRevision atomic.Int64
	// 来源库保护状态只影响后台 MySQL→SQLite 同步。调度采用单向抖动，
	// 连续来源错误采用全局指数退避，避免固定节拍或故障期重试命中上游风控。
	usageFactsScheduleSeq         atomic.Uint64
	usageFactsAdaptiveTurn        atomic.Uint64
	usageFactsSourceFailureStreak atomic.Int64
	usageFactsSourceBackoffUntil  atomic.Int64 // UnixNano；0 表示未退避
	// 页面冷缓存查询不再读生产 logs，但不同键仍可同时扫描大量
	// 本地事实。两槽预算限制 SQLite/JSON 的 CPU 与 RSS 峰值，指标暴露在
	// /usage/cache-stats，方便区分“来源库等待”和“本地事实等待”。
	usageFactsReadGateOnce sync.Once
	usageFactsReadGate     chan struct{}
	// 用量分析专用泳道：最多占共享读取预算中的一个槽位。
	customerAnalysisGateOnce sync.Once
	customerAnalysisGate     chan struct{}
	analysisHours            analysisHourCache
	usageFactsReadMetrics    usageFactsReadBudgetMetrics
	// 只有已通过完整性校验并原子发布的事实快照才置 true。它不是配置
	// 开关：名单或回填窗口变化时，新版在候选区继续补数，页面仍读上一份
	// 已发布快照；候选版完整后再一次性切换，不把整个用量页关闭。
	usageFactsReadReady atomic.Bool
	// ReadyFrom/ReadyThrough 是已发布快照的左闭、右开小时边界。左边界
	// 防止在只回填 2 天时把“近 7 天”前 5 天悄悄当成零；右边界用于提示
	// 最新已闭合小时是否尚在同步。两者都不会使页面退回生产 logs。
	usageFactsReadyFrom    atomic.Int64
	usageFactsReadyThrough atomic.Int64
	// 完整窗口的缺口自愈审计是 O(成员×小时) 的本地操作，不应在
	// 后台空闲循环中每分钟重复。该时间戳只控制最长一小时一次的分片审计。
	usageFactsGapAuditAt atomic.Int64
	// proof 缺口审计按成员分片轮转，避免每小时扫整个
	// 200/400×366 天台账。游标只是性能调度，不作为业务正确性证明。
	usageFactsGapAuditNextUser atomic.Int64
	// 日事实语义审计重新计算持久化业务行的内容指纹，能发现 SQLite
	// quick_check 无法识别的逻辑删除/误迁移。发布前强制执行；已发布服务版
	// 至少每小时复核一次。失败会立即关闭本地读许可且绝不回扫来源 logs。
	usageFactsSemanticAuditAt        atomic.Int64
	usageFactsSemanticAuditFailureAt atomic.Int64
	usageFactsSemanticAuditOK        atomic.Bool
	// A proven local/source mismatch closes reads before it can wait on the
	// publication mutex. The counter stays non-zero until a durable repair or
	// repair-hold marker exists, preventing a concurrent publisher refresh from
	// reopening the brief serialization window.
	usageFactsRepairHoldPending    atomic.Int64
	usageFactsSemanticAuditNextDay atomic.Int64
	usageFactsHistoryDiskBlocked   atomic.Bool
	usageFactsHistoryDiskLevel     atomic.Int64
	usageFactsHistoryDiskFreeBytes atomic.Int64
	usageFactsHistoryDiskUsedBPS   atomic.Int64 // 0..10000

	// 本地 SQLite 是 Monitor 的事实源。完整性、备份与事实同步守护状态只写
	// 原子值，健康接口读取时不会争用采样/页面查询锁。
	storeIntegrityCheckedAt atomic.Int64
	storeIntegrityOK        atomic.Bool
	// 迁移前快照在停机窗口内只做字节复制与哈希，完整 SQLite 校验在服务恢复后补做。
	pendingSnapshotVerifyMu      sync.Mutex
	pendingSnapshotVerify        string
	storeMaintenanceOnce         sync.Once
	storeBackupMu                sync.Mutex
	storeBackupLastSuccess       atomic.Int64
	storeBackupLastFailure       atomic.Int64
	storeBackupBytes             atomic.Int64
	storeManualBackupRunning     atomic.Bool
	usageFactsIntegrityCheckedAt atomic.Int64
	usageFactsIntegrityOK        atomic.Bool
	usageFactsBackupLastSuccess  atomic.Int64
	usageFactsBackupLastFailure  atomic.Int64
	usageFactsBackupBytes        atomic.Int64
	storeBackupSetLastSuccess    atomic.Int64
	storeBackupSetLastFailure    atomic.Int64
	storeBackupSetVerified       atomic.Bool
	usageFactsLoopHeartbeat      atomic.Int64
	usageFactsRestarts           atomic.Int64
	backgroundPanics             backgroundPanicState
	analysisProjections          analysisProjectionCache
	financeFactsWakeOnce         sync.Once
	financeFactsWake             chan struct{}
	financeFactsPreferInternal   atomic.Bool

	usageCache *usageResultCache // 用量聚合结果的有界本机缓存，不连接 Redis
	portalLim  *portalLimiter    // 客户端登录限流
	adminLim   *portalLimiter    // 管理端登录限流(按来源 IP)
	exportLim  *exportLimiter    // 客户端日志导出限流(每组织账号 1 次/5min,仅计成功下载)

	// 上游账户操作按域名隔离。它既保护 Sub2API 的旋转 refresh token，
	// 又避免一个高量账户的历史补数阻塞其他上游和管理员配置保存。
	// 后台获取采用 try-lock，管理员保存采用有界等待并享有下一轮优先权。
	upstreamAccountGatesMu sync.Mutex
	upstreamAccountGates   map[string]*upstreamAccountGate
	// 计价影子账本拥有独立串行锁，不占用余额/旧使用日志的粗粒度互斥；
	// 请求级主机节流与熔断仍由 upstreamHostGuard 共享，避免打爆上游。
	upstreamPricingMu            sync.Mutex
	upstreamClient               *http.Client
	upstreamCredentialPersistent bool
	// 仅供确定性测试缩短多 Key 节流等待；生产构造始终为 0，并使用协议安全默认值。
	upstreamAICodeWithInterval   time.Duration
	upstreamUsageTailBatches     atomic.Uint64 // Tail 连续批次数；用于在 SLA 内给历史补数有界让路
	upstreamBalanceAlertLastEval atomic.Int64  // 动态余额评估最多与余额同步同频，避免每分钟重复扫本地小时汇总
	upstreamErrorLogPruneDay     atomic.Int64  // 错误明细保留清理每天最多执行一次
}

// cachedSnap 是一次快照的缓存项。
type cachedSnap struct {
	snap *Snapshot
	at   int64 // 计算时刻(unix 秒)
}

// usageQueryLaneMetrics 只记录调度耗时与计数，不保存 SQL、用户、筛选或结果。
// 每个泳道容量为 1，因此 holdStartedAt 只会对应一个当前持有者。
type usageQueryLaneMetrics struct {
	acquired      atomic.Uint64
	failed        atomic.Uint64
	waitNanos     atomic.Int64
	maxWaitNanos  atomic.Int64
	holdNanos     atomic.Int64
	maxHoldNanos  atomic.Int64
	holdStartedAt atomic.Int64
	active        atomic.Int64
}

type usageFactsReadBudgetMetrics struct {
	acquired     atomic.Uint64
	failed       atomic.Uint64
	completed    atomic.Uint64
	waiters      atomic.Int64
	active       atomic.Int64
	waitNanos    atomic.Int64
	maxWaitNanos atomic.Int64
	runNanos     atomic.Int64
	maxRunNanos  atomic.Int64
}

// snapCacheTTL 快照缓存有效期(秒)。小于采样间隔,既减负又不显著影响新鲜度。
const snapCacheTTL = 15

// New 创建监控实例:打开本地采样库;若配置了生产 DSN,则连库并校验连通。
// 不自动启动采样器——需调用 Start 才开始后台采样。
func New(s Settings) (*Monitor, error) {
	return NewWithContext(context.Background(), s)
}

// NewWithContext permits cancellation of initialization without retaining the
// startup context on runtime database handles or starting background workers.
func NewWithContext(ctx context.Context, s Settings) (*Monitor, error) {
	if ctx == nil {
		return nil, errors.New("启动上下文不得为空")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s, ecsPolicies, err := validateMonitorStartupSettings(s)
	if err != nil {
		return nil, err
	}
	credentialSecretConfigured := strings.TrimSpace(s.UpstreamCredentialSecret) != "" || strings.TrimSpace(s.SessionSecret) != ""
	if s.SessionSecret == "" {
		s.SessionSecret = randomSecret() // 未配置则随机生成,重启后需重新登录
		slog.Warn("未设置 MONITOR_SESSION_SECRET,已临时随机生成;重启后所有登录失效,生产建议固定配置一个长随机串")
	}
	if s.NewAPIBaseURL == "" {
		slog.Warn("未设置 MONITOR_NEWAPI_BASE_URL,登录将无法验证身份;生产必须配成 new-api 地址,如 http://new-api:3000")
	}

	m := &Monitor{
		ecsLogPolicies:               ecsPolicies,
		cfg:                          s,
		chNames:                      map[string]string{},
		snapCache:                    map[snapshotCacheKey]cachedSnap{},
		usageCache:                   newUsageResultCache(s),
		upstreamClient:               newMonitorUpstreamHTTPClient(s),
		cloudWatchLogs:               newCloudWatchLogsRuntime(s.CloudWatchLogsEnabled, nil),
		upstreamCredentialPersistent: credentialSecretConfigured,
		sourceFailureNotify:          make(chan struct{}, 1),
	}
	m.processStartedAt.Store(time.Now().Unix())
	initialized := false
	defer func() {
		if !initialized {
			m.Close()
		}
	}()
	if err := m.openStartupStores(ctx); err != nil {
		return nil, err
	}
	// 本机验收必须能在完全没有 NEWAPI_LOG_DSN 的情况下启动。这个模式不是
	// “连接失败时退回本地”：它是显式隔离，确保页面验收不会意外读线上库。
	if s.LocalSnapshotOnly {
		m.setSourceState(sourceStateDisabled)
		slog.Info("本地快照只读模式已启用，已隔离生产日志库和后台采集")
		initialized = true
		return m, nil
	}
	// parseECSLogPolicies has already rejected a DSN or source worker in this
	// explicitly isolated mode. Real acceptance must not need a fake business
	// database connection merely to start the authenticated collector receiver.
	if s.ECSLogEnabled && s.ECSLogScope == ecsLogScopeIsolated {
		m.cfg.sourceLifecycleConfigured = true
		m.setSourceState(sourceStateDisabled)
		initialized = true
		return m, nil
	}
	if err := m.initializeSourceWithContext(ctx); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	initialized = true
	return m, nil
}

func validateMonitorStartupSettings(s Settings) (Settings, []ECSLogPolicy, error) {
	for _, validate := range []func(Settings) error{
		validateTokenDeliverySettings, validateTokenDetectionSettings,
		validateTokenMeteringSettings, validateECSArchiveSettings,
	} {
		if err := validate(s); err != nil {
			return s, nil, err
		}
	}
	policies, err := parseECSLogPolicies(s)
	if err != nil {
		return s, nil, err
	}
	// Keep normalization after the original token/ECS validation, not before it.
	if strings.TrimSpace(s.UsageFactsStorePath) == "" && storeUsesFile(s.StorePath) {
		s.UsageFactsStorePath = filepath.Join(filepath.Dir(s.StorePath), "usage-facts.db")
	}
	// Preserve the existing validation order and optional-module policies.
	for _, validate := range []func(Settings) error{
		validateUsageFactsSettings, validateUpstreamPricingLedgerSettings,
		validateUpstreamFundsSettings, validateChannelCostClosureSettings,
		validateFinanceSettings, validateLocalAuthBypassSettings,
		validateStabilityProblemSourceSettings, validateCustomerHealthSourceSettings,
		validateCloudWatchLogsSettings, validateCloudWatchPreRouteSettings,
		validateCloudWatchNginxSettings, validateNginxSettings,
	} {
		if err := validate(s); err != nil {
			return s, nil, err
		}
	}
	return s, policies, nil
}

func (m *Monitor) openStartupStores(ctx context.Context) error {
	if err := m.openStore(m.cfg.StorePath, ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := m.validateChannelCostKeyRegistry(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := m.openTokenStore(); err != nil {
		slog.Error("Token 本地库不可用，已隔离 Token 采集与检测", "err", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := m.openNginxEvidenceStore(); err != nil {
		// Evidence remains optional, with the original degradation policy.
		slog.Error("Nginx 请求证据库不可用，已仅关闭 evidence lane", "err", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.probeLocalStores(ctx)
	m.sourceLifecycleInitialized.Store(true)
	return ctx.Err()
}

func validateStabilityProblemSourceSettings(s Settings) error {
	if !s.StabilityProblemSourceEnabled {
		return nil
	}
	if s.LocalSnapshotOnly {
		return errors.New("问题签名来源采集不能在本地快照只读模式开启")
	}
	if !s.LogChainOnlySource {
		return errors.New("MONITOR_STABILITY_PROBLEM_SOURCE_ENABLED 只允许与 MONITOR_LOGCHAIN_ONLY_SOURCE=true 一起使用")
	}
	if !s.StabilityEnabled {
		return errors.New("问题签名来源采集必须同时开启 MONITOR_STABILITY_ENABLED")
	}
	if s.StabilityProblemSourceLookbackHours < 1 || s.StabilityProblemSourceLookbackHours > 168 {
		return errors.New("MONITOR_STABILITY_PROBLEM_SOURCE_LOOKBACK_HOURS 必须在 1～168 之间")
	}
	return nil
}

func validateCustomerHealthSourceSettings(s Settings) error {
	if !s.CustomerHealthSourceEnabled {
		return nil
	}
	if s.LocalSnapshotOnly {
		return errors.New("客户维护来源采集不能在本地快照只读模式开启")
	}
	if !s.LogChainOnlySource {
		return errors.New("MONITOR_CUSTOMER_HEALTH_SOURCE_ENABLED 只允许与 MONITOR_LOGCHAIN_ONLY_SOURCE=true 一起使用")
	}
	return nil
}

func validateCloudWatchPreRouteSettings(s Settings) error {
	if s.CloudWatchPreRouteLivePollSeconds != 0 && (s.CloudWatchPreRouteLivePollSeconds < 60 || s.CloudWatchPreRouteLivePollSeconds > 900) {
		return fmt.Errorf("MONITOR_CLOUDWATCH_PREROUTE_LIVE_POLL_SECONDS must be between 60 and 900")
	}
	if !s.CloudWatchPreRouteEnabled {
		return nil
	}
	if !s.CloudWatchLogsEnabled {
		return errors.New("MONITOR_CLOUDWATCH_PREROUTE_ENABLED 必须同时开启 MONITOR_CLOUDWATCH_LOGS_ENABLED")
	}
	if s.LocalSnapshotOnly {
		return errors.New("CloudWatch 前置拒绝采集不能在本地快照只读模式开启")
	}
	if s.CloudWatchPreRoutePollSeconds < 60 || s.CloudWatchPreRoutePollSeconds > 900 {
		return errors.New("MONITOR_CLOUDWATCH_PREROUTE_POLL_SECONDS 必须在 60～900 之间")
	}
	if s.CloudWatchPreRouteLookbackHours < 1 || s.CloudWatchPreRouteLookbackHours > 168 {
		return errors.New("MONITOR_CLOUDWATCH_PREROUTE_LOOKBACK_HOURS 必须在 1～168 之间")
	}
	return nil
}

func validateCloudWatchNginxSettings(s Settings) error {
	if !s.CloudWatchNginxEnabled {
		return nil
	}
	if !s.CloudWatchLogsEnabled {
		return errors.New("MONITOR_CLOUDWATCH_NGINX_ENABLED 必须同时开启 MONITOR_CLOUDWATCH_LOGS_ENABLED")
	}
	if !s.NginxEnabled {
		return errors.New("MONITOR_CLOUDWATCH_NGINX_ENABLED 必须同时开启 MONITOR_NGINX_ENABLED")
	}
	if s.LocalSnapshotOnly {
		return errors.New("CloudWatch Nginx 持续采集不能在本地快照只读模式开启")
	}
	if s.CloudWatchNginxPollSeconds < 60 || s.CloudWatchNginxPollSeconds > 900 {
		return errors.New("MONITOR_CLOUDWATCH_NGINX_POLL_SECONDS 必须在 60～900 之间")
	}
	if s.CloudWatchNginxLookbackHours < 1 || s.CloudWatchNginxLookbackHours > 168 {
		return errors.New("MONITOR_CLOUDWATCH_NGINX_LOOKBACK_HOURS 必须在 1～168 之间")
	}
	retentionDays := s.NginxRetentionDays
	if retentionDays < 1 || retentionDays > 90 {
		retentionDays = 7
	}
	if s.CloudWatchNginxLookbackHours > retentionDays*24 {
		return errors.New("MONITOR_CLOUDWATCH_NGINX_LOOKBACK_HOURS 不能超过 Nginx 本地事实保留期")
	}
	return nil
}

// validateLocalAuthBypassSettings 让“免登录”只能存在于完全离线的本机快照。
// 它不依赖部署人员记得关开关：只要配置中仍有任何生产或外部主动连接，
// 进程就 fail closed，不会带着免登录界面启动。
func validateLocalAuthBypassSettings(s Settings) error {
	if !s.LocalAuthBypass {
		return nil
	}
	if !s.LocalSnapshotOnly {
		return errors.New("MONITOR_LOCAL_AUTH_BYPASS 只能与 MONITOR_LOCAL_SNAPSHOT_ONLY=true 一起使用")
	}
	if s.UpstreamDiagnosticsLocalEnabled {
		return errors.New("本地免登录模式不允许开启外部上游检测；请使用有认证的验收环境")
	}
	if strings.TrimSpace(s.ProdDSN) != "" || strings.TrimSpace(s.NewAPIBaseURL) != "" {
		return errors.New("本地免登录模式不允许配置生产 DSN 或 NewAPI 主站地址")
	}
	if s.SourceWorkerEnabled || s.SourceLeaseRequired || s.UpstreamSyncEnabled || s.UpstreamUsageSyncEnabled || s.UpstreamPricingLedgerEnabled || s.UpstreamErrorLogSyncEnabled || s.UpstreamFundsSyncEnabled || s.ChannelCostClosureEnabled {
		return errors.New("本地免登录模式要求关闭来源 worker、来源租约和全部上游同步")
	}
	if s.NginxEnabled || s.InfraEnabled || s.CloudWatchLogsEnabled || strings.TrimSpace(s.HeartbeatURL) != "" || !s.AlertsDisabled {
		return errors.New("本地免登录模式要求关闭 Nginx/AWS 主动采集、CloudWatch Logs 读取、外部心跳和所有告警")
	}
	return nil
}

func validateUpstreamFundsSettings(s Settings) error {
	if !s.UpstreamFundsSyncEnabled {
		return nil
	}
	if s.LocalSnapshotOnly {
		return errors.New("上游资金流水不能在本地快照只读模式开启")
	}
	if len(s.UpstreamFundsDomains) == 0 {
		return errors.New("上游资金流水必须配置非空 MONITOR_UPSTREAM_FUNDS_DOMAINS 白名单")
	}
	if s.UpstreamFundsBackfillDays < 1 || s.UpstreamFundsBackfillDays > 365 {
		return errors.New("MONITOR_UPSTREAM_FUNDS_BACKFILL_DAYS 必须在 1～365 之间")
	}
	return nil
}

func validateChannelCostClosureSettings(s Settings) error {
	if !s.ChannelCostClosureEnabled {
		if s.ChannelEconomicsReportEnabled {
			return errors.New("精确成本报表必须先开启渠道成本闭环")
		}
		return nil
	}
	if s.LocalSnapshotOnly {
		return errors.New("渠道成本闭环不能在本地快照只读模式开启")
	}
	if !s.UpstreamPricingLedgerEnabled || !s.UpstreamUsageSyncEnabled {
		return errors.New("渠道成本闭环必须同时开启上游使用日志与计价账本灰度闸门")
	}
	if len(s.ChannelCostClosureDomains) == 0 {
		return errors.New("渠道成本闭环必须配置非空 MONITOR_CHANNEL_COST_CLOSURE_DOMAINS 白名单")
	}
	if len(s.ChannelCostHMACKey) < 32 {
		return errors.New("MONITOR_CHANNEL_COST_HMAC_KEY 必须是至少 32 字节的独立固定密钥")
	}
	keyID := strings.TrimSpace(s.ChannelCostHMACKeyID)
	if keyID == "" || len(keyID) > 64 || !safeChannelCostKeyID(keyID) {
		return errors.New("MONITOR_CHANNEL_COST_HMAC_KEY_ID 必须是 1～64 字符的稳定标识")
	}
	for _, other := range []struct {
		name  string
		value string
	}{
		{"MONITOR_SESSION_SECRET", s.SessionSecret},
		{"MONITOR_UPSTREAM_CREDENTIAL_SECRET", s.UpstreamCredentialSecret},
		{"MONITOR_NGINX_EVIDENCE_HMAC_KEY", s.NginxEvidenceHMACKey},
		{"MONITOR_INGEST_TOKEN", s.IngestToken},
	} {
		if other.value != "" && s.ChannelCostHMACKey == other.value {
			return fmt.Errorf("MONITOR_CHANNEL_COST_HMAC_KEY 不得复用 %s", other.name)
		}
	}
	for _, domain := range s.ChannelCostClosureDomains {
		if !pricingLedgerDomainAllowed(s.UpstreamPricingLedgerDomains, domain) {
			return fmt.Errorf("渠道成本闭环域名 %q 不在计价账本白名单中", domain)
		}
	}
	return nil
}

func safeChannelCostKeyID(value string) bool {
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return false
	}
	return true
}

func validateUpstreamPricingLedgerSettings(s Settings) error {
	if !s.UpstreamPricingLedgerEnabled {
		return nil
	}
	if s.LocalSnapshotOnly {
		return errors.New("上游计价账本不能在本地快照只读模式开启")
	}
	if !s.UpstreamUsageSyncEnabled {
		return errors.New("MONITOR_UPSTREAM_PRICING_LEDGER_ENABLED=true 时必须同时开启上游使用日志灰度闸门")
	}
	if len(s.UpstreamPricingLedgerDomains) == 0 {
		return errors.New("上游计价账本必须配置非空 MONITOR_UPSTREAM_PRICING_LEDGER_DOMAINS 白名单")
	}
	if s.UpstreamPricingBackfillHoursPerRun < 1 || s.UpstreamPricingBackfillHoursPerRun > 6 {
		return errors.New("MONITOR_UPSTREAM_PRICING_BACKFILL_HOURS_PER_RUN 必须在 1～6 之间")
	}
	return nil
}

// validateUsageFactsSettings 把“页面已经要求只读本地事实”的配置意图设为
// fail-closed。若采集器未启用却允许进程继续启动，读取包装器会被迫回到旧的
// 生产 logs 路径；这类拼错开关不能靠运维观察才能发现。
func validateUsageFactsSettings(s Settings) error {
	if s.UsageFactsLocalReadOnly && !s.LocalSnapshotOnly {
		return errors.New("MONITOR_USAGE_FACTS_LOCAL_READ_ONLY 只能与 MONITOR_LOCAL_SNAPSHOT_ONLY=true 一起使用")
	}
	if s.UsageFactsFullHistoryEnabled {
		onlineWorker := s.UsageFactsEnabled && !s.LocalSnapshotOnly
		offlineSnapshot := s.LocalSnapshotOnly && s.UsageFactsLocalReadOnly && s.UsageFactsReadEnabled
		if !onlineWorker && !offlineSnapshot {
			return errors.New("MONITOR_USAGE_FACTS_FULL_HISTORY_ENABLED 需要在线 facts worker，或显式的本地全历史只读快照模式")
		}
	}
	if s.UsageFactsFullHistoryEnabled {
		if strings.ToLower(strings.TrimSpace(s.UsageFactsHistorySourceMode)) != "complete" {
			return errors.New("全历史 facts 必须显式确认 MONITOR_USAGE_FACTS_HISTORY_SOURCE_MODE=complete；来源归档不完整时拒绝启动")
		}
		epoch := strings.TrimSpace(s.UsageFactsHistorySourceEpoch)
		if epoch == "" || len(epoch) > 64 {
			return errors.New("全历史 facts 必须配置 1～64 字节的 MONITOR_USAGE_FACTS_HISTORY_SOURCE_EPOCH")
		}
	}
	if s.UsageFactsClassificationMigrationEnabled {
		if !s.UsageFactsEnabled || !s.UsageFactsFullHistoryEnabled || s.LocalSnapshotOnly {
			return errors.New("MONITOR_USAGE_FACTS_CLASSIFICATION_MIGRATION_ENABLED 只能在在线全历史 facts worker 模式开启")
		}
		if s.UsageFactsReadEnabled {
			return errors.New("分类迁移维护窗口必须先关闭 MONITOR_USAGE_FACTS_READ_ENABLED，拒绝边服务边改写共享事实")
		}
	}
	if !s.UsageFactsReadEnabled {
		return nil
	}
	if s.LocalSnapshotOnly {
		if !s.UsageFactsLocalReadOnly {
			return errors.New("本地快照切读必须同时设置 MONITOR_USAGE_FACTS_LOCAL_READ_ONLY=true")
		}
		return nil
	}
	if !s.UsageFactsEnabled {
		return errors.New("MONITOR_USAGE_FACTS_READ_ENABLED=true 时必须同时启用 MONITOR_USAGE_FACTS_ENABLED，已拒绝静默回扫生产 logs")
	}
	return nil
}

// Start 启动后台采样(生产库未连接则空操作)。ctx 取消时采样器退出。
func (m *Monitor) Start(ctx context.Context) {
	m.ctxMu.Lock()
	m.backgroundCtx = ctx
	m.ctxMu.Unlock()
	// 告警发送协程须先于任何可能触发告警的后台循环启动。
	m.startAlertOutbox(ctx)
	// 只读取已发布的迁移前快照文件，不触碰线上库；延迟启动，避开发布验收期。
	m.startDeferredSnapshotVerification(ctx)
	// 备份只读取 Monitor 自己的 SQLite，与是否连接 NewAPI 来源库无关。
	// 本机验收可用 MONITOR_STORE_BACKUP_ENABLED=false 显式关闭。
	m.startStoreMaintenance(ctx)
	m.startLocalStoreProbe(ctx)
	m.startNginxEvidenceMaintenance(ctx)
	m.startTokenMeteringMaintenance(ctx)
	m.startTokenDeliveryMaintenance(ctx)
	if m.cfg.GroupGovernanceEnabled {
		m.goSupervised(ctx, "group_governance_realtime", m.runGroupGovernanceRealtime)
	}
	go func() { // background-guard: only waits on shutdown and sets a flag
		select {
		case <-ctx.Done():
		case <-m.shutdownSignal():
		}
		m.shuttingDown.Store(true)
	}()
	if m.cfg.LocalSnapshotOnly {
		// 只核验已经挂载到本地的事实快照是否可读；不启动任何会访问主站、上游、
		// AWS 或公网的后台任务。这样本地容器可以作为真正的离线验收环境。
		m.startUsageFactsSync(ctx)
		return
	}
	// 已发布 facts 的可读性只依赖本地 SQLite；即使此刻
	// MySQL 拒绝连接，也应先恢复本地读水位。
	if m.cfg.UsageFactsEnabled || m.cfg.UsageFactsReadEnabled {
		m.refreshUsageFactsReadiness(ctx, time.Now())
	}
	if m.cfg.NginxEnabled {
		m.startNginxMaintenance(ctx)
	}
	if m.cfg.InfraEnabled {
		m.goGuarded("infra_start", func() { m.startInfra(ctx) })
	}
	m.startCloudWatchPreRoute(ctx)
	m.startEgressTimeoutWatch(ctx)
	m.startCloudWatchNginx(ctx)
	if ecsLogRuntimeEnabled(m.cfg) {
		m.goSupervised(ctx, "ecs_log_discovery", m.startECSLogDiscovery)
		if m.cfg.ECSArchiveEnabled {
			m.goSupervised(ctx, "ecs_archive_recovery", m.startECSArchiveRecovery)
		}
	}
	m.startHKUsageImport(ctx)
	m.startSourceSupervisor(ctx)
}

func (m *Monitor) taskContext() context.Context {
	m.ctxMu.RLock()
	ctx := m.backgroundCtx
	m.ctxMu.RUnlock()
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

type backgroundSourcePriority uint8

const (
	backgroundSourceHigh backgroundSourcePriority = iota
	backgroundSourceLow
	// backgroundSourceCritical is the per-minute monitoring lane: the main
	// minute sampler, token sampler and channel refresh. It is served before
	// high. Production 2026-11-17: at minute :10 the Usage facts raw live Tail
	// runs back-to-back high-lane queries for up to 4 minutes; the minute
	// sampler (also high, no ordering among high waiters) lost the races until
	// its 20s budget ran out while the replica sat at 7% CPU.
	backgroundSourceCritical
)

// backgroundSourceLowStarvation lets the head of the low queue claim the slot
// ahead of high waiters once it has waited this long. Without it a sustained
// high burst (Usage facts live Tail) shut the low lane out past its 60s budget
// (username directory sync, stability backfill). Critical waiters still go
// first, and the claim is one bounded query.
var backgroundSourceLowStarvation = 30 * time.Second

// acquireBackgroundSource is the default high-priority lane used by sampler
// and Usage facts Tail. Stability migration must call the explicit low lane.
func (m *Monitor) acquireBackgroundSource(ctx context.Context) (func(), error) {
	return m.acquireBackgroundSourcePriority(ctx, backgroundSourceHigh)
}

func (m *Monitor) acquireBackgroundSourceLow(ctx context.Context) (func(), error) {
	return m.acquireBackgroundSourcePriority(ctx, backgroundSourceLow)
}

func (m *Monitor) acquireBackgroundSourceCritical(ctx context.Context) (func(), error) {
	return m.acquireBackgroundSourcePriority(ctx, backgroundSourceCritical)
}

func (m *Monitor) acquireBackgroundSourcePriority(ctx context.Context, priority backgroundSourcePriority) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !m.sourceAccessAllowed() {
		return nil, errSourceNotReady
	}
	m.backgroundSourceScheduleMu.Lock()
	m.ensureBackgroundSourceNotifyLocked()
	var ticket uint64
	enqueued := time.Now()
	switch priority {
	case backgroundSourceCritical:
		m.backgroundSourceCriticalWaiters++
	case backgroundSourceHigh:
		m.backgroundSourceHighWaiters++
	default:
		m.backgroundSourceLowWaiters++
		m.backgroundSourceNextTicket++
		ticket = m.backgroundSourceNextTicket
		m.backgroundSourceLowQueue = append(m.backgroundSourceLowQueue, ticket)
		m.backgroundSourceLowSince = append(m.backgroundSourceLowSince, enqueued)
	}
	m.signalBackgroundSourceLocked()
	m.backgroundSourceScheduleMu.Unlock()
	registered := true
	unregisterLocked := func() {
		switch priority {
		case backgroundSourceCritical:
			m.backgroundSourceCriticalWaiters--
		case backgroundSourceHigh:
			m.backgroundSourceHighWaiters--
		default:
			m.backgroundSourceLowWaiters--
			for i, queued := range m.backgroundSourceLowQueue {
				if queued == ticket {
					m.backgroundSourceLowQueue = append(m.backgroundSourceLowQueue[:i], m.backgroundSourceLowQueue[i+1:]...)
					m.backgroundSourceLowSince = append(m.backgroundSourceLowSince[:i], m.backgroundSourceLowSince[i+1:]...)
					break
				}
			}
		}
		registered = false
	}
	unregister := func() {
		if !registered {
			return
		}
		m.backgroundSourceScheduleMu.Lock()
		unregisterLocked()
		m.signalBackgroundSourceLocked()
		m.backgroundSourceScheduleMu.Unlock()
	}

	for {
		m.backgroundSourceScheduleMu.Lock()
		m.ensureBackgroundSourceNotifyLocked()
		if err := ctx.Err(); err != nil {
			unregisterLocked()
			m.signalBackgroundSourceLocked()
			m.backgroundSourceScheduleMu.Unlock()
			return nil, err
		}
		if !m.sourceAccessAllowed() {
			unregisterLocked()
			m.signalBackgroundSourceLocked()
			m.backgroundSourceScheduleMu.Unlock()
			return nil, errSourceNotReady
		}
		now := time.Now()
		startAt := m.backgroundSourceStartAtLocked(priority)
		canClaim := !m.backgroundSourceActive && !now.Before(startAt)
		var starvedAt time.Time
		switch priority {
		case backgroundSourceHigh:
			// High yields to critical waiters and to a starved low head;
			// otherwise a releasing high holder re-claims before the low
			// head wakes, and the low lane never gets a turn.
			if m.backgroundSourceCriticalWaiters > 0 || m.backgroundSourceLowHeadStarvedLocked(now) {
				canClaim = false
			}
		case backgroundSourceLow:
			head := len(m.backgroundSourceLowQueue) > 0 && m.backgroundSourceLowQueue[0] == ticket
			starvedAt = enqueued.Add(backgroundSourceLowStarvation)
			starved := head && !now.Before(starvedAt)
			if !head || m.backgroundSourceCriticalWaiters > 0 || (m.backgroundSourceHighWaiters > 0 && !starved) {
				canClaim = false
			}
		}
		if canClaim {
			m.backgroundSourceActive = true
			unregisterLocked()
			m.backgroundSourceLastStart.Store(now.UnixNano())
			m.backgroundSourceStarts.Add(1)
			m.signalBackgroundSourceLocked()
			m.backgroundSourceScheduleMu.Unlock()

			var once sync.Once
			return func() {
				once.Do(func() {
					m.backgroundSourceScheduleMu.Lock()
					m.backgroundSourceActive = false
					m.signalBackgroundSourceLocked()
					m.backgroundSourceScheduleMu.Unlock()
				})
			}, nil
		}
		notify := m.backgroundSourceNotify
		wait := time.Until(startAt)
		// A high waiter re-checks when the low head turns starved.
		if priority == backgroundSourceHigh && len(m.backgroundSourceLowSince) > 0 {
			if until := m.backgroundSourceLowSince[0].Add(backgroundSourceLowStarvation).Sub(now); until > 0 && (wait <= 0 || until < wait) {
				wait = until
			}
		}
		// A low head blocked only by high waiters re-checks when it turns
		// starved, even if no release happens to wake it.
		if priority == backgroundSourceLow && !starvedAt.IsZero() && now.Before(starvedAt) {
			if untilStarved := starvedAt.Sub(now); wait <= 0 || untilStarved < wait {
				wait = untilStarved
			}
		}
		m.backgroundSourceScheduleMu.Unlock()

		if err := waitForBackgroundSourceChange(ctx, notify, wait); err != nil {
			unregister()
			return nil, err
		}
	}
}

// backgroundSourceLowHeadStarvedLocked reports whether the head of the low
// queue has waited past backgroundSourceLowStarvation. Caller holds
// backgroundSourceScheduleMu.
func (m *Monitor) backgroundSourceLowHeadStarvedLocked(now time.Time) bool {
	return len(m.backgroundSourceLowSince) > 0 && !now.Before(m.backgroundSourceLowSince[0].Add(backgroundSourceLowStarvation))
}

func (m *Monitor) backgroundSourceMinStartInterval() time.Duration {
	ms := m.cfg.BackgroundSourceMinStartIntervalMS
	// 直接构造 Settings{} 的单元测试保持零等待；LoadSettings 为真实进程
	// 提供 2000ms 默认值。负值同样只作为测试中的显式禁用值。
	if ms <= 0 {
		return 0
	}
	if ms > 60000 {
		ms = 60000
	}
	return time.Duration(ms) * time.Millisecond
}

func (m *Monitor) backgroundSourceStartAtLocked(priority backgroundSourcePriority) time.Time {
	var startAt time.Time
	if last := m.backgroundSourceLastStart.Load(); last > 0 {
		startAt = time.Unix(0, last).Add(m.backgroundSourceMinStartInterval())
	}
	// Stability's source-duty cooldown protects the source from bulk traffic,
	// but it must not make a fresh Tail/sampler query wait for a 2–32 second
	// low-priority cooldown. Both priorities still obey the global start spacing.
	if priority == backgroundSourceLow && m.stabilitySourceNotBefore.After(startAt) {
		startAt = m.stabilitySourceNotBefore
	}
	return startAt
}

func waitForBackgroundSourceChange(ctx context.Context, notify <-chan struct{}, wait time.Duration) error {
	if wait <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-notify:
			return nil
		}
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-notify:
		return nil
	case <-timer.C:
		return nil
	}
}

func (m *Monitor) ensureBackgroundSourceNotifyLocked() {
	if m.backgroundSourceNotify == nil {
		m.backgroundSourceNotify = make(chan struct{})
	}
}

func (m *Monitor) signalBackgroundSourceLocked() {
	m.ensureBackgroundSourceNotifyLocked()
	close(m.backgroundSourceNotify)
	m.backgroundSourceNotify = make(chan struct{})
}

// deferBackgroundSourceStart is called by Stability before releasing the
// single source gate. The duty window applies only to low-priority bulk work;
// Tail and sampler may run at the next global min-start-spacing window.
func (m *Monitor) deferBackgroundSourceStart(delay time.Duration) {
	if delay <= 0 {
		return
	}
	m.backgroundSourceScheduleMu.Lock()
	next := time.Now().Add(delay)
	if next.After(m.stabilitySourceNotBefore) {
		m.stabilitySourceNotBefore = next
		m.signalBackgroundSourceLocked()
	}
	m.backgroundSourceScheduleMu.Unlock()
}

func (m *Monitor) backgroundSourceWaiterCounts() (high, low int) {
	m.backgroundSourceScheduleMu.Lock()
	high, low = m.backgroundSourceHighWaiters, m.backgroundSourceLowWaiters
	m.backgroundSourceScheduleMu.Unlock()
	return
}

// Enabled 报告生产库是否已连通。
func (m *Monitor) Enabled() bool { return m.prodDB != nil }

// Close 释放来源库、本地两份 SQLite、可选缓存与 HTTP 空闲连接。
// 独立事实库与主库可能指向同一连接（测试/兼容模式），因此只关闭一次。
// monitorCloseBudget bounds Close. Compose gives 40 s (stop_grace_period) for
// the 5 s HTTP shutdown plus Close; keep a margin for the final DB close.
var monitorCloseBudget = 30 * time.Second

func closeStageContext(deadline time.Time, limit time.Duration) (context.Context, context.CancelFunc) {
	if d := time.Now().Add(limit); d.Before(deadline) {
		deadline = d
	}
	return context.WithDeadline(context.Background(), deadline)
}

// waitGroupUntil waits for wg until the deadline. On timeout the waiting
// goroutine stays until wg finishes; Close only runs once per process.
func waitGroupUntil(wg *sync.WaitGroup, deadline time.Time) bool {
	done := make(chan struct{})
	go func() { // background-guard: only waits on a WaitGroup
		wg.Wait()
		close(done)
	}()
	return waitSourceDoneUntil(done, deadline)
}

func (m *Monitor) Close() {
	m.closeOnce.Do(func() {
		m.shuttingDown.Store(true)
		close(m.shutdownSignal())
		// One budget for the whole sequence. The stages used to wait one after
		// another (5+5+unbounded+35+20 s), past the 40 s stop grace that also
		// covers the 5 s HTTP shutdown before Close; SIGKILL then skipped the
		// orderly close. A stage that misses the deadline keeps the existing
		// "leave DB/lease open until the process exits" behavior.
		deadline := time.Now().Add(monitorCloseBudget)
		billStopCtx, billStopCancel := closeStageContext(deadline, 5*time.Second)
		billStopped := m.stopPortalBillTasks(billStopCtx)
		billStopCancel()
		if !billStopped {
			slog.Error("客户账单生成任务未按时退出，保留数据库连接等待进程退出")
			return
		}
		giftStopCtx, giftStopCancel := closeStageContext(deadline, 5*time.Second)
		giftStopped := m.financeGiftTask.shutdown(giftStopCtx)
		giftStopCancel()
		if !giftStopped {
			slog.Error("本地赠送交接任务未按时退出，保留数据库连接等待进程退出")
			return
		}
		m.investigationMu.Lock()
		for _, task := range m.investigationTasks {
			if task != nil && task.Cancel != nil && (task.Status == "queued" || task.Status == "running" || task.Status == "pending_delivery") {
				task.Cancel()
			}
		}
		m.investigationMu.Unlock()
		if !waitGroupUntil(&m.investigationWG, deadline) {
			slog.Error("排障调查任务未按时退出，保留数据库连接等待进程退出")
			return
		}
		financeStopCtx, financeStopCancel := closeStageContext(deadline, financeReportBuildTimeout+5*time.Second)
		financeStopped := m.financeAsyncQueue.shutdown(financeStopCtx)
		financeStopCancel()
		if !financeStopped {
			slog.Error("经营核算任务未按时退出，保留数据库连接等待进程退出")
			return
		}
		if !m.stopAndWaitSourceUntil(deadline) {
			// 有缺陷的 worker 忽略 cancel 时，不关闭它仍可能读写的
			// DB/HTTP 对象，也不释放 lease。容器将在 stop grace 内退出，
			// OS 统一回收；这比在进程尚活时制造跨 epoch/跨实例重叠安全。
			return
		}
		if m.usageCache != nil {
			m.usageCache.Close()
		}
		if m.upstreamClient != nil {
			m.upstreamClient.CloseIdleConnections()
		}
		m.sourceQuarantineMu.Lock()
		if m.sourceQuarantinedLease != nil {
			_ = m.sourceQuarantinedLease.Release()
			m.sourceQuarantinedLease = nil
		}
		m.sourceQuarantineMu.Unlock()
		if m.prodDB != nil {
			_ = m.prodDB.Close()
		}
		m.financeGiftEvidenceGuard.close()
		if m.usageFactsDB != nil && m.usageFactsDB != m.storeDB {
			if financeReader := m.financeFactsReadDB.Load(); financeReader != nil {
				if readDB, err := financeReader.DB(); err == nil {
					_ = readDB.Close()
				}
			}
			if usageReader := m.usageFactsReadDB.Load(); usageReader != nil {
				if readDB, err := usageReader.DB(); err == nil {
					_ = readDB.Close()
				}
			}
			if db, err := m.usageFactsDB.DB(); err == nil {
				_ = db.Close()
			}
		}
		if m.nginxEvidenceDB != nil && m.nginxEvidenceDB != m.storeDB && m.nginxEvidenceDB != m.usageFactsDB {
			if db, err := m.nginxEvidenceDB.DB(); err == nil {
				_ = db.Close()
			}
		}
		m.closeQueuedWriteStore()
		if m.storeDB != nil {
			if m.tokenReadDB != nil {
				if db, err := m.tokenReadDB.DB(); err == nil {
					_ = db.Close()
				}
			}
			if m.tokenDB != nil && m.tokenDB != m.storeDB {
				if statements, ok := m.tokenDB.ConnPool.(*gorm.PreparedStmtDB); ok {
					statements.Close()
				}
				if db, err := m.tokenDB.DB(); err == nil {
					_ = db.Close()
				}
			}
			if db, err := m.storeDB.DB(); err == nil {
				_ = db.Close()
			}
		}
	})
}

func (m *Monitor) shutdownSignal() chan struct{} {
	m.shutdownInitOnce.Do(func() { m.shutdown = make(chan struct{}) })
	return m.shutdown
}

// InfraEnabled 报告服务端监控页是否可读。生产主动采样由
// MONITOR_INFRA_ENABLED 单独控制；本机可只开放已落盘快照，不因页面验收
// 而启动 AWS/域名探测。所有采样与告警路径仍只检查 cfg.InfraEnabled。
func (m *Monitor) InfraEnabled() bool {
	return m.cfg.InfraEnabled || m.cfg.InfraSnapshotReadOnly
}

// ---- 页面数据结构 ----

// Summary 是某时间窗口的总体指标汇总(成功率、时延分位、错误构成等)。
type Summary struct {
	WindowMinutes int     `json:"window_minutes"`
	Total         int64   `json:"total"`
	Success       int64   `json:"success"`      // 干净成功
	Anomaly       int64   `json:"anomaly"`      // 异常(客户端断开等)
	Failed        int64   `json:"failed"`       // 错误(type=5)
	SuccessRate   float64 `json:"success_rate"` // 干净成功率(异常、错误都不算)
	AnomalyRate   float64 `json:"anomaly_rate"`
	ErrorRate     float64 `json:"error_rate"`
	// 交付异常明细(B 类)
	AnomalyBilled  int64   `json:"anomaly_billed"`
	AnomalyFree    int64   `json:"anomaly_free"`
	AnomalyStream  int64   `json:"anomaly_stream"`
	AnomalyCostUSD float64 `json:"anomaly_cost_usd"`
	AnomalyAvgWait float64 `json:"anomaly_avg_wait"`
	QPS            float64 `json:"qps"`
	AvgLatency     float64 `json:"avg_latency"`
	MaxLatency     int     `json:"max_latency"`
	P50            float64 `json:"p50"`
	P95            float64 `json:"p95"`
	P99            float64 `json:"p99"`
	// The ttft_* JSON names are retained for compatibility. Values are FRT:
	// NewAPI's first observed data event, not a verified model-token TTFT.
	TtftP50 float64 `json:"ttft_p50"` // FRT p50(秒)
	TtftP95 float64 `json:"ttft_p95"` // FRT p95(秒)
	TtftP99 float64 `json:"ttft_p99"` // FRT p99(秒)
	// TtftObserved 只统计有有效 FRT 的 type=2 请求；TtftOver3s 是严格
	// 超过 3000ms 的精确计数，不能从 2~5s 直方图桶反推。
	TtftObserved  int64   `json:"ttft_observed"`
	TtftOver3s    int64   `json:"ttft_over_3s"`
	TtftOver3sPct float64 `json:"ttft_over_3s_pct"`
	// Canonical FRT aliases. The ttft_* names above remain for API compatibility.
	FRTP50       float64 `json:"frt_p50"`
	FRTP95       float64 `json:"frt_p95"`
	FRTP99       float64 `json:"frt_p99"`
	FRTObserved  int64   `json:"frt_observed"`
	FRTOver3s    int64   `json:"frt_over_3s"`
	FRTOver3sPct float64 `json:"frt_over_3s_pct"`
	TokPerSec    float64 `json:"tok_per_sec"`
	Tokens       int64   `json:"tokens"`
	CostUSD      float64 `json:"cost_usd"`
	Err4xx       int64   `json:"err_4xx"`
	Err5xx       int64   `json:"err_5xx"`
	ErrTimeout   int64   `json:"err_timeout"`
	ErrOther     int64   `json:"err_other"`
	LatHist      []int64 `json:"lat_hist"`  // 总延迟分布:≤1/≤2/≤5/≤10/≤30/≤60/>60 秒
	TtftHist     []int64 `json:"ttft_hist"` // FRT 分布:≤.5/≤1/≤2/≤5/≤10/>10 秒
	FRTHist      []int64 `json:"frt_hist"`
}

// Row 是某维度取值(分组 / 渠道 / 模型)在窗口内的指标行,含迷你趋势与健康色标。
type Row struct {
	Key         string  `json:"key"`
	Label       string  `json:"label"`
	Total       int64   `json:"total"`
	Success     int64   `json:"success"`
	Anomaly     int64   `json:"anomaly"`
	Failed      int64   `json:"failed"`
	SuccessRate float64 `json:"success_rate"`
	AnomalyRate float64 `json:"anomaly_rate"`
	ErrorRate   float64 `json:"error_rate"`
	// 交付异常明细(B 类):三项互斥、之和 = Anomaly;金额只含 B1(零输出却已扣费)。
	AnomalyBilled  int64   `json:"anomaly_billed"`
	AnomalyFree    int64   `json:"anomaly_free"`
	AnomalyStream  int64   `json:"anomaly_stream"`
	AnomalyCostUSD float64 `json:"anomaly_cost_usd"`
	AnomalyAvgWait float64 `json:"anomaly_avg_wait"` // 秒;用户白等多久
	QPS            float64 `json:"qps"`
	AvgLatency     float64 `json:"avg_latency"`
	MaxLatency     int     `json:"max_latency"`
	P50            float64 `json:"p50"`
	P95            float64 `json:"p95"`
	P99            float64 `json:"p99"`
	// Legacy ttft_* JSON names are FRT (first observed data event), not a
	// verified first valid model token.
	TtftP50       float64 `json:"ttft_p50"`
	TtftP95       float64 `json:"ttft_p95"`
	TtftP99       float64 `json:"ttft_p99"`
	TtftObserved  int64   `json:"ttft_observed"`
	TtftOver3s    int64   `json:"ttft_over_3s"`
	TtftOver3sPct float64 `json:"ttft_over_3s_pct"`
	// Canonical FRT aliases. The ttft_* names above remain for API compatibility.
	FRTP50       float64     `json:"frt_p50"`
	FRTP95       float64     `json:"frt_p95"`
	FRTP99       float64     `json:"frt_p99"`
	FRTObserved  int64       `json:"frt_observed"`
	FRTOver3s    int64       `json:"frt_over_3s"`
	FRTOver3sPct float64     `json:"frt_over_3s_pct"`
	TokPerSec    float64     `json:"tok_per_sec"`
	Tokens       int64       `json:"tokens"`
	CostUSD      float64     `json:"cost_usd"`
	Err4xx       int64       `json:"err_4xx"`
	Err5xx       int64       `json:"err_5xx"`
	ErrTimeout   int64       `json:"err_timeout"`
	ErrOther     int64       `json:"err_other"`
	Health       string      `json:"health"`
	ErrorHealth  string      `json:"error_health"`  // 仅请求错误判级；Health 仍兼容异常成簇提示。
	AnomalyBurst bool        `json:"anomaly_burst"` // 异常成簇(连续/突增),需要关注
	Spark        []TimePoint `json:"spark"`         // 该维度最近若干分钟桶的成功/异常/失败,供迷你趋势
}

// TimePoint 是某分钟桶的成功 / 异常 / 失败计数,用于趋势与迷你图(sparkline)。
type TimePoint struct {
	Ts      int64 `json:"ts"`
	Success int64 `json:"success"`
	Anomaly int64 `json:"anomaly"`
	Failed  int64 `json:"failed"`
}

// TokenRow 是某令牌(API Key)在窗口内的指标行,回答"谁在制造错误 / 烧配额"。
type TokenRow struct {
	Key         string  `json:"key"`
	Total       int64   `json:"total"`
	Success     int64   `json:"success"`
	Anomaly     int64   `json:"anomaly"`
	Failed      int64   `json:"failed"`
	SuccessRate float64 `json:"success_rate"`
	AnomalyRate float64 `json:"anomaly_rate"`
	ErrorRate   float64 `json:"error_rate"`
	QPS         float64 `json:"qps"`
	Tokens      int64   `json:"tokens"`
	CostUSD     float64 `json:"cost_usd"`
	Health      string  `json:"health"`
}

// RejectionRow 是「前置拒绝」按 (原因 × 模型 × 分组) 聚合的一行,供「被拒请求」面板展示。
// 数据来自旁路采集器推送的 rejection_samples(new-api logs 表的盲区,如"无可用渠道")。
type RejectionRow struct {
	Reason string `json:"reason" gorm:"column:reason"`
	Model  string `json:"model" gorm:"column:model"`
	Group  string `json:"group" gorm:"column:group"`
	Count  int64  `json:"count" gorm:"column:count"`
}

// HourPoint 小时级序列点(长期趋势图)。
type HourPoint struct {
	Ts      int64 `json:"ts"`
	Success int64 `json:"success"`
	Anomaly int64 `json:"anomaly"`
	Failed  int64 `json:"failed"`
}

// PeriodStat 一个时间段的总览统计(同比环比用)。
type PeriodStat struct {
	Total       int64   `json:"total"`
	Failed      int64   `json:"failed"`
	SuccessRate float64 `json:"success_rate"`
	CostUSD     float64 `json:"cost_usd"`
}

// CompareStat 同比环比:近 24h vs 前 24h(环比) vs 上周同期(同比)。
type CompareStat struct {
	Now      PeriodStat `json:"now"`       // 近 24h
	Prev     PeriodStat `json:"prev"`      // 前 24h(环比基)
	LastWeek PeriodStat `json:"last_week"` // 上周同期(同比基)
}

// Snapshot 是一次完整看板快照:总览 + 分组 / 渠道 / 模型 / 令牌明细 + 趋势 + SLO + 同比环比。
type Snapshot struct {
	LocalSnapshotOnly   bool   `json:"local_snapshot_only"`
	View                string `json:"view"`
	FinalizationDelayed bool   `json:"finalization_delayed"`
	WindowFromTs        int64  `json:"window_from_ts"`
	WindowToTs          int64  `json:"window_to_ts"`
	WindowMinutes       int    `json:"window_minutes"`
	GeneratedAt         string `json:"generated_at"`
	SamplingActive      bool   `json:"sampling_active"`
	DataAgeSec          int64  `json:"data_age_sec"`
	DataComplete        bool   `json:"data_complete"`
	// RequestsComplete and TTFTComplete are intentionally separate. A request
	// window may be fully finalized while historical rows still lack the exact
	// TTFT projection; that must not be exposed as a fast-request result.
	RequestsComplete bool                      `json:"requests_complete"`
	TTFTComplete     bool                      `json:"ttft_complete"`
	FRTComplete      bool                      `json:"frt_complete"`
	CoverageFromTs   int64                     `json:"coverage_from_ts,omitempty"`
	CoverageToTs     int64                     `json:"coverage_to_ts,omitempty"`
	Summary          Summary                   `json:"summary"`
	ByGroup          []Row                     `json:"by_group"`
	ByChannel        []Row                     `json:"by_channel"`
	ByModel          []Row                     `json:"by_model"`
	DimensionLimits  map[string]DimensionLimit `json:"dimension_limits,omitempty"`
	ByToken          []TokenRow                `json:"by_token"`
	Trend            []TimePoint               `json:"trend"`
	SLO              SLOStatus                 `json:"slo"`
	Compare          CompareStat               `json:"compare"`
	CompareAvailable bool                      `json:"compare_available"`
	Rejections       []RejectionRow            `json:"rejections"`     // 前置拒绝(采集器旁路采集,logs 盲区)
	RejectEnabled    bool                      `json:"reject_enabled"` // 超管是否开启「被拒请求」面板
}

// attachSpark 给每行挂上对应维度取值的分钟桶时序。Spark 还用于
// AnomalyBurst 健康升级，因此读取失败必须阻止快照声称完整。
func (m *Monitor) attachSpark(rows []Row, dimCol string, since, until int64, windowMinutes int) error {
	return m.attachSparkForScope(rows, dimCol, since, until, windowMinutes, metricCurrentRoutes)
}

func (m *Monitor) attachSparkForScope(rows []Row, dimCol string, since, until int64, windowMinutes int, scope metricReadScope) error {
	series, err := m.storeDimSeriesRangeForScope(dimCol, since, until, windowMinutes, scope)
	if err != nil {
		return err
	}
	for i := range rows {
		if s := series[rows[i].Key]; s != nil {
			rows[i].Spark = s
			rows[i].AnomalyBurst = anomalyBurst(s, 3)
			// 异常成簇 → 至少升到"关注"(黄);错误已驱动的 bad 不降级。
			if rows[i].AnomalyBurst && rows[i].Health == "good" {
				rows[i].Health = "warn"
			}
		}
	}
	return nil
}

// anomalyBurst 判断异常是否"成簇/连续":连续 ≥n 个采样桶都有异常。
// 单个/零散异常(网络抖动)不算;持续多桶出现才算需要关注。看板用默认 3,报警用配置值。
func anomalyBurst(spark []TimePoint, n int) bool {
	if n < 1 {
		n = 3
	}
	run := 0
	for _, p := range spark {
		if p.Anomaly > 0 {
			run++
			if run >= n {
				return true
			}
		} else {
			run = 0
		}
	}
	return false
}

func health(total int64, r float64) string {
	if total < minSample {
		return "nosample"
	}
	switch {
	case r >= 99:
		return "good"
	case r >= 95:
		return "warn"
	default:
		return "bad"
	}
}

func rate(success, total int64) float64 {
	if total == 0 {
		return 0
	}
	return float64(success) / float64(total) * 100
}

// clearTTFT removes the projection from a snapshot when its independent
// coverage proof is incomplete.  Request facts remain available, but callers
// must not mistake a partial/legacy TTFT histogram for a complete fast-request
// distribution.  The model-statistics and stability endpoints apply the same
// rule in their renderers.
func clearTTFT(summary *Summary, rows ...[]Row) {
	if summary != nil {
		summary.TtftP50 = 0
		summary.TtftP95 = 0
		summary.TtftP99 = 0
		summary.TtftObserved = 0
		summary.TtftOver3s = 0
		summary.TtftOver3sPct = 0
		summary.TtftHist = []int64{}
		summary.FRTHist = []int64{}
		summary.FRTP50, summary.FRTP95, summary.FRTP99 = 0, 0, 0
		summary.FRTObserved, summary.FRTOver3s, summary.FRTOver3sPct = 0, 0, 0
	}
	for _, group := range rows {
		for i := range group {
			group[i].TtftP50 = 0
			group[i].TtftP95 = 0
			group[i].TtftP99 = 0
			group[i].TtftObserved = 0
			group[i].TtftOver3s = 0
			group[i].TtftOver3sPct = 0
			group[i].FRTP50, group[i].FRTP95, group[i].FRTP99 = 0, 0, 0
			group[i].FRTObserved, group[i].FRTOver3s, group[i].FRTOver3sPct = 0, 0, 0
		}
	}
}

// syncSnapshotFRTAliases publishes the canonical FRT vocabulary while keeping
// historical ttft_* JSON names for existing clients. The values are sourced
// from other.frt and therefore do not claim first-valid-token semantics.
func syncSnapshotFRTAliases(summary *Summary, rows ...[]Row) {
	if summary != nil {
		summary.FRTP50, summary.FRTP95, summary.FRTP99 = summary.TtftP50, summary.TtftP95, summary.TtftP99
		summary.FRTObserved, summary.FRTOver3s, summary.FRTOver3sPct = summary.TtftObserved, summary.TtftOver3s, summary.TtftOver3sPct
		summary.FRTHist = append([]int64(nil), summary.TtftHist...)
	}
	for _, group := range rows {
		for i := range group {
			group[i].FRTP50, group[i].FRTP95, group[i].FRTP99 = group[i].TtftP50, group[i].TtftP95, group[i].TtftP99
			group[i].FRTObserved, group[i].FRTOver3s, group[i].FRTOver3sPct = group[i].TtftObserved, group[i].TtftOver3s, group[i].TtftOver3sPct
		}
	}
}

type snapshotCacheKey struct {
	Minutes  int
	Observed bool
	Scope    metricReadScope
}

// GetSnapshot retains the operational policy used by alerts. Dashboard reads
// use getSnapshotView; scope and view are both isolated in the local cache.
func (m *Monitor) GetSnapshot(windowMinutes int, nowUnix int64) (*Snapshot, error) {
	return m.getSnapshotForScope(windowMinutes, nowUnix, false, metricCurrentRoutes)
}

func (m *Monitor) getSnapshotView(windowMinutes int, nowUnix int64, observed bool) (*Snapshot, error) {
	return m.getSnapshotForScope(windowMinutes, nowUnix, observed, metricRecordedTraffic)
}

func (m *Monitor) getSnapshotForScope(windowMinutes int, nowUnix int64, observed bool, scope metricReadScope) (*Snapshot, error) {
	if windowMinutes <= 0 {
		windowMinutes = 60
	}
	m.snapMu.Lock()
	defer m.snapMu.Unlock()
	if m.snapCache == nil {
		m.snapCache = map[snapshotCacheKey]cachedSnap{}
	}
	key := snapshotCacheKey{Minutes: windowMinutes, Observed: observed, Scope: scope}
	if c, ok := m.snapCache[key]; ok && nowUnix-c.at < snapCacheTTL {
		return c.snap, nil
	}
	snap, err := m.computeSnapshotForScope(windowMinutes, nowUnix, observed, scope)
	if err != nil {
		return nil, err
	}
	m.snapCache[key] = cachedSnap{snap: snap, at: nowUnix}
	return snap, nil
}

func (m *Monitor) computeSnapshot(windowMinutes int, nowUnix int64) (*Snapshot, error) {
	return m.computeSnapshotForScope(windowMinutes, nowUnix, false, metricCurrentRoutes)
}

func (m *Monitor) computeSnapshotForScope(windowMinutes int, nowUnix int64, observed bool, scope metricReadScope) (*Snapshot, error) {
	if windowMinutes <= 0 {
		windowMinutes = 60
	}
	until := metricFinalizeTarget(nowUnix)
	view := "finalized"
	var coverage MetricFinalizeState
	coverageErr := m.storeDB.First(&coverage, "id = ?", 1).Error
	validCoverage := coverageErr == nil && coverage.SemanticsVersion == stabilityTrafficClassificationVersion && coverage.CoverageFromTs > 0
	if observed {
		view = "observed"
		until = nowUnix / 60 * 60
	} else if validCoverage && coverage.NextTs > coverage.CoverageFromTs {
		// Publish the latest actually signed window, even between finalizer
		// turns. A moving wall-clock deadline must not revoke a signed result.
		until = min(until, coverage.NextTs/60*60)
	}
	since := until - int64(windowMinutes)*60
	windowSec := float64(windowMinutes) * 60
	requestsComplete := validCoverage && coverage.CoverageFromTs <= since && coverage.NextTs >= until
	ttftComplete := validCoverage && coverage.TTFTSemanticsVersion == ttftCoverageSemanticsVersion &&
		coverage.TTFTCoverageFromTs > 0 && coverage.TTFTCoverageFromTs <= since && coverage.TTFTCoverageThroughTs >= until
	if ttftComplete {
		// A newly-created/current finalize row can coexist with historical
		// minute rows written before the TTFT columns existed. Inspect the rows
		// themselves so that the watermark cannot certify missing samples.
		ttftComplete = capacityTTFTRowsComplete(context.Background(), m.storeDB, since, until)
	}
	// DataComplete keeps the historical combined meaning used by the page,
	// while the two component flags let callers distinguish a complete request
	// window from an incomplete TTFT projection. TTFT is never inferred as
	// complete merely because request facts are complete.
	coverageComplete := requestsComplete && ttftComplete
	coverageFrom, coverageTo := coverage.CoverageFromTs, min(coverage.NextTs, until)
	if !validCoverage {
		coverageFrom, coverageTo = 0, 0
	}
	if !requestsComplete && !observed {
		lastBucket := m.storeFreshness()
		age := int64(-1)
		if lastBucket > 0 {
			age = max(int64(0), nowUnix-(lastBucket+60))
		}
		return &Snapshot{
			LocalSnapshotOnly: m.cfg.LocalSnapshotOnly,
			View:              view, WindowFromTs: since, WindowToTs: until,
			WindowMinutes: windowMinutes, GeneratedAt: time.Unix(nowUnix, 0).Format("2006-01-02 15:04:05"),
			SamplingActive: age >= 0 && m.LastSampleRun() > nowUnix-int64(m.cfg.SampleSeconds)*3,
			DataAgeSec:     age, DataComplete: false, RequestsComplete: false, TTFTComplete: false,
			CoverageFromTs: coverageFrom, CoverageToTs: coverageTo,
			// The dashboard renders these fields even while a historical coverage
			// migration is in progress. Keep the JSON collection contract stable:
			// [] means "no publishable rows yet"; null is not a collection and used
			// to make the browser fail on Array.map.
			ByGroup:    []Row{},
			ByChannel:  []Row{},
			ByModel:    []Row{},
			ByToken:    []TokenRow{},
			Trend:      []TimePoint{},
			Rejections: []RejectionRow{},
		}, nil
	}

	sum, err := m.storeSummaryRangeForScope(since, until, windowSec, scope)
	if err != nil {
		return nil, err
	}
	grp, err := m.storeDimRangeForScope("grp", since, until, windowSec, scope)
	if err != nil {
		return nil, err
	}
	ch, err := m.storeDimRangeForScope("channel_id", since, until, windowSec, scope)
	if err != nil {
		return nil, err
	}
	chMap := m.channelNames()
	for i := range ch {
		if name := chMap[ch[i].Key]; name != "" {
			ch[i].Label = "#" + ch[i].Key + " " + name
		} else {
			ch[i].Label = "#" + ch[i].Key
		}
	}
	md, err := m.storeDimRangeForScope("model_name", since, until, windowSec, scope)
	if err != nil {
		return nil, err
	}
	var dimensionLimits map[string]DimensionLimit
	if scope == metricRecordedTraffic {
		dimensionLimits = make(map[string]DimensionLimit, 3)
		grp, dimensionLimits["group"] = limitModelDimension(grp)
		ch, dimensionLimits["channel"] = limitModelDimension(ch)
		md, dimensionLimits["model"] = limitModelDimension(md)
	}
	trend, err := m.storeTrendRangeForScope(since, until, windowMinutes, scope)
	if err != nil {
		return nil, err
	}
	// 给每行挂上迷你趋势(sparkline)序列
	if err := m.attachSparkForScope(grp, "grp", since, until, windowMinutes, scope); err != nil {
		return nil, err
	}
	if err := m.attachSparkForScope(ch, "channel_id", since, until, windowMinutes, scope); err != nil {
		return nil, err
	}
	if err := m.attachSparkForScope(md, "model_name", since, until, windowMinutes, scope); err != nil {
		return nil, err
	}

	tokens, terr := m.storeTokensRange(since, until, windowSec)
	if terr != nil {
		return nil, terr
	}
	ac := m.loadAlertConfig()
	slo := SLOStatus{}
	compareFrom, _ := metricCompareRange(nowUnix)
	compareAvailable := false
	if !observed && until >= metricFinalizeTarget(nowUnix)-metricFinalizeRunEverySec {
		slo = m.computeSLO(ac, nowUnix)
		compareAvailable, _, _ = m.metricHourWindowCoverage(compareFrom, nowUnix)
	}
	compare := CompareStat{}
	if compareAvailable {
		compare, err = m.storeCompareE(nowUnix)
		if err != nil {
			return nil, err
		}
	}
	var rejections []RejectionRow
	if ac.RejectPanelEnabled { // 关闭时不查、不下发,面板隐藏
		rejections = m.storeRejectionsRange(since, until)
	}

	lastBucket := m.storeFreshness()
	liveAvailable := lastBucket > 0
	// data_age_sec 表达这份签收快照的截止时间，不能用更新的
	// provisional 采样冒充快照新鲜度。
	age := max(int64(0), nowUnix-until)
	if observed {
		age = -1
		if liveAvailable {
			age = max(int64(0), nowUnix-(lastBucket+60))
		}
	}
	sum.WindowMinutes = windowMinutes
	publishedTTFTComplete := ttftComplete && !observed
	if !publishedTTFTComplete {
		clearTTFT(sum, grp, ch, md)
	}
	syncSnapshotFRTAliases(sum, grp, ch, md)

	return &Snapshot{
		LocalSnapshotOnly: m.cfg.LocalSnapshotOnly,
		View:              view, WindowFromTs: since, WindowToTs: until,
		FinalizationDelayed: !observed && metricFinalizeTarget(nowUnix)-until > metricFinalizeRunEverySec,
		WindowMinutes:       windowMinutes,
		GeneratedAt:         time.Unix(nowUnix, 0).Format("2006-01-02 15:04:05"),
		// 查询成功但本地从未形成过任何事实，不能向用户表达成“采样正常”。
		// 这既覆盖新环境尚无流量，也能把迁库/权限错误造成的空结果显式暴露出来。
		SamplingActive:   liveAvailable && m.LastSampleRun() > nowUnix-int64(m.cfg.SampleSeconds)*3,
		DataAgeSec:       age,
		DataComplete:     coverageComplete && !observed,
		RequestsComplete: requestsComplete && !observed,
		TTFTComplete:     publishedTTFTComplete,
		FRTComplete:      publishedTTFTComplete,
		CoverageFromTs:   coverageFrom,
		CoverageToTs:     coverageTo,
		Summary:          *sum,
		ByGroup:          grp,
		ByChannel:        ch,
		ByModel:          md,
		DimensionLimits:  dimensionLimits,
		ByToken:          tokens,
		Trend:            trend,
		SLO:              slo,
		Compare:          compare,
		CompareAvailable: compareAvailable,
		Rejections:       rejections,
		RejectEnabled:    ac.RejectPanelEnabled,
	}, nil
}
