package monitor

// 客户排障先使用文档规则表，分别输出明确原因、责任方和仍需补取的证据。
// 原文事实与规则结论同时保留。未命中文档的记录沿用下面的历史推断兜底；
// 共享统计读取的错误码映射保持原口径，不使用客户排障专用规则表。

import (
	"regexp"
	"strconv"
	"strings"
)

// 责任方取值。闭集，不接受其它值。
const (
	faultUpstream   = "upstream"   // 上游（含上游的上游）
	faultOurs       = "ours"       // 我方（Monitor / new-api / 渠道配置 / 限流阈值）
	faultDownstream = "downstream" // 下游（客户的请求或客户端行为）
	faultUnknown    = "unknown"    // 待判：证据不足，**必须保留这一档**
)

// 可信度取值。样本量少的映射必须标出来，不能与高置信的混在一起显示。
const (
	faultConfHigh = "high" // 判据明确且实测样本充足
	faultConfMid  = "mid"  // 判据合理但存在其它解释
	faultConfLow  = "low"  // 样本不足或判据本身模糊
	faultConfNone = "none" // 待判专用
)

// logChainStatusCodeRe 从错误原文里取 HTTP 状态码。
// new-api 把上游响应写成 "status_code=503, ..." 的形式。
var logChainStatusCodeRe = regexp.MustCompile(`status_code=(\d{3})`)

// logChainFaultFromUpstream 判断这条错误消息**是不是上游返回的**。
//
// ★ 这是本文件最关键的一条判据，也是我在评估阶段连错三次才找到的 ★
//
// new-api 把上游响应原样抄进 content，并以 "status_code=" 开头；
// 它自己生成的消息没有这个前缀。分不清来源会导致最危险的一类误判：
//
//	status_code=404, Model "gpt-5.4" is not supported by any configured account in this group
//
// 这句话的口气像"我方没配"，实际是**上游**在说它没有可用账号。
// 2026-08-24 实测：这类消息 115 条，**无一例外都带 status_code 前缀**，
// 全部来自上游。若判成我方配置，人会去改自己的渠道配置，而问题在上游。
func logChainFaultFromUpstream(content string) bool {
	return strings.HasPrefix(content, "status_code=")
}

// ═══════════ 上游自己的失败分类（other.error_code）═══════════
//
// ★★ 这一层的证据强度高于状态码，也高于原文正则 ★★
//
// error_code 是 new-api **自己**对这次失败的分类，是它写下的原值——
// 而状态码映射与原文正则都是我方对文本的解读。同一个 HTTP 408 可能是上游渠道
// 超时、也可能是我方闸门中断，状态码分不开；error_code 直接说了是哪种。
//
// 判据来源：2026-08-28 生产实测近 3 天 1256 条 type=5 行逐类核对。
// 每条规则的注释里记了实测条数——那是判断可信度的唯一依据。
//
// ★ 一条关键前提，实测确认 ★
// 这 1256 条**全部**带 status_code= 前缀（from_ours = 0），即 error_code 一律
// 来自上游响应，不存在"我方 new-api 自己生成"的情形。因此 code 里的 user
// 指的是**我方在上游的账号**，不是我方客户——insufficient_user_quota 是
// 上游说我方账号余额不足，属我方问题。
//
// 若将来出现不带前缀的 error_code（我方自己分类），本表判据会失准：
// 那时 user 的所指会翻转成我方客户。故 logChainFaultByErrorCode 的调用处
// 加了来源门（requireUpstream），与本文件既有做法一致。
var logChainFaultByErrorCode = map[string]struct {
	fault      string
	confidence string
	why        string
}{
	// —— 明确指向上游 ——
	// 40 条，全部 status_code=408。上游明说是**它自己的渠道**响应超时，
	// 而 408 在状态码层是"待判"（分不清我方闸门还是上游超时）。
	"channel:response_time_exceeded": {faultUpstream, faultConfHigh,
		"上游明示其自身渠道响应超时（error_code=channel:response_time_exceeded），责任方在上游"},
	// 42 条（41 条 new_api_error + 1 条 openai_error），全部 status_code=500。
	// 上游的 new-api 连请求都没发出去——那是上游侧的分发失败。
	"do_request_failed": {faultUpstream, faultConfHigh,
		"上游未能向其渠道发出请求（error_code=do_request_failed），失败发生在上游侧"},
	// 20 条，全部 500。上游返回的响应体本身不合法。
	"bad_response_body": {faultUpstream, faultConfHigh,
		"上游返回的响应体不合法（error_code=bad_response_body），责任方在上游"},
	// 2 条，400。上游把失败明确归给了它的上游。
	"upstream_error": {faultUpstream, faultConfHigh,
		"上游明示错误来自其更上游（error_code=upstream_error）"},
	// 1 条，502。HTTP/2 流层错误，发生在与上游的连接上。
	"upstream_http2_stream_error": {faultUpstream, faultConfHigh,
		"与上游的 HTTP/2 流出错（error_code=upstream_http2_stream_error）"},
	// 1 条，500，claude_error。读流失败，样本极少故只给中可信度。
	"stream_read_error": {faultUpstream, faultConfMid,
		"读取上游流失败（error_code=stream_read_error）。样本仅 1 条，结论待更多数据验证"},
	// 1 条，403。上游的合规策略拦截，我方无法左右。
	"session_blocked_by_cyber_policy": {faultUpstream, faultConfMid,
		"上游合规策略拦截了会话（error_code=session_blocked_by_cyber_policy）。样本仅 1 条"},

	// —— 明确指向我方 ——
	// 4 条，全部 403。**注意语义**：这里的 user 是我方在上游的账号（见上方前提），
	// 上游在说"你的余额不够"，需要我方去上游充值，不是客户的问题。
	"insufficient_user_quota": {faultOurs, faultConfHigh,
		"上游报告我方账号额度不足（error_code=insufficient_user_quota），需到该上游充值"},
	// account_quota_exceeded is the upstream's explicit statement that the
	// account configured by this platform exceeded its quota. Keep it separate
	// from a provider-reported balance shortage so pages can show the account
	// owner and the original evidence precisely.
	"account_quota_exceeded": {faultOurs, faultConfHigh,
		"上游报告我方账号额度超限（error_code=account_quota_exceeded），需核对该上游账号额度"},
	// 2 条，429。上游对我方账号限流。可行动方在我方（降并发或申请提额），
	// 但也可能是上游限额过低，故给中可信度。
	"user:concurrency_limited": {faultOurs, faultConfMid,
		"上游对我方账号做了并发限流（error_code=user:concurrency_limited）。可降并发或向上游申请提额"},

	// —— 明确指向客户 ——
	// 20 条，全部 400。客户传的数组超长，请求本身不合法。
	"array_above_max_length": {faultDownstream, faultConfHigh,
		"客户请求中的数组超过长度上限（error_code=array_above_max_length），请求本身不合法"},
	// 1 条，400。参数值非法。样本少故中可信度。
	"invalid_value": {faultDownstream, faultConfMid,
		"客户请求参数值非法（error_code=invalid_value）。样本仅 1 条"},

	// ★ 以下三类**故意不判**，实测确认它们没有判别力 ★
	//
	//	unknown_error            490 条，状态码 400~524 全谱，原文也无线索
	//	bad_response_status_code 466 条，只是"上游返回了坏状态码"，判别力全在状态码本身
	//	                         → 留给状态码层，本层不插手
	//	model_not_found          166 条，可能是客户请求了不存在的模型、我方渠道配置
	//	                         过期、或上游下架了模型；三者措辞相同，无法区分
	//
	// 把它们写进本表会让"待判"变成"看似确定实则瞎猜"——那比不给结论更糟。
}

// logChainFaultMessageRule 按错误原文的语义归因。**必须在状态码之前判**：
// 上游会用 503/404 这种看起来像上游故障的状态码报告它自己的路由失败，
// 只看状态码会把语义完全不同的情况混为一谈。
type logChainFaultMessageRule struct {
	pattern *regexp.Regexp
	// requireUpstream 为 nil 表示不关心来源；非 nil 时必须与 status_code 前缀一致。
	requireUpstream *bool
	fault           string
	confidence      string
	why             string
}

func boolPtr(b bool) *bool { return &b }

// logChainFaultMessageRules 原文语义规则，**按顺序匹配，命中即返回**。
var logChainFaultMessageRules = []logChainFaultMessageRule{
	{
		// 上游（它自己也是中转站）说它没有可用账号/渠道支持该模型。
		// 2026-08-24 实测 115 条，全部带 status_code 前缀 → 全部来自上游。
		// 08-24 当天 114 条错误里 112 条是这一类，正是那天错误率从 0.3% 飙到 4.97% 的原因。
		//
		// 附带动作：我方渠道的 models 列表仍声明支持该模型（实测渠道 74/48 的 models
		// 里确有 gpt-5.4 且状态为启用），属"我方声明与上游实际能力不符"，需同步核对。
		// 但根因在上游——它不提供或账号池耗尽。
		pattern:         regexp.MustCompile(`(?i)not supported by any configured account|No available channel for model|no available upstream in group`),
		requireUpstream: boolPtr(true),
		fault:           faultUpstream,
		confidence:      faultConfHigh,
		why:             "上游报告它没有可用账号/渠道支持该模型（上游返回）。另需核对：我方渠道的模型列表仍声明支持它",
	},
	{
		// 同样措辞但**没有** status_code 前缀 → 是我方 new-api 自己的路由失败。
		// 实测数据里目前一条都没有，保留此条以防上游版本变化或我方行为改变。
		pattern:         regexp.MustCompile(`(?i)not supported by any configured account|No available channel for model|no available upstream in group`),
		requireUpstream: boolPtr(false),
		fault:           faultOurs,
		confidence:      faultConfHigh,
		why:             "我方路由失败：new-api 自己报告本分组无可用渠道（无 status_code 前缀，非上游返回）",
	},
	{
		// 我方超时闸门主动掐断。2026-08-24 实测 5 条，原文形如
		// "status_code=408, 响应时间 125.03s 超过阈值 120.00s"。
		// 责任方是我方——阈值是我方设的；但上游确实慢到了阈值附近，
		// 所以依据里同时给出两条线索，让人自己判断该调阈值还是换上游。
		// ★ 2026-08-28 补来源门。原先没有，导致 40 条被判错 ★
		//
		// 原注释举的例子是 "status_code=408, 响应时间 125.03s 超过阈值 120.00s"，
		// 并断言"责任方是我方——阈值是我方设的"。**那个断言错了**：
		// 带 status_code= 前缀说明这句话是上游说的，超的是**上游的**阈值。
		//
		// 决定性证据（生产实测）：这些行我方 use_time **全为 0**。
		// 若是我方闸门在 120s 掐断，use_time 应 ≈120；为 0 说明我方压根没观测到
		// 125.03s 这个时长——观测到它的是上游。且 other.error_code =
		// channel:response_time_exceeded，上游自己也指向它的渠道。
		//
		// 加门后这些行落到 error_code 层，判为上游（见 logChainFaultByErrorCode）。
		// 本规则保留，用于我方**自己**的闸门消息（无前缀那种）。
		//
		// 与验收报告 P2-03 同一类缺陷：同族规则里别人有来源门，这条漏了。
		pattern:         regexp.MustCompile(`超过阈值|exceeds threshold`),
		requireUpstream: boolPtr(false),
		fault:           faultOurs,
		confidence:      faultConfMid,
		why:             "我方超时闸门主动中断（响应时间超过我方设定阈值，且无 status_code 前缀即非上游返回）。可考虑调阈值或换更快的上游",
	},
	{
		// "全部上游暂时不可用"分不清：可能上游真的全挂，
		// 也可能我方熔断/健康检查把它们全禁用了。措辞不足以区分。
		pattern:    regexp.MustCompile(`(?i)All upstreams are temporarily unavailable`),
		fault:      faultUnknown,
		confidence: faultConfNone,
		why:        "全部上游不可用：可能上游确实全挂，也可能我方熔断将其全部禁用，措辞无法区分",
	},
	{
		// 上游明说是它自己的数据库/内部故障。实测原文（2026-08-22，2 条）：
		//   status_code=401, bad response status code 401,
		//   message: 无效的令牌，数据库查询出错，请联系管理员
		//
		// 状态码是 401（看起来像我方凭据问题），但原文说的是**上游的数据库查询出错**，
		// 并让我们联系管理员——责任方在上游。这正是"状态码不足以定责"的又一个实例，
		// 也是把 401 默认映射从"我方"改成"待判"的直接原因。
		// **必须带 requireUpstream=true**（验收报告 P2-03）：
		// "internal server error" / "database error" 这类措辞我方 new-api 也会产出。
		// 少了来源门，我方自身故障会被判成上游，运营据此去投诉上游而放过自己的问题。
		// 本文件上面两条规则都有这道门，这条漏了属实现不一致。
		pattern:         regexp.MustCompile(`数据库查询出错|database (query )?error|internal server error`),
		requireUpstream: boolPtr(true),
		fault:           faultUpstream,
		confidence:      faultConfMid,
		why:             "上游明示是其自身数据库/内部故障（上游返回且原文含相应措辞），责任方在上游",
	},
}

// logChainFaultStatusRule 状态码 → 责任方。**仅在原文语义规则未命中时使用。**
type logChainFaultStatusRule struct {
	fault      string
	confidence string
	why        string
}

// logChainFaultByStatus 状态码映射。confidence 反映实测样本量——
// 样本少的必须标 low，不能让人以为它和 502/503 一样可靠。
var logChainFaultByStatus = map[int]logChainFaultStatusRule{
	// 以下四个两天实测共 121 条，判据明确：上游网关/服务/超时类故障。
	502: {faultUpstream, faultConfHigh, "上游网关错误"},
	503: {faultUpstream, faultConfHigh, "上游服务不可用"},
	504: {faultUpstream, faultConfHigh, "上游网关超时"},
	524: {faultUpstream, faultConfHigh, "上游响应超时"},
	520: {faultUpstream, faultConfMid, "上游返回异常响应"},
	529: {faultUpstream, faultConfMid, "上游过载"},

	// 429 **不给结论**：可能是上游配额耗尽，也可能是我方限流配置或客户突发。
	// 两天实测 15 条，原文都是 "Upstream rate limit exceeded" —— 措辞指向上游，
	// 但无法排除我方阈值。要真正区分需要上游侧的配额数据（当前未采集）。
	429: {faultUnknown, faultConfNone, "限流：无法区分上游配额耗尽、我方限流配置与客户突发超额"},

	// 403/401 **不给结论**。这不是"样本少所以先猜一个"，而是原文本身不含判别信息：
	//
	//	status_code=403, bad response status code 403          ← 只有状态码，没有任何线索
	//
	// 鉴权失败有两种完全不同的成因，处置也不同：
	//   - 我方密钥失效/过期        → 换密钥
	//   - 上游主动封禁/风控拦截我们 → 联系上游
	// 原文里没有任何字段能区分这两者，**再多样本也不会变得可区分**——
	// 这类必须靠人去上游后台核对，规则给结论只会误导。
	//
	// 曾经把它们映射成"我方"（低可信度），实测发现那是错的：
	// 401 的真实原文是「无效的令牌，数据库查询出错，请联系管理员」——
	// 说的是**上游的数据库**出错，责任方在上游，与"我方凭据无效"正好相反。
	403: {faultUnknown, faultConfNone, "鉴权失败：原文不含判别信息，无法区分我方密钥失效与上游主动封禁，需到上游后台核对"},
	401: {faultUnknown, faultConfNone, "凭据校验失败：原文不含判别信息，需到上游后台核对是密钥问题还是上游侧故障"},

	// 413/400 指向客户请求本身。413 两天仅 1 条；400 实测原文如
	// "Invalid 'input[60].id'" 属明确的客户参数错误。
	413: {faultDownstream, faultConfLow, "客户请求体过大（样本不足）"},
	400: {faultDownstream, faultConfMid, "客户请求参数有误"},

	// 404 落到这里说明原文不含"模型不支持"那类措辞，语义未知。
	404: {faultUnknown, faultConfNone, "资源不存在：可能客户请求了不存在的模型，也可能我方渠道配置缺失"},

	// 500 是通用错误，必须读原文才能判。
	500: {faultUnknown, faultConfNone, "通用错误，需读错误原文判断"},
	408: {faultUnknown, faultConfNone, "请求超时，需读原文判断是我方闸门还是上游超时"},
}

// A high first-byte delay can be displayed as latency context. It does not identify who ended a stream.
const logChainCGSlowFirstByteMS = 5000

func logChainFirstByteDelayText(ms int64) string {
	if ms%1000 == 0 {
		return strconv.FormatInt(ms/1000, 10) + " 秒"
	}
	return strconv.FormatFloat(float64(ms)/1000, 'f', 1, 64) + " 秒"
}

func logChainHighFirstByteHintEligible(r LogChainRow) bool {
	if r.FirstByteMs < logChainCGSlowFirstByteMS || r.CompletionTokens > 0 ||
		r.UpstreamStatusCode != 0 || r.UpstreamErrorCode != "" ||
		logChainStatusCodeRe.FindStringSubmatch(r.Content) != nil || r.UpstreamMatch != nil {
		return false
	}
	// 已验证入口的 4xx/5xx 是比 FRT 更强的事实；保留对应的状态码解释，
	// 不要被“疑似上游慢”的启发式文案覆盖。
	return !(r.EdgeEvidenceVerified && r.EdgeEvidence != nil && r.EdgeEvidence.Status >= 400)
}

// logChainFault 归因结果。三个字段必须一起用：只显示 Fault 会让推断被当成事实。
type logChainFault struct {
	Diagnosis  *LogChainDiagnosis
	Fault      string // faultUpstream / faultOurs / faultDownstream / faultUnknown
	Confidence string
	Why        string // 依据。必须能让人复核，不能只说结论
	// Reason 是给排障人员直接看的简短说明。Why 保留机器可复核的判据，
	// Reason 不替代原文，只把“谁出了什么问题”用大白话说清楚。
	Reason string
	// Unified is the shared, machine-readable verdict consumed by customer
	// troubleshooting and group governance. Fault/Confidence remain for
	// backward-compatible page wording and historical projections.
	Unified *logChainFaultEvidence `json:"-"`
}

// logChainAttributeFaultWithEvidence 是主列表使用的第二层归因。
//
// 第一层 logChainAttributeFault 只看 logs 本行，保证规则纯函数、可单测；
// 这一层在渠道、上游错误日志和已验证入口证据补齐后再运行。这样不会把
// “页面刚好查到的其它请求”偷偷混入基础规则，同时能把完整证据下的待判
// 降到最低。证据不完整时仍保留 unknown，绝不为了凑覆盖率硬猜。
func logChainAttributeFaultWithEvidence(r LogChainRow, tags []string) logChainFault {
	r.AnomalyTags = tags
	r = logChainWithExactUpstreamDiagnostic(r)
	// Unified order: specific catalogue cause, trusted same-attempt code,
	// then generic wrappers. Evidence may refine the cause without changing SQL.
	f := logChainAttributeFault(r, tags)
	if f.Diagnosis != nil {
		return logChainAttachUnifiedFault(r, f)
	}
	// Nginx 的 upstream_status 是 NewAPI 的 HTTP 状态，不是模型供应商的。
	// type=2 的流错误/断连耗时也不能单独证明供应商责任；已验证入口
	// 任一 5xx 与它们并存时保持待判。真正的供应商关联目前只附到 type=5。
	if r.Type == 2 && r.EdgeEvidenceVerified && r.EdgeEvidence != nil &&
		r.EdgeEvidence.UpstreamStatus >= 500 {
		f = logChainEdgeNewAPIErrorUnknownFault(r.EdgeEvidence)
	} else if r.Type == 2 && r.EdgeEvidenceVerified && r.EdgeEvidence != nil && r.EdgeEvidence.Status >= 500 {
		f = logChainEdgeGatewayErrorUnknownFault(r.EdgeEvidence)
	} else if logChainVerifiedClientDisconnect(r) {
		f = logChainVerifiedClientDisconnectFault()
	} else if f.Fault == faultUnknown {
		f = logChainRefineFromMatchedEvidence(r, f)
	}
	// The row already includes its exact upstream evidence and has no specific
	// diagnosis. Reuse that result for both attribution and display.
	f.Reason = logChainFallbackFaultReason(r, f)
	f.Diagnosis = logChainDeliveryDiagnostic(r, f)
	return logChainAttachUnifiedFault(r, f)
}

func logChainEdgeNewAPIErrorUnknownFault(e *LogChainEdgeEvidence) logChainFault {
	return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
		Why: "已验证入口日志显示 Nginx 的上游 NewAPI 返回 HTTP " + strconv.Itoa(e.UpstreamStatus) +
			"（入口 HTTP " + strconv.Itoa(e.Status) + "）；这不是模型供应商的 HTTP 状态，无法区分 NewAPI 自身故障与模型供应商错误"}
}

func logChainEdgeGatewayErrorUnknownFault(e *LogChainEdgeEvidence) logChainFault {
	if e.UpstreamStatus > 0 {
		return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
			Why: "已验证入口日志显示 Nginx 返回 HTTP " + strconv.Itoa(e.Status) +
				"，NewAPI 返回 HTTP " + strconv.Itoa(e.UpstreamStatus) +
				"；两层状态不一致，不能仅凭入口状态判断模型供应商或我方责任"}
	}
	return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
		Why: "已验证入口日志显示 HTTP " + strconv.Itoa(e.Status) +
			"，但没有 NewAPI 状态；可能是 Nginx 入口故障，也可能是连接 NewAPI 失败，当前证据不足以定责"}
}

func logChainVerifiedClientDisconnect(r LogChainRow) bool {
	if !r.EdgeEvidenceVerified || r.EdgeEvidence == nil || r.Type != 2 {
		return false
	}
	e := r.EdgeEvidence
	// 入口或 NewAPI 同时记录 5xx 时，关闭连接不能单独证明是客户造成失败。
	if r.StreamErrorCount > 0 || e.Status >= 500 || e.UpstreamStatus >= 500 {
		return false
	}
	if e.Status == 499 {
		return false // 499 records who closed the connection, not who caused the failure.
	}
	return r.EndReason == logChainClientGoneEndReason && logChainCompletionIsClientDisconnect(e.Completion)
}

func logChainCompletionIsClientDisconnect(value string) bool {
	completion := strings.ToLower(strings.TrimSpace(value))
	if completion == "" || strings.HasPrefix(completion, "server") || strings.HasPrefix(completion, "upstream") {
		return false
	}
	return containsAny(completion, "client_closed", "client_disconnect", "client_cancel", "client_gone",
		"cancelled_by_client", "canceled_by_client", "broken_pipe")
}

func logChainVerifiedClientDisconnectFault() logChainFault {
	return logChainFault{
		Fault:      faultDownstream,
		Confidence: faultConfHigh,
		Why:        "已验证入口日志记录客户端提前断开（HTTP 499/连接关闭），不是上游返回错误",
	}
}

// logChainRefineUnknownFault 只使用能够证明“失败发生在哪一层”的证据。
// 上游精确/唯一关联可以把通用状态码从“待判”提升为上游错误；
// Nginx 入口证据只判断客户端与 Nginx/NewAPI 这一跳，不能冒充模型供应商证据。
func logChainRefineUnknownFault(r LogChainRow, f logChainFault) logChainFault {
	r = logChainWithExactUpstreamDiagnostic(r)
	if diagnosis := logChainDiagnose(r); diagnosis != nil {
		return logChainDiagnosisFault(diagnosis)
	}
	return logChainRefineFromMatchedEvidence(r, f)
}

func logChainRefineFromMatchedEvidence(r LogChainRow, f logChainFault) logChainFault {
	if f.Fault != faultUnknown {
		return f
	}
	if r.Type == 5 && r.UpstreamMatch != nil {
		match := r.UpstreamMatch
		if match.Confidence == correlateExact {
			if rule, ok := logChainFaultByErrorCode[match.UpstreamErrorCode]; ok {
				return logChainFault{Fault: rule.fault, Confidence: rule.confidence,
					Why: rule.why + "；已在上游错误日志中找到对应请求"}
			}
			code := int(match.UpstreamStatusCode)
			switch code {
			case 500:
				return logChainFault{Fault: faultUpstream, Confidence: faultConfHigh,
					Why: "上游错误日志已找到同一次请求，且上游返回 HTTP 500，失败发生在上游"}
			case 502, 503, 504, 520, 524, 529:
				return logChainFault{Fault: faultUpstream, Confidence: faultConfHigh,
					Why: "上游错误日志已找到同一次请求，且上游返回 HTTP " + strconv.Itoa(code) + "，失败发生在上游"}
			case 429:
				return logChainFault{Fault: faultUpstream, Confidence: faultConfMid,
					Why: "上游错误日志已找到同一次请求，且上游返回 HTTP 429，说明上游侧正在限流"}
			}
			// 401/403 只有在上游原文明确说“我方密钥/令牌无效”时，才把动作归到我方。
			// 单有 status、或只有泛化的 unauthorized/forbidden，仍保持待判：
			// 它也可能是上游封禁/风控，不能为了降低 unknown 硬把责任推给自己。
			lower := strings.ToLower(match.UpstreamContent)
			if code == 401 || code == 403 {
				if containsAny(lower, "invalid api key", "invalid api token", "api key is invalid", "api token is invalid", "incorrect api key", "invalid credentials", "凭证无效", "令牌无效", "密钥无效") {
					return logChainFault{Fault: faultOurs, Confidence: faultConfMid,
						Why: "上游错误日志已找到对应请求，并明确拒绝了我方密钥或令牌；请核对渠道密钥和上游账号权限"}
				}
				return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
					Why: "已找到对应的上游鉴权错误，但原文没有说明是我方密钥失效还是上游封禁，当前不能定责"}
			}
			return logChainFault{Fault: faultUpstream, Confidence: faultConfMid,
				Why: "上游错误日志已找到对应请求，失败发生在上游返回阶段；具体原因见上游原文"}
		}
	}
	if r.EdgeEvidenceVerified && r.EdgeEvidence != nil {
		e := r.EdgeEvidence
		if r.Type == 2 && logChainVerifiedClientDisconnect(r) {
			return logChainFault{Fault: faultDownstream, Confidence: faultConfHigh,
				Why: "已验证入口日志记录客户端提前断开（HTTP 499/连接关闭），不是上游返回错误"}
		}
		if e.UpstreamStatus >= 500 {
			return logChainEdgeNewAPIErrorUnknownFault(e)
		}
		if e.Status >= 500 {
			return logChainEdgeGatewayErrorUnknownFault(e)
		}
		if e.Status >= 400 && e.Status < 500 && e.Status != 499 && e.UpstreamStatus == 0 {
			return logChainFault{Fault: faultOurs, Confidence: faultConfMid,
				Why: "已验证入口日志显示请求在 Nginx/NewAPI 入口被拒绝（HTTP " + strconv.Itoa(e.Status) + "），未到达模型上游"}
		}
	}
	return f
}

func containsAny(value string, needles ...string) bool {
	for _, needle := range needles {
		if strings.Contains(value, needle) {
			return true
		}
	}
	return false
}

// logChainHumanFaultReason 把技术字段翻译成表格里一眼能看懂的原因。
// 原始 content、error_code 和 FaultWhy 仍在展开区保留，避免人话摘要丢失证据。
func logChainHumanFaultReason(r LogChainRow, f logChainFault) string {
	if f.Diagnosis != nil {
		return f.Diagnosis.Reason
	}
	if diagnosis := logChainDiagnose(logChainWithExactUpstreamDiagnostic(r)); diagnosis != nil {
		return diagnosis.Reason
	}
	return logChainFallbackFaultReason(r, f)
}

func logChainFallbackFaultReason(r LogChainRow, f logChainFault) string {
	if f.Fault == "" {
		return ""
	}
	if r.Type == 2 {
		// 先按责任方组织文案，再描述 client_gone 的事实。否则会出现
		// “责任方=上游”但大白话却写成“客户主动断开”的自相矛盾。
		// 已验证的入口状态码是比 FRT 启发式更强的事实。即使这一行同时
		// 命中“未交付未扣费”，也要把 HTTP 状态写出来，不能退回成泛化的
		// “没有交付内容”或误报为响应链路偏慢。
		if f.Fault == faultUnknown && r.EdgeEvidenceVerified && r.EdgeEvidence != nil {
			e := r.EdgeEvidence
			if e.UpstreamStatus >= 500 {
				return "入口日志显示 NewAPI 返回 HTTP " + strconv.Itoa(e.UpstreamStatus) +
					"（入口 HTTP " + strconv.Itoa(e.Status) + "）；无法确定是 NewAPI 自身出错，还是模型供应商错误被它转发"
			}
			if e.Status >= 500 {
				if e.UpstreamStatus > 0 {
					return "入口日志显示 Nginx 返回 HTTP " + strconv.Itoa(e.Status) +
						"，NewAPI 返回 HTTP " + strconv.Itoa(e.UpstreamStatus) + "；两层状态不一致，当前不能确定故障在哪一层"
				}
				return "已验证入口日志显示 HTTP " + strconv.Itoa(e.Status) +
					"，但没有 NewAPI 状态；可能是 Nginx 入口故障，也可能是连接 NewAPI 失败，当前证据不足以定责"
			}
		}
		if r.EndReason == logChainClientGoneEndReason {
			if logChainVerifiedClientDisconnect(r) {
				return "入口日志记录客户端连接先关闭，取消原因待核对"
			}
			return logChainClientGoneFault(r).Why
		}
		if f.Fault == faultUnknown {
			switch {
			case containsAny(strings.ToLower(strings.Join(r.AnomalyTags, " ")), "undelivered_unbilled"):
				// 首字延迟是定位线索，不是责任归因：FRT 只说明 NewAPI
				// 观测到首个 data 行的时间，不能证明客户已经收到内容，
				// 也不能排除入口/网络排队。因此保留 Fault=unknown，
				// 但把高延迟事实写进人话摘要，告诉排障人员先核对哪里。
				if logChainHighFirstByteHintEligible(r) {
					return "日志记录首字耗时（NewAPI FRT）" + logChainFirstByteDelayText(r.FirstByteMs) + "、零输出且无计费记录，缺少入口或上游流日志"
				}
				return "日志零输出，无计费记录，需核对入口及应用流证据"
			default:
				if logChainHighFirstByteHintEligible(r) {
					return "日志记录首字耗时（NewAPI FRT）" + logChainFirstByteDelayText(r.FirstByteMs) + "，缺少入口或上游流日志"
				}
				if containsAny(strings.Join(r.AnomalyTags, " "), "billing_unpaid") {
					return "日志零输出，有计费记录，需核对"
				}
				if containsAny(strings.Join(r.AnomalyTags, " "), "billing_free") {
					return "日志有输出，未记录扣费，需核对"
				}
				return "日志记录交付异常，缺少可区分责任方的证据"
			}
		}
		if f.Fault == faultUpstream {
			switch strings.ToLower(strings.TrimSpace(r.EndReason)) {
			case "timeout":
				return "上游响应超时，客户一直没有等到结果"
			case "scanner_error":
				return "读取上游流时出错，回答没有正常传完"
			case "ping_fail":
				return "与上游的流连接失去心跳，回答被中断"
			case "panic":
				return "上游处理流时发生异常，回答被中断"
			}
			return "请求已发到上游，但上游没有及时返回可用内容"
		}
		if f.Fault == faultOurs {
			return "我们这边的入口或转发过程出了问题"
		}
		return "客户连接或请求过程导致本次请求提前结束"
	}
	return logChainRequestErrorReason(r, f)
}

func logChainRequestErrorReason(r LogChainRow, f logChainFault) string {
	// error_code 是上游或路由层记录的更具体事实。优先把它翻译成人话，
	// 但只有责任方与代码语义一致时才使用，避免证据冲突时再造一层矛盾。
	if reason := logChainHumanErrorCodeReason(r.UpstreamErrorCode, f.Fault); reason != "" {
		return reason
	}
	code := r.UpstreamStatusCode
	if code == 0 {
		if m := logChainStatusCodeRe.FindStringSubmatch(r.Content); m != nil {
			code, _ = strconv.Atoi(m[1])
		}
	}
	if code > 0 {
		switch code {
		case 400:
			if f.Fault == faultUnknown {
				return "收到 HTTP 400，但日志没有说明是客户参数错还是上游拒绝，当前证据不足，需查看原文和上游记录"
			}
			if f.Fault == faultDownstream {
				return "客户请求参数有误，上游拒绝处理"
			}
			if f.Fault == faultUpstream {
				return "上游返回 HTTP 400，模型供应商拒绝了这次请求"
			}
			return "我们这边在入口处拒绝了请求，需要查看入口校验日志"
		case 401, 403:
			if f.Fault == faultUnknown {
				return "收到 HTTP " + strconv.Itoa(code) + "，可能是我方密钥无效，也可能是上游封禁；当前日志无法区分，需核对上游后台"
			}
			if f.Fault == faultOurs {
				return "上游明确拒绝了我们配置的密钥或账号权限，需要更换密钥或修正权限"
			}
			if f.Fault == faultUpstream {
				return "上游侧拒绝或封禁了请求，需要到上游后台核对策略"
			}
			return "请求在入口鉴权阶段被拒绝，需要查看入口和上游原文"
		case 404:
			if f.Fault == faultUnknown {
				return "收到 HTTP 404，但日志没有说明是模型、路由还是上游资源不存在，当前证据不足，需核对原文和渠道配置"
			}
			if f.Fault == faultDownstream {
				return "客户请求的模型或路径不存在，需要核对请求参数"
			}
			if f.Fault == faultUpstream {
				return "上游没有找到请求的模型或资源，需要核对上游模型和渠道配置"
			}
			return "我们这边没有找到对应路由，需要核对分组和渠道配置"
		case 408:
			if f.Fault == faultUpstream {
				return "上游响应超时，模型供应商没有及时返回结果"
			}
			return "请求超时，需要核对是我们这边等待超时还是上游响应太慢"
		case 413:
			return "客户提交的请求体太大，超过了服务允许的大小"
		case 429:
			if f.Fault == faultUnknown {
				return "收到 HTTP 429（被限流），当前日志无法区分是上游配额、我方账号限流还是客户突发请求"
			}
			if f.Fault == faultUpstream {
				return "上游返回限流，模型供应商暂时不接受更多请求"
			}
			if f.Fault == faultOurs {
				return "我们配置的上游账号被限流，需要降低并发或申请提额"
			}
			return "请求被限流，需要核对上游配额、我们这边限流和客户突发请求"
		case 500:
			if f.Fault == faultUnknown {
				return "收到 HTTP 500，但没有对应的上游错误记录，暂时无法判断是上游故障还是我们内部处理失败"
			}
			if f.Fault == faultUpstream {
				return "上游返回 500，模型供应商暂时无法处理请求"
			}
			return "请求处理失败，需要查看上游原文和我们这边的内部日志"
		case 502, 503, 520, 521, 522, 523, 524, 525, 526, 529:
			if f.Fault == faultUpstream {
				return "上游暂时不可用或响应超时，模型供应商没有及时处理请求"
			}
			if f.Fault == faultOurs {
				return "我们这边的入口或转发返回 HTTP " + strconv.Itoa(code) + "，需要查看入口日志"
			}
			return "收到 HTTP " + strconv.Itoa(code) + "，但当前证据不足以确定是上游还是我们入口的问题"
		}
	}
	lower := strings.ToLower(r.Content)
	if containsAny(lower, "no available channel", "no available upstream", "not supported by any configured account") {
		if logChainFaultFromUpstream(r.Content) {
			return "上游没有可用账号或渠道支持这个模型"
		}
		return "我们这边没有可用渠道处理这个模型"
	}
	if f.Fault == faultUnknown {
		if r.UpstreamMatch != nil && r.UpstreamMatch.Confidence != "" {
			return "已确认请求失败，但上游日志也没有说明责任方；还需要上游原文或入口日志"
		}
		if code > 0 {
			return "HTTP " + strconv.Itoa(code) + " 的错误原因暂未纳入判定规则；当前缺少对应上游或入口日志，暂时不能判断是谁的问题"
		}
		return "请求失败，但日志里没有状态码、错误码或对应的上游记录；当前证据不足，暂时不能判断是谁的问题"
	}
	if f.Fault == faultUpstream {
		return "上游返回了错误，失败发生在模型供应商一侧"
	}
	if f.Fault == faultOurs {
		return "我们这边的路由、配置或额度限制导致请求失败"
	}
	return "客户请求或客户端连接导致请求失败"
}

func (r *LogChainRow) needsLogChainFaultRefresh() bool {
	return r.Type == 5 || len(r.AnomalyTags) > 0
}

func logChainRefreshFaults(rows []LogChainRow) int {
	refreshed := 0
	for i := range rows {
		if !rows[i].needsLogChainFaultRefresh() {
			continue
		}
		rows[i] = logChainWithExactUpstreamDiagnostic(rows[i])
		f := logChainAttributeFaultWithEvidence(rows[i], rows[i].AnomalyTags)
		logChainApplyFault(&rows[i], f)
		refreshed++
	}
	return refreshed
}

type logChainAttributionSummary struct {
	Total                  int     `json:"total"`
	Attributed             int     `json:"attributed"`
	Unknown                int     `json:"unknown"`
	UnknownRatePct         float64 `json:"unknown_rate_pct"`
	EvidenceCovered        int     `json:"evidence_covered"`
	EvidenceCoveredUnknown int     `json:"evidence_covered_unknown"`
	CoveredUnknownRatePct  float64 `json:"covered_unknown_rate_pct"`
	EvidenceMissing        int     `json:"evidence_missing"`
	EvidenceMissingRatePct float64 `json:"evidence_missing_rate_pct"`
}

// logChainAttributionSummaryForRows 只统计当前查询返回页，避免把“本页 100 条”
// 误报成整个时间范围的完整分母。EvidenceCovered 表示已有精确/唯一上游关联
// 或已验证入口证据；只有在这个子集里才有资格验收“待判 ≤1%”。
func logChainAttributionSummaryForRows(rows []LogChainRow) logChainAttributionSummary {
	var out logChainAttributionSummary
	for _, row := range rows {
		if row.Type != 5 && len(row.AnomalyTags) == 0 {
			continue
		}
		out.Total++
		if row.Fault == faultUnknown || row.Fault == "" {
			out.Unknown++
		} else {
			out.Attributed++
		}
		covered := row.EdgeEvidenceVerified && row.EdgeEvidence != nil
		if row.UpstreamMatch != nil && (row.UpstreamMatch.Confidence == correlateExact || row.UpstreamMatch.Confidence == correlateProbable) {
			covered = true
		}
		if covered {
			out.EvidenceCovered++
			if row.Fault == faultUnknown || row.Fault == "" {
				out.EvidenceCoveredUnknown++
			}
		}
	}
	if out.Total > 0 {
		out.UnknownRatePct = float64(out.Unknown) * 100 / float64(out.Total)
	}
	if out.EvidenceCovered > 0 {
		out.CoveredUnknownRatePct = float64(out.EvidenceCoveredUnknown) * 100 / float64(out.EvidenceCovered)
	}
	out.EvidenceMissing = out.Total - out.EvidenceCovered
	if out.Total > 0 {
		out.EvidenceMissingRatePct = float64(out.EvidenceMissing) * 100 / float64(out.Total)
	}
	return out
}

// logChainAttributeFault 对一行做归因。**纯函数，只看本行**——不依赖同页其它行，
// 因此结果稳定可测；影响面（同渠道涉及几个客户）留给将来单独做，
// 那需要跨行统计，混进来会让同一条请求在不同页面上得到不同结论。
//
// 判定顺序（顺序本身就是判据，不能改）：
//  1. 非错误非异常行 → 不归因（正常请求没有"谁的问题"）
//  2. 原文语义规则（含来源判别）—— 必须在状态码之前
//  3. 状态码映射
//  4. 客户断连的耗时/产出启发式
//  5. 兜底 → 待判（绝不猜）
func logChainAttributeFault(r LogChainRow, tags []string) logChainFault {
	r.AnomalyTags = tags
	// The diagnostic entry includes the source-gated specific code layer before
	// it can return a generic request failed / openai_error conclusion.
	if diagnosis := logChainDiagnose(r); diagnosis != nil {
		return logChainDiagnosisFault(diagnosis)
	}
	isErr := r.Type == 5
	hasTag := len(tags) > 0
	if !isErr && !hasTag {
		// 正常请求不归因。返回空 Fault，前端不显示该列。
		return logChainFault{}
	}

	// —— 错误行：原文语义 → 状态码 ——
	if isErr {
		for _, rule := range logChainFaultMessageRules {
			if !rule.pattern.MatchString(r.Content) {
				continue
			}
			if rule.requireUpstream != nil && *rule.requireUpstream != logChainFaultFromUpstream(r.Content) {
				continue
			}
			return logChainFault{Fault: rule.fault, Confidence: rule.confidence, Why: rule.why}
		}
		// 上游自己的失败分类。放在原文规则之后、状态码之前：
		//   - 之后：原文规则里有几条带来源门的精细判据（如"无可用渠道"要分我方/上游），
		//     那些比 error_code 更具体，不能被这一层抢走
		//   - 之前：error_code 是上游写下的原值，判别力强于我方对状态码的解读
		//     （408 在状态码层是待判，而 channel:response_time_exceeded 明确指向上游）
		//
		// 来源门：只在 content 带 status_code= 前缀时采信。实测这 1256 条全部带前缀，
		// 但若将来出现我方自己分类的 error_code，其中 user 的所指会翻转成我方客户，
		// 那时本表判据会反向出错——这道门是防止那种静默失准。
		if r.UpstreamErrorCode != "" && logChainFaultFromUpstream(r.Content) {
			if rule, ok := logChainFaultByErrorCode[r.UpstreamErrorCode]; ok {
				return logChainFault{Fault: rule.fault, Confidence: rule.confidence, Why: rule.why}
			}
		}
		if m := logChainStatusCodeRe.FindStringSubmatch(r.Content); m != nil {
			code, _ := strconv.Atoi(m[1])
			if rule, ok := logChainFaultByStatus[code]; ok {
				return logChainFault{Fault: rule.fault, Confidence: rule.confidence,
					Why: "HTTP " + m[1] + "：" + rule.why}
			}
			return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
				Why: "状态码 " + m[1] + " 尚无归因规则，需读错误原文判断"}
		}
		return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
			Why: "错误原文中没有状态码，无法按规则归因，需人工读原文"}
	}

	// —— 异常行（type=2 但有标签）——
	for _, t := range tags {
		switch t {
		case anomalyResponseFailed:
			return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
				Why: "响应协议明确报告 failed；HTTP 状态、EOF、输出和计费不能覆盖这条协议失败事实"}
		case anomalyResponseIncomplete:
			return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
				Why: "响应协议明确报告 incomplete；需按记录的完成原因区分正常输出上限与响应未完成"}
		case anomalyRefusal:
			return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
				Why: "管理员日志明确记录模型拒绝；该事实不直接证明技术故障、客户违规或原厂责任"}
		case logChainClientGoneEndReason:
			return logChainClientGoneFault(r)
		case "stream":
			// 流传输真的出故障：timeout / scanner_error / panic / ping_fail 或未知取值。
			// end_reason 是 new-api 写的事实，指向传输层，通常是上游侧的流异常；
			// 但也可能是网络中途出问题，故给中可信度并把原值摆出来让人复核。
			return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
				Why: "流连接异常结束（end_reason=" + r.EndReason + "），缺少同次尝试的失败来源"}
		}
	}
	// 未交付且未扣费只有“上游未返回可计费用量”这一事实，不能把日志中的“可能超时”
	// 升格为确定根因。保持待判，同时把人工核对需要的事实说完整。
	for _, t := range tags {
		if t == anomalyUndeliveredUnbilled {
			return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
				Why: "日志零输出，无计费记录，需核对流状态与日志原文"}
		}
	}
	// 只有其它消费异常、没有流问题：扣费与交付不一致，但责任方无从判断。
	// 这类需要人工核对计费口径，规则不该猜。
	return logChainFault{Fault: faultUnknown, Confidence: faultConfNone,
		Why: "日志中的输出与计费记录需核对，当前证据不足以确认交付结果或责任方"}
}

// Usage and waiting time describe the row, never the party who cancelled.
func logChainClientGoneFault(r LogChainRow) logChainFault {
	reason := "连接断开"
	if r.UseTimeKnown && r.UseTime >= 0 {
		reason = "等待 " + strconv.FormatInt(r.UseTime, 10) + " 秒后连接断开"
	}
	reason += "，日志输出 " + strconv.FormatInt(r.CompletionTokens, 10) + " token。缺少入口日志或上游流日志，责任待判"
	return logChainFault{Fault: faultUnknown, Confidence: faultConfNone, Why: reason, Reason: reason}
}

func logChainHumanErrorCodeReason(errorCode, fault string) string {
	switch strings.ToLower(strings.TrimSpace(errorCode)) {
	case "channel:response_time_exceeded":
		if fault == faultUpstream {
			return "上游渠道响应太慢，超过了上游允许的等待时间"
		}
	case "do_request_failed":
		if fault == faultUpstream {
			return "上游没有把请求成功发到模型渠道"
		}
	case "bad_response_body":
		if fault == faultUpstream {
			return "上游返回的数据格式不正确，无法继续处理"
		}
	case "upstream_error":
		if fault == faultUpstream {
			return "上游明确报告它后面的供应商返回了错误"
		}
	case "upstream_http2_stream_error", "stream_read_error":
		if fault == faultUpstream {
			return "读取上游响应流时出错，回答没有正常完成"
		}
	case "session_blocked_by_cyber_policy":
		if fault == faultUpstream {
			return "上游的安全策略拦截了这次请求"
		}
	case "insufficient_user_quota":
		if fault == faultOurs {
			return "上游报告我方账号额度不足，需要到上游充值或更换账号"
		}
	case "account_quota_exceeded":
		if fault == faultOurs {
			return "上游报告我方账号额度超限，需要核对上游账号额度"
		}
	case "user:concurrency_limited":
		if fault == faultOurs {
			return "我们配置的上游账号被并发限流，需要降低并发或申请提额"
		}
	case "array_above_max_length":
		if fault == faultDownstream {
			return "客户请求里的数组太长，超过了接口允许的长度"
		}
	case "invalid_value":
		if fault == faultDownstream {
			return "客户请求参数的值不合法，上游拒绝处理"
		}
	}
	return ""
}
