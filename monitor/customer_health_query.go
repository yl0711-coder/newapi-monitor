package monitor

// 客户维护的取数层。一律读本地 storeDB，不碰生产库、不占 usageDetailGate。

import (
	"context"
	"math/big"
	"sort"
	"strconv"
	"time"

	"gorm.io/gorm"
)

// customerHealthQueryTimeout 单条本地查询预算。
//
// 本地 SQLite 正常在毫秒级完成。给 3 秒是为了在采样写入并发时等锁，
// 而不是立刻报 SQLITE_BUSY；超过这个数说明库本身有问题，宁可报错也不挂住页面。
const customerHealthQueryTimeout = 3 * time.Second

// customerHealthCompany 是名单里的一家公司及其成员。
type customerHealthCompany struct {
	monthlyCard bool
	groupID     int64
	name        string
	members     []CustomerHealthMember
}

// customerHealthUserFacts 一个用户今天的分渠道用量。
type customerHealthUserFacts struct {
	success       int64
	anomaly       int64
	failed        int64
	healthAnomaly int64
	healthFailed  int64
	channels      map[int]customerHealthChannelFacts
	models        map[string]int64
}

// customerHealthChannelFacts 某用户在某渠道上的今日用量。
type customerHealthChannelFacts struct {
	success       int64
	anomaly       int64
	failed        int64
	healthAnomaly int64
	healthFailed  int64
	// failedScopes 只记录会影响稳定率的 type=5 错误所在模型/分组。
	// 下游错误已在来源聚合时排除；异常(type=2)仍不能借同渠道别人的错误原文定责。
	failedScopes map[customerHealthProblemScope]int64
}

type customerHealthProblemScope struct {
	modelName string
	grp       string
}

// customerHealthUsageIndex 今日全量用户事实。
//
// 为什么把**所有**用户都读进来而不只读名单内的：判断"其他客户用这个渠道
// 有没有问题"必须看名单之外的客户。只读名单内的话，这个问题永远答不了。
type customerHealthUsageIndex struct {
	byUser map[int64]*customerHealthUserFacts
	// policyReady=false means this window still contains aggregates written
	// before the current customer-health responsibility policy.
	policyReady bool
	// channelTotals 每个渠道的全站今日用量，用于同渠道横向比较。
	channelTotals map[int]customerHealthChannelFacts
	// channelUsers 每个渠道今天有哪些用户在用，用于判断是否只有这一家。
	channelUsers map[int]map[int64]struct{}
}

// customerHealthProblemIndex 今日问题签名，按渠道归集。
type customerHealthProblemIndex struct {
	byChannel map[int][]customerHealthProblem
}

// customerHealthProblem 一条问题签名的精简形态。
type customerHealthProblem struct {
	channelID int
	modelName string
	grp       string
	code      string
	message   string
	count     int64
}

// customerHealthCompanies 读独立客户维护名单：公司 + 成员。
//
// 只返回**有成员**的公司。空公司在稳定性页上没有意义，展示出来只会让人
// 以为"这家公司今天没请求"，而实际是还没加人。
func (m *Monitor) customerHealthCompanies(ctx context.Context) ([]customerHealthCompany, error) {
	qctx, cancel := context.WithTimeout(ctx, customerHealthQueryTimeout)
	defer cancel()
	var groups []CustomerHealthGroup
	if err := m.storeDB.WithContext(qctx).Order("name ASC").Find(&groups).Error; err != nil {
		return nil, err
	}
	if len(groups) == 0 {
		return nil, nil
	}
	var users []CustomerHealthMember
	if err := m.storeDB.WithContext(qctx).Where("group_id > 0").Find(&users).Error; err != nil {
		return nil, err
	}
	membersByGroup := make(map[int64][]CustomerHealthMember, len(groups))
	for _, u := range users {
		membersByGroup[u.GroupID] = append(membersByGroup[u.GroupID], u)
	}
	out := make([]customerHealthCompany, 0, len(groups))
	for _, g := range groups {
		members := membersByGroup[g.ID]
		if len(members) == 0 {
			continue
		}
		sort.Slice(members, func(i, j int) bool { return members[i].UserID < members[j].UserID })
		out = append(out, customerHealthCompany{groupID: g.ID, monthlyCard: g.MonthlyCard, name: g.Name, members: members})
	}
	return out, nil
}

// customerHealthUsage 读今日分钟事实并按用户/渠道归集。
func (m *Monitor) customerHealthUsage(ctx context.Context, fromTs, toTs int64) (*customerHealthUsageIndex, error) {
	qctx, cancel := context.WithTimeout(ctx, customerHealthQueryTimeout)
	defer cancel()
	index := &customerHealthUsageIndex{
		byUser:        map[int64]*customerHealthUserFacts{},
		policyReady:   true,
		channelTotals: map[int]customerHealthChannelFacts{},
		channelUsers:  map[int]map[int64]struct{}{},
	}
	// Filtering obsolete classification rows from the aggregate must not make
	// their absence look like a real zero. A cursor proves collection, not a
	// completed migration of every stored row in the visible window.
	var obsoleteClassification int
	if err := m.storeDB.WithContext(qctx).Model(&CapacityUserMinuteSample{}).
		Select("1").Where("bucket_ts >= ? AND bucket_ts < ? AND COALESCE(traffic_class_version,0) <> ?",
		fromTs, toTs, stabilityTrafficClassificationVersion).Limit(1).Scan(&obsoleteClassification).Error; err != nil {
		return nil, err
	}
	index.policyReady = obsoleteClassification == 0
	type aggRow struct {
		UserID        int64
		ChannelID     int
		ModelName     string
		Grp           string
		Success       int64
		Anomaly       int64
		Failed        int64
		HealthAnomaly int64
		HealthFailed  int64
		HealthVersion int
	}
	var rows []aggRow
	// 按 用户 × 渠道 × 模型 × 分组 聚合。模型/分组虽不直接展示，但它们是
	// 收紧责任方证据的必要边界；丢掉后会把同渠道其它模型的故障借给当前客户。
	err := m.storeDB.WithContext(qctx).
		Model(&CapacityUserMinuteSample{}).
		Select("user_id, channel_id, model_name, grp, COALESCE(SUM(success),0) AS success, "+
			"COALESCE(SUM(anomaly),0) AS anomaly, COALESCE(SUM(failed),0) AS failed, "+
			"COALESCE(SUM(customer_health_anomaly),0) AS health_anomaly, "+
			"COALESCE(SUM(customer_health_failed),0) AS health_failed, "+
			"COALESCE(MIN(customer_health_version),0) AS health_version").
		Where("bucket_ts >= ? AND bucket_ts < ? AND +traffic_class_version = ?",
			fromTs, toTs, stabilityTrafficClassificationVersion).
		Group("user_id, channel_id, model_name, grp").
		Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		if r.HealthVersion != customerHealthStabilityPolicyVersion {
			index.policyReady = false
		}
		facts := index.byUser[r.UserID]
		if facts == nil {
			facts = &customerHealthUserFacts{
				channels: map[int]customerHealthChannelFacts{}, models: map[string]int64{},
			}
			index.byUser[r.UserID] = facts
		}
		facts.success += r.Success
		facts.anomaly += r.Anomaly
		facts.failed += r.Failed
		facts.healthAnomaly += r.HealthAnomaly
		facts.healthFailed += r.HealthFailed
		facts.models[r.ModelName] += r.Success + r.Anomaly + r.Failed
		ch := facts.channels[r.ChannelID]
		if ch.failedScopes == nil {
			ch.failedScopes = map[customerHealthProblemScope]int64{}
		}
		ch.success += r.Success
		ch.anomaly += r.Anomaly
		ch.failed += r.Failed
		ch.healthAnomaly += r.HealthAnomaly
		ch.healthFailed += r.HealthFailed
		if r.HealthFailed > 0 {
			ch.failedScopes[customerHealthProblemScope{modelName: r.ModelName, grp: r.Grp}] += r.HealthFailed
		}
		facts.channels[r.ChannelID] = ch

		total := index.channelTotals[r.ChannelID]
		total.success += r.Success
		total.anomaly += r.Anomaly
		total.failed += r.Failed
		total.healthAnomaly += r.HealthAnomaly
		total.healthFailed += r.HealthFailed
		index.channelTotals[r.ChannelID] = total
		if index.channelUsers[r.ChannelID] == nil {
			index.channelUsers[r.ChannelID] = map[int64]struct{}{}
		}
		index.channelUsers[r.ChannelID][r.UserID] = struct{}{}
	}

	return index, nil
}

// customerHealthProblems 读今日问题签名。
//
// StabilityProblemSample 没有 user_id，所以归因只能到“渠道 × 模型 × 分组”这一层。
// 这不是缺陷而是数据边界：要逐条精确归因得查生产 logs，而那会占用客户
// 排障的闸门（见 customer_health.go 顶部说明）。
func (m *Monitor) customerHealthProblems(ctx context.Context, fromTs, toTs int64, channelIDs []int64) (*customerHealthProblemIndex, error) {
	qctx, cancel := context.WithTimeout(ctx, customerHealthQueryTimeout)
	defer cancel()
	index := &customerHealthProblemIndex{byChannel: map[int][]customerHealthProblem{}}
	if len(channelIDs) == 0 || toTs <= fromTs {
		return index, nil
	}
	type problemRow struct {
		ChannelID int
		ModelName string
		Grp       string
		Code      string
		Message   string
		Count     int64
	}
	var rows []problemRow
	in, inArgs := usageIn("channel_id", channelIDs)
	args := append([]any{fromTs, toTs, stabilityTrafficClassificationVersion, "newapi"}, inArgs...)
	args = append(args, customerHealthMaxProblemsPerScope)
	// 先聚合，再用窗口函数给每个“渠道＋模型＋分组”单独排名。不能先全局
	// LIMIT，也不能只按渠道排名：高噪声渠道/热门模型都不应饿死其它精确范围。
	// 只读当前判据版本的 newapi 错误；旁路 nginx 证据和旧判据不能借来定责。
	err := m.storeDB.WithContext(qctx).Raw(`WITH grouped AS (
 SELECT channel_id,model_name,grp,code,message,COALESCE(SUM(count),0) AS total_count
 FROM stability_problem_samples
 WHERE bucket_ts >= ? AND bucket_ts < ? AND +traffic_class_version = ? AND source = ? AND `+in+`
 GROUP BY channel_id,model_name,grp,code,message
), ranked AS (
 SELECT channel_id,model_name,grp,code,message,total_count,
        ROW_NUMBER() OVER (PARTITION BY channel_id,model_name,grp
          ORDER BY total_count DESC,model_name ASC,grp ASC,code ASC,message ASC) AS rn
 FROM grouped
)
SELECT channel_id,model_name,grp,code,message,total_count AS count
FROM ranked WHERE rn <= ? ORDER BY channel_id ASC,rn ASC`, args...).Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		index.byChannel[r.ChannelID] = append(index.byChannel[r.ChannelID], customerHealthProblem{
			channelID: r.ChannelID, modelName: r.ModelName, grp: r.Grp,
			code: r.Code, message: r.Message, count: r.Count,
		})
	}
	return index, nil
}

// customerHealthRelevantChannels 只返回维护名单内公司今天实际使用的渠道。
func customerHealthRelevantChannels(companies []customerHealthCompany, usage *customerHealthUsageIndex) []int64 {
	seen := map[int]struct{}{}
	for _, company := range companies {
		for _, member := range company.members {
			if facts := usage.byUser[member.UserID]; facts != nil {
				for channelID := range facts.channels {
					if channelID > 0 {
						seen[channelID] = struct{}{}
					}
				}
			}
		}
	}
	ids := make([]int64, 0, len(seen))
	for id := range seen {
		ids = append(ids, int64(id))
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// attachCustomerHealthSpend 给一行补上今日消耗金额。
//
// ★ 只读本地事实，绝不退回生产库 ★
// 用户用量页在事实层未启用时会退回 computeUsageMatrix 直查生产 logs，
// 那条路占 usageGate（容量 1）、与客户 Portal 同泳道。本页是常开概览页，
// 每次刷新都那么干会让客户查自己日志排队。所以本页取不到就如实说取不到，
// 不借那条路补数——这是"新增功能不得妨碍既有功能"的直接应用。
//
// 金额只读客户维护的用户分钟事实与独立连续覆盖，不受 Usage 读开关影响。
func (m *Monitor) attachCustomerHealthSpend(ctx context.Context, row *CustomerHealthRow, fromTs, toTs int64, now time.Time) {
	rows := []CustomerHealthRow{*row}
	m.attachCustomerHealthSpendBatch(ctx, rows, fromTs, toTs, now)
	*row = rows[0]
}

// attachCustomerHealthSpendBatch 一次读取整页成员金额，再按公司独立判断完整性。
func (m *Monitor) attachCustomerHealthSpendBatch(ctx context.Context, rows []CustomerHealthRow, fromTs, toTs int64, now time.Time) {
	for i := range rows {
		rows[i].TodaySpendUSD, rows[i].spendQuota = nil, nil
		rows[i].SpendFromTs, rows[i].SpendThroughTs = 0, 0
		for j := range rows[i].Members {
			rows[i].Members[j].TodaySpendUSD = nil
		}
	}
	ids := customerHealthRowUserIDs(rows)
	if len(ids) == 0 {
		for i := range rows {
			rows[i].SpendState = customerHealthSpendUnavailable
			rows[i].SpendNote = "该公司没有可统计的成员。"
		}
		return
	}
	m.attachCustomerHealthCollectedSpendBatch(ctx, rows, ids, fromTs, min(toTs, customerHealthSourceFinalizedThrough(now)))
}

func customerHealthRowUserIDs(rows []CustomerHealthRow) []int64 {
	seen := map[int64]struct{}{}
	for _, row := range rows {
		for _, member := range row.Members {
			if member.UserID > 0 {
				seen[member.UserID] = struct{}{}
			}
		}
	}
	ids := make([]int64, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// attachCustomerHealthCollectedSpendBatch 读取客户维护独立采集已写入
// 本地 SQLite 的用户分钟净 quota。整页只执行一次聚合查询。
func (m *Monitor) attachCustomerHealthCollectedSpendBatch(ctx context.Context, rows []CustomerHealthRow, ids []int64, dayTs, dayEnd int64) {
	var through int64
	net := make(map[int64]int64, len(ids))
	for _, id := range ids {
		net[id] = 0
	}
	in, args := usageIn("user_id", ids)
	type rowNet struct {
		UserID      int64 `gorm:"column:user_id"`
		Net         int64 `gorm:"column:net"`
		Obsolete    bool  `gorm:"column:obsolete"`
		UnknownFrom int64
	}
	var netRows []rowNet
	qctx, cancel := context.WithTimeout(ctx, customerHealthQueryTimeout)
	defer cancel()
	err := m.storeDB.WithContext(qctx).Transaction(func(tx *gorm.DB) error {
		cutoff, err := m.customerHealthSpendCoverage(tx, dayTs)
		if err != nil {
			return err
		}
		through = min(cutoff, dayEnd)
		if through <= dayTs {
			return nil
		}
		verified, err := customerMoneyMinutesCovered(tx, dayTs, through)
		if err != nil || !verified {
			through = 0
			return err
		}
		queryArgs := append([]any{stabilityTrafficClassificationVersion, dayTs, through}, args...)
		return tx.Raw(`SELECT user_id, MAX(COALESCE(traffic_class_version,0) <> ?) AS obsolete,
CAST(COALESCE(SUM(quota),0)-COALESCE(SUM(refund_quota),0) AS INTEGER) AS net,
COALESCE(MIN(CASE WHEN quota IS NULL OR refund_quota IS NULL OR COALESCE(money_unknown_quota,1)>0 THEN bucket_ts END),0) AS unknown_from
FROM capacity_user_minute_samples
WHERE bucket_ts >= ? AND bucket_ts < ? AND `+in+`
GROUP BY user_id`, queryArgs...).Scan(&netRows).Error
	})
	if err != nil {
		for i := range rows {
			rows[i].SpendState = customerHealthSpendUnavailable
			rows[i].SpendNote = "客户维护本地净额查询失败，金额暂不展示（不代表没有消耗）。"
		}
		return
	}
	if through <= dayTs {
		for i := range rows {
			rows[i].TodaySpendUSD, rows[i].spendQuota = nil, nil
			rows[i].SpendState = customerHealthSpendUnavailable
			rows[i].SpendNote = "客户维护独立分钟事实缺少该统计日的连续覆盖证明，金额暂不展示。"
		}
		return
	}
	for _, item := range netRows {
		if item.Obsolete || item.UnknownFrom > 0 {
			delete(net, item.UserID)
		} else {
			net[item.UserID] = item.Net
		}
	}
	for i := range rows {
		rows[i].SpendFromTs, rows[i].SpendThroughTs = dayTs, through
		applyCustomerHealthSpend(&rows[i], net, customerHealthSpendSampled,
			"客户维护独立分钟事实已从统计日零点连续覆盖至 "+
				time.Unix(through, 0).In(cstLocation).Format("2006-01-02 15:04")+"（北京时间），金额已扣退款。")
	}
}

func (m *Monitor) customerHealthSpendCoverage(tx *gorm.DB, dayTs int64) (int64, error) {
	if m.cfg.LocalSnapshotOnly {
		proof, err := customerHealthSnapshotDayCoverage(tx, dayTs, dayTs)
		return proof.ThroughTs, err
	}
	if !m.cfg.CapacityEnabled && !m.cfg.CustomerHealthSourceEnabled {
		return 0, nil
	}
	var proof CustomerHealthSourceCursor
	if err := tx.Where("id=1").Limit(1).Find(&proof).Error; err != nil {
		return 0, err
	}
	if proof.DayTs != dayTs || proof.SemanticsVersion != customerHealthStabilityPolicyVersion {
		return 0, nil
	}
	return proof.ThroughTs, nil
}

// applyCustomerHealthSpend 把 quota 折成美元写进行与成员。
//
// 折算沿用仓库既有常量 quotaPerUSD，不另立一个换算系数——两处各写一份
// 迟早漂移，页面之间金额对不上。
//
// ★ 两条不能改的规则 ★
//
//  1. 只给取到的成员写值。没在 net 里的成员保持 nil。补 0 会让
//     "这个人今天没花钱"和"这个人的数取不到"看起来一样。
//
//  2. 有任何一个成员取不到，公司合计就必须是 nil（状态 partial）。
//     本页承诺的是"该公司所有用户今日消耗"，把取到的几个加起来当合计，
//     会给出一个看起来合理但偏小的数字，且页面上无从察觉它不完整。
//     典型触发场景：某成员刚加进名单，用量事实还没为它发布完成。
func applyCustomerHealthSpend(row *CustomerHealthRow, net map[int64]int64, state, note string) {
	resolved := 0
	row.spendQuota = nil
	total := new(big.Int)
	seen := map[int64]bool{}
	for i := range row.Members {
		q, ok := net[row.Members[i].UserID]
		if !ok {
			row.Members[i].TodaySpendUSD = nil
			continue
		}
		usd := float64(q) / quotaPerUSD
		row.Members[i].TodaySpendUSD = &usd
		if id := row.Members[i].UserID; id > 0 && !seen[id] {
			seen[id] = true
			total.Add(total, big.NewInt(q))
		}
		resolved++
	}
	missing := len(row.Members) - resolved
	if missing > 0 {
		// 合计留空，并说清缺了几个人——只说"不完整"会让人无从判断严重程度。
		row.TodaySpendUSD = nil
		row.SpendState = customerHealthSpendPartial
		row.SpendNote = "公司合计不可给出：" + strconv.Itoa(len(row.Members)) + " 个成员中有 " +
			strconv.Itoa(missing) + " 个在统计窗口内取不到金额，" +
			"已取到的成员金额单独列出。合计要等全部成员都有事实后才给，避免给出偏小的数。"
		return
	}
	row.spendQuota = total
	totalUSD, _ := new(big.Rat).SetFrac(total, big.NewInt(quotaPerUSD)).Float64()
	row.TodaySpendUSD = &totalUSD
	row.SpendState = state
	row.SpendNote = note
}

// sortCustomerHealthRows 排序：先按最需要关注的排。
//
// 顺序依据：有稳定率的排在前（nil 表示今天没请求，放最后），稳定率低的
// 在前，再按公司名。这样一打开页面，最该看的公司就在第一行。
func sortCustomerHealthRows(rows []CustomerHealthRow) {
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if (a.StabilityPct == nil) != (b.StabilityPct == nil) {
			return b.StabilityPct == nil
		}
		if a.StabilityPct != nil && b.StabilityPct != nil && *a.StabilityPct != *b.StabilityPct {
			return *a.StabilityPct < *b.StabilityPct
		}
		return a.Company < b.Company
	})
}
