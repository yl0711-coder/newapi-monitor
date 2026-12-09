package monitor

// Customer analysis is an administrative, local-facts-only consumer. It never
// falls back to prodDB, never collects upstream data and owns no background job.
import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	analysis "github.com/yl0711-coder/newapi-monitor/internal/customeranalysis"
	"gorm.io/gorm"
)

// customerAnalysisRowLimit bounds one hourly-fact read (rows are per
// user/hour/channel/group/model/token). The largest customer used ~14.5k rows
// for the 7-day heat map in the 2026-11 preview data, so 20k left little
// headroom; 50k rows of UsageHourFact stay around 10 MB per request.
const customerAnalysisRowLimit = 50_000

// customerAnalysisQueueWait bounds how long an analysis waits for its own
// lane and then the shared usage read budget. One analysis takes about 1 s, so
// 6 s lets several administrators queue behind each other and still leaves
// part of the 8-10 s request budget for the query itself.
const customerAnalysisQueueWait = 6 * time.Second

// customerAnalysisCapacity limits analyses to one of the two shared usage read
// slots. The other slot always stays free for the existing usage page and the
// customer portal, so several administrators opening analyses at once only
// queue among themselves instead of delaying customers.
const customerAnalysisCapacity = 1

// errAnalysisRowLimit marks a read that exceeded the safe row bound. It is
// reported as its own reason instead of looking like missing data.
var errAnalysisRowLimit = errors.New("customer analysis row limit exceeded")

type customerAnalysisReader struct {
	m             *Monitor
	ids           []int64
	from, through int64
	// Request-local only; copied readers share verified closed-day rollups.
	rollups map[int64]map[analysis.Window]analysis.Value
}

func (m *Monitor) serveCustomerAnalysis(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 8*time.Second)
	defer cancel()
	if !m.usageFactsReadRequested() || !m.usageFactsReadEnabled() {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "客户分析需要已发布的本地用量汇总，当前暂不可用"})
		return
	}
	if c.Query("token_id") != "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "客户分析仅支持客户或账号范围，不支持单令牌"})
		return
	}
	members, err := m.customerAnalysisMembers(ctx, c.Query("group_id"), c.Query("user_id"))
	if err != nil {
		if abortCanceledUsageRequest(c, err) {
			return
		}
		if errors.Is(err, analysis.ErrInput) {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		} else {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "所选客户成员尚未完整发布，请稍后重试"})
		}
		return
	}
	hour := 0
	if raw := c.Query("hour"); raw != "" {
		hour, err = strconv.Atoi(raw)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "小时无效"})
			return
		}
	}
	grain := c.DefaultQuery("grain", "hour")
	days := 7
	if raw := c.Query("days"); raw != "" {
		days, err = strconv.Atoi(raw)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "观察天数无效"})
			return
		}
	}
	through := m.usageFactsReadyThrough.Load()
	var minuteState MetricFinalizeState
	if grain == "hour" || grain == "minute" || grain == "5minute" || grain == "15minute" {
		if err = m.storeDB.WithContext(ctx).First(&minuteState, 1).Error; err != nil && !(grain == "hour" && errors.Is(err, gorm.ErrRecordNotFound)) {
			if abortCanceledUsageRequest(c, err) {
				return
			}
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "分钟覆盖状态暂不可用"})
			return
		}
		if grain != "hour" {
			through = min(through, minuteState.NextTs)
		}
	}
	now := time.Now()
	plan, err := analysis.BuildPlan(analysis.Request{Date: c.DefaultQuery("date", now.In(usageCST).Format("2006-01-02")), Grain: grain, Baseline: c.DefaultQuery("baseline", "previous"), Hour: hour, Days: days}, now, through)
	if err != nil {
		status := http.StatusBadRequest
		message := "查询日期、粒度或对照方式无效"
		if errors.Is(err, analysis.ErrNotReady) {
			status = http.StatusServiceUnavailable
			message = "该时段尚无已完成数据，请选择更早的时段"
		}
		c.JSON(status, gin.H{"error": message})
		return
	}
	ids := idsOf(members)
	reader := customerAnalysisReader{m: m, ids: ids, from: m.usageFactsReadyFrom.Load(), through: through, rollups: map[int64]map[analysis.Window]analysis.Value{}}
	key := m.usageFactCacheKey(fmt.Sprintf("admin/customer-analysis/v3:%s:%s:%s:%s:%d:%d:%d:%d:%d:%d:%d", portalMemberFingerprint(members), plan.Date, plan.Grain, plan.Baseline, hour, through, minuteState.UpdatedAt, minuteState.SemanticsVersion, plan.Days, minuteState.CoverageFromTs, minuteState.NextTs))
	var report analysis.Report
	err = m.loadUsageAggregateJSON(ctx, key, 30*time.Second, usageRefreshRequested(c), &report, func() (any, error) { return analysis.BuildReport(ctx, reader, plan) })
	if err != nil {
		if abortCanceledUsageRequest(c, err) {
			return
		}
		slog.Warn("客户分析本地读取未完成", "error_class", fmt.Sprintf("%T", err), "deadline", errors.Is(err, context.DeadlineExceeded))
		c.Header("Retry-After", "2")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "客户分析暂不可用或查询繁忙，请稍后重试"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"report": report, "members": membersForCustomerAnalysis(members), "scope": "current_tracked_members", "currency": "CNY", "quota_per_display_yuan": 500000, "source": "monitor_local_facts", "quality_endpoint": "/usage/analysis/details", "profit_available": false})
}

func membersForCustomerAnalysis(rows []TrackedUser) []map[string]any {
	out := make([]map[string]any, 0, len(rows))
	for _, r := range rows {
		out = append(out, map[string]any{"user_id": r.UserID, "username": r.Username, "group_id": r.GroupID})
	}
	return out
}

func (m *Monitor) customerAnalysisMembers(ctx context.Context, groupText, userText string) ([]TrackedUser, error) {
	groupText, userText = strings.TrimSpace(groupText), strings.TrimSpace(userText)
	if groupText == "" && userText == "" {
		return nil, fmt.Errorf("%w: 请选择客户或账号", analysis.ErrInput)
	}
	var gid, uid int64
	var err error
	if groupText != "" {
		gid, err = strconv.ParseInt(groupText, 10, 64)
		if err != nil || gid < 0 {
			return nil, fmt.Errorf("%w: 客户分组无效", analysis.ErrInput)
		}
	}
	if userText != "" {
		uid, err = strconv.ParseInt(userText, 10, 64)
		if err != nil || uid <= 0 {
			return nil, fmt.Errorf("%w: 账号无效", analysis.ErrInput)
		}
	}
	tracked, _, err := m.listTrackedForUsageReadCoverage(ctx)
	if err != nil {
		return nil, err
	}
	if groupText != "" {
		membership, e := m.currentPublishedUsageMembership(ctx, &gid)
		if e != nil {
			return nil, e
		}
		if !membership.Complete {
			return nil, analysis.ErrNotReady
		}
	}
	var selected []TrackedUser
	for _, u := range tracked {
		if (groupText == "" || u.GroupID == gid) && (userText == "" || u.UserID == uid) {
			selected = append(selected, u)
		}
	}
	if len(selected) == 0 || len(selected) > 200 {
		return nil, fmt.Errorf("%w: 所选账号不在可读名单内或范围过大", analysis.ErrInput)
	}
	return selected, nil
}

func (r customerAnalysisReader) Read(ctx context.Context, p analysis.Plan) (map[analysis.Window]analysis.Value, error) {
	// Reuse the process-wide usage budget. A new site/feature must not double it.
	release, err := r.m.customerAnalysisBudget(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return r.readUnlocked(ctx, p)
}

func (r customerAnalysisReader) readUnlocked(ctx context.Context, p analysis.Plan) (map[analysis.Window]analysis.Value, error) {
	switch p.Grain {
	case "minute", "5minute", "15minute":
		return r.readMinutes(ctx, p)
	case "hour":
		return r.readHours(ctx, p)
	default:
		return r.readCoarse(ctx, p)
	}
}

func unavailableAnalysis() analysis.Value {
	return analysis.Value{Reason: "该粒度的资料或覆盖证明不完整"}
}

func (r customerAnalysisReader) readCoarse(ctx context.Context, p analysis.Plan) (map[analysis.Window]analysis.Value, error) {
	out := map[analysis.Window]analysis.Value{}
	err := r.m.usageFactsInteractiveReadStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Whole-day windows (the 7–90 day observation chart) are summed from one
		// grouped read per contiguous span instead of one CTE per window. The CTE
		// selects the same daily/hourly rows for a day whether that day is read
		// alone or inside a longer span, so the per-day totals are identical.
		days, err := r.readWholeDays(tx, p.Windows())
		if err != nil {
			return err
		}
		for _, w := range p.Windows() {
			out[w] = unavailableAnalysis()
			if w.From < r.from || w.To > r.through || w.To <= w.From {
				continue
			}
			if v, ok := days[w]; ok {
				out[w] = v
				continue
			}
			if w.From != usageFactDayStart(w.From) || w.To%3600 != 0 {
				continue
			}
			// A partial comparison day (e.g. last month's 00:00–12:00) cannot
			// be reconstructed from its whole-day fact. Require its real hours.
			if w.To != usageFactDayStart(w.To) {
				ready, err := r.partialAnalysisHoursReady(tx, analysis.Window{From: usageFactDayStart(w.To), To: w.To})
				if err != nil {
					return err
				}
				if !ready {
					continue
				}
			}
			cte, args, err := usageFactsCTE(r.ids, w.From, w.To, 0)
			if err != nil {
				return err
			}
			var totals analysis.Totals
			err = tx.Raw(cte+`SELECT COALESCE(SUM(requests),0) requests,COALESCE(SUM(prompt_tokens+completion_tokens),0) tokens,COALESCE(SUM(consume_quota),0) consume_quota,COALESCE(SUM(refund_quota),0) refund_quota FROM facts`, args...).Scan(&totals).Error
			if err != nil {
				return err
			}
			out[w] = analysis.Value{Available: true, Totals: &totals}
		}
		return nil
	})
	return out, err
}

// readWholeDays returns totals for every readable window that starts and ends on
// day boundaries, using one grouped query per merged span. Windows it does not
// cover are left to the per-window path.
func (r customerAnalysisReader) readWholeDays(tx *gorm.DB, windows []analysis.Window) (map[analysis.Window]analysis.Value, error) {
	out := map[analysis.Window]analysis.Value{}
	var whole []analysis.Window
	for _, w := range windows {
		if w.From >= r.from && w.To <= r.through && w.From < w.To && w.From == usageFactDayStart(w.From) && w.To == usageFactDayStart(w.To) {
			whole = append(whole, w)
		}
	}
	if len(whole) < 2 {
		return out, nil
	}
	for _, span := range analysisRanges(whole) {
		cte, args, err := usageFactsCTE(r.ids, span.From, span.To, 0)
		if err != nil {
			return nil, err
		}
		var rows []struct {
			BucketTs int64
			analysis.Totals
		}
		if err = tx.Raw(cte+`SELECT bucket_ts,COALESCE(SUM(requests),0) requests,COALESCE(SUM(prompt_tokens+completion_tokens),0) tokens,COALESCE(SUM(consume_quota),0) consume_quota,COALESCE(SUM(refund_quota),0) refund_quota FROM facts GROUP BY bucket_ts`, args...).Scan(&rows).Error; err != nil {
			return nil, err
		}
		byDay := map[int64]analysis.Totals{}
		for _, row := range rows {
			byDay[row.BucketTs] = row.Totals
		}
		for _, w := range whole {
			if w.From < span.From || w.To > span.To {
				continue
			}
			total, valid := analysis.Totals{}, true
			for d := w.From; d < w.To; d += 86400 {
				if !addAnalysisTotals(&total, byDay[d]) {
					valid = false
					break
				}
			}
			if valid {
				t := total
				out[w] = analysis.Value{Available: true, Totals: &t}
			}
		}
	}
	return out, nil
}

func (r customerAnalysisReader) partialAnalysisHoursReady(tx *gorm.DB, w analysis.Window) (bool, error) {
	var states []UsageFactMemberState
	if err := tx.Where("user_id IN ?", r.ids).Find(&states).Error; err != nil {
		return false, err
	}
	if len(states) != len(r.ids) {
		return false, nil
	}
	byEpoch := map[string][]int64{}
	for _, s := range states {
		if !s.Active || s.SourceEpoch == "" {
			return false, nil
		}
		if analysisKnownEmpty(s, w) {
			if err := auditUsageFactKnownEmptyRange(tx, s.UserID, w.From, w.To); err != nil {
				if tx.Statement.Context.Err() != nil {
					return false, tx.Statement.Context.Err()
				}
				return false, nil
			}
			continue
		}
		byEpoch[s.SourceEpoch] = append(byEpoch[s.SourceEpoch], s.UserID)
	}
	for epoch, ids := range byEpoch {
		if err := auditUsageFactTrailingHoursForEpochWithRefresh(tx, w.From, w.To, ids, epoch, true); err != nil {
			if tx.Statement.Context.Err() != nil {
				return false, tx.Statement.Context.Err()
			}
			return false, nil
		}
	}
	return true, nil
}

// analysisRanges coalesces only adjacent/overlapping requested buckets, not
// the six unused days between today's and last week's minute windows.
func analysisRanges(windows []analysis.Window) []analysis.Window {
	rows := append([]analysis.Window(nil), windows...)
	sort.Slice(rows, func(i, j int) bool { return rows[i].From < rows[j].From })
	var out []analysis.Window
	for _, w := range rows {
		if len(out) > 0 && w.From <= out[len(out)-1].To {
			out[len(out)-1].To = max(out[len(out)-1].To, w.To)
		} else {
			out = append(out, w)
		}
	}
	return out
}

type analysisHourKey struct{ user, hour int64 }

type analysisHourlyView struct {
	states map[int64]UsageFactMemberState
	facts  map[analysisHourKey][]UsageHourFact
	proofs map[analysisHourKey]UsageFactMemberHourState
	// checked holds member-hours whose totals come from the cache: their
	// proof matches an hour already checked row by row. Their rows are not read.
	checked map[analysisHourKey]analysis.Totals
	cache   *analysisHourCache
}

// loadAnalysisHourlyView reads states and proofs for the windows, then fact
// rows only for member-hours the cache cannot answer. cache may be nil.
func loadAnalysisHourlyView(tx *gorm.DB, ids []int64, windows []analysis.Window, cache *analysisHourCache) (analysisHourlyView, error) {
	v := analysisHourlyView{states: map[int64]UsageFactMemberState{}, facts: map[analysisHourKey][]UsageHourFact{}, proofs: map[analysisHourKey]UsageFactMemberHourState{}, checked: map[analysisHourKey]analysis.Totals{}, cache: cache}
	var members []UsageFactMemberState
	if err := tx.Where("user_id IN ?", ids).Find(&members).Error; err != nil {
		return v, err
	}
	for _, s := range members {
		v.states[s.UserID] = s
	}
	for _, span := range analysisRanges(windows) {
		var ps []UsageFactMemberHourState
		if err := tx.Where("user_id IN ? AND hour_ts>=? AND hour_ts<?", ids, span.From, span.To).Limit(customerAnalysisRowLimit + 1).Find(&ps).Error; err != nil {
			return v, err
		}
		if len(ps) > customerAnalysisRowLimit {
			return v, fmt.Errorf("%w: hour proofs", errAnalysisRowLimit)
		}
		for _, proof := range ps {
			key := analysisHourKey{proof.UserID, proof.HourTs}
			v.proofs[key] = proof
			if t, ok := cache.get(v.cacheKey(proof)); ok {
				v.checked[key] = t
			}
		}
		users, from, to := v.uncheckedRange(ids, span)
		if len(users) == 0 {
			continue
		}
		var rows []UsageHourFact
		if err := tx.Where("user_id IN ? AND hour_ts>=? AND hour_ts<?", users, from, to).Order("hour_ts,user_id,channel_id,grp,model_name,token_id").Limit(customerAnalysisRowLimit + 1).Find(&rows).Error; err != nil {
			return v, err
		}
		if len(rows) > customerAnalysisRowLimit {
			return v, fmt.Errorf("%w: hour facts", errAnalysisRowLimit)
		}
		for _, row := range rows {
			key := analysisHourKey{row.UserID, row.HourTs}
			v.facts[key] = append(v.facts[key], row)
		}
	}
	return v, nil
}

// uncheckedRange is the users and hour range still to read for one span. It
// may cover some cached hours too; value() prefers the cached totals there.
func (v analysisHourlyView) uncheckedRange(ids []int64, span analysis.Window) ([]int64, int64, int64) {
	var users []int64
	from, to := span.To, span.From
	for _, uid := range ids {
		missing := false
		for h := span.From - span.From%3600; h < span.To; h += 3600 {
			if _, ok := v.checked[analysisHourKey{uid, h}]; !ok {
				missing = true
				from, to = min(from, h), max(to, h+3600)
			}
		}
		if missing {
			users = append(users, uid)
		}
	}
	return users, max(from, span.From), min(to, span.To)
}

// cacheKey is empty (never cached) unless the proof is complete and belongs
// to the member's current source epoch and query semantics.
func (v analysisHourlyView) cacheKey(proof UsageFactMemberHourState) analysisHourCacheKey {
	s, found := v.states[proof.UserID]
	complete := proof.Status == "complete" || (proof.Status == "running" && proof.CompletedAt > 0 && proof.LeaseToken != "")
	if !found || !complete || s.SourceEpoch == "" || proof.SourceEpoch != s.SourceEpoch || s.ClassificationVersion != userTrafficClassificationVersion || s.QuerySemanticsVersion != usageFactQuerySemanticsVersion {
		return analysisHourCacheKey{}
	}
	return analysisHourCacheKey{user: proof.UserID, hour: proof.HourTs, epoch: proof.SourceEpoch, hash: proof.ContentHash}
}

func (v analysisHourlyView) value(uid int64, w analysis.Window) analysis.Value {
	s, found := v.states[uid]
	if !found || !s.Active || s.SourceEpoch == "" || s.ClassificationVersion != userTrafficClassificationVersion || s.QuerySemanticsVersion != usageFactQuerySemanticsVersion || w.From%3600 != 0 || w.To%3600 != 0 || w.From >= w.To {
		return unavailableAnalysis()
	}
	totals := analysis.Totals{}
	for h := w.From; h < w.To; h += 3600 {
		hour, ok := v.hourTotals(s, analysisHourKey{uid, h})
		if !ok || !addAnalysisTotals(&totals, hour) {
			return unavailableAnalysis()
		}
	}
	return analysis.Value{Available: true, Totals: &totals}
}

// hourTotals checks one member-hour: cached totals of an identical proof, a
// known empty hour, or its rows hashed and counted against the proof.
func (v analysisHourlyView) hourTotals(s UsageFactMemberState, key analysisHourKey) (analysis.Totals, bool) {
	if t, ok := v.checked[key]; ok {
		return t, true
	}
	rows := v.facts[key]
	if len(rows) == 0 && analysisKnownEmpty(s, analysis.Window{From: key.hour, To: key.hour + 3600}) {
		return analysis.Totals{}, true
	}
	proof, exists := v.proofs[key]
	cacheKey := v.cacheKey(proof)
	if !exists || cacheKey.hash == "" || !usageFactMemberMetricsMatchState(factsMetrics(rows), proof) || usageFactContentHash(rows) != proof.ContentHash {
		return analysis.Totals{}, false
	}
	totals := analysis.Totals{}
	for _, row := range rows {
		if row.PromptTokens < 0 || row.CompletionTokens < 0 || !addAnalysisTotals(&totals, analysis.Totals{Requests: row.Requests, Tokens: row.PromptTokens + row.CompletionTokens, ConsumeQuota: row.ConsumeQuota, RefundQuota: row.RefundQuota}) {
			return analysis.Totals{}, false
		}
	}
	v.cache.put(cacheKey, totals)
	return totals, true
}

func (r customerAnalysisReader) readHours(ctx context.Context, p analysis.Plan) (map[analysis.Window]analysis.Value, error) {
	if r.rollups == nil {
		r.rollups = map[int64]map[analysis.Window]analysis.Value{}
	}
	out := map[analysis.Window]analysis.Value{}
	err := r.m.usageFactsInteractiveReadStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		view, err := loadAnalysisHourlyView(tx, r.ids, p.Windows(), &r.m.analysisHours)
		if err != nil {
			return err
		}
		for _, w := range p.Windows() {
			out[w] = unavailableAnalysis()
			if w.From < r.from || w.To > r.through {
				continue
			}
			totals := analysis.Totals{}
			valid := true
			for _, uid := range r.ids {
				v := view.value(uid, w)
				if !v.Available || !addAnalysisTotals(&totals, *v.Totals) {
					valid = false
					break
				}
			}
			if valid {
				v := totals
				out[w] = analysis.Value{Available: true, Totals: &v}
			}
		}
		return nil
	})
	if err != nil {
		return out, err
	}
	for _, w := range p.Windows() {
		if out[w].Available || w.From < r.from || w.To > r.through || w.From%3600 != 0 || w.To%3600 != 0 || w.From >= w.To {
			continue
		}
		total, valid := analysis.Totals{}, true
		for h := w.From; h < w.To; h += 3600 {
			day := usageFactDayStart(h)
			rows, ok := r.rollups[day]
			if !ok {
				rows, err = r.verifiedMinuteHours(ctx, day)
				if err != nil {
					return out, err
				}
				// Only cache days that ended within this reader's through: a
				// reader with a later through must not reuse a day this one
				// skipped as unfinished.
				if r.rollups != nil && day+86400 <= r.through {
					r.rollups[day] = rows
				}
			}
			v := rows[analysis.Window{From: h, To: h + 3600}]
			if !v.Available || v.Totals == nil || !addAnalysisTotals(&total, *v.Totals) {
				valid = false
				break
			}
		}
		if valid {
			out[w] = analysis.Value{Available: true, Totals: &total, Source: "verified_minute_rollup"}
		}
	}
	return out, nil
}

// This read adapter never divides daily totals. All 24 hours must come from
// certified minutes and reconcile all four counters with published day facts.
// Any existing bad or unfinished hourly record prevents fallback for that day.
func (r customerAnalysisReader) verifiedMinuteHours(ctx context.Context, day int64) (map[analysis.Window]analysis.Value, error) {
	missing := map[analysis.Window]analysis.Value{}
	w := analysis.Window{From: day, To: day + 86400}
	if day < r.from || w.To > r.through {
		return missing, nil
	}
	var native analysisHourlyView
	err := r.m.usageFactsInteractiveReadStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var e error
		native, e = loadAnalysisHourlyView(tx, r.ids, []analysis.Window{w}, &r.m.analysisHours)
		return e
	})
	if err != nil {
		return nil, err
	}
	for _, uid := range r.ids {
		s, ok := native.states[uid]
		if !ok || !s.Active || s.SourceEpoch == "" || s.ClassificationVersion != userTrafficClassificationVersion || s.QuerySemanticsVersion != usageFactQuerySemanticsVersion {
			return missing, nil
		}
		for h := day; h < w.To; h += 3600 {
			key := analysisHourKey{uid, h}
			_, proof := native.proofs[key]
			if (proof || len(native.facts[key]) > 0) && !native.value(uid, analysis.Window{From: h, To: h + 3600}).Available {
				return missing, nil
			}
		}
	}
	controls, err := r.readCoarse(ctx, singleWindowAnalysisPlan("day", w))
	if err != nil {
		return nil, err
	}
	control := controls[w]
	if !control.Available || control.Totals == nil {
		return missing, nil
	}
	p := analysis.Plan{Grain: "minute"}
	for h := day; h < w.To; h += 3600 {
		hw := analysis.Window{From: h, To: h + 3600}
		p.Pairs = append(p.Pairs, analysis.Pair{Current: hw, Baseline: hw})
	}
	rows, err := r.readMinutes(ctx, p)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return missing, nil
	}
	if err != nil {
		return nil, err
	}
	total := analysis.Totals{}
	for _, pair := range p.Pairs {
		v := rows[pair.Current]
		if !v.Available || v.Totals == nil || !addAnalysisTotals(&total, *v.Totals) {
			return missing, nil
		}
		nativeTotal, allNative := analysis.Totals{}, true
		for _, uid := range r.ids {
			n := native.value(uid, pair.Current)
			if !n.Available || n.Totals == nil || !addAnalysisTotals(&nativeTotal, *n.Totals) {
				allNative = false
				break
			}
		}
		if allNative && nativeTotal != *v.Totals {
			return missing, nil
		}
	}
	if total != *control.Totals {
		return missing, nil
	}
	return rows, nil
}

func singleWindowAnalysisPlan(grain string, w analysis.Window) analysis.Plan {
	return analysis.Plan{Grain: grain, Pairs: []analysis.Pair{{Current: w, Baseline: w}}}
}

func analysisKnownEmpty(s UsageFactMemberState, w analysis.Window) bool {
	if s.SourceFloorCheckedAt <= 0 || s.SourceFloorHour == nil || s.SourceEpoch == "" || s.ClassificationVersion != userTrafficClassificationVersion || s.QuerySemanticsVersion != usageFactQuerySemanticsVersion {
		return false
	}
	return (s.SourceHistoryStatus == "no_history" && s.SourceFirstLogHour == nil) || (s.SourceHistoryStatus == "complete_hot" && s.SourceFirstLogHour != nil && w.To <= *s.SourceFirstLogHour)
}

func addAnalysisTotals(dst *analysis.Totals, src analysis.Totals) bool {
	const maximum = int64(1<<63 - 1)
	values := []struct {
		dst *int64
		src int64
	}{{&dst.Requests, src.Requests}, {&dst.Tokens, src.Tokens}, {&dst.ConsumeQuota, src.ConsumeQuota}, {&dst.RefundQuota, src.RefundQuota}}
	for _, v := range values {
		if v.src < 0 || *v.dst > maximum-v.src {
			return false
		}
	}
	for _, v := range values {
		*v.dst += v.src
	}
	return true
}

type analysisMinute struct {
	BucketTs               int64
	Requests               int64
	Tokens                 int64
	ConsumeQuota           int64
	RefundQuota            int64
	MinVersion, MaxVersion int
	InvalidRows            int64
}

func (r customerAnalysisReader) readMinutes(ctx context.Context, p analysis.Plan) (map[analysis.Window]analysis.Value, error) {
	out := map[analysis.Window]analysis.Value{}
	err := r.m.storeDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var state MetricFinalizeState
		if err := tx.First(&state, 1).Error; err != nil {
			return err
		}
		rows := map[int64]analysisMinute{}
		var certified []analysis.Window
		for _, span := range analysisRanges(p.Windows()) {
			span.From = max(span.From, state.CoverageFromTs)
			span.To = min(span.To, state.NextTs, r.through)
			if span.From >= span.To || state.SemanticsVersion != stabilityTrafficClassificationVersion {
				continue
			}
			projection, err := capacityProjectionCoverage(ctx, tx, span.From, span.To)
			if err != nil {
				return err
			}
			if projection.RequestErrors != 0 {
				continue
			}
			var values []analysisMinute
			err = tx.Model(&CapacityUserMinuteSample{}).Select(`bucket_ts,SUM(success+anomaly) requests,SUM(tokens) tokens,SUM(quota) consume_quota,SUM(refund_quota) refund_quota,MIN(traffic_class_version) min_version,MAX(traffic_class_version) max_version,SUM(CASE WHEN success<0 OR anomaly<0 OR failed<0 OR tokens<0 OR quota<0 OR refund_quota<0 THEN 1 ELSE 0 END) invalid_rows`).Where("user_id IN ? AND bucket_ts>=? AND bucket_ts<?", r.ids, span.From, span.To).Group("bucket_ts").Order("bucket_ts").Limit(3001).Scan(&values).Error
			if err != nil {
				return err
			}
			if len(values) > 3000 {
				return fmt.Errorf("analysis minute row limit")
			}
			for _, v := range values {
				rows[v.BucketTs] = v
			}
			certified = append(certified, span)
		}
		for _, w := range p.Windows() {
			out[w] = unavailableAnalysis()
			valid := false
			for _, span := range certified {
				if w.From >= span.From && w.To <= span.To {
					valid = true
					break
				}
			}
			if !valid {
				out[w] = analysis.Value{Reason: "分钟资料超出已核验范围或投影未对平；可选择更早时段或改用小时、日查看"}
				continue
			}
			totals := analysis.Totals{}
			for ts := w.From; ts < w.To; ts += 60 {
				if row, exists := rows[ts]; exists {
					if row.InvalidRows != 0 || row.MinVersion != state.SemanticsVersion || row.MaxVersion != state.SemanticsVersion {
						valid = false
						break
					}
					if !addAnalysisTotals(&totals, analysis.Totals{Requests: row.Requests, Tokens: row.Tokens, ConsumeQuota: row.ConsumeQuota, RefundQuota: row.RefundQuota}) {
						return fmt.Errorf("analysis counters invalid")
					}
				}
			}
			if valid {
				v := totals
				out[w] = analysis.Value{Available: true, Totals: &v}
			}
		}
		return nil
	})
	return out, err
}
