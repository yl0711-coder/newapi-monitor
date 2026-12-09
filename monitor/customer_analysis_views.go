package monitor

import (
	"context"
	"crypto/sha256"
	"encoding/json"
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

type analysisReadFunc func(context.Context, analysis.Plan) (map[analysis.Window]analysis.Value, error)

func (f analysisReadFunc) Read(ctx context.Context, p analysis.Plan) (map[analysis.Window]analysis.Value, error) {
	return f(ctx, p)
}

// customerAnalysisBudget takes the analysis lane first and then one shared
// usage read slot, both within the same queue deadline. Analyses never hold
// more than customerAnalysisCapacity shared slots at a time.
func (m *Monitor) customerAnalysisBudget(ctx context.Context) (func(), error) {
	queue, cancel := context.WithTimeout(ctx, customerAnalysisQueueWait)
	defer cancel()
	if err := acquireUsageSemaphore(queue, &m.customerAnalysisGateOnce, &m.customerAnalysisGate, customerAnalysisCapacity); err != nil {
		return nil, err
	}
	release, err := m.acquireUsageFactsReadBudget(queue)
	if err != nil {
		<-m.customerAnalysisGate
		return nil, err
	}
	return func() {
		release()
		<-m.customerAnalysisGate
	}, nil
}

func analysisHTTPError(c *gin.Context, err error) {
	if abortCanceledUsageRequest(c, err) {
		return
	}
	if errors.Is(err, errAnalysisRowLimit) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "所选范围的明细超过单次分析安全上限，请改选单个账号或更粗的时间粒度", "code": "row_limit"})
		return
	}
	c.Header("Retry-After", "2")
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "本地分析资料暂不可用或查询繁忙，请稍后重试"})
}

// analysisNotReady explains why a plan has no completed window. Shortly after
// midnight the default date (today) has no sealed hour yet; that is not a busy
// source, so the client gets a stable code and the previous day to fall back to
// instead of a retry hint.
func (m *Monitor) analysisNotReady(c *gin.Context, date string) {
	if !m.usageFactsReadRequested() || !m.usageFactsReadEnabled() {
		c.Header("Retry-After", "30")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "本地用量汇总当前不可读，请稍后重试", "code": "source_unavailable"})
		return
	}
	now := time.Now().In(usageCST)
	today := now.Format("2006-01-02")
	todayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, usageCST).Unix()
	if (date == "" || date == today) && m.usageFactsReadyThrough.Load() <= todayStart {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "今天还没有已完成的小时汇总（每个整点后数分钟发布）", "code": "today_not_ready", "suggested_date": now.AddDate(0, 0, -1).Format("2006-01-02")})
		return
	}
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "所选时段暂无已完成汇总，请选择更早的时段", "code": "period_not_ready"})
}

// analysisOverviewPlan uses the same plan builder as the charts, including
// closed-hour progress on today's date. period selects the compared span:
// the selected day, the 7 days ending on it, or the month to the same progress.
func (m *Monitor) analysisOverviewPlan(c *gin.Context) (analysis.Plan, analysis.Pair, error) {
	if !m.usageFactsReadRequested() || !m.usageFactsReadEnabled() {
		return analysis.Plan{}, analysis.Pair{}, analysis.ErrNotReady
	}
	period := c.DefaultQuery("period", "day")
	if period != "day" && period != "week" && period != "month" {
		return analysis.Plan{}, analysis.Pair{}, analysis.ErrInput
	}
	now := time.Now()
	p, err := analysis.BuildPlan(analysis.Request{Date: c.DefaultQuery("date", now.In(usageCST).Format("2006-01-02")), Grain: period, Baseline: c.DefaultQuery("baseline", "previous")}, now, m.usageFactsReadyThrough.Load())
	if err != nil {
		return p, analysis.Pair{}, err
	}
	return p, p.Pairs[len(p.Pairs)-1], nil
}

type analysisOverviewRow struct {
	GroupID  int64            `json:"group_id"`
	Name     string           `json:"name"`
	Members  int              `json:"members"`
	Point    analysis.Point   `json:"point"`
	Activity analysisActivity `json:"activity"`
}

type analysisOverview struct {
	Window  analysis.Pair         `json:"window"`
	Rows    []analysisOverviewRow `json:"rows"`
	Through int64                 `json:"through"`
	Period  string                `json:"period"`
}

// customerAnalysisIDChunk bounds one IN list; customerAnalysisMaxAccounts
// bounds one overview (the earlier fixed 200-account cap rejected the request).
const (
	customerAnalysisIDChunk     = 200
	customerAnalysisMaxAccounts = 2000
)

func (m *Monitor) serveCustomerAnalysisOverview(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 8*time.Second)
	defer cancel()
	p, pair, err := m.analysisOverviewPlan(c)
	if err != nil {
		if errors.Is(err, analysis.ErrNotReady) {
			m.analysisNotReady(c, c.Query("date"))
		} else {
			c.JSON(http.StatusBadRequest, gin.H{"error": "日期、对比周期或对照方式无效"})
		}
		return
	}
	tracked, err := m.listTracked()
	if err != nil {
		analysisHTTPError(c, err)
		return
	}
	published, _, err := m.listTrackedForUsageReadCoverage(ctx)
	if err != nil {
		analysisHTTPError(c, err)
		return
	}
	if len(tracked) > customerAnalysisMaxAccounts {
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("被盯账号超过 %d 个，超出单次客户总览安全范围", customerAnalysisMaxAccounts)})
		return
	}
	var groups []CustomerGroup
	if err = m.storeDB.WithContext(ctx).Select("id", "name").Find(&groups).Error; err != nil {
		analysisHTTPError(c, err)
		return
	}
	// The current group assignment is part of the cache namespace, not only IDs.
	scope, _ := json.Marshal(struct {
		Users  []TrackedUser
		Groups []CustomerGroup
	}{tracked, groups})
	key := m.usageFactCacheKey(fmt.Sprintf("customer-analysis/overview/v3:%x:%s:%s:%s:%d:%d", sha256.Sum256(scope), p.Date, p.Grain, p.Baseline, p.Through, m.usageFactsReadyFrom.Load()))
	var result analysisOverview
	err = m.loadUsageAggregateJSON(ctx, key, 30*time.Second, usageRefreshRequested(c), &result, func() (any, error) {
		release, e := m.customerAnalysisBudget(ctx)
		if e != nil {
			return nil, e
		}
		defer release()
		out, e := m.buildAnalysisOverview(ctx, pair, tracked, published, groups, p.Through)
		out.Period = p.Grain
		return out, e
	})
	if err != nil {
		analysisHTTPError(c, err)
		return
	}
	c.JSON(http.StatusOK, result)
}

func (m *Monitor) buildAnalysisOverview(ctx context.Context, pair analysis.Pair, tracked, published []TrackedUser, groups []CustomerGroup, through int64) (analysisOverview, error) {
	out := analysisOverview{Window: pair, Through: through, Rows: []analysisOverviewRow{}}
	ids := idsOf(published)
	available := map[int64]bool{}
	for _, id := range ids {
		available[id] = true
	}
	values := map[analysis.Window]map[int64]analysis.Value{}
	activity := map[int64]analysisUserActivity{}
	if len(ids) > 0 {
		err := m.usageFactsInteractiveReadStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			var e error
			if activity, e = loadAnalysisActivity(tx, ids, m.usageFactsReadyFrom.Load(), through); e != nil {
				return e
			}
			var partials []analysis.Window
			for _, w := range []analysis.Window{pair.Current, pair.Baseline} {
				if w.To != usageFactDayStart(w.To) {
					partials = append(partials, analysis.Window{From: usageFactDayStart(w.To), To: w.To})
				}
			}
			view, e := loadAnalysisHourlyView(tx, ids, partials, &m.analysisHours)
			if e != nil {
				return e
			}
			for _, w := range []analysis.Window{pair.Current, pair.Baseline} {
				rows := map[int64]analysis.Value{}
				values[w] = rows
				if w.From < m.usageFactsReadyFrom.Load() || w.To > through {
					continue
				}
				byID := map[int64]analysis.Totals{}
				for start := 0; start < len(ids); start += customerAnalysisIDChunk {
					chunk := ids[start:min(start+customerAnalysisIDChunk, len(ids))]
					cte, args, e := usageFactsCTE(chunk, w.From, w.To, 0)
					if e != nil {
						return e
					}
					var totals []struct {
						UserID int64
						analysis.Totals
					}
					if e = tx.Raw(cte+`SELECT user_id,COALESCE(SUM(requests),0) requests,COALESCE(SUM(prompt_tokens+completion_tokens),0) tokens,COALESCE(SUM(consume_quota),0) consume_quota,COALESCE(SUM(refund_quota),0) refund_quota FROM facts GROUP BY user_id`, args...).Scan(&totals).Error; e != nil {
						return e
					}
					for _, r := range totals {
						byID[r.UserID] = r.Totals
					}
				}
				for _, uid := range ids {
					if w.To != usageFactDayStart(w.To) && !view.value(uid, analysis.Window{From: usageFactDayStart(w.To), To: w.To}).Available {
						continue
					}
					t := byID[uid]
					rows[uid] = analysis.Value{Available: true, Totals: &t}
				}
			}
			return nil
		})
		if err != nil {
			return out, err
		}
	}
	byGroup := map[int64][]TrackedUser{}
	names := map[int64]string{0: "未分组账号"}
	for _, g := range groups {
		names[g.ID] = g.Name
	}
	for _, u := range tracked {
		byGroup[u.GroupID] = append(byGroup[u.GroupID], u)
	}
	for gid, members := range byGroup {
		sum := func(w analysis.Window) analysis.Value {
			t := analysis.Totals{}
			for _, u := range members {
				v := values[w][u.UserID]
				if !available[u.UserID] || !v.Available || v.Totals == nil || !addAnalysisTotals(&t, *v.Totals) {
					return unavailableAnalysis()
				}
			}
			return analysis.Value{Available: true, Totals: &t}
		}
		name := names[gid]
		if name == "" {
			name = "客户 #" + strconv.FormatInt(gid, 10)
		}
		row := analysisOverviewRow{GroupID: gid, Name: name, Members: len(members), Point: analysis.Compare(pair, sum(pair.Current), sum(pair.Baseline))}
		// Activity is only certified when every member's history is published.
		allPublished := true
		for _, u := range members {
			allPublished = allPublished && available[u.UserID]
		}
		if allPublished {
			row.Activity = combineAnalysisActivity(activity, idsOf(members), m.usageFactsReadyFrom.Load(), through)
		}
		out.Rows = append(out.Rows, row)
	}
	sort.Slice(out.Rows, func(i, j int) bool { return out.Rows[i].GroupID < out.Rows[j].GroupID })
	return out, nil
}

type analysisDimension struct {
	Key   string `json:"key"`
	Label string `json:"label"`
	analysis.Totals
	InputTokens  int64 `json:"input_tokens"`
	OutputTokens int64 `json:"output_tokens"`
}
type analysisBreakdowns struct {
	Available bool                           `json:"available"`
	Reason    string                         `json:"reason,omitempty"`
	Summary   analysis.Value                 `json:"summary"`
	Rows      map[string][]analysisDimension `json:"rows"`
	// Split is true when rows carry token identity and the input/output split.
	Split  bool  `json:"split"`
	Input  int64 `json:"input_tokens"`
	Output int64 `json:"output_tokens"`
}
type analysisDetails struct {
	Part            string                      `json:"part"`
	Report          analysis.Report             `json:"report"`
	Focus           analysis.Point              `json:"focus"`
	BaselineWindow  analysis.Window             `json:"baseline_window"`
	BaselineQuality analysis.Quality            `json:"baseline_quality"`
	Changes         analysisDimensionComparison `json:"changes"`
	Members         []map[string]any            `json:"members"`
	Version         string                      `json:"version"`
	Window          analysis.Window             `json:"window"`
	Daily           analysis.Report             `json:"daily"`
	Heat            analysis.Report             `json:"heat"`
	Breakdown       analysisBreakdowns          `json:"breakdown"`
	Quality         analysis.Quality            `json:"quality"`
	HeatReason      string                      `json:"heat_reason,omitempty"`
	QualityNote     string                      `json:"quality_note,omitempty"`
	Activity        analysisActivity            `json:"activity"`
}

func (m *Monitor) serveCustomerAnalysisDetails(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	// usageAggregateAuthorizationGuard re-reads the serving snapshot with
	// c.Request.Context() after this handler returns; hand back the original
	// request so that check does not run on the cancelled handler context.
	original := c.Request
	defer func() {
		c.Request = original
		cancel()
	}()
	ctx = withReportProjectionCache(ctx)
	c.Request = c.Request.WithContext(ctx)
	p, point, err := m.customerAnalysisPlan(c)
	if err != nil {
		if errors.Is(err, analysis.ErrInput) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "日期、观察窗口或所选时段无效"})
		} else if errors.Is(err, analysis.ErrNotReady) {
			m.analysisNotReady(c, c.Query("date"))
		} else {
			analysisHTTPError(c, err)
		}
		return
	}
	members, err := m.customerAnalysisMembers(ctx, c.Query("group_id"), c.Query("user_id"))
	if err != nil {
		if errors.Is(err, analysis.ErrInput) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "所选客户或账号不在可读范围"})
		} else {
			analysisHTTPError(c, err)
		}
		return
	}
	part := c.DefaultQuery("part", analysisPartAll)
	if part != analysisPartAll && part != analysisPartCore && part != analysisPartExtra {
		c.JSON(http.StatusBadRequest, gin.H{"error": "读取部分无效"})
		return
	}
	horizon := customerAnalysisVersionHorizon(p, m.usageFactsReadyThrough.Load(), time.Now())
	version, err := m.customerAnalysisVersion(ctx, horizon)
	if err != nil {
		analysisHTTPError(c, err)
		return
	}
	scope, _ := json.Marshal(membersForCustomerAnalysis(members))
	key := m.usageFactCacheKey(fmt.Sprintf("customer-analysis/complete/v6:%x:%s:%s:%s:%s:%d:%d:%d:%d:%s", sha256.Sum256(scope), part, p.Date, p.Grain, p.Baseline, p.Days, point, p.Pairs[0].Current.From, m.usageFactsReadyFrom.Load(), version))
	var result analysisDetails
	err = m.loadUsageAggregateJSON(ctx, key, 30*time.Second, usageRefreshRequested(c), &result, func() (any, error) {
		release, e := m.customerAnalysisBudget(ctx)
		if e != nil {
			return nil, e
		}
		defer release()
		r := customerAnalysisReader{m: m, ids: idsOf(members), from: m.usageFactsReadyFrom.Load(), through: p.Through, rollups: map[int64]map[analysis.Window]analysis.Value{}}
		out, e := r.buildDetails(ctx, p, point, members, part)
		out.Version = version
		return out, e
	})
	if err != nil {
		analysisHTTPError(c, err)
		return
	}
	after, err := m.customerAnalysisVersion(ctx, horizon)
	if err != nil {
		analysisHTTPError(c, err)
		return
	}
	if after != version {
		c.JSON(http.StatusConflict, gin.H{"error": "汇总版本刚刚更新，请点击更新分析重新读取；未展示混合版本"})
		return
	}
	c.JSON(http.StatusOK, result)
}

// Detail parts. "core" is everything except the two slow panels, so the page
// can show the trend first; "extra" is the 7-day heat map and request quality
// for the same focused pair; "all" is both in one response.
const (
	analysisPartAll   = "all"
	analysisPartCore  = "core"
	analysisPartExtra = "extra"
)

func (r customerAnalysisReader) buildDetails(ctx context.Context, p analysis.Plan, point int, members []TrackedUser, part string) (analysisDetails, error) {
	if r.rollups == nil {
		r.rollups = map[int64]map[analysis.Window]analysis.Value{}
	}
	stages := newAnalysisStages()
	defer stages.report("details-" + part)
	pair, err := analysis.Focus(p, point)
	if err != nil {
		return analysisDetails{}, err
	}
	out := analysisDetails{Part: part, Window: pair.Current, BaselineWindow: pair.Baseline, Members: membersForCustomerAnalysis(members)}
	if part != analysisPartExtra {
		if err = r.coreDetails(ctx, p, pair, members, &out, stages); err != nil {
			return out, err
		}
	} else {
		if out.Focus, err = r.focusPoint(ctx, p, pair); err != nil {
			return out, err
		}
		stages.mark("focus")
	}
	if part != analysisPartCore {
		if err = r.extraDetails(ctx, p, pair, &out, stages); err != nil {
			return out, err
		}
	}
	if ctx.Err() != nil {
		return out, ctx.Err()
	}
	return out, nil
}

func (r customerAnalysisReader) coreDetails(ctx context.Context, p analysis.Plan, pair analysis.Pair, members []TrackedUser, out *analysisDetails, stages *analysisStages) (err error) {
	readyThrough := r.m.usageFactsReadyThrough.Load()
	if err = r.m.usageFactsInteractiveReadStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		users, e := loadAnalysisActivity(tx, r.ids, r.from, readyThrough)
		if e == nil {
			out.Activity = combineAnalysisActivity(users, r.ids, r.from, readyThrough)
		}
		return e
	}); err != nil {
		return err
	}
	stages.mark("activity")
	out.Report, err = analysis.BuildReport(ctx, analysisReadFunc(r.readUnlocked), p)
	if err != nil {
		return err
	}
	stages.mark("trend")
	if out.Focus, err = r.focusPoint(ctx, p, pair); err != nil {
		return err
	}
	stages.mark("focus")
	// Week/month grains carry their own fixed baselines; the daily chart then
	// compares with the previous day. Day-shift baselines apply unchanged.
	dailyBaseline := "previous"
	if p.Baseline == "week" || p.Baseline == "workday" || strings.HasPrefix(p.Baseline, analysis.BaselineDatePrefix) {
		dailyBaseline = p.Baseline
	}
	// A fixed 90-day observation set (one grouped read) lets the daily chart
	// switch 7/14/30/90 locally, without changing the focused comparison scope.
	dp, err := analysis.BuildPlan(analysis.Request{Date: p.Date, Grain: "day", Baseline: dailyBaseline, Days: 90}, time.Now(), r.m.usageFactsReadyThrough.Load())
	if err != nil {
		return err
	}
	dailyReader := r
	dailyReader.through = r.m.usageFactsReadyThrough.Load()
	out.Daily, err = analysis.BuildReport(ctx, analysisReadFunc(dailyReader.readUnlocked), dp)
	if err != nil {
		return err
	}
	stages.mark("daily")
	out.Breakdown, err = r.periodBreakdown(ctx, pair.Current, members, p.Grain)
	if err != nil {
		return err
	}
	other, err := r.periodBreakdown(ctx, pair.Baseline, members, p.Grain)
	if err != nil {
		return err
	}
	out.Changes = compareAnalysisDimensions(pair, out.Breakdown, other)
	stages.mark("breakdown")
	return nil
}

// focusPoint is the summary for the focused pair; quality depends on it.
func (r customerAnalysisReader) focusPoint(ctx context.Context, p analysis.Plan, pair analysis.Pair) (analysis.Point, error) {
	focusGrain := p.Grain
	// Sealed daily totals can remain available after detailed hours expire.
	// This certifies the full-day summary, never fills missing chart hours.
	if p.Grain == "hour" && pair.Current.From == usageFactDayStart(pair.Current.From) && pair.Current.To == usageFactDayStart(pair.Current.To) && pair.Baseline.From == usageFactDayStart(pair.Baseline.From) && pair.Baseline.To == usageFactDayStart(pair.Baseline.To) {
		focusGrain = "day"
	}
	focusPlan := analysis.Plan{Grain: focusGrain, Pairs: []analysis.Pair{pair}}
	focused, err := analysis.BuildReport(ctx, analysisReadFunc(r.readUnlocked), focusPlan)
	if err != nil {
		return analysis.Point{}, err
	}
	return focused.Points[0], nil
}

func (r customerAnalysisReader) extraDetails(ctx context.Context, p analysis.Plan, pair analysis.Pair, out *analysisDetails, stages *analysisStages) (err error) {
	dailyReader := r
	dailyReader.through = r.m.usageFactsReadyThrough.Load()
	date, _ := time.ParseInLocation("2006-01-02", p.Date, usageCST)
	heat := analysis.Plan{Date: p.Date, Grain: "hour", Through: dailyReader.through, Timezone: p.Timezone}
	for day := date.Unix() - 6*86400; day <= date.Unix(); day += 86400 {
		for h := int64(0); h < 24; h++ {
			w := analysis.Window{From: day + h*3600, To: day + (h+1)*3600}
			heat.Pairs = append(heat.Pairs, analysis.Pair{Label: time.Unix(w.From, 0).In(usageCST).Format("01-02 15:04"), Current: w, Baseline: w})
		}
	}
	out.Heat, err = analysis.BuildReport(ctx, analysisReadFunc(dailyReader.readUnlocked), heat)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		out.Heat = analysis.Report{Plan: heat, Points: []analysis.Point{}}
		out.HeatReason = "近七天小时资料暂未取得"
		if errors.Is(err, errAnalysisRowLimit) {
			out.HeatReason = "近七天小时明细超过单次读取安全上限，请改选单个账号查看忙闲分布"
		}
	} else if !anyAnalysisPointAvailable(out.Heat.Points) {
		out.HeatReason = analysisHeatUnavailableReason(date.Unix()-6*86400, time.Now(), r.m.usageFactHourRetentionDays())
	}
	stages.mark("heat")
	out.Quality, out.BaselineQuality, out.QualityNote, err = r.comparedQuality(ctx, pair, out.Focus)
	if err != nil {
		return err
	}
	stages.mark("quality")
	return nil
}

func (r customerAnalysisReader) analysisBreakdowns(ctx context.Context, w analysis.Window, members []TrackedUser) (analysisBreakdowns, error) {
	out := analysisBreakdowns{Summary: unavailableAnalysis(), Rows: map[string][]analysisDimension{}, Reason: "所选范围资料或小时证明不足，不能用全天金额分摊"}
	if w.From < r.from || w.To > r.through || w.From >= w.To || w.From%3600 != 0 || w.To%3600 != 0 {
		return out, nil
	}
	var channels []ChannelSnap
	_ = r.m.storeDB.WithContext(ctx).Select("id", "name").Find(&channels).Error
	err := r.m.usageFactsInteractiveReadStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		partials := []analysis.Window{}
		if w.From != usageFactDayStart(w.From) {
			partials = append(partials, analysis.Window{From: w.From, To: min(w.To, usageFactDayStart(w.From)+86400)})
		}
		if w.To != usageFactDayStart(w.To) {
			start := max(w.From, usageFactDayStart(w.To))
			part := analysis.Window{From: start, To: w.To}
			if len(partials) == 0 || partials[0] != part {
				partials = append(partials, part)
			}
		}
		for _, part := range partials {
			ok, e := r.partialAnalysisHoursReady(tx, part)
			if e != nil {
				return e
			}
			if !ok {
				return nil
			}
		}
		cte, args, e := usageFactsCTE(r.ids, w.From, w.To, 0)
		if e != nil {
			return e
		}
		var rows []analysisDimensionSource
		e = tx.Raw(cte+`SELECT user_id,channel_id,grp,model_name,token_id,MAX(token_name) token_name,SUM(requests) requests,SUM(prompt_tokens+completion_tokens) tokens,SUM(prompt_tokens) input_tokens,SUM(completion_tokens) output_tokens,SUM(consume_quota) consume_quota,SUM(refund_quota) refund_quota FROM facts GROUP BY user_id,channel_id,grp,model_name,token_id LIMIT 5001`, args...).Scan(&rows).Error
		if e != nil {
			return e
		}
		if len(rows) > 5000 {
			out.Reason = "维度数量超过安全范围，请缩小账号范围"
			return nil
		}
		out, e = assembleAnalysisDimensions(members, channels, rows, true)
		return e
	})
	return out, err
}

// anyAnalysisPointAvailable reports whether at least one point has data.
func anyAnalysisPointAvailable(points []analysis.Point) bool {
	for _, p := range points {
		if p.Current.Available {
			return true
		}
	}
	return false
}

// analysisHeatUnavailableReason explains an all-missing heat map. Dates older
// than the hourly-fact retention can never fill in, so say so instead of
// leaving a grey grid that looks like a fault.
func analysisHeatUnavailableReason(heatFrom int64, now time.Time, retentionDays int) string {
	if retentionDays > 0 && heatFrom < now.Unix()-int64(retentionDays)*86400 {
		return fmt.Sprintf("小时明细只保留最近 %d 天，所选日期的忙闲分布无法显示；日用量和各维度分布不受影响", retentionDays)
	}
	return "近七天小时资料暂未取得"
}

// analysisQualityUnavailableReason is the default quality reason. Minute
// records are kept for cfg.RetentionDays; older windows are out of retention.
func analysisQualityUnavailableReason(from int64, now time.Time, retentionDays int) string {
	if retentionDays > 0 && from < now.Unix()-int64(retentionDays)*86400 {
		return fmt.Sprintf("分钟质量记录只保留最近 %d 天，所选时段超出保留期；缺失资料不计为零", retentionDays)
	}
	return "所选范围没有完整分钟覆盖；缺失资料不计为零"
}

func (r customerAnalysisReader) analysisQuality(ctx context.Context, w analysis.Window) (analysis.Quality, error) {
	out := analysis.Quality{Window: w, Reason: analysisQualityUnavailableReason(w.From, time.Now(), r.m.cfg.RetentionDays)}
	if w.From >= w.To || w.From%60 != 0 || w.To%60 != 0 || w.To-w.From > 32*86400 {
		out.Reason = "质量统计仅支持32天内的完整分钟范围"
		return out, nil
	}
	err := r.m.storeDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var s MetricFinalizeState
		if e := tx.First(&s, 1).Error; e != nil {
			return e
		}
		if s.SemanticsVersion != stabilityTrafficClassificationVersion {
			out.Reason = "请求质量汇总口径尚未匹配，暂不生成质量判断"
			return nil
		}
		if w.From < s.CoverageFromTs || w.To > s.NextTs {
			out.Reason = "尚无可用于所选时段的完整请求质量覆盖"
			if s.CoverageFromTs > 0 && s.NextTs > s.CoverageFromTs {
				out.Reason = fmt.Sprintf("请求质量已核验范围为 %s → %s（北京时间，结束时间不含）；所选时段超出该范围，缺失不计为零", time.Unix(s.CoverageFromTs, 0).In(usageCST).Format("2006-01-02 15:04"), time.Unix(s.NextTs, 0).In(usageCST).Format("2006-01-02 15:04"))
			}
			return nil
		}
		// Global projection reconciliation is shared within this report request.
		projection, e := r.m.analysisProjectionCoverage(ctx, tx, s, w.From, w.To)
		if e != nil {
			return e
		}
		if projection.RequestErrors != 0 {
			out.Reason = "请求质量分钟投影尚未对平，暂不生成质量判断"
			return nil
		}
		var v struct {
			Success, Anomaly, Failed, Observed int64
			B0, B1, B2, B3, B4, B5             int64
			PeakUsage, PeakAttempt, PeakTokens int64
			MinVersion, MaxVersion             int
			Invalid, Rows                      int64
		}
		query := `WITH minutes AS (
   SELECT bucket_ts,SUM(success) success,SUM(anomaly) anomaly,SUM(failed) failed,SUM(tokens) tokens,SUM(ttft_observed) observed,
   SUM(ttft_500) b0,SUM(ttft_1k) b1,SUM(ttft_2k) b2,SUM(ttft_5k) b3,SUM(ttft_10k) b4,SUM(ttft_inf) b5,
   MIN(traffic_class_version) min_version,MAX(traffic_class_version) max_version,
   SUM(CASE WHEN success<0 OR anomaly<0 OR failed<0 OR tokens<0 THEN 1 ELSE 0 END) invalid
   FROM capacity_user_minute_samples WHERE user_id IN ? AND bucket_ts>=? AND bucket_ts<? GROUP BY bucket_ts
  ) SELECT COUNT(*) rows,COALESCE(SUM(success),0) success,COALESCE(SUM(anomaly),0) anomaly,COALESCE(SUM(failed),0) failed,COALESCE(SUM(observed),0) observed,
   COALESCE(SUM(b0),0) b0,COALESCE(SUM(b1),0) b1,COALESCE(SUM(b2),0) b2,COALESCE(SUM(b3),0) b3,COALESCE(SUM(b4),0) b4,COALESCE(SUM(b5),0) b5,
   COALESCE(MAX(success+anomaly),0) peak_usage,COALESCE(MAX(success+anomaly+failed),0) peak_attempt,COALESCE(MAX(tokens),0) peak_tokens,
   COALESCE(MIN(min_version),0) min_version,COALESCE(MAX(max_version),0) max_version,COALESCE(SUM(invalid),0) invalid FROM minutes`
		if e = tx.Raw(query, r.ids, w.From, w.To).Scan(&v).Error; e != nil {
			return e
		}
		if v.Invalid != 0 || (v.Rows > 0 && (v.MinVersion != s.SemanticsVersion || v.MaxVersion != s.SemanticsVersion)) {
			out.Reason = "请求质量记录校验未通过，暂不生成质量判断"
			return nil
		}
		out.Success, out.Anomaly, out.Failed, out.Observed = v.Success, v.Anomaly, v.Failed, v.Observed
		out.PeakUsageRPM, out.PeakAttemptRPM, out.PeakTPM = v.PeakUsage, v.PeakAttempt, v.PeakTokens
		out.UsageRequests = out.Success
		if !analysisAddCounter(&out.UsageRequests, out.Anomaly) {
			return fmt.Errorf("invalid quality counts")
		}
		out.Attempts = out.UsageRequests
		if !analysisAddCounter(&out.Attempts, out.Failed) || out.PeakUsageRPM < 0 || out.PeakAttemptRPM < 0 || out.PeakTPM < 0 {
			return fmt.Errorf("invalid quality counts")
		}
		out.Available = true
		out.Reason = ""
		out.FRTAvailable = projection.FRTErrors == 0 && s.TTFTSemanticsVersion == ttftCoverageSemanticsVersion && w.From >= s.TTFTCoverageFromTs && w.To <= s.TTFTCoverageThroughTs && capacityTTFTRowsComplete(ctx, tx, w.From, w.To)
		if out.FRTAvailable {
			out.FRTP95 = analysis.HistogramP95([6]int64{v.B0, v.B1, v.B2, v.B3, v.B4, v.B5}, out.Observed)
			if out.Observed > 0 && out.FRTP95 == nil {
				out.FRTAvailable = false
			}
		}
		return nil
	})
	return out, err
}

func analysisAddCounter(dst *int64, value int64) bool {
	if value < 0 || *dst < 0 || *dst > int64(1<<63-1)-value {
		return false
	}
	*dst += value
	return true
}

// registerUsageReportRoutes registers the usage page's read-only reports and
// the customer analysis page. Handler chains are unchanged from the original
// RegisterRoutes block; analysis reads share its timing diagnostics and
// serving-snapshot authorization.
func (m *Monitor) registerUsageReportRoutes(r *gin.Engine, reports *gin.RouterGroup) {
	reports.GET("/usage/users", m.listTrackedUsers)                                                                                 // 用户用量:被盯名单(含分组)
	reports.GET("/usage/groups", m.listGroups)                                                                                      // 用户用量:客户分组列表
	reports.GET("/usage/followups", m.usageReadTimingDiagnostic("followups", m.usageAggregateAuthorizationGuard(m.serveFollowUps))) // 用户用量:待跟进清单
	reports.GET("/usage/followups/log", m.listFollowLogs)                                                                           // 用户用量:某客户跟进记录
	reports.GET("/usage/settings", m.getUsageSettings)                                                                              // 用户用量:跟进阈值(读)
	reports.GET("/usage/matrix", m.usageReadTimingDiagnostic("matrix", m.usageAggregateAuthorizationGuard(m.serveUsageMatrix)))     // 用户用量:列表页矩阵(前端渲染 行=用户×列=日期,格=当日费用)
	reports.GET("/usage/stats", m.usageReadTimingDiagnostic("stats", m.usageAggregateAuthorizationGuard(m.serveUsageStats)))        // 用户用量:单用户详情聚合(每日/分组/模型/费用)
	r.GET("/customer-analysis.js", func(c *gin.Context) {
		c.Header("Cache-Control", "no-cache")
		c.Data(http.StatusOK, "application/javascript; charset=utf-8", customerAnalysisBundle)
	})
	r.GET("/customer-analysis.css", func(c *gin.Context) {
		c.Header("Cache-Control", "no-cache")
		c.Data(http.StatusOK, "text/css; charset=utf-8", customerAnalysisCSS)
	})
	reports.GET("/usage/analysis", m.usageReadTimingDiagnostic("analysis", m.usageAggregateAuthorizationGuard(m.serveCustomerAnalysis)))
	reports.GET("/usage/analysis/overview", m.usageReadTimingDiagnostic("analysis-overview", m.usageAggregateAuthorizationGuard(m.serveCustomerAnalysisOverview)))
	reports.GET("/usage/analysis/details", m.usageReadTimingDiagnostic("analysis-details", m.usageAggregateAuthorizationGuard(m.serveCustomerAnalysisDetails)))
}

// comparedQuality reads request quality for both sides of pair. Minute quality
// is verified about an hour after the fact, so a period that runs up to now
// (today) always extends past it. Instead of withholding the whole period, both
// sides are cut to the same verified whole-hour length and reconciled against
// the usage summary of exactly those hours; the note says where quality stops.
func (r customerAnalysisReader) comparedQuality(ctx context.Context, pair analysis.Pair, focus analysis.Point) (analysis.Quality, analysis.Quality, string, error) {
	qualityPair, usage, note := pair, focus, ""
	var state MetricFinalizeState
	if e := r.m.storeDB.WithContext(ctx).First(&state, 1).Error; e == nil {
		if clipped, ok := clipQualityPair(pair, state.CoverageFromTs, state.NextTs); ok {
			report, e := analysis.BuildReport(ctx, analysisReadFunc(r.readUnlocked), analysis.Plan{Grain: "hour", Pairs: []analysis.Pair{clipped}})
			if e != nil {
				return analysis.Quality{}, analysis.Quality{}, "", e
			}
			qualityPair, usage = clipped, report.Points[0]
			note = fmt.Sprintf("请求质量统计至 %s（分钟质量记录约 1 小时后核验完成），对照时段截取相同时长", time.Unix(clipped.Current.To, 0).In(usageCST).Format("01-02 15:04"))
		}
	}
	quality := func(w analysis.Window, value analysis.Value) analysis.Quality {
		v, e := r.analysisQuality(ctx, w)
		if e != nil {
			return analysis.Quality{Window: w, Reason: "质量汇总暂不可用，其他用量不受影响"}
		}
		if v.Available && value.Available && value.Totals != nil && v.UsageRequests != value.Totals.Requests {
			return analysis.Quality{Window: w, Reason: "分钟质量与用量汇总尚未对平，暂不生成质量判断"}
		}
		return v
	}
	current, baseline := quality(qualityPair.Current, usage.Current), quality(qualityPair.Baseline, usage.Baseline)
	// Quality comes from minute records; without the usage summary of the same
	// scope it cannot be reconciled, so say so instead of implying it was.
	if (current.Available && !usage.Current.Available) || (baseline.Available && !usage.Baseline.Available) {
		unreconciled := "部分时段用量汇总不完整，质量数字来自分钟记录，未与用量汇总对账"
		if note != "" {
			unreconciled = note + "；" + unreconciled
		}
		note = unreconciled
	}
	return current, baseline, note, ctx.Err()
}

// clipQualityPair cuts an hour-aligned pair whose current side runs past the
// verified minute range to the last verified whole hour, and the baseline to
// the same length. It refuses when less than one whole hour is verified or the
// period starts before verified coverage (that is a retention gap, not lag).
func clipQualityPair(pair analysis.Pair, coverageFrom, next int64) (analysis.Pair, bool) {
	end := next / 3600 * 3600
	cur, base := pair.Current, pair.Baseline
	if cur.To <= next || cur.From%3600 != 0 || base.From%3600 != 0 || cur.From < coverageFrom || end-cur.From < 3600 {
		return pair, false
	}
	length := end - cur.From
	pair.Current.To, pair.Baseline.To = end, base.From+length
	return pair, pair.Baseline.To <= base.To
}

// analysisStages logs where a slow analysis request spent its time, so a slow
// page can be traced to one stage from production logs alone. Nothing is
// logged for requests under two seconds; no scope, user or SQL is logged.
type analysisStages struct {
	start, last time.Time
	parts       []any
}

func newAnalysisStages() *analysisStages {
	now := time.Now()
	return &analysisStages{start: now, last: now}
}

func (s *analysisStages) mark(stage string) {
	now := time.Now()
	s.parts = append(s.parts, stage+"_ms", now.Sub(s.last).Milliseconds())
	s.last = now
}

func (s *analysisStages) report(route string) {
	if total := time.Since(s.start); total >= 2*time.Second {
		slog.Warn("客户分析分段耗时", append([]any{"route", route, "total_ms", total.Milliseconds()}, s.parts...)...)
	}
}
