package monitor

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	analysis "github.com/yl0711-coder/newapi-monitor/internal/customeranalysis"
	"gorm.io/gorm"
)

func (m *Monitor) customerAnalysisPlan(c *gin.Context) (analysis.Plan, int, error) {
	if c.Query("token_id") != "" {
		return analysis.Plan{}, -1, analysis.ErrInput
	}
	if !m.usageFactsReadRequested() || !m.usageFactsReadEnabled() {
		return analysis.Plan{}, -1, analysis.ErrNotReady
	}
	hour, days, point := 0, 7, -1
	for _, arg := range []struct {
		name string
		dst  *int
	}{{"hour", &hour}, {"days", &days}, {"point", &point}} {
		if s, ok := c.GetQuery(arg.name); ok {
			v, e := strconv.Atoi(s)
			if e != nil {
				return analysis.Plan{}, -1, analysis.ErrInput
			}
			*arg.dst = v
		}
	}
	through := m.usageFactsReadyThrough.Load()
	grain := c.DefaultQuery("grain", "hour")
	if grain == "minute" || grain == "5minute" || grain == "15minute" {
		var s MetricFinalizeState
		if e := m.storeDB.WithContext(c.Request.Context()).First(&s, 1).Error; e != nil {
			return analysis.Plan{}, -1, analysis.ErrNotReady
		}
		through = min(through, s.NextTs)
	}
	now := time.Now()
	p, e := analysis.BuildPlan(analysis.Request{Date: c.DefaultQuery("date", now.In(usageCST).Format("2006-01-02")), Grain: grain, Baseline: c.DefaultQuery("baseline", "previous"), Hour: hour, Days: days}, now, through)
	if e == nil {
		_, e = analysis.Focus(p, point)
	}
	return p, point, e
}

// customerAnalysisVersionHorizon is the latest instant any window of a details
// response can reach. A past day keeps its whole-day windows (quality reads up
// to the day end even when the last hour is not yet published), so its horizon
// is the day end. Only today's windows are clipped by BuildPlan to the
// published watermark, so today's horizon is that watermark. Minute progress
// beyond the horizon cannot change the result.
func customerAnalysisVersionHorizon(p analysis.Plan, readyThrough int64, now time.Time) int64 {
	d, err := time.ParseInLocation("2006-01-02", p.Date, usageCST)
	if err != nil {
		return max(p.Through, readyThrough)
	}
	dayEnd := d.AddDate(0, 0, 1).Unix()
	if now.Unix() >= dayEnd {
		return dayEnd
	}
	return min(max(p.Through, readyThrough), dayEnd)
}

// Version fences the entire assembled response, not just each independently
// fetched chart. Never serve a cached response across a publication change.
// The minute finalizer advances every minute; only its progress up to horizon
// can change which windows are readable, so later progress and its bookkeeping
// timestamp are left out. Otherwise any request spanning a minute boundary was
// rejected as a version change and the 30 s cache never outlived the minute.
func (m *Monitor) customerAnalysisVersion(ctx context.Context, horizon int64) (string, error) {
	var facts UsageFactSyncState
	if e := m.usageFactsStore().WithContext(ctx).Select("id", "generation", "serving_generation", "published_fingerprint", "published_range_start", "published_through", "traffic_class_version").First(&facts, 1).Error; e != nil {
		return "", e
	}
	var minute MetricFinalizeState
	e := m.storeDB.WithContext(ctx).Select("id", "next_ts", "coverage_from_ts", "semantics_version", "ttft_semantics_version", "ttft_coverage_from_ts", "ttft_coverage_through_ts", "updated_at").First(&minute, 1).Error
	if e != nil && !errors.Is(e, gorm.ErrRecordNotFound) {
		return "", e
	}
	minute.NextTs = min(minute.NextTs, horizon)
	minute.TTFTCoverageThroughTs = min(minute.TTFTCoverageThroughTs, horizon)
	minute.UpdatedAt = 0
	b, _ := json.Marshal(struct {
		Facts  UsageFactSyncState
		Minute MetricFinalizeState
	}{facts, minute})
	return fmt.Sprintf("%x", sha256.Sum256(b)), nil
}

type analysisDimensionChange struct {
	Key   string         `json:"key"`
	Label string         `json:"label"`
	Point analysis.Point `json:"point"`
	// Input/output token split per side; nil when that side's source (minute
	// records) does not separate prompt and completion tokens.
	Split         *analysisTokenSplit `json:"split,omitempty"`
	BaselineSplit *analysisTokenSplit `json:"baseline_split,omitempty"`
}

type analysisTokenSplit struct {
	Input  int64 `json:"input_tokens"`
	Output int64 `json:"output_tokens"`
}

// analysisDimensions lists the breakdown dimensions. "token" (API key) exists
// only when the source keeps token identity (hourly/daily facts).
var analysisDimensions = []string{"account", "model", "group", "channel", "token"}

type analysisDimensionComparison struct {
	Summary         analysis.Point                       `json:"summary"`
	SummarySplit    *analysisTokenSplit                  `json:"summary_split,omitempty"`
	BaselineSplit   *analysisTokenSplit                  `json:"baseline_summary_split,omitempty"`
	Rows            map[string][]analysisDimensionChange `json:"rows"`
	TokenDimension  bool                                 `json:"token_dimension"`
	SplitAvailable  bool                                 `json:"split_available"`
	DimensionReason string                               `json:"dimension_reason,omitempty"`
}

func splitOf(d analysisDimension, ok bool) *analysisTokenSplit {
	if !ok {
		return nil
	}
	return &analysisTokenSplit{Input: d.InputTokens, Output: d.OutputTokens}
}

func compareAnalysisDimensions(pair analysis.Pair, a, b analysisBreakdowns) analysisDimensionComparison {
	out := analysisDimensionComparison{Summary: analysis.Compare(pair, a.Summary, b.Summary), Rows: map[string][]analysisDimensionChange{}}
	aSplit, bSplit := a.Available && a.Split, b.Available && b.Split
	// A side read from minute records has neither token identity nor the
	// prompt/completion split. A side that is merely unavailable does not
	// hide the dimension; its values show as missing like every other row.
	minuteSource := (a.Available && !a.Split) || (b.Available && !b.Split)
	out.TokenDimension = (aSplit || bSplit) && !minuteSource
	out.SplitAvailable = out.TokenDimension
	if aSplit {
		out.SummarySplit = &analysisTokenSplit{Input: a.Input, Output: a.Output}
	}
	if bSplit {
		out.BaselineSplit = &analysisTokenSplit{Input: b.Input, Output: b.Output}
	}
	if minuteSource {
		out.DimensionReason = "分钟粒度的记录不区分令牌和输入/输出 Tokens；改用小时或日粒度可查看"
	}
	for _, dim := range analysisDimensions {
		if dim == "token" && !out.TokenDimension {
			out.Rows[dim] = []analysisDimensionChange{}
			continue
		}
		left, right := map[string]analysisDimension{}, map[string]analysisDimension{}
		keys := map[string]bool{}
		for _, v := range a.Rows[dim] {
			left[v.Key] = v
			keys[v.Key] = true
		}
		for _, v := range b.Rows[dim] {
			right[v.Key] = v
			keys[v.Key] = true
		}
		out.Rows[dim] = []analysisDimensionChange{}
		for key := range keys {
			l, r := left[key], right[key]
			label := l.Label
			if label == "" {
				label = r.Label
			}
			lv, rv := unavailableAnalysis(), unavailableAnalysis()
			// Missing row is certified zero only if the whole side is complete.
			if a.Available {
				v := l.Totals
				lv = analysis.Value{Available: true, Totals: &v}
			}
			if b.Available {
				v := r.Totals
				rv = analysis.Value{Available: true, Totals: &v}
			}
			out.Rows[dim] = append(out.Rows[dim], analysisDimensionChange{Key: key, Label: label, Point: analysis.Compare(pair, lv, rv), Split: splitOf(l, aSplit), BaselineSplit: splitOf(r, bSplit)})
		}
		sort.Slice(out.Rows[dim], func(i, j int) bool { return out.Rows[dim][i].Key < out.Rows[dim][j].Key })
	}
	return out
}

func analysisFineGrain(grain string) bool {
	return grain == "minute" || grain == "5minute" || grain == "15minute"
}

func (r customerAnalysisReader) periodBreakdown(ctx context.Context, w analysis.Window, members []TrackedUser, grain string) (analysisBreakdowns, error) {
	if grain == "hour" {
		values, err := r.readHours(ctx, singleWindowAnalysisPlan("hour", w))
		if err != nil {
			return analysisBreakdowns{}, err
		}
		if values[w].Source == "verified_minute_rollup" {
			grain = "minute"
		}
	}
	if !analysisFineGrain(grain) {
		return r.analysisBreakdowns(ctx, w, members)
	}
	out := analysisBreakdowns{Summary: unavailableAnalysis(), Rows: map[string][]analysisDimension{}, Reason: "所选分钟范围未完整核验；可改用小时或日查看"}
	var channels []ChannelSnap
	_ = r.m.storeDB.WithContext(ctx).Select("id", "name").Find(&channels).Error
	e := r.m.storeDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var s MetricFinalizeState
		if e := tx.First(&s, 1).Error; e != nil {
			return e
		}
		if w.From < s.CoverageFromTs || w.To > s.NextTs || w.To > r.through || s.SemanticsVersion != stabilityTrafficClassificationVersion {
			return nil
		}
		p, e := capacityProjectionCoverage(ctx, tx, w.From, w.To)
		if e != nil {
			return e
		}
		if p.RequestErrors != 0 {
			return nil
		}
		var rows []struct {
			UserID, ChannelID int64
			Grp, ModelName    string
			analysis.Totals
			MinVersion, MaxVersion int
			Invalid                int64
		}
		e = tx.Model(&CapacityUserMinuteSample{}).Select(`user_id,channel_id,grp,model_name,SUM(success+anomaly) requests,SUM(tokens) tokens,SUM(quota) consume_quota,SUM(refund_quota) refund_quota,MIN(traffic_class_version) min_version,MAX(traffic_class_version) max_version,SUM(CASE WHEN success<0 OR anomaly<0 OR failed<0 OR tokens<0 OR quota<0 OR refund_quota<0 THEN 1 ELSE 0 END) invalid`).Where("user_id IN ? AND bucket_ts>=? AND bucket_ts<?", r.ids, w.From, w.To).Group("user_id,channel_id,grp,model_name").Limit(5001).Scan(&rows).Error
		if e != nil {
			return e
		}
		if len(rows) > 5000 {
			out.Reason = "维度过多，请缩小账号范围"
			return nil
		}
		inputs := make([]analysisDimensionSource, 0, len(rows))
		for _, v := range rows {
			if v.Invalid != 0 || v.MinVersion != s.SemanticsVersion || v.MaxVersion != s.SemanticsVersion {
				return nil
			}
			inputs = append(inputs, analysisDimensionSource{UserID: v.UserID, ChannelID: v.ChannelID, Grp: v.Grp, ModelName: v.ModelName, Totals: v.Totals})
		}
		out, e = assembleAnalysisDimensions(members, channels, inputs, false)
		return e
	})
	return out, e
}

type analysisDimensionSource struct {
	UserID, ChannelID int64
	Grp, ModelName    string
	analysis.Totals
	TokenID                   int64
	TokenName                 string
	InputTokens, OutputTokens int64
}

// assembleAnalysisDimensions regroups one set of fact rows by each dimension.
// split=true means the source keeps token identity and the prompt/completion
// split (hourly/daily facts); minute records do neither.
func assembleAnalysisDimensions(members []TrackedUser, channels []ChannelSnap, rows []analysisDimensionSource, split bool) (analysisBreakdowns, error) {
	out := analysisBreakdowns{Rows: map[string][]analysisDimension{}, Split: split}
	names, chNames := map[int64]string{}, map[int64]string{}
	grouped := map[string]map[string]analysisDimension{"account": {}, "model": {}, "group": {}, "channel": {}}
	if split {
		grouped["token"] = map[string]analysisDimension{}
	}
	for _, m := range members {
		names[m.UserID] = m.Username
		key := strconv.FormatInt(m.UserID, 10)
		grouped["account"][key] = analysisDimension{Key: key, Label: m.Username}
	}
	for _, c := range channels {
		chNames[int64(c.ID)] = c.Name
	}
	sum := analysis.Totals{}
	for _, v := range rows {
		if !addAnalysisTotals(&sum, v.Totals) {
			return out, fmt.Errorf("invalid dimension totals")
		}
		if split {
			if v.InputTokens < 0 || v.OutputTokens < 0 || !analysisAddCounter(&out.Input, v.InputTokens) || !analysisAddCounter(&out.Output, v.OutputTokens) {
				return out, fmt.Errorf("invalid token split")
			}
		}
		keys := map[string]string{"account": strconv.FormatInt(v.UserID, 10), "model": v.ModelName, "group": v.Grp, "channel": strconv.FormatInt(v.ChannelID, 10)}
		labels := map[string]string{"account": names[v.UserID], "model": v.ModelName, "group": v.Grp, "channel": chNames[v.ChannelID]}
		if split {
			// Token IDs are unique per platform; the account disambiguates
			// equal display names. Token keys themselves are never stored.
			keys["token"] = strconv.FormatInt(v.TokenID, 10)
			labels["token"] = v.TokenName
			if labels["token"] == "" {
				labels["token"] = "令牌 #" + keys["token"]
			}
			if n := names[v.UserID]; n != "" {
				labels["token"] += "（" + n + "）"
			}
		}
		for dim, key := range keys {
			x := grouped[dim][key]
			x.Key = key
			x.Label = labels[dim]
			if x.Label == "" {
				x.Label = key
			}
			if x.Label == "" {
				x.Label = "未标注"
			}
			if !addAnalysisTotals(&x.Totals, v.Totals) {
				return out, fmt.Errorf("invalid dimension totals")
			}
			if split && (!analysisAddCounter(&x.InputTokens, v.InputTokens) || !analysisAddCounter(&x.OutputTokens, v.OutputTokens)) {
				return out, fmt.Errorf("invalid token split")
			}
			grouped[dim][key] = x
		}
	}
	for dim, values := range grouped {
		out.Rows[dim] = []analysisDimension{}
		for _, v := range values {
			out.Rows[dim] = append(out.Rows[dim], v)
		}
		sort.Slice(out.Rows[dim], func(i, j int) bool { return out.Rows[dim][i].ConsumeQuota > out.Rows[dim][j].ConsumeQuota })
	}
	out.Available = true
	out.Summary = analysis.Value{Available: true, Totals: &sum}
	return out, nil
}
