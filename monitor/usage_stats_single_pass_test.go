package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// computeUsageStatsFromFactsLegacy is the four-query implementation replaced
// on 2026-12-03, kept verbatim as the reference for the equivalence test.
func (m *Monitor) computeUsageStatsFromFactsLegacy(ctx context.Context, ids []int64, fromTs, toTs, tokenID int64) (*UsageStats, error) {
	st := &UsageStats{From: time.Unix(fromTs, 0).In(usageCST).Format("2006-01-02"), To: time.Unix(toTs-1, 0).In(usageCST).Format("2006-01-02")}
	if len(ids) == 0 {
		return st, nil
	}
	release, err := m.acquireUsageFactsReadBudget(ctx)
	if err != nil {
		return nil, fmt.Errorf("等待本地事实查询槽位失败: %w", err)
	}
	defer release()
	cte, args, err := usageFactsCTE(ids, fromTs, toTs, tokenID)
	if err != nil {
		return nil, err
	}
	// 每个查询各自拥有本地 SQLite 的短超时。趋势页需依次读取每日、维度、模型
	// 三类事实，不能让前一次慢查询耗尽后续正常查询的完整预算。
	readRows := func(q string, queryArgs ...any) (*sql.Rows, context.CancelFunc, error) {
		qctx, cancel := usageFactQueryContext(ctx)
		rows, err := m.usageFactsInteractiveReadStore().WithContext(qctx).Raw(q, queryArgs...).Rows()
		if err != nil {
			cancel()
			return nil, nil, err
		}
		return rows, cancel, nil
	}
	closeRows := func(rows *sql.Rows, cancel context.CancelFunc) error {
		rowErr := rows.Err()
		closeErr := rows.Close()
		cancel()
		if rowErr != nil {
			return rowErr
		}
		return closeErr
	}

	dailyRows, cancelDaily, err := readRows(cte+`SELECT bucket_ts,
 COALESCE(SUM(requests),0),COALESCE(SUM(refund_records),0),
 COALESCE(SUM(prompt_tokens),0),COALESCE(SUM(completion_tokens),0),
 COALESCE(SUM(consume_quota),0),COALESCE(SUM(refund_quota),0)
 FROM facts GROUP BY bucket_ts ORDER BY bucket_ts`, args...)
	if err != nil {
		return nil, fmt.Errorf("读取本地每日事实失败: %w", err)
	}
	for dailyRows.Next() {
		var dayTs int64
		var row UsageDaily
		if err := dailyRows.Scan(&dayTs, &row.Requests, &row.RefundRecords, &row.PromptTokens, &row.CompletionTokens, &row.ConsumeQuota, &row.RefundQuota); err != nil {
			_ = dailyRows.Close()
			cancelDaily()
			return nil, err
		}
		row.Date = time.Unix(dayTs, 0).In(usageCST).Format("2006-01-02")
		row.Tokens = row.PromptTokens + row.CompletionTokens
		row.finalize()
		st.Daily = append(st.Daily, row)
	}
	if err := closeRows(dailyRows, cancelDaily); err != nil {
		return nil, err
	}
	for _, day := range st.Daily {
		st.Summary.Requests += day.Requests
		st.Summary.RefundRecords += day.RefundRecords
		st.Summary.Tokens += day.Tokens
		st.Summary.ConsumeQuota += day.ConsumeQuota
		st.Summary.RefundQuota += day.RefundQuota
	}
	st.Summary.finalize()

	dims := []struct {
		col       string
		dst       *[]UsageDim
		truncated *bool
		desc      string
	}{
		{"grp", &st.ByGroup, &st.ByGroupTruncated, "分组"},
		{"model_name", &st.ByModel, &st.ByModelTruncated, "模型"},
	}
	for _, dim := range dims {
		rows, cancelRows, err := readRows(cte+`SELECT COALESCE(`+dim.col+`,''),
 COALESCE(SUM(requests),0),COALESCE(SUM(refund_records),0),
 COALESCE(SUM(prompt_tokens),0)+COALESCE(SUM(completion_tokens),0),
 COALESCE(SUM(consume_quota),0),COALESCE(SUM(refund_quota),0)
 FROM facts GROUP BY `+dim.col+` ORDER BY COALESCE(SUM(consume_quota),0) DESC, `+dim.col+` LIMIT `+strconv.Itoa(maxUsageDimRows+1), args...)
		if err != nil {
			return nil, fmt.Errorf("读取本地%s事实失败: %w", dim.desc, err)
		}
		for rows.Next() {
			var row UsageDim
			if err := rows.Scan(&row.Key, &row.Requests, &row.RefundRecords, &row.Tokens, &row.ConsumeQuota, &row.RefundQuota); err != nil {
				_ = rows.Close()
				cancelRows()
				return nil, err
			}
			row.finalize()
			*dim.dst = append(*dim.dst, row)
		}
		if err := closeRows(rows, cancelRows); err != nil {
			return nil, err
		}
		if len(*dim.dst) > maxUsageDimRows {
			*dim.truncated = true
			*dim.dst = (*dim.dst)[:maxUsageDimRows]
		}
	}

	const topDailyModels = 6
	const otherModelSentinel = "__newapi_monitor_other_models__"
	topModels := make([]string, 0, topDailyModels)
	for _, row := range st.ByModel {
		if len(topModels) == topDailyModels {
			break
		}
		topModels = append(topModels, row.Key)
	}
	if len(topModels) == 0 {
		return st, nil
	}
	ph := make([]string, len(topModels))
	modelArgs := append([]any(nil), args...)
	for i, model := range topModels {
		ph[i] = "?"
		modelArgs = append(modelArgs, model)
	}
	modelExpr := "CASE WHEN model_name IN (" + strings.Join(ph, ",") + ") THEN model_name ELSE '" + otherModelSentinel + "' END"
	// 先在子查询中计算模型桶，外层只按别名分组/排序。这样 CASE 的占位符只出现
	// 一次，避免 SELECT、GROUP BY、ORDER BY 重复表达式造成参数错位。
	rows, cancelModels, err := readRows(cte+`SELECT bucket_ts, model_bucket,
 COALESCE(SUM(requests),0),COALESCE(SUM(refund_records),0),
 COALESCE(SUM(prompt_tokens),0)+COALESCE(SUM(completion_tokens),0),
 COALESCE(SUM(consume_quota),0),COALESCE(SUM(refund_quota),0)
 FROM (
  SELECT bucket_ts, `+modelExpr+` AS model_bucket,
   requests,refund_records,prompt_tokens,completion_tokens,consume_quota,refund_quota
  FROM facts
 ) model_facts
 GROUP BY bucket_ts, model_bucket ORDER BY bucket_ts, model_bucket`, modelArgs...)
	if err != nil {
		return nil, fmt.Errorf("读取本地每日模型事实失败: %w", err)
	}
	for rows.Next() {
		var dayTs int64
		var row UsageDailyModel
		if err := rows.Scan(&dayTs, &row.Model, &row.Requests, &row.RefundRecords, &row.Tokens, &row.ConsumeQuota, &row.RefundQuota); err != nil {
			_ = rows.Close()
			cancelModels()
			return nil, err
		}
		row.Date = time.Unix(dayTs, 0).In(usageCST).Format("2006-01-02")
		if row.Model == otherModelSentinel {
			row.Model, row.Other = "其他", true
		}
		row.finalize()
		st.DailyByModel = append(st.DailyByModel, row)
	}
	if err := closeRows(rows, cancelModels); err != nil {
		return nil, err
	}
	return st, nil
}

func TestUsageStatsSinglePassMatchesFourQueries(t *testing.T) {
	for seed := int64(1); seed <= 12; seed++ {
		t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) {
			m := newTestMonitor(t)
			rng := rand.New(rand.NewSource(seed))
			day := usageFactTestDay().Unix() - 3*usageFactDaySeconds
			nModels := 4 + rng.Intn(12)
			if seed%4 == 0 {
				nModels = maxUsageDimRows + 8 // truncation path
			}
			nGroups := 1 + rng.Intn(5)
			pick := func(i, n int) int {
				if i < n {
					return i
				}
				return rng.Intn(n)
			}
			quota := func() int64 { return int64(rng.Intn(4)) * 50 } // frequent ties
			for d := int64(0); d < 3; d++ {
				for i := 0; i < 40+nModels; i++ {
					f := UsageDailyFact{DateTs: day + d*usageFactDaySeconds, UserID: 1 + int64(rng.Intn(2)), ChannelID: int64(rng.Intn(3)),
						Grp: fmt.Sprintf("g%d", rng.Intn(nGroups)), ModelName: fmt.Sprintf("m%03d", pick(i, nModels)), TokenID: 1 + int64(rng.Intn(2)),
						Requests: int64(1 + rng.Intn(5)), RefundRecords: int64(rng.Intn(2)), PromptTokens: int64(rng.Intn(100)), CompletionTokens: int64(rng.Intn(50)),
						ConsumeQuota: quota(), RefundQuota: int64(rng.Intn(3))}
					if i >= nModels && i%9 == 0 {
						f.Grp, f.ModelName = "", ""
					}
					// unique key collisions are fine to skip
					_ = m.usageFactsStore().Create(&f).Error
				}
			}
			// NULL dimension values, if the schema allows them.
			_ = m.usageFactsStore().Exec(`UPDATE usage_daily_facts SET grp = NULL WHERE rowid % 11 = 0`).Error
			_ = m.usageFactsStore().Exec(`UPDATE usage_daily_facts SET model_name = NULL WHERE rowid % 13 = 0`).Error
			ids := []int64{1, 2}
			for _, tok := range []int64{0, 1} {
				from, to := day, day+3*usageFactDaySeconds
				want, err := m.computeUsageStatsFromFactsLegacy(context.Background(), ids, from, to, tok)
				if err != nil {
					t.Fatal(err)
				}
				got, err := m.computeUsageStatsFromFacts(context.Background(), ids, from, to, tok)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(want, got) {
					for _, part := range []struct {
						name string
						w, g any
					}{{"summary", want.Summary, got.Summary}, {"daily", want.Daily, got.Daily}, {"by_group", want.ByGroup, got.ByGroup},
						{"by_model", want.ByModel, got.ByModel}, {"daily_by_model", want.DailyByModel, got.DailyByModel},
						{"trunc", [2]bool{want.ByGroupTruncated, want.ByModelTruncated}, [2]bool{got.ByGroupTruncated, got.ByModelTruncated}}} {
						if !reflect.DeepEqual(part.w, part.g) {
							wj, _ := json.Marshal(part.w)
							gj, _ := json.Marshal(part.g)
							n := 0
							for n < len(wj) && n < len(gj) && wj[n] == gj[n] {
								n++
							}
							lo := max(0, n-200)
							t.Fatalf("token=%d %s differs at byte %d\nwant ...%s\n got ...%s", tok, part.name, n, wj[lo:min(len(wj), n+200)], gj[lo:min(len(gj), n+200)])
						}
					}
					t.Fatalf("token=%d differs outside compared parts", tok)
				}
				if tok == 0 && seed%4 == 0 && !got.ByModelTruncated {
					t.Fatal("truncation scenario did not truncate")
				}
			}
		})
	}
}
