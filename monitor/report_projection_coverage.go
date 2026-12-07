package monitor

import (
	"context"
	"database/sql/driver"
	"sync"

	"gorm.io/gorm"
)

type reportProjectionKey struct{ from, to int64 }
type reportProjectionResult struct{ RequestErrors, FRTErrors int64 }
type reportProjectionCache struct {
	mu   sync.Mutex
	rows map[reportProjectionKey]reportProjectionResult
	// spans keep per-minute verdicts of scanned ranges, so a window inside an
	// already scanned range is counted without scanning the same minutes again.
	spans []reportProjectionSpan
}

// reportProjectionSpan holds the error-group counts of every minute bucket in
// [from, to) that has any error. Buckets are the grouping key of the
// reconciliation, so counting the buckets inside a sub-window gives exactly
// the result of reconciling that sub-window on its own.
type reportProjectionSpan struct {
	from, to int64
	buckets  map[int64]reportProjectionResult
}

func (s reportProjectionSpan) count(from, to int64) reportProjectionResult {
	var out reportProjectionResult
	for ts, r := range s.buckets {
		if ts >= from && ts < to {
			out.RequestErrors += r.RequestErrors
			out.FRTErrors += r.FRTErrors
		}
	}
	return out
}

type reportProjectionCacheKey struct{}

// Installed only within a single report read transaction. No cross-refresh
// cache: a late source correction is visible on the next request.
func withReportProjectionCache(ctx context.Context) context.Context {
	return context.WithValue(ctx, reportProjectionCacheKey{}, &reportProjectionCache{rows: map[reportProjectionKey]reportProjectionResult{}})
}

func capacityProjectionCoverage(ctx context.Context, db *gorm.DB, from, to int64) (reportProjectionResult, error) {
	cache, _ := ctx.Value(reportProjectionCacheKey{}).(*reportProjectionCache)
	key := reportProjectionKey{from, to}
	if cache != nil {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		if r, ok := cache.rows[key]; ok {
			return r, nil
		}
		if !modelReportSQLScoped(ctx) {
			for _, s := range cache.spans {
				if from >= s.from && to <= s.to {
					r := s.count(from, to)
					cache.rows[key] = r
					return r, nil
				}
			}
		}
	}
	// Requests and FRT reconcile the same keys. Group once, retaining separate
	// verdicts and validating every original row before sums can cancel errors.
	var result reportProjectionResult
	groups := `
	 SELECT bucket_ts, CASE WHEN SUM(success)<>0 OR SUM(anomaly)<>0 OR SUM(failed)<>0 OR SUM(tokens)<>0 THEN 1 ELSE 0 END AS request_error,
	 CASE WHEN SUM(metric_row)=0 OR SUM(user_row)=0 OR MAX(invalid_row)<>0 OR
	 SUM(ttft_500)<>0 OR SUM(ttft_1k)<>0 OR SUM(ttft_2k)<>0 OR SUM(ttft_5k)<>0 OR SUM(ttft_10k)<>0 OR SUM(ttft_inf)<>0 OR
	 SUM(ttft_observed)<>0 OR SUM(ttft_over_3s)<>0 OR MAX(metric_max)<>MAX(user_max) THEN 1 ELSE 0 END AS frt_error
	 FROM (
	 SELECT bucket_ts,channel_id,model_name,grp,success,anomaly,failed,tokens,
	 ttft_500,ttft_1k,ttft_2k,ttft_5k,ttft_10k,ttft_inf,ttft_observed,ttft_over_3s,
	 ttft_max_ms AS metric_max,0 AS user_max,1 AS metric_row,0 AS user_row,
	 CASE WHEN (` + ttftInvalidRowPredicate("metric_samples") + `) THEN 1 ELSE 0 END AS invalid_row
	 FROM metric_samples WHERE bucket_ts>=? AND bucket_ts<? AND +traffic_class_version=?
	 UNION ALL
	 SELECT bucket_ts,channel_id,model_name,grp,-success,-anomaly,-failed,-tokens,
	 -ttft_500,-ttft_1k,-ttft_2k,-ttft_5k,-ttft_10k,-ttft_inf,-ttft_observed,-ttft_over_3s,
	 0 AS metric_max,ttft_max_ms AS user_max,0 AS metric_row,1 AS user_row,
	 CASE WHEN (` + ttftInvalidRowPredicate("capacity_user_minute_samples") + `) THEN 1 ELSE 0 END AS invalid_row
	 FROM capacity_user_minute_samples WHERE bucket_ts>=? AND bucket_ts<? AND +traffic_class_version=?
	 ) GROUP BY bucket_ts,channel_id,model_name,grp`
	args := []any{from, to, stabilityTrafficClassificationVersion, from, to, stabilityTrafficClassificationVersion}
	if modelReportSQLScoped(ctx) {
		query := `SELECT COALESCE(SUM(request_error),0) AS request_errors, COALESCE(SUM(frt_error),0) AS frt_errors FROM (` + groups + `
	)`
		err := consumeModelReportSQL(ctx, db, "request_errors, frt_errors", query, args, func(row []driver.Value) error {
			return scanModelReportValues(row, &result.RequestErrors, &result.FRTErrors)
		})
		if err == nil && cache != nil {
			cache.rows[key] = result
		}
		return result, err
	}
	var rows []struct {
		BucketTs      int64
		RequestErrors int64
		FRTErrors     int64 `gorm:"column:frt_errors"`
	}
	query := `SELECT bucket_ts, SUM(request_error) AS request_errors, SUM(frt_error) AS frt_errors FROM (` + groups + `
	) GROUP BY bucket_ts HAVING SUM(request_error)<>0 OR SUM(frt_error)<>0`
	if err := db.WithContext(ctx).Raw(query, args...).Scan(&rows).Error; err != nil {
		return result, err
	}
	span := reportProjectionSpan{from: from, to: to, buckets: make(map[int64]reportProjectionResult, len(rows))}
	for _, r := range rows {
		span.buckets[r.BucketTs] = reportProjectionResult{RequestErrors: r.RequestErrors, FRTErrors: r.FRTErrors}
		result.RequestErrors += r.RequestErrors
		result.FRTErrors += r.FRTErrors
	}
	if cache != nil {
		cache.rows[key] = result
		cache.spans = append(cache.spans, span)
	}
	return result, nil
}
