package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// The Hong Kong archive carries ids, not user or token names, so the page's two
// name filters accept a number: "4", "#4" or the label shown in the list.
var hkLogID = regexp.MustCompile(`^(?:(?:香港站)?(?:用户|令牌))?\s*#?\s*([0-9]{1,18})$`)

func hkLogFilter(c *gin.Context) (siteusage.LogFilter, bool, error) {
	f := parseUsageLogFilter(c)
	out := siteusage.LogFilter{Start: f.Start, End: f.End, ChannelID: int64(f.Channel), Group: f.Group, RequestID: f.RequestID}
	if f.DiagnosticScope != "" || f.Message != "" || f.UpstreamRequestID != "" {
		return out, false, errors.New("香港站暂未采集报错和上游请求 ID，无法按这些条件查询")
	}
	for _, x := range []struct {
		raw, label string
		dst        *int64
	}{{f.Username, "用户", &out.UserID}, {f.TokenName, "令牌", &out.TokenID}} {
		if x.raw = strings.TrimSpace(x.raw); x.raw == "" {
			continue
		}
		m := hkLogID.FindStringSubmatch(x.raw)
		if m == nil {
			return out, false, fmt.Errorf("香港站暂未采集%s名称，请填写%s编号", x.label, x.label)
		}
		*x.dst, _ = strconv.ParseInt(m[1], 10, 64)
		if *x.dst == 0 {
			return out, false, fmt.Errorf("%s编号无效", x.label)
		}
	}
	if f.ModelName != "" {
		clause, arg, err := usageLogMatch("model", f.ModelName)
		if err != nil {
			return out, false, err
		}
		out.Model, _ = arg.(string)
		out.ModelLike = strings.Contains(clause, "LIKE")
	}
	switch f.Type {
	case 0:
	case 2:
		out.EventType = "consume"
	case 6:
		out.EventType = "refund"
	default:
		return out, false, nil // a type this site never exports: no rows
	}
	return out, true, nil
}

func hkLogItem(r siteusage.LogRow) usageLogItem {
	it := usageLogItem{ID: r.ID, IDText: strconv.FormatInt(r.ID, 10), UserID: r.UserID, CreatedAt: r.CreatedAt, Type: 2,
		Username: fmt.Sprintf("用户 #%d", r.UserID), ModelName: r.Model, Quota: r.Quota, PromptTokens: r.PromptTokens,
		CompletionTokens: r.CompletionTokens, Channel: r.ChannelID, ChannelName: r.ChannelName, TokenID: r.TokenID,
		Group: r.Group, RequestID: r.RequestID}
	if r.TokenID > 0 {
		it.TokenName = fmt.Sprintf("令牌 #%d", r.TokenID)
	}
	if r.EventType == "refund" {
		it.Type = 6
	}
	other := map[string]int64{}
	if r.CacheReadTokens.Valid {
		other["cache_tokens"] = r.CacheReadTokens.Int64
	}
	if r.CacheWriteTokens.Valid {
		other["cache_creation_tokens"] = r.CacheWriteTokens.Int64
	}
	raw, _ := json.Marshal(other)
	it.Other = string(raw)
	return it
}

func hkLogsOK(c *gin.Context, data any) {
	c.JSON(http.StatusOK, gin.H{"success": true, "message": "", "data": data})
}

func (m *Monitor) registerHKUsageLogRoutes(reports *gin.RouterGroup) {
	slots := make(chan struct{}, 4)
	route := func(name string, serve func(context.Context, *gin.Context, *siteusage.SQLiteStore) error) {
		reports.GET("/usage-logs/sites/hk/"+name, func(c *gin.Context) {
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			default:
				usageLogsFail(c, errors.New("查询较多，请稍后重试"))
				return
			}
			ctx, cancel := context.WithTimeout(c.Request.Context(), 8*time.Second)
			defer cancel()
			db, store, err := openHKUsageReader(ctx, m.hkUsageDB)
			if err == nil {
				defer db.Close()
				err = serve(ctx, c, store)
			}
			if err == nil {
				return
			}
			if !errors.Is(err, context.Canceled) {
				slog.Warn("香港站使用日志读取失败", "query", name, "err", err)
				err = errors.New("香港站使用日志暂时无法读取，请稍后重试")
			}
			usageLogsFail(c, err)
		})
	}
	route("meta", serveHKLogMeta)
	route("list", serveHKLogList)
	route("count", func(ctx context.Context, c *gin.Context, s *siteusage.SQLiteStore) error {
		n, _, ok, err := hkLogTotals(ctx, c, s)
		if ok && err == nil {
			hkLogsOK(c, gin.H{"total": n})
		}
		return err
	})
	route("stat", func(ctx context.Context, c *gin.Context, s *siteusage.SQLiteStore) error {
		_, quota, ok, err := hkLogTotals(ctx, c, s)
		if !ok || err != nil {
			return err
		}
		st, err := s.ReadSync(ctx, siteusage.HongKongSite)
		if err != nil {
			return err
		}
		// Imports lag by minutes, so a last-minute rate would always read zero.
		hkLogsOK(c, gin.H{"quota": quota, "quota_skipped": false, "rates_skipped": true, "rpm": nil, "tpm": nil, "sync": hkSyncView(st, time.Now())})
		return nil
	})
}

func hkLogTotals(ctx context.Context, c *gin.Context, s *siteusage.SQLiteStore) (n, quota int64, ok bool, err error) {
	f, any, err := hkLogFilter(c)
	if err != nil {
		usageLogsFail(c, err)
		return 0, 0, false, nil
	}
	if any {
		n, quota, err = s.CountLogs(ctx, siteusage.HongKongSite, f)
	}
	return n, quota, true, err
}

func serveHKLogMeta(ctx context.Context, c *gin.Context, s *siteusage.SQLiteStore) error {
	groups, err := s.LogGroups(ctx, siteusage.HongKongSite)
	if err != nil {
		return err
	}
	st, err := s.ReadSync(ctx, siteusage.HongKongSite)
	if err != nil {
		return err
	}
	hkLogsOK(c, gin.H{"quota_per_unit": quotaPerUSD, "quota_display_type": "USD", "usd_exchange_rate": 1, "groups": groups,
		"diagnostic_batch_enabled": false, "has_enabled_subscription_plans": false, "sync": hkSyncView(st, time.Now())})
	return nil
}

func serveHKLogList(ctx context.Context, c *gin.Context, s *siteusage.SQLiteStore) error {
	f, any, err := hkLogFilter(c)
	if err != nil {
		usageLogsFail(c, err)
		return nil
	}
	page, size := usageLogsPage(c)
	at, err := usageLogsCursor(c)
	if err != nil {
		usageLogsFail(c, err)
		return nil
	}
	var after *siteusage.LogCursor
	if at != nil {
		after = &siteusage.LogCursor{CreatedAt: at.CreatedAt, ID: at.ID}
	}
	var rows []siteusage.LogRow
	more := false
	if any {
		if rows, more, err = s.ReadLogs(ctx, siteusage.HongKongSite, f, after, (page-1)*size, size); err != nil {
			return err
		}
	}
	items := make([]usageLogItem, 0, len(rows))
	for _, r := range rows {
		items = append(items, hkLogItem(r))
	}
	data := gin.H{"page": page, "page_size": size, "items": items, "has_more": more, "total": nil, "total_pending": true, "next_cursor": nil}
	if more {
		last := rows[len(rows)-1]
		data["next_cursor"] = usageLogCursor{CreatedAt: last.CreatedAt, ID: last.ID}
	} else if page == 1 {
		data["total"], data["total_pending"] = len(items), false
	}
	hkLogsOK(c, data)
	return nil
}
