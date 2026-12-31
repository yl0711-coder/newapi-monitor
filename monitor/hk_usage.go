package monitor

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

//go:embed hk_usage.js
var hkUsageJS []byte

const (
	hkUsageStale = 20 * time.Minute // several missed five-minute imports
	hkUsageQuiet = 24 * time.Hour   // no new record at all; upstream may have stopped
	hkSourceLate = 2 * time.Hour    // the channel list is resent hourly
	hkHourLate   = 3 * time.Hour    // an hour is checked shortly after it closed
)

var hkUsageParts = map[string]string{
	`<!-- hk-usage-switch -->`: `<style>#usageSearch[hidden],#usageAnalysisEntry[hidden],#siteSwitch[hidden]{display:none!important}#siteSwitch{display:inline-flex;flex:none;margin-left:8px;border:1px solid var(--border);border-radius:8px;overflow:hidden}#siteSwitch button{border:0;background:transparent;color:var(--text-muted);padding:7px 16px;font-size:13px;white-space:nowrap;cursor:pointer}#siteSwitch button[aria-pressed="true"]{background:var(--accent);color:#fff;font-weight:600}@media(max-width:640px){.monitor-page-heading{flex-wrap:wrap}#siteSwitch{margin-left:0}}</style><div id="siteSwitch" role="group" aria-label="站点" hidden><button type="button" data-site="main" aria-pressed="true">主站</button><button type="button" data-site="hk" aria-pressed="false">香港站</button></div>`,
	`<!-- hk-usage-view -->`:   `<style>#usageHKAdmin .mx-main{display:none}</style><div id="usageHKTop" hidden></div><div id="usageViewHK" hidden></div><div id="usageHKAdmin" hidden></div>`,
	`<!-- hk-user-site -->`:    `<select id="usrSite" class="uinput" aria-label="站点"><option value="main">主站用户</option><option value="hk">香港站用户</option></select>`,
	`<!-- hk-user-sync -->`:    `<button class="btn" type="button" id="hkUserSync" title="按用户名把主站名单里的用户加入香港站名单，并归到同一公司；只更新 Monitor 里的名单，不会在香港站注册账号">关联香港站同名用户</button>`,
	`<!-- hk-usage-sync -->`: `<section class="sync-section card"><div class="card-header">香港站用量同步 <span class="muted">只读本地状态；数据来自香港站，与主站分开保存</span></div>` +
		`<div class="sync-kv" id="syncHKUsage"><div>加载中…</div></div></section>`,
	`<!-- hk-channel-site -->`: `<style>.site-tag{display:inline-block;margin-right:7px;padding:2px 7px;border:1px solid var(--border);border-radius:6px;font-size:11px;font-weight:600;line-height:1.35;color:var(--text-muted);white-space:nowrap;vertical-align:middle}.site-tag.hk{border-color:var(--accent);color:var(--accent)}</style><label><span>站点</span><select id="cmSite"><option value="">全部站点</option><option value="main">主站</option><option value="hk">香港站</option></select></label>`,
	// Rejected requests are not exported by the Hong Kong site. Without this an
	// empty page would read as "no problems there".
	`<!-- hk-alerts-note -->`:                  `<div class="lc-notes" id="alSiteNote">以下只统计主站。香港站的被拒请求暂未采集，这里没有记录不代表香港站没有问题。</div>`,
	`<script src="/finance.js?v=59"></script>`: `<script src="/finance.js?v=59"></script><script src="/hk-usage.js?v=4"></script>`,
}

// hkUsagePage adds the site switch only where Hong Kong data is imported.
func hkUsagePage(page, dbPath string) string {
	if dbPath == "" {
		return page
	}
	for marker, part := range hkUsageParts {
		page = strings.Replace(page, marker, part, 1)
	}
	return page
}

func (m *Monitor) registerHKUsageRoutes(r *gin.Engine, reports *gin.RouterGroup) {
	m.hkUsageDB = strings.TrimSpace(os.Getenv("MONITOR_HK_USAGE_DB"))
	if m.hkUsageDB == "" {
		return
	}
	r.GET("/hk-usage.js", func(c *gin.Context) {
		c.Header("Cache-Control", "no-cache")
		c.Data(http.StatusOK, "application/javascript; charset=utf-8", hkUsageJS)
	})
	slots := make(chan struct{}, 2)
	reports.GET("/usage/sites/hk/report", func(c *gin.Context) {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
			serveHKUsageReport(c, m.hkUsageDB, time.Now())
		default:
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "查询较多，请稍后重试"})
		}
	})
	m.registerHKUsageLogRoutes(reports)
	m.registerHKUserRoutes(r, reports)
	reports.GET("/usage/sites/hk/status", func(c *gin.Context) { serveHKUsageStatus(c, m.hkUsageDB, time.Now()) })
}

func openHKUsageReader(ctx context.Context, path string) (*sql.DB, *siteusage.SQLiteStore, error) {
	fi, err := os.Lstat(path)
	if err != nil || !filepath.IsAbs(path) || !fi.Mode().IsRegular() {
		return nil, nil, siteusage.ErrStore
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(2000)"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, nil, err
	}
	db.SetMaxOpenConns(1)
	store, err := siteusage.OpenReader(ctx, db)
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	return db, store, nil
}

type hkTotals struct {
	Requests         int64   `json:"requests"`
	RefundRecords    int64   `json:"refund_records"`
	Tokens           int64   `json:"tokens"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CacheReadTokens  int64   `json:"cache_read_tokens"`
	CacheWriteTokens int64   `json:"cache_write_tokens"`
	Quota            int64   `json:"quota"`
	CostUSD          float64 `json:"cost_usd"`
	RefundUSD        float64 `json:"refund_usd"`
}

// hkMoney uses the main site's rule: 500000 quota is one US dollar.
func hkMoney(t siteusage.Totals) hkTotals {
	return hkTotals{Requests: t.Requests, RefundRecords: t.Refunds, Tokens: t.PromptTokens + t.CompletionTokens,
		PromptTokens: t.PromptTokens, CompletionTokens: t.CompletionTokens, CacheReadTokens: t.CacheReadTokens,
		CacheWriteTokens: t.WriteTokens, Quota: t.Quota,
		CostUSD: float64(t.Quota) / quotaPerUSD, RefundUSD: float64(t.RefundQuota) / quotaPerUSD}
}

type hkDimension struct {
	Key string `json:"key"`
	hkTotals
}

type hkCell struct {
	UserID int64  `json:"user_id"`
	Date   string `json:"date"`
	hkTotals
}

func hkDimensions(in []siteusage.Dimension) []hkDimension {
	out := make([]hkDimension, 0, len(in))
	for _, d := range in {
		out = append(out, hkDimension{Key: strings.TrimSpace(d.Key), hkTotals: hkMoney(d.Totals)})
	}
	return out
}

func hkDay(day int64) string {
	return time.Unix(day*86400, 0).UTC().Format("2006-01-02")
}

func serveHKUsageReport(c *gin.Context, path string, now time.Time) {
	from, to, err := parseUsageRange(c.Query("from"), c.Query("to"), now)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	var user int64
	if raw := c.Query("user_id"); raw != "" {
		if user, err = strconv.ParseInt(raw, 10, 64); err != nil || user <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "用户编号无效"})
			return
		}
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	db, store, err := openHKUsageReader(ctx, path)
	if err != nil {
		hkUsageUnavailable(c, err)
		return
	}
	defer db.Close()
	report, err := store.ReadReport(ctx, siteusage.HongKongSite, from, to, user, usageTZOffsetSec)
	if err != nil {
		hkUsageUnavailable(c, err)
		return
	}
	sync, err := readHKSync(ctx, store, now)
	if err != nil {
		hkUsageUnavailable(c, err)
		return
	}
	names, err := store.ReadNames(ctx, siteusage.HongKongSite, siteusage.NameUser)
	if err != nil {
		hkUsageUnavailable(c, err)
		return
	}
	users := map[int64]string{} // only those in this report
	for _, d := range report.Days {
		if name := names[d.UserID]; name != "" {
			users[d.UserID] = name
		}
	}
	if name := names[user]; name != "" {
		users[user] = name
	}
	cells := make([]hkCell, 0, len(report.Days))
	for _, d := range report.Days {
		cells = append(cells, hkCell{UserID: d.UserID, Date: hkDay(d.Day), hkTotals: hkMoney(d.Totals)})
	}
	days := []string{}
	for ts := to - 86400; ts >= from; ts -= 86400 {
		days = append(days, hkDay((ts+usageTZOffsetSec)/86400))
	}
	c.JSON(http.StatusOK, gin.H{"site": siteusage.HongKongSite, "from": days[len(days)-1], "to": days[0], "days": days,
		"summary": hkMoney(report.Summary), "cells": cells, "users": users, "by_group": hkDimensions(report.Groups),
		"by_model": hkDimensions(report.Models), "by_channel": hkDimensions(report.Channels),
		"channel_tests": report.ChannelTests, "first_record_at": report.FirstRecordAt, "sync": sync})
}

func hkUsageUnavailable(c *gin.Context, err error) {
	if !errors.Is(err, context.Canceled) {
		slog.Warn("香港站用量读取失败", "err", err)
	}
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "香港站用量暂时无法读取，请稍后重试"})
}

type hkSync struct {
	Level           string `json:"level"`
	Message         string `json:"message"`
	LastSuccessAt   int64  `json:"last_success_at"`
	NewestRecordAt  int64  `json:"newest_record_at"`
	PendingFailures int    `json:"pending_failures"`
	Excluded        int    `json:"excluded"`
	ChannelsAt      int64  `json:"channels_at"` // when the channel list was read at the source
	NamesAt         int64  `json:"names_at"`    // the same for user and token names
}

func readHKSync(ctx context.Context, s *siteusage.SQLiteStore, now time.Time) (hkSync, error) {
	st, err := s.ReadSync(ctx, siteusage.HongKongSite)
	if err != nil {
		return hkSync{}, err
	}
	_, at, err := s.ReadChannels(ctx, siteusage.HongKongSite)
	if err != nil {
		return hkSync{}, err
	}
	return hkSyncView(st, at, now), nil
}

// hkSyncView separates the ways data can stop: Monitor failing to import, the
// source no longer reporting, and nobody using the site. The source sends its
// channel list at least hourly, and only after a clean usage round, so that
// list is its heartbeat. Without one, a quiet day is all there is to go by.
func hkSyncView(st siteusage.SyncState, channelsAt int64, now time.Time) hkSync {
	v := hkSync{ChannelsAt: channelsAt, Level: "ok", Message: "同步正常", LastSuccessAt: st.LastSuccessAt, NewestRecordAt: st.NewestRecordAt,
		PendingFailures: st.PendingFailures, Excluded: st.Excluded}
	switch {
	case st.LastSuccessAt == 0:
		v.Level, v.Message = "warn", "尚未完成首次同步"
	case now.Sub(time.Unix(st.LastSuccessAt, 0)) > hkUsageStale:
		v.Level, v.Message = "bad", "同步已停滞，数据不是最新"
	case st.LastError != "":
		v.Level, v.Message = "warn", "上一轮同步未完成，正在自动重试"
	case channelsAt > 0 && now.Sub(time.Unix(channelsAt, 0)) > hkSourceLate:
		v.Level, v.Message = "bad", "超过 2 小时没有收到香港站的上报，数据可能不完整"
	case channelsAt == 0 && now.Sub(time.Unix(st.NewestRecordAt, 0)) > hkUsageQuiet:
		v.Level, v.Message = "warn", "超过 24 小时没有新记录，请确认香港站是否有调用、采集是否正常"
	}
	return v
}

func serveHKUsageStatus(c *gin.Context, path string, now time.Time) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	db, store, err := openHKUsageReader(ctx, path)
	if err != nil {
		hkUsageUnavailable(c, err)
		return
	}
	defer db.Close()
	view, err := readHKSync(ctx, store, now)
	if err != nil {
		hkUsageUnavailable(c, err)
		return
	}
	if view.NamesAt, err = store.NamesAt(ctx, siteusage.HongKongSite); err != nil {
		hkUsageUnavailable(c, err)
		return
	}
	// Names are resent hourly as well, but can fail alone.
	if view.Level == "ok" && view.NamesAt > 0 && now.Sub(time.Unix(view.NamesAt, 0)) > hkSourceLate {
		view.Level, view.Message = "warn", "用量同步正常，但香港站用户名超过 2 小时没有更新，新注册的用户可能暂时只显示编号"
	}
	hours, err := store.ReadHourChecks(ctx, siteusage.HongKongSite, now.Add(-hkHourLate).Unix())
	if err != nil {
		hkUsageUnavailable(c, err)
		return
	}
	if view.Level == "ok" {
		if msg := hkHoursMessage(hours, now); msg != "" {
			view.Level, view.Message = "warn", msg
		}
	}
	if view.Level == "ok" {
		msg, err := hkCustomerDataMessage(ctx, store, now)
		if err != nil {
			hkUsageUnavailable(c, err)
			return
		}
		if msg != "" {
			view.Level, view.Message = "warn", msg
		}
	}
	c.JSON(http.StatusOK, view)
}

// hkHoursMessage is empty while the hourly check is current and adds up, and
// also before the source ever sent one.
func hkHoursMessage(st siteusage.HoursState, now time.Time) string {
	switch {
	case st.First == 0:
		return ""
	case st.Open+st.Missing > 0:
		return fmt.Sprintf("有 %d 个小时的用量还没有与香港站源数据核对一致，这些小时的对账结果可能不完整", st.Open+st.Missing)
	case now.Sub(time.Unix(st.Last, 0)) > hkHourLate:
		return "香港站的按小时核对没有跟上，最近几个小时的用量还没有核对"
	}
	return ""
}

// hkCustomerDataMessage covers what only the customer pages show. Both checks
// stay silent until the source first sent that kind of data.
func hkCustomerDataMessage(ctx context.Context, s *siteusage.SQLiteStore, now time.Time) (string, error) {
	at, err := s.AccountsAt(ctx, siteusage.HongKongSite)
	if err != nil {
		return "", err
	}
	if at > 0 && now.Sub(time.Unix(at, 0)) > hkSourceLate {
		return "用量同步正常，但香港站余额超过 2 小时没有更新，客户页显示的余额可能不是最新", nil
	}
	n, err := s.DetailsMissing(ctx, siteusage.HongKongSite, now.Add(-hkHourLate).Unix())
	if err != nil || n == 0 {
		return "", err
	}
	return fmt.Sprintf("用量同步正常，但香港站有 %d 条记录还没有收到用时和计费说明，客户页日志里这些内容会留空", n), nil
}
