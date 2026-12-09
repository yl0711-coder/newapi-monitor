package monitor

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"html/template"
	"math/big"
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

const hkUsagePath = "/usage/sites/hk"
const hkUsageLinkMarker = "<!-- hk-usage-entry -->"
const hkUsageLink = `<a class="btn ca-entry" href="/usage/sites/hk">香港站用量</a>`

//go:embed hk_usage.html
var hkUsageHTML string

var hkUsageTemplate = template.Must(template.New("hk-usage").Parse(hkUsageHTML))
var hkUsageLocation = time.FixedZone("CST", 8*3600)
var errHKSelection = errors.New("请选择有效日期及对照方式")

type hkViewConfig struct {
	path, currency string
	quotaPerUnit   int64
}

func loadHKViewConfig(getenv func(string) string) hkViewConfig {
	c := hkViewConfig{path: strings.TrimSpace(getenv("MONITOR_HK_USAGE_DB"))}
	quota, _ := strconv.ParseInt(strings.TrimSpace(getenv("MONITOR_HK_USAGE_QUOTA_PER_UNIT")), 10, 64)
	currency := strings.TrimSpace(getenv("MONITOR_HK_USAGE_CURRENCY"))
	if quota > 0 && (currency == "CNY" || currency == "HKD" || currency == "USD") {
		c.quotaPerUnit, c.currency = quota, currency
	}
	return c
}

func hkMonitorPage(page string) string {
	if loadHKViewConfig(os.Getenv).path == "" {
		return page
	}
	return strings.Replace(page, hkUsageLinkMarker, hkUsageLink, 1)
}

func registerHKUsageViews(group *gin.RouterGroup, cfg hkViewConfig) {
	if cfg.path == "" {
		return
	}
	readSlots := make(chan struct{}, 2)
	group.GET(hkUsagePath, func(c *gin.Context) {
		select {
		case readSlots <- struct{}{}:
			defer func() { <-readSlots }()
		default:
			c.String(http.StatusServiceUnavailable, "香港站用量查询繁忙，请稍后重试")
			return
		}
		serveHKUsage(c, cfg, time.Now())
	})
}

type hkMetricRow struct {
	Label, Status, Amount, Refund, Requests      string
	RefundCount, Input, Output, PeakRPM, PeakTPM string
	CacheRead, CacheWrite                        string
}

type hkUsagePage struct {
	Date, Baseline, BaselineDate, End, Message string
	Sync                                       string
	SyncWarn                                   bool
	Today, Comparison                          hkMetricRow
	Hours                                      []hkHourView
	HaveComparison                             bool
}

type hkHourView struct {
	Current, Baseline hkMetricRow
}

func serveHKUsage(c *gin.Context, cfg hkViewConfig, now time.Time) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()
	c.Header("Content-Security-Policy", "default-src 'none'; style-src 'self' 'unsafe-inline'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
	page, err := buildHKUsagePage(ctx, cfg, c.Query("date"), c.Query("baseline"), now)
	status := http.StatusOK
	switch {
	case errors.Is(err, errHKSelection):
		status, page.Message = http.StatusBadRequest, errHKSelection.Error()
	case err != nil:
		status, page.Message = http.StatusServiceUnavailable, "香港站用量暂不可读取。主站不受影响，请稍后重试。"
	}
	c.Status(status)
	c.Header("Content-Type", "text/html; charset=utf-8")
	_ = hkUsageTemplate.Execute(c.Writer, page)
}

func buildHKUsagePage(ctx context.Context, cfg hkViewConfig, date, baseline string, now time.Time) (hkUsagePage, error) {
	d, end, baseline, offset, err := hkUsageWindow(date, baseline, now)
	p := hkUsagePage{Date: d.Format("2006-01-02"), Baseline: baseline, End: end.Format("2006-01-02 15:04")}
	if err != nil {
		return p, err
	}
	db, store, err := openHKUsageReader(ctx, cfg.path)
	if err != nil {
		return p, err
	}
	defer db.Close()
	if st, syncErr := store.ReadSync(ctx, siteusage.HongKongSite); syncErr == nil {
		p.Sync, p.SyncWarn = hkSyncLine(st, now)
	}
	if end.Equal(d) {
		p.Message = "今天尚无已结束的小时。"
		return p, nil
	}
	u, hours, err := store.ReadHours(ctx, siteusage.HongKongSite, d.Unix(), end.Unix())
	if err != nil {
		return p, err
	}
	p.Today = hkMetrics("所选时段", cfg, u)
	for _, h := range hours {
		label := time.Unix(h.Start, 0).In(hkUsageLocation).Format("15:04")
		p.Hours = append(p.Hours, hkHourView{Current: hkMetrics(label, cfg, h.UsageWindow)})
	}
	if offset != 0 {
		err = fillHKUsageComparison(ctx, &p, store, cfg, d.AddDate(0, 0, -offset), end.AddDate(0, 0, -offset))
	}
	return p, err
}

func fillHKUsageComparison(ctx context.Context, page *hkUsagePage, store *siteusage.SQLiteStore, cfg hkViewConfig, start, end time.Time) error {
	base, hours, err := store.ReadHours(ctx, siteusage.HongKongSite, start.Unix(), end.Unix())
	if err != nil {
		return err
	}
	page.HaveComparison, page.BaselineDate = true, start.Format("2006-01-02")
	page.Comparison = hkMetrics("对照时段", cfg, base)
	for i, h := range hours {
		page.Hours[i].Baseline = hkMetrics(page.Hours[i].Current.Label, cfg, h.UsageWindow)
	}
	return nil
}

func hkUsageWindow(date, baseline string, now time.Time) (time.Time, time.Time, string, int, error) {
	today := now.In(hkUsageLocation).Format("2006-01-02")
	if date == "" {
		date = today
	}
	if baseline == "" {
		baseline = "previous"
	}
	offsets := map[string]int{"none": 0, "previous": 1, "week": 7}
	offset, ok := offsets[baseline]
	d, err := time.ParseInLocation("2006-01-02", date, hkUsageLocation)
	if err != nil || !ok || date > today || d.Year() < 2001 {
		d, _ = time.ParseInLocation("2006-01-02", today, hkUsageLocation)
		return d, d, "previous", 0, errHKSelection
	}
	end := d.AddDate(0, 0, 1)
	if cut := now.Truncate(time.Hour).In(hkUsageLocation); end.After(cut) {
		end = cut
	}
	return d, end, baseline, offset, nil
}

func openHKUsageReader(ctx context.Context, path string) (*sql.DB, *siteusage.SQLiteStore, error) {
	fi, err := os.Lstat(path)
	if err != nil || !filepath.IsAbs(path) || !fi.Mode().IsRegular() {
		return nil, nil, siteusage.ErrStore
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(400)"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, nil, err
	}
	db.SetMaxOpenConns(1)
	store, err := siteusage.OpenReader(ctx, db)
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	return db, store, nil
}

func hkMetrics(label string, cfg hkViewConfig, u siteusage.UsageWindow) hkMetricRow {
	r := hkMetricRow{Label: label, Status: "未取得", Amount: "—", Refund: "—", Requests: "—", RefundCount: "—",
		Input: "—", Output: "—", PeakRPM: "—", PeakTPM: "—", CacheRead: "—", CacheWrite: "—"}
	if u.ObservedMinutes == 0 {
		return r
	}
	n := func(i int64) string { return strconv.FormatInt(i, 10) }
	r.Status = "已观测 " + strconv.Itoa(u.ObservedMinutes) + " 分钟"
	r.Amount, r.Refund = cfg.money(u.ConsumeQuota), cfg.money(u.RefundQuota)
	r.Requests, r.RefundCount = n(u.ConsumptionCount), n(u.RefundCount)
	r.Input, r.Output = n(u.PromptTokens), n(u.CompletionTokens)
	r.PeakRPM, r.PeakTPM = n(u.PeakObservedUsageRPM), n(u.PeakObservedTPM)
	r.CacheRead, r.CacheWrite = hkCache(u.CacheReadTotal, u.CacheReadKnown, u.ConsumptionCount), hkCache(u.CacheWriteTotal, u.CacheWriteKnown, u.ConsumptionCount)
	return r
}

func hkCache(total, known, consumes int64) string {
	if known == 0 {
		return "未取得"
	}
	return strconv.FormatInt(total, 10) + "（" + strconv.FormatInt(known, 10) + "/" + strconv.FormatInt(consumes, 10) + " 条已知）"
}

func (c hkViewConfig) money(raw int64) string {
	if c.quotaPerUnit == 0 {
		return "口径待确认"
	}
	return c.currency + " " + big.NewRat(raw, c.quotaPerUnit).FloatString(2)
}

// hkSyncStale is three missed five-minute imports.
const hkSyncStale = 20 * time.Minute

// hkSyncLine states how fresh the imported data is, so a stalled import is
// never read as "no Hong Kong traffic".
func hkSyncLine(st siteusage.SyncState, now time.Time) (string, bool) {
	clock := func(unix int64) string {
		if unix <= 0 {
			return "无"
		}
		return time.Unix(unix, 0).In(hkUsageLocation).Format("01-02 15:04")
	}
	if st.LastAttemptAt == 0 {
		return "尚未从香港站同步过数据，下表为空不代表香港站没有用量。", true
	}
	line := "最近成功同步 " + clock(st.LastSuccessAt) + " · 最新一条记录 " + clock(st.NewestRecordAt)
	warn := st.LastSuccessAt == 0 || now.Sub(time.Unix(st.LastSuccessAt, 0)) > hkSyncStale
	if warn {
		line += " · 同步已超过 20 分钟未成功，数据可能不是最新"
	}
	if st.Excluded > 0 {
		line += " · 已排除内部记录 " + strconv.Itoa(st.Excluded) + " 条，不计入汇总"
	}
	if st.LastError != "" {
		line += " · 最近一次同步有 " + strconv.Itoa(st.PendingFailures) + " 项未完成：" + st.LastError
		warn = true
	}
	return line, warn
}
