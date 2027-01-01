package monitor

import (
	"cmp"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yl0711-coder/newapi-monitor/internal/exportcenter"
)

//go:embed portal_export_center.js
var portalExportCenterJS string

// Records are large and quickly made again; bills are kept over a monthly
// settlement.
const (
	portalExportLogs       = "logs"
	portalExportDetails    = "bill-details"
	portalExportStatements = "bills"
)

var portalExportKeep = map[string]time.Duration{
	portalExportLogs: 7 * 24 * time.Hour, portalExportDetails: 30 * 24 * time.Hour, portalExportStatements: 30 * 24 * time.Hour,
}

// Folders in the bucket by how long the files are kept, for its lifecycle
// rules. They are part of the download address and give nothing away.
var portalExportFolder = map[string]string{portalExportLogs: "a", portalExportDetails: "b", portalExportStatements: "b"}

const (
	portalExportLinkTTL     = 30 * time.Minute // to start or resume; files outlive it by more
	portalExportListSize    = 50
	portalExportRequestTime = 12 * time.Second
	// Up to this many records the log is one CSV, the most a direct download
	// ever held; beyond it, a zip with a CSV per day that Excel can open.
	portalExportJoinRows = 50000
)

type portalExportLinks interface {
	Link(key string, valid time.Duration) (string, error)
}

// portalExports is nil until the export center is configured and connected.
type portalExports struct {
	once       sync.Once           // reads config
	config     *exportCenterConfig // nil: off
	mu         sync.RWMutex
	center     *exportcenter.Center
	links      portalExportLinks
	db         *pgxpool.Pool
	statements *SimpleMonthlyGeneration // the bill page
}

type exportCenterConfig struct {
	dsn, bucket, region, endpoint string
	accessKey, secretKey          string // empty: the same AWS account as the rest
	links                         portalExportLinks
	everyone                      bool
	groups                        map[int64]bool
}

// loadExportCenterConfig returns nil when nothing is set. A half or wrong
// configuration is an error: the center stays off rather than, say, open to
// every customer or without its download domain.
func loadExportCenterConfig(getenv func(string) string, region string) (*exportCenterConfig, error) {
	get := func(k string) string { return strings.TrimSpace(getenv("MONITOR_EXPORT_" + k)) }
	required := []string{"PG_DSN", "S3_BUCKET", "DOWNLOAD_URL", "DOWNLOAD_KEY_ID", "DOWNLOAD_KEY", "GROUPS"}
	var missing []string
	for _, k := range required {
		if get(k) == "" {
			missing = append(missing, "MONITOR_EXPORT_"+k)
		}
	}
	if len(missing) == len(required) {
		return nil, nil
	}
	if len(missing) > 0 {
		return nil, errors.New("not set: " + strings.Join(missing, ", "))
	}
	c := &exportCenterConfig{dsn: get("PG_DSN"), bucket: get("S3_BUCKET"), region: cmp.Or(get("S3_REGION"), region), endpoint: get("S3_ENDPOINT"),
		accessKey: get("AWS_ACCESS_KEY_ID"), secretKey: get("AWS_SECRET_ACCESS_KEY"), groups: map[int64]bool{}}
	if c.region == "" {
		return nil, errors.New("not set: MONITOR_EXPORT_S3_REGION")
	}
	if (c.accessKey == "") != (c.secretKey == "") {
		return nil, errors.New("set both MONITOR_EXPORT_AWS_ACCESS_KEY_ID and MONITOR_EXPORT_AWS_SECRET_ACCESS_KEY, or neither")
	}
	// One line, as an environment file needs it.
	key, err := base64.StdEncoding.DecodeString(get("DOWNLOAD_KEY"))
	if err != nil {
		return nil, errors.New("MONITOR_EXPORT_DOWNLOAD_KEY is not base64")
	}
	if c.links, err = exportcenter.NewLinks(get("DOWNLOAD_URL"), get("DOWNLOAD_KEY_ID"), key); err != nil {
		return nil, err
	}
	if c.everyone = get("GROUPS") == "all"; c.everyone {
		return c, nil
	}
	for _, x := range strings.Split(get("GROUPS"), ",") {
		id, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		if err != nil || id <= 0 {
			return nil, errors.New("MONITOR_EXPORT_GROUPS must be all, or customer numbers separated by commas")
		}
		c.groups[id] = true
	}
	return c, nil
}

func (m *Monitor) exportCenterConfig() *exportCenterConfig {
	m.exports.once.Do(func() {
		c, err := loadExportCenterConfig(os.Getenv, m.cfg.AWSRegion)
		if err != nil {
			slog.Error("导出中心配置有误，未启用", "err", err)
		}
		m.exports.config = c
	})
	return m.exports.config
}

// exportCenterFor tells whether a customer has the export center. The others
// keep the direct downloads.
func (m *Monitor) exportCenterFor(gid int64) bool {
	c := m.exportCenterConfig()
	return c != nil && gid > 0 && (c.everyone || c.groups[gid])
}

func (m *Monitor) exportCenter() *exportcenter.Center {
	m.exports.mu.RLock()
	defer m.exports.mu.RUnlock()
	return m.exports.center
}

// startExportCenter keeps trying: a database outage at startup must not keep
// Monitor from starting, nor the center from coming back.
func (m *Monitor) startExportCenter(ctx context.Context) {
	cfg := m.exportCenterConfig()
	if cfg == nil {
		return
	}
	m.goSupervised(ctx, "export_center", func(ctx context.Context) {
		for wait := 5 * time.Second; ; wait = min(wait*2, 5*time.Minute) {
			err := m.openExportCenter(ctx, cfg)
			if err == nil || ctx.Err() != nil {
				return
			}
			// The error may quote the connection string.
			slog.Warn("导出中心连接失败，稍后重试", "err", strings.ReplaceAll(err.Error(), cfg.dsn, "<dsn>"))
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
		}
	})
}

func (m *Monitor) openExportCenter(ctx context.Context, cfg *exportCenterConfig) error {
	pg, err := pgxpool.ParseConfig(cfg.dsn)
	if err != nil {
		return errors.New("invalid MONITOR_EXPORT_PG_DSN")
	}
	pg.MaxConns = 6
	pg.ConnConfig.ConnectTimeout = 10 * time.Second
	db, err := pgxpool.NewWithConfig(ctx, pg)
	if err != nil {
		return err
	}
	load := []func(*awsconfig.LoadOptions) error{awsconfig.WithRegion(cfg.region)}
	if cfg.accessKey != "" {
		load = append(load, awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.accessKey, cfg.secretKey, "")))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, load...)
	if err != nil {
		db.Close()
		return err
	}
	objects := exportcenter.NewS3(s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.DisableLogOutputChecksumValidationSkipped = true // chunks carry their own checksum
		if cfg.endpoint != "" {
			o.BaseEndpoint, o.UsePathStyle = aws.String(cfg.endpoint), true
		}
	}), cfg.bucket, "")
	setup, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err = exportcenter.Migrate(setup, db); err == nil {
		err = m.useExportCenter(ctx, db, objects, cfg.links, exportcenter.Options{})
	}
	if err != nil {
		db.Close()
	}
	return err
}

func (m *Monitor) useExportCenter(ctx context.Context, db *pgxpool.Pool, objects exportcenter.Objects, links portalExportLinks, opt exportcenter.Options) error {
	center, err := exportcenter.New(db, portalExportSource{m}, objects, opt)
	if err != nil {
		return err
	}
	if err := center.Start(ctx); err != nil {
		return err
	}
	m.exports.mu.Lock()
	defer m.exports.mu.Unlock()
	m.exports.center, m.exports.links, m.exports.db = center, links, db
	slog.Info("导出中心已启动")
	return nil
}

// stopExportCenter leaves unfinished tasks to the next start.
func (m *Monitor) stopExportCenter(ctx context.Context) bool {
	m.exports.mu.Lock()
	center, db := m.exports.center, m.exports.db
	m.exports.center = nil
	m.exports.mu.Unlock()
	if center == nil {
		return true
	}
	if err := center.Stop(ctx); err != nil {
		return false
	}
	db.Close()
	return true
}

func (m *Monitor) registerExportCenter(r *gin.Engine) {
	api := r.Group("/api/exports", m.requirePortal(true), func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		if !m.exportCenterFor(c.GetInt64("portalGID")) {
			c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"error": "not found"})
			return
		}
		center := m.exportCenter()
		if center == nil {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "导出中心暂不可用，请稍后再试"})
			return
		}
		// A database that hangs must not keep the page waiting. Counting the
		// records of a new export has limits of its own.
		ctx, cancel := context.WithTimeout(c.Request.Context(), portalExportRequestTime)
		defer cancel()
		c.Request = c.Request.WithContext(ctx)
		c.Set("exportCenter", center) // the same one for the whole request, also while stopping
		c.Next()
	})
	api.GET("", m.exportList)
	api.POST("", m.exportCreate)
	api.POST("/:id/cancel", m.exportCancel)
	api.POST("/:id/remove", m.exportRemove)
	api.GET("/:id/download", m.exportDownload)
}

func exportCenterOf(c *gin.Context) *exportcenter.Center {
	return c.MustGet("exportCenter").(*exportcenter.Center) //nolint:forcetypeassert // set by registerExportCenter
}

func exportJSON(t exportcenter.Task) gin.H {
	out := gin.H{"id": t.ID, "title": t.Title, "detail": t.Detail, "query": t.Query, "keep_days": int(t.Keep / (24 * time.Hour)), "state": t.State, "rows": t.Rows, "bytes": t.Bytes, "done": t.Part, "total": len(t.Parts), "created_at": t.CreatedAt.Unix(), "reason": t.Reason}
	if t.ExpiresAt != nil {
		out["expires_at"] = t.ExpiresAt.Unix()
	}
	return out
}

func exportFail(c *gin.Context, err error) {
	switch {
	case errors.Is(err, exportcenter.ErrNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "没有找到这个导出任务"})
	case errors.Is(err, exportcenter.ErrTooMany):
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "未完成的导出任务较多，请等其中一个完成后再导出"})
	case errors.Is(err, exportcenter.ErrRefused):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	case errors.Is(err, exportcenter.ErrRevoked):
		c.JSON(http.StatusForbidden, gin.H{"error": "成员范围已变化，请重新导出"})
	case !errors.Is(c.Request.Context().Err(), context.DeadlineExceeded) && abortCanceledUsageRequest(c, err):
	default:
		slog.Warn("导出中心请求失败", "gid", c.GetInt64("portalGID"), "err", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "导出中心暂不可用，请稍后再试"})
	}
}

func (m *Monitor) exportList(c *gin.Context) {
	tasks, err := exportCenterOf(c).List(c.Request.Context(), c.GetInt64("portalGID"), portalExportListSize)
	if err != nil {
		exportFail(c, err)
		return
	}
	out := make([]gin.H, len(tasks))
	for i, t := range tasks {
		out[i] = exportJSON(t)
	}
	c.JSON(http.StatusOK, gin.H{"ok": true, "tasks": out})
}

// exportCreate takes the filters of the log page as its query.
func (m *Monitor) exportCreate(c *gin.Context) {
	if !portalBillMutationAllowed(c) {
		return
	}
	request := m.exportRecordsRequest
	if c.Query("period") != "" {
		request = m.exportStatementRequest
	}
	req, ok := request(c)
	if !ok {
		return
	}
	t, err := exportCenterOf(c).Create(c.Request.Context(), req)
	if err != nil {
		exportFail(c, err)
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"ok": true, "task": exportJSON(t)})
}

func portalExportKey(spec []byte) string {
	sum := sha256.Sum256(spec)
	return hex.EncodeToString(sum[:])
}

func (m *Monitor) exportRecordsRequest(c *gin.Context) (req exportcenter.Request, ok bool) {
	spec, end, ok := m.exportSpec(c)
	if !ok {
		return req, false
	}
	ctx, gid := c.Request.Context(), c.GetInt64("portalGID")
	// Two clicks differ only in the newest record; they mean the same export.
	same := spec
	for _, p := range []**portalExportClaim{&same.Main, &same.HK} {
		if *p != nil {
			claim := **p
			claim.StartCursor, claim.Total = 0, 0
			*p = &claim
		}
	}
	key, err := json.Marshal(same)
	var raw []byte
	if err == nil {
		raw, err = json.Marshal(spec)
	}
	var group CustomerGroup
	if err == nil {
		err = m.storeDB.WithContext(ctx).First(&group, gid).Error
	}
	var filters string
	if err == nil {
		filters, err = m.portalExportFilters(c, spec)
	}
	if err != nil {
		exportFail(c, err)
		return req, false
	}
	kind, label := portalExportLogs, "使用日志"
	if spec.Bill {
		kind, label = portalExportDetails, "账单明细"
	}
	domain := m.portalExportDomain(ctx, gid, c.Query("domain"))
	name := portalExportFilename(group.Name, label, portalExportSpan(spec.Start, end), domain, filters != "", ".zip")
	parts := portalExportDays(label, spec.Start, end)
	if spec.Bill {
		parts = append(parts, portalBillSummaryName)
	}
	join := int64(portalExportJoinRows)
	if spec.Bill {
		join = 0 // the summary is a table of its own
	}
	return exportcenter.Request{GroupID: gid, Kind: kind, Folder: portalExportFolder[kind], JoinRows: join, Key: portalExportKey(key), Title: label + " " + portalExportRange(spec.Start, end), Detail: portalExportDetail(domain, filters), Name: name,
		Query: c.Request.URL.Query().Encode(), Spec: raw, Parts: parts, Keep: portalExportKeep[kind]}, true
}

// portalExportDomain names the exported domain when the customer has another
// one that the file does not cover.
func (m *Monitor) portalExportDomain(ctx context.Context, gid int64, domain string) string {
	if domain == portalAllDomains {
		return ""
	}
	if domain == "" {
		domain = portalMainDomain
	}
	if all := m.portalDomainsOf(ctx, gid); len(all) == 1 && all[0].Name == domain {
		return ""
	}
	return domain
}

func portalExportDetail(domain, filters string) string {
	if domain == "" {
		return filters
	}
	return strings.TrimSuffix("域名 "+domain+" · "+filters, " · ")
}

// portalExportFilters describes the filters, so that exports of the same days
// can be told apart.
func (m *Monitor) portalExportFilters(c *gin.Context, spec portalExportSpec) (string, error) {
	var out []string
	add := func(label, value string) {
		if value != "" {
			out = append(out, label+" "+value)
		}
	}
	ctx, gid := c.Request.Context(), c.GetInt64("portalGID")
	member, claim := "", spec.Main
	if spec.Main != nil && spec.Main.MemberUID > 0 {
		tracked, err := m.portalTrackedMembersForUsageRead(ctx, gid)
		if err != nil {
			return "", err
		}
		for _, u := range tracked {
			if u.UserID == spec.Main.MemberUID {
				member = u.Username
			}
		}
	} else if spec.HK != nil && spec.HK.MemberUID > 0 {
		members, err := m.portalHKMembers(ctx, gid)
		if err != nil {
			return "", err
		}
		for _, u := range members {
			if u.UserID == spec.HK.MemberUID {
				member = u.Username
			}
		}
	}
	if claim == nil {
		claim = spec.HK
	}
	add("成员", member)
	add("模型", claim.Model)
	add("分组", claim.Group)
	if !spec.Bill {
		add("类型", map[int]string{1: "充值", 2: "消费", 3: "管理", 4: "系统", 5: "错误", 6: "退款", 7: "登录"}[claim.LogType])
	}
	add("令牌", claim.TokenName)
	add("详情含", claim.DetailKw)
	add("Request ID", claim.RequestID)
	return strings.Join(out, " · "), nil
}

func (m *Monitor) exportSpec(c *gin.Context) (spec portalExportSpec, end int64, ok bool) {
	domain := c.Query("domain")
	format := c.Query("format")
	spec.Bill = format == portalBillFormat
	if !portalExportFormatValid(format) || spec.Bill && domain != "" && domain != portalMainDomain {
		c.JSON(http.StatusBadRequest, gin.H{"error": "不支持的导出格式"})
		return spec, 0, false
	}
	all := domain == portalAllDomains
	if domain != "" && domain != portalMainDomain && (m.hkUsageDB == "" || !all && domain != portalHKDomain) {
		c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
		return spec, 0, false
	}
	ctx := c.Request.Context()
	if domain != portalHKDomain {
		gid, ids, member, from, to, logType, model, group, token, detail, request, err := m.portalLogParams(c)
		if err == nil {
			err = validatePortalLogFuzzyRange(from, to, token, detail, true)
		}
		if err != nil {
			portalLogParamsError(c, err)
			return spec, 0, false
		}
		spec.Start, end = from, to
		// A member named on the other domain only leaves this one out.
		if len(ids) > 0 && (!all || member > 0 || c.Query("member_hk") == "") {
			newest, err := m.newestLogID(ctx)
			if err != nil {
				exportFail(c, err)
				return spec, 0, false
			}
			if spec.Bill {
				logType = 2 // a bill always selects consumption
			}
			spec.MainIDs = ids
			spec.Main = &portalExportClaim{GID: gid, MemberUID: member, FromTs: from, ToTs: to, LogType: logType, Model: model, Group: group,
				TokenName: token, DetailKw: detail, RequestID: request, StartCursor: newest}
		}
	}
	if all || domain == portalHKDomain {
		key := "member"
		if all {
			key = "member_hk"
		}
		members, claim, ok := m.portalHKLogRequest(c, key)
		if !ok {
			return spec, 0, false
		}
		spec.Start, end = claim.FromTs, claim.ToTs
		if len(members) > 0 && (!all || claim.MemberUID > 0 || c.Query("member") == "") {
			spec.HKIDs = portalHKIDs(members)
			if err := m.countPortalHK(ctx, spec.HKIDs, &claim); err != nil {
				exportFail(c, err)
				return spec, 0, false
			}
			if claim.StartCursor == 0 {
				claim.StartCursor = -1 // no records yet; zero would mean no limit
			}
			claim.Total = 1
			spec.HK = &claim
		}
	}
	if spec.Main == nil && spec.HK == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "所选范围没有可导出的成员"})
		return spec, 0, false
	}
	if end = min(end, portalExportToday()); end <= spec.Start {
		c.JSON(http.StatusBadRequest, gin.H{"error": "所选日期还没有记录，请重新选择"})
		return spec, 0, false
	}
	return spec, end, true
}

// portalExportToday is the end of the current Beijing day.
func portalExportToday() int64 {
	y, mo, d := time.Now().In(usageCST).Date()
	return time.Date(y, mo, d+1, 0, 0, 0, 0, usageCST).Unix()
}

func (m *Monitor) exportCancel(c *gin.Context) {
	if !portalBillMutationAllowed(c) {
		return
	}
	if err := exportCenterOf(c).Cancel(c.Request.Context(), c.GetInt64("portalGID"), c.Param("id")); err != nil {
		exportFail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (m *Monitor) exportRemove(c *gin.Context) {
	if !portalBillMutationAllowed(c) {
		return
	}
	if err := exportCenterOf(c).Remove(c.Request.Context(), c.GetInt64("portalGID"), c.Param("id")); err != nil {
		exportFail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// exportDownload checks the access again; the link itself needs no login.
func (m *Monitor) exportDownload(c *gin.Context) {
	ctx := c.Request.Context()
	t, err := exportCenterOf(c).Get(ctx, c.GetInt64("portalGID"), c.Param("id"))
	if err != nil {
		exportFail(c, err)
		return
	}
	if t.State != exportcenter.Ready {
		c.JSON(http.StatusConflict, gin.H{"error": map[bool]string{true: "文件已到期删除，请重新导出", false: "文件还没有生成好"}[t.State == exportcenter.Expired]})
		return
	}
	if err := (portalExportSource{m}).Authorize(ctx, t); err != nil {
		exportFail(c, err)
		return
	}
	m.exports.mu.RLock()
	links := m.exports.links
	m.exports.mu.RUnlock()
	link, err := links.Link(t.ObjectKey, portalExportLinkTTL)
	if err != nil {
		exportFail(c, err)
		return
	}
	c.Header("Referrer-Policy", "no-referrer")
	c.JSON(http.StatusOK, gin.H{"ok": true, "url": link})
}

// portalExportCenterPage adds the export center to the page of a customer who
// has it.
func (m *Monitor) portalExportCenterPage(gid int64, html string) string {
	if !m.exportCenterFor(gid) {
		return html
	}
	return strings.Replace(html, "</body>", "<script>"+portalExportCenterJS+"</script></body>", 1)
}
