package monitor

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"mime"
	"net/http"
	"sort"
	"time"

	"github.com/gin-gonic/gin"
)

//go:embed portal_period_bill.js
var portalPeriodBillJS string

func periodBillsOf(service MonthlyGenerationService) *SimpleMonthlyGeneration {
	if g, ok := service.(*SimpleMonthlyGeneration); ok && g.periods != nil {
		return g
	}
	return nil
}

// registerPeriodBillAPI serves the bill page: lists and generation of all bill
// types, and reading of every type but the monthly one, which keeps
// its API. Only the simple generator can produce them.
func (m *Monitor) registerPeriodBillAPI(r *gin.Engine, service MonthlyGenerationService) {
	g := periodBillsOf(service)
	if g == nil {
		return
	}
	m.useExportStatements(g)
	api := r.Group("/api/period-bills", m.requirePortal(true))
	// The guard re-checks the organization's access before and after a read.
	api.GET("", m.portalMonthlyAuthorizationGuard(g.periodListHTTP))
	api.GET("/status", m.portalMonthlyAuthorizationGuard(g.periodStatusHTTP))
	api.GET("/statement", m.portalMonthlyAuthorizationGuard(g.periodStatementHTTP))
	api.GET("/download", m.portalMonthlyAuthorizationGuard(g.periodStatementHTTP))
	api.POST("/generate", g.periodGenerateHTTP)
}

func (g *SimpleMonthlyGeneration) periodScope(c *gin.Context) (MonthlyGenerationScope, bool) {
	scope, err := LoadMonthlyGenerationScope(c.Request.Context(), g.m.storeDB, c.GetInt64("portalGID"), c.GetInt64("portalAuthVer"))
	if err != nil {
		monthlyGenerationHTTPError(c, err)
	}
	return scope, err == nil
}

func (g *SimpleMonthlyGeneration) periodOf(c *gin.Context, key string) (billPeriod, bool) {
	p, err := parseBillPeriod(key, g.now())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请选择已结束的账单周期"})
	}
	return p, err == nil
}

func periodHTTPError(c *gin.Context, p string, err error) {
	var failure MonthlyGenerationFailure
	if !errors.As(err, &failure) && !errors.Is(err, ErrMonthlyGenerationUnauthorized) {
		slog.Warn("周期账单读取失败", "group", c.GetInt64("portalGID"), "period", p, "err", simpleTrim(err.Error()))
	}
	monthlyGenerationHTTPError(c, err)
}

type periodListItem struct {
	Period string `json:"period"`
	Label  string `json:"label"`
	From   string `json:"from"`
	To     string `json:"to"`
	State  string `json:"state"`
	// Totals of an issued bill, as printed on it.
	Publication string              `json:"publication,omitempty"`
	Recharge    *string             `json:"recharge_total,omitempty"`
	Consumption *monthlyConsumption `json:"consumption,omitempty"`
}

// periodListHTTP lists the newest closed periods of one kind.
func (g *SimpleMonthlyGeneration) periodListHTTP(c *gin.Context) {
	kind, ok := billPeriodKindOf(c.Query("type"))
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请选择账单类型"})
		return
	}
	scope, ok := g.periodScope(c)
	if !ok {
		return
	}
	list, err := g.periodList(c.Request.Context(), scope, kind)
	if err != nil {
		periodHTTPError(c, kind.id, err)
		return
	}
	current := billPeriodAt(kind, g.now())
	out := gin.H{"type": kind.id, "last": current.start.AddDate(0, 0, -1).Format("2006-01-02"), "next_available": current.end.Format("2006-01-02")}
	if list.first != "" {
		out["first"] = list.first
	}
	items := make([]periodListItem, 0, len(list.periods))
	for _, p := range list.periods {
		it := periodListItem{Period: p.key(), Label: p.label(), From: p.start.Format("2006-01-02"), To: p.end.AddDate(0, 0, -1).Format("2006-01-02"), State: "not_requested"}
		if err := g.fillListItem(c.Request.Context(), scope, p, list, &it); err != nil {
			slog.Warn("周期账单列表读取失败", "group", scope.GroupID, "period", it.Period, "err", simpleTrim(err.Error()))
			it.State = "unreadable" // never hide the other bills
		}
		items = append(items, it)
	}
	out["items"] = items
	c.JSON(http.StatusOK, out)
}

type periodListing struct {
	periods []billPeriod
	issued  map[string]bool
	floor   periodFloor // long periods only
	first   string      // day picker limit
}

// periodList selects the periods of one kind, newest first. Issued bills stay
// listed after the accounts they were made for have left.
func (g *SimpleMonthlyGeneration) periodList(ctx context.Context, scope MonthlyGenerationScope, kind billPeriodKind) (periodListing, error) {
	var out periodListing
	if kind.id != "day" && kind.id != "week" && kind.id != "month" {
		var err error
		if out.floor, err = g.longFloor(ctx, scope); err == nil {
			if start, e := simpleMonthStart(out.floor.first); e == nil {
				out.periods = closedBillPeriods(kind, start, g.now(), kind.listed)
			}
		}
		return out, err
	}
	month := kind.id == "month"
	var err error
	if out.issued, err = g.issuedKeys(ctx, scope.GroupID, !month); err != nil {
		return out, err
	}
	first := g.now() // an organization without accounts only has its issued bills
	if len(scope.UserIDs) > 0 {
		if first, err = g.firstDay(ctx, scope); err == nil {
			out.first = first.Format("2006-01-02")
			out.periods = closedBillPeriods(kind, first, g.now(), kind.listed)
		} else if !month || len(out.issued) == 0 {
			return out, err
		}
	}
	listed := map[string]bool{}
	for _, p := range out.periods {
		listed[p.key()] = true
	}
	for key := range out.issued {
		if month {
			key = "month:" + key
		}
		p, err := parseBillPeriod(key, g.now())
		if err != nil || p.kind.id != kind.id || listed[key] || (!month && p.end.After(first)) {
			continue // older day and week bills are opened with the date picker
		}
		out.periods = append(out.periods, p)
		if from := p.start.Format("2006-01-02"); out.first == "" || from < out.first {
			out.first = from
		}
	}
	sort.Slice(out.periods, func(i, j int) bool { return out.periods[i].start.After(out.periods[j].start) })
	if !month && len(out.periods) > kind.listed {
		out.periods = out.periods[:kind.listed]
	}
	return out, nil
}

func (g *SimpleMonthlyGeneration) fillListItem(ctx context.Context, scope MonthlyGenerationScope, p billPeriod, list periodListing, it *periodListItem) error {
	var row monthlyStatementRow
	switch {
	case p.short() && !list.issued[p.key()]:
		it.State = g.periods.state(periodJobKey{scope.GroupID, p.key()}, g.now())
		return nil
	case p.month() && !list.issued[p.value]:
		state, err := g.monthsStatus(ctx, scope, []string{p.value}, false)
		it.State = state
		return err
	case p.month():
		bill, err := g.issuedMonth(ctx, scope.GroupID, p.value)
		if err != nil {
			return err
		}
		if row, err = bill.summary(); err != nil {
			return err
		}
		it.Publication = bill.statement.Publication
	case p.short():
		bill, err := g.savedPeriod(ctx, scope.GroupID, p)
		if err != nil || bill == nil {
			return err
		}
		row, it.Publication = monthlySummary(bill.statement), bill.statement.Publication
	default:
		bill, _, state, err := g.longStatus(ctx, scope, p, list.floor, false)
		it.State = state
		if err != nil || bill == nil {
			return err
		}
		row, it.Publication = monthlySummary(bill.statement), bill.statement.Publication
	}
	it.State, it.Recharge, it.Consumption = "available", row.RechargeTotal, row.Consumption
	return nil
}

const issuedMonthColumns = "group_id, month, payload, payload_hash, member_fingerprint, member_manifest, published_at, publication_id"

func (g *SimpleMonthlyGeneration) issuedMonth(ctx context.Context, gid int64, month string) (monthlyCustomerBill, error) {
	var record PortalMonthlyBill
	if err := g.m.storeDB.WithContext(ctx).Select(issuedMonthColumns).First(&record, "group_id = ? AND month = ? AND member_fingerprint <> '' AND member_manifest <> ''", gid, month).Error; err != nil {
		return monthlyCustomerBill{}, err
	}
	return monthlyReadCustomerBill(record)
}

// issuedKeys returns the issued day/week keys, or the issued months.
func (g *SimpleMonthlyGeneration) issuedKeys(ctx context.Context, gid int64, short bool) (map[string]bool, error) {
	var keys []string
	db := g.m.storeDB.WithContext(ctx)
	var err error
	if short {
		err = db.Model(&PortalPeriodBill{}).Where("group_id = ?", gid).Pluck("period", &keys).Error
	} else {
		err = db.Model(&PortalMonthlyBill{}).Where("group_id = ? AND member_fingerprint <> '' AND member_manifest <> ''", gid).Pluck("month", &keys).Error
	}
	out := make(map[string]bool, len(keys))
	for _, k := range keys {
		out[k] = true
	}
	return out, err
}

func (g *SimpleMonthlyGeneration) periodStatusHTTP(c *gin.Context) {
	p, ok := g.periodOf(c, c.Query("period"))
	if !ok {
		return
	}
	scope, ok := g.periodScope(c)
	if !ok {
		return
	}
	view, err := g.periodStatus(c.Request.Context(), scope, p, false)
	if err != nil {
		periodHTTPError(c, p.key(), err)
		return
	}
	c.JSON(http.StatusOK, view)
}

func (g *SimpleMonthlyGeneration) periodGenerateHTTP(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	if !portalBillMutationAllowed(c) {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()
	c.Request = c.Request.WithContext(ctx)
	var in struct {
		Period string `json:"period"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 512))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请求无效"})
		return
	}
	p, ok := g.periodOf(c, in.Period)
	if !ok {
		return
	}
	scope, ok := g.periodScope(c)
	if !ok {
		return
	}
	view, err := g.periodStatus(ctx, scope, p, true)
	if err != nil {
		periodHTTPError(c, p.key(), err)
		return
	}
	code := http.StatusAccepted
	if view.State == "available" {
		code = http.StatusOK
	}
	c.JSON(code, view)
}

// periodStatementHTTP serves both the detail JSON and the Excel download.
func (g *SimpleMonthlyGeneration) periodStatementHTTP(c *gin.Context) {
	c.Header("X-Content-Type-Options", "nosniff")
	p, ok := g.periodOf(c, c.Query("period"))
	if !ok {
		return
	}
	if p.month() { // monthly bills keep their own statement and download API
		c.JSON(http.StatusBadRequest, gin.H{"error": "请通过月度账单查看"})
		return
	}
	scope, ok := g.periodScope(c)
	if !ok {
		return
	}
	bill, _, err := g.readPeriod(c.Request.Context(), scope, p)
	if errors.As(err, new(errSimpleReview)) {
		err = MonthlyGenerationFailure("needs_review")
	}
	if err != nil {
		periodHTTPError(c, p.key(), err)
		return
	}
	if bill == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "该账单尚未生成"})
		return
	}
	if c.Request.URL.Path != "/api/period-bills/download" {
		body := gin.H{"ok": true, "data": bill.statement}
		if bill.sub != nil {
			body["subscription"] = bill.sub
		}
		c.JSON(http.StatusOK, body)
		return
	}
	if c.Query("publication") != bill.statement.Publication {
		c.JSON(http.StatusConflict, gin.H{"error": "账单版本已变更，请重新打开详情后下载"})
		return
	}
	select {
	case monthlyWorkbookSlots <- struct{}{}:
		defer func() { <-monthlyWorkbookSlots }()
	default:
		c.Header("Retry-After", "2")
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "账单下载繁忙，请稍后重试"})
		return
	}
	payload, err := simpleStatementXLSX(bill.statement, bill.sub)
	if err != nil {
		slog.Warn("周期账单导出失败", "group", scope.GroupID, "period", p.key(), "err", err)
		c.JSON(http.StatusUnprocessableEntity, gin.H{"error": "账单下载失败"})
		return
	}
	c.Header("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": periodBillFilename(bill.statement.Account, p)}))
	c.Data(http.StatusOK, monthlyXLSXMIME, payload)
}
