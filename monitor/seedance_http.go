package monitor

import (
	"github.com/gin-gonic/gin"
	"strconv"
	"time"
)

func (m *Monitor) registerSeedanceRoutes(r *gin.Engine) {
	g := r.Group("/seedance", noStoreSensitive, m.requireRole(roleAdmin), requestBodyLimit(32<<10), m.wbGuard("seedance"))
	g.GET("/access", m.sdAccess)
	g.GET("/deliveries/:id/network", m.sdNetworkView)
	g.POST("/deliveries/:id/ip-policies", m.sdNetworkWrite)
	g.POST("/deliveries/:id/ip-policies/:revision/confirm", m.sdNetworkWrite)
	g.POST("/deliveries/:id/ip-policies/:revision/revoke", m.sdNetworkWrite)
	g.GET("/deliveries", m.sdDeliveries)
	g.POST("/deliveries", m.sdSaveDelivery)
	g.POST("/deliveries/:id/versions", m.sdSaveDelivery)
	g.POST("/deliveries/:id/pause", m.sdPause)
	g.POST("/grants", m.sdGrantAction)
	g.GET("/cases", m.sdCases)
	g.POST("/cases", m.sdCreateCase)
	g.GET("/cases/:id", m.sdCaseDetail)
	g.POST("/cases/:id/evidence", m.sdAddEvidence)
	g.POST("/cases/:id/preview", m.sdPreview)
	g.POST("/cases/:id/lookup", m.sdLookup)
	g.POST("/cases/:id/compare", m.sdCompare)
	g.POST("/cases/:id/report", m.sdReport)
	g.POST("/cases/:id/trace", m.sdTrace)
	g.GET("/runs/:id", m.sdProgress)
	g.POST("/runs/:id/confirm", m.sdConfirm)
	g.POST("/runs/:id/stop-wait", m.sdControl)
	g.POST("/runs/:id/resume", m.sdControl)
	g.POST("/runs/:id/probe", m.sdControl)
}
func wbPage(c *gin.Context) (int, int64, string, bool) {
	limit, e := strconv.Atoi(c.DefaultQuery("limit", "20"))
	at, e2 := strconv.ParseInt(c.DefaultQuery("before", "9223372036854775807"), 10, 64)
	if e != nil || e2 != nil || limit < 1 || limit > 50 || at <= 0 || len(c.Query("cursor")) > 64 {
		wbError(c, errWBInvalid)
		return 0, 0, "", false
	}
	return limit, at, c.Query("cursor"), true
}
func (m *Monitor) sdDeliveries(c *gin.Context) {
	limit, at, id, ok := wbPage(c)
	if !ok {
		return
	}
	db := m.storeDB.WithContext(c.Request.Context())
	u := m.sdUser(c)
	scopes, err := m.sdGrants(db, u)
	if err != nil {
		wbError(c, err)
		return
	}
	customers := []string{}
	for customer := range scopes {
		if s := c.Query("customer"); s == "" || s == customer {
			customers = append(customers, customer)
		}
	}
	type item struct {
		SDDelivery
		LastCheck           int64
		LastState, LastMode string
	}
	var rows []item
	q := "SELECT x.*,coalesce(z.created,0) last_check,coalesce(z.state,'unchecked') last_state,coalesce(z.mode,'') last_mode FROM (" + sdDeliverySQL + " WHERE d.env=? AND d.customer IN ? AND r.version=d.version AND (d.created,d.id)<(?,?) AND r.provider LIKE ? AND r.model LIKE ? AND d.alias LIKE ?) x LEFT JOIN sd_run z ON z.id=(SELECT t.id FROM sd_case k JOIN sd_run t ON t.case_id=k.id WHERE k.delivery=x.id AND t.version=x.version ORDER BY t.created DESC,t.rowid DESC LIMIT 1) WHERE (?='' OR coalesce(z.state,'unchecked')=?) ORDER BY x.created DESC,x.id DESC LIMIT ?"
	like := func(k string) string { return "%" + c.Query(k) + "%" }
	err = db.Raw(q, u.Env, customers, at, id, like("provider"), like("model"), like("alias"), c.Query("status"), c.Query("status"), limit).Scan(&rows).Error
	if !u.Root {
		for i := range rows {
			rows[i].Pool = ""
			rows[i].Subject = ""
		}
	}
	wbResult(c, gin.H{"items": rows, "as_of": time.Now().Unix(), "source": "local"}, err)
}
func (m *Monitor) sdCases(c *gin.Context) {
	limit, at, id, ok := wbPage(c)
	if !ok {
		return
	}
	db := m.storeDB.WithContext(c.Request.Context())
	d, err := m.sdGet(db, m.sdUser(c), c.Query("delivery"), 0, "view")
	if err != nil {
		wbError(c, err)
		return
	}
	var rows []sdCase
	err = db.Table("sd_case").Where("delivery=? AND (occurred,id)<(?,?)", d.ID, at, id).Order("occurred DESC,id DESC").Limit(limit).Find(&rows).Error
	wbResult(c, gin.H{"items": rows}, err)
}
