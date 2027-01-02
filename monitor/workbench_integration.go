package monitor

import (
	"context"
	"embed"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"net/http"
	"strings"
)

//go:embed workbench.js workbench.css seedance.js seedance.css alert_center.js alert_center.css
var wbAssets embed.FS

func (m *Monitor) registerWorkbenches(r *gin.Engine) {
	for _, path := range []string{"workbench.js", "workbench.css", "seedance.js", "seedance.css", "alert_center.js", "alert_center.css"} {
		data, err := wbAssets.ReadFile(path)
		if err != nil {
			panic(err)
		}
		mime := "application/javascript; charset=utf-8"
		if strings.HasSuffix(path, ".css") {
			mime = "text/css; charset=utf-8"
		}
		r.GET("/"+path, func(c *gin.Context) { c.Header("Cache-Control", "no-cache"); c.Data(http.StatusOK, mime, data) })
	}
	m.registerSeedanceRoutes(r)
	m.registerAlertCenterRoutes(r)
}
func (m *Monitor) workbenchPage(page string) string {
	var desktop, mobile string
	add := func(id, title string) {
		start := "<button type=\"button\" class=\"tab\" data-tab=\"" + id + "\" title=\"" + title + "\" data-workbench-nav>"
		desktop += start + "<span class=\"monitor-nav-icon\"><svg viewBox=\"0 0 24 24\"><circle cx=\"12\" cy=\"12\" r=\"9\"/><path d=\"M8 12h8m-4-4v8\"/></svg></span><span class=\"monitor-nav-label\">" + title + "</span></button>"
		mobile += start + title + "</button>"
	}
	if m.cfg.Seedance.Enabled {
		page = strings.Replace(page, "data-seedance=\"off\"", "data-seedance=\"on\"", 1)
		add("seedance", "API 验收与诊断")
	}
	if m.cfg.AlertCenter.Enabled {
		page = strings.Replace(page, "data-center=\"off\"", "data-center=\"on\"", 1)
		page = strings.ReplaceAll(page, "问题预警", "前置错误")
		add("alert-center", "问题预警")
	}
	page = strings.Replace(page, "<!-- workbench-desktop -->", desktop, 1)
	return strings.Replace(page, "<!-- workbench-mobile -->", mobile, 1)
}
func migrateWorkbenches(db *gorm.DB, split ...bool) error {
	return db.Transaction(func(tx *gorm.DB) error {
		if err := migrateSeedance(tx); err != nil {
			return err
		}
		return migrateAlertCenter(tx, split...)
	})
}
func (m *Monitor) startWorkbenches(ctx context.Context) {
	if m.cfg.LocalSnapshotOnly || m.cfg.LogChainOnDemandOnly || m.cfg.LocalAuthBypass {
		return
	}
	if (m.sdSimulation() || m.sdLive()) && m.cfg.Seedance.Query {
		m.goSupervised(ctx, "seedance_poll", m.resumePolls)
	}
	m.startAlertCenter(ctx)
}
