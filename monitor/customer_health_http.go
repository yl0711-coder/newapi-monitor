package monitor

// 客户维护的 HTTP 边界。
//
// 报表和名单都是客户维护自己的域；名单写接口位于
// /customer-health 下，与用户用量的 /usage 写接口完全分开。

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

// serveCustomerHealthReport GET /customer-health/report
//
// 读本地分钟事实。实时实例看今天，离线实例看快照中最新的已证明统计日。
func (m *Monitor) serveCustomerHealthReport(c *gin.Context) {
	started := time.Now()
	// storeDB 为空说明本地库还没初始化完。明确 503，不返回空列表：
	// 空列表会被读成"一个客户都没加"，而实际是读不到。
	if m.storeDB == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "本地事实库未就绪，无法出报"})
		return
	}
	// Keep the page read bounded as one operation. Individual local queries
	// retain their own guard, but a sequence of busy reads must not outlive the
	// browser request and continue competing with the background writer.
	ctx, cancel := context.WithTimeout(c.Request.Context(), customerHealthQueryTimeout)
	defer cancel()
	readStarted := time.Now()
	report, err := m.buildCustomerHealthReport(ctx, time.Now())
	if err != nil {
		if abortCanceledUsageRequest(c, err) {
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "客户维护取数失败：" + err.Error()})
		return
	}
	writeReportServerTiming(c, time.Since(started), reportStageTiming{Name: "sql", Duration: time.Since(readStarted)})
	c.JSON(http.StatusOK, report)
}
