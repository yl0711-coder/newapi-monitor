package monitor

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

// portalAuthorizationUnavailable answers a customer request whose member
// authorization could not be read. These 503s used to leave no log line, so a
// customer-visible failure (a 5 s timeout on 2026-12-07) could not be traced
// to a step. The group ID is internal; the error text carries no secrets.
func portalAuthorizationUnavailable(c *gin.Context, stage string, started time.Time, err error) {
	slog.Warn("客户门户成员权限读取失败，已返回稍后重试",
		"route", c.FullPath(), "group_id", c.GetInt64("portalGID"), "stage", stage,
		"elapsed_ms", time.Since(started).Milliseconds(),
		"deadline", errors.Is(err, context.DeadlineExceeded), "canceled", errors.Is(err, context.Canceled), "err", err)
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "成员权限状态暂不可用，请稍后重试"})
}
