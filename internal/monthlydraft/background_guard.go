package monthlydraft

import (
	"fmt"
	"log/slog"
	"runtime/debug"
)

// recoverBackground is deferred first in every goroutine this package starts
// inside the monitor process, so a panicking draft task is logged and ends on
// its own instead of taking pages, the portal and every collector down with
// it. The goroutine's other deferred cleanup still runs while it unwinds.
func recoverBackground(task string) {
	if value := recover(); value != nil {
		slog.Error("月度草稿后台任务异常，已拦截，未影响其他功能", "task", task, "panic", fmt.Sprint(value), "stack", string(debug.Stack()))
	}
}
