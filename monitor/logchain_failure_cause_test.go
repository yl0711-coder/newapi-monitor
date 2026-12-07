package monitor

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestLogChainFailureCauseNamesClassWithoutMessage(t *testing.T) {
	cases := map[string]error{
		"canceled":   fmt.Errorf("排障日志查询失败: %w", context.Canceled),
		"deadline":   fmt.Errorf("排障日志查询失败: %w", context.DeadlineExceeded),
		"mysql_3024": fmt.Errorf("排障日志查询失败: %w", &mysql.MySQLError{Number: 3024, Message: "filter value"}),
		"connection": fmt.Errorf("排障日志连接获取失败: %w", sql.ErrConnDone),
		"other":      fmt.Errorf("x"),
	}
	for want, err := range cases {
		if got := logChainFailureCause(err); got != want {
			t.Fatalf("%v: got %s want %s", err, got, want)
		}
	}
}
