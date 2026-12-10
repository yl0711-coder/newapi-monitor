package monitor

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// Reused for an entire source epoch; optional columns are never probed per
// ingestion page or per log row. Failure to probe is unknown, not absence.
type sourceLogCapabilities struct {
	UpstreamRequestID string
	ObservedAt        int64
}

func (m *Monitor) probeOptionalLogColumns(ctx context.Context, conn *sql.Conn) {
	if !m.cfg.LogChainOnlySource && !m.cfg.CloudWatchLogsEnabled {
		return
	}
	c := sourceLogCapabilities{UpstreamRequestID: "unknown", ObservedAt: time.Now().Unix()}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	rows, err := conn.QueryContext(ctx, "SELECT upstream_request_id FROM logs WHERE 1=0")
	if err == nil {
		if rows.Close() == nil {
			if ctx.Err() == nil {
				c.UpstreamRequestID = "available"
			}
		}
	} else if ctx.Err() == nil {
		var e *mysql.MySQLError
		if errors.As(err, &e) && e.Number == 1054 || strings.Contains(strings.ToLower(err.Error()), "no such column: upstream_request_id") {
			c.UpstreamRequestID = "column_absent"
		}
	}
	m.sourceLogColumns.Store(&c)
}

func (m *Monitor) logUpstreamIDColumn() (string, string) {
	if c := m.sourceLogColumns.Load(); c != nil && c.UpstreamRequestID == "available" {
		// One overflow byte preserves an invalid-length signal; SQL NULL must
		// continue to mean absent rather than silently truncated.
		return "SUBSTR(upstream_request_id,1,257)", "available"
	} else if c != nil {
		return "NULL", c.UpstreamRequestID
	}
	return "NULL", "unknown"
}
