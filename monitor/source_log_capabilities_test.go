package monitor

import (
	"context"
	"database/sql"
	_ "github.com/glebarez/go-sqlite"
	"testing"
)

func TestSourceOptionalLogColumnProbe(t *testing.T) {
	for _, present := range []bool{false, true} {
		db, err := sql.Open("sqlite", ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		q := "CREATE TABLE logs(id INTEGER)"
		if present {
			q = "CREATE TABLE logs(id INTEGER,upstream_request_id TEXT)"
		}
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
		conn, err := db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		m := &Monitor{cfg: Settings{LogChainOnlySource: true}}
		m.probeOptionalLogColumns(context.Background(), conn)
		column, state := m.logUpstreamIDColumn()
		if present && state != "available" || !present && (state != "column_absent" || column != "NULL") {
			t.Fatal("probe", state, column)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		m.probeOptionalLogColumns(ctx, conn)
		if _, state := m.logUpstreamIDColumn(); state != "unknown" {
			t.Fatal("failed probe claimed absence", state)
		}
		conn.Close()
		db.Close()
	}
}
