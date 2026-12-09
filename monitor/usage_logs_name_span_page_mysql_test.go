package monitor

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Same isolated synthetic container contract as TestUsageLogsMySQLNameSpanMatchesNativeRows.
func TestUsageLogsMySQLNameSpanPageMatchesNativePages(t *testing.T) {
	container := os.Getenv("MONITOR_USAGE_SQL_MYSQL_CONTAINER")
	if container == "" {
		t.Skip("requires explicitly selected isolated synthetic MySQL container")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	metadata, err := exec.CommandContext(ctx, "docker", "inspect", "--format", `{{index .Config.Labels "ai.task"}} {{.HostConfig.NetworkMode}}`, container).CombinedOutput()
	if err != nil || strings.TrimSpace(string(metadata)) != "monitor-usage-sql-20261126 none" {
		t.Fatalf("refusing non-isolated/non-owned MySQL container: %v", err)
	}
	run := func(script string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "docker", "exec", "-i", container, "mysql", "--protocol=socket", "-uroot", "--batch", "--skip-column-names")
		cmd.Stdin = strings.NewReader(script)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("synthetic MySQL query failed: %v %s", err, stderr.String())
		}
		return strings.TrimSpace(stdout.String())
	}
	// Late inserts carry earlier created_at (long requests), ties on
	// created_at, a reused name, a case variant and rows just outside the window.
	rows := []string{}
	for i := 1; i <= 40; i++ {
		created, name := 100+i*2, "raw_name"
		switch {
		case i%7 == 0:
			created = 100 + i*2 - 30 // finished late, started earlier
		case i%5 == 0:
			created = 100 + (i-1)*2 // tie with the previous row
		case i%11 == 0:
			name = "other"
		case i == 13:
			name = "raw_Name"
		}
		rows = append(rows, fmt.Sprintf("(%d,%d,%d,%d,31,'%s','m','t',%d,'g','r%d','s%d','c',0,1,2,3,0,'ip','o')", i, created, 2+3*(i%2), i, name, 7+i%2, i, i))
	}
	rows = append(rows, "(41,99,2,1,31,'raw_name','m','t',7,'g','r41','s41','c',0,1,2,3,0,'ip','o')", "(42,500,2,1,31,'raw_name','m','t',7,'g','r42','s42','c',0,1,2,3,0,'ip','o')")
	run("DROP DATABASE IF EXISTS usage_logs_name_page; CREATE DATABASE usage_logs_name_page; USE usage_logs_name_page;" +
		"CREATE TABLE logs(id BIGINT PRIMARY KEY,created_at BIGINT,type INT,quota BIGINT,user_id BIGINT,username VARCHAR(80),model_name VARCHAR(80),token_name VARCHAR(80),channel_id INT,`group` VARCHAR(80),request_id VARCHAR(80),upstream_request_id VARCHAR(80)," +
		"content TEXT,token_id INT,prompt_tokens INT,completion_tokens INT,use_time INT,is_stream TINYINT,ip VARCHAR(40),other TEXT," +
		"INDEX idx_created_at_type(created_at,type),INDEX idx_logs_username(username));INSERT INTO logs VALUES " + strings.Join(rows, ",") + ";")
	m := &Monitor{}
	for i, f := range []usageLogFilter{
		{Start: 100, End: 200, Username: "raw_name"},
		{Start: 100, End: 200, Username: "raw_name", Channel: 7},
		{Start: 100, End: 200, Username: "raw_name", Type: 5},
		{Start: 130, End: 160, Username: "raw_name"},
		{Start: 100, End: 200, Username: "missing"},
	} {
		where, err := buildUsageLogWhere(f, usageLogWhereList, true)
		if err != nil {
			t.Fatal(err)
		}
		bounds := strings.Fields(run("USE usage_logs_name_page;" + usageLogsSyntheticBind(t, usageLogsNameSpanBoundsSQL, []any{f.Start, f.End}) + ";"))
		low, _ := strconv.ParseInt(bounds[0], 10, 64)
		high, _ := strconv.ParseInt(bounds[1], 10, 64)
		narrowed := usageLogsNameSpanPageWhere(where, low, high)
		for _, size := range []int{1, 3, 100} {
			for _, deferTotal := range []bool{false, true} {
				var cursor *usageLogCursor
				for page := 1; page <= 50; page++ {
					nq, na := usageLogsPageSQL(where, m.usageLogsPageSource(f), page, size, cursor, deferTotal)
					cq, ca := usageLogsPageSQL(narrowed, "logs FORCE INDEX (idx_logs_username)", page, size, cursor, deferTotal)
					got := run("USE usage_logs_name_page;" + usageLogsSyntheticBind(t, cq, ca) + ";")
					want := run("USE usage_logs_name_page;" + usageLogsSyntheticBind(t, nq, na) + ";")
					if got != want {
						t.Fatalf("case %d size %d defer %v page %d differs:\n%s\nwant\n%s", i, size, deferTotal, page, got, want)
					}
					if want == "" {
						break
					}
					last := strings.Split(strings.Split(want, "\n")[len(strings.Split(want, "\n"))-1], "\t")
					id, _ := strconv.ParseInt(last[0], 10, 64)
					created, _ := strconv.ParseInt(last[2], 10, 64)
					if page%2 == 1 {
						cursor = &usageLogCursor{CreatedAt: created, ID: id} // alternate cursor and offset paging
					} else {
						cursor = nil
					}
				}
			}
		}
	}
	probe := run("USE usage_logs_name_page;" + usageLogsSyntheticBind(t, usageLogsNameSpanProbeSQL, []any{"raw_name", int64(1), int64(40), usageLogsNameSpanPageMaxRows + 1}) + ";")
	if probe == "" || probe == "0" {
		t.Fatalf("probe counted nothing: %q", probe)
	}
	plan := run("USE usage_logs_name_page; EXPLAIN FORMAT=TREE " + usageLogsSyntheticBind(t, usageLogsNameSpanProbeSQL, []any{"raw_name", int64(1), int64(40), usageLogsNameSpanPageMaxRows + 1}) + ";")
	if !strings.Contains(plan, "Covering index range scan on logs using idx_logs_username") {
		t.Fatalf("probe is not a covering name-index range scan:\n%s", plan)
	}
}
