package monitor

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestUsageLogsNameSpanPlanScope(t *testing.T) {
	cases := map[string]struct {
		f    usageLogFilter
		want bool
	}{
		"exact name":             {usageLogFilter{Start: 100, End: 200, Username: "raw_name"}, true},
		"exact name and channel": {usageLogFilter{Start: 100, End: 200, Username: "raw_name", Channel: 7}, true},
		"wildcard name":          {usageLogFilter{Start: 100, End: 200, Username: "raw%"}, false},
		"no name":                {usageLogFilter{Start: 100, End: 200}, false},
		"unbounded start":        {usageLogFilter{End: 200, Username: "raw_name"}, false},
		"window over 26h":        {usageLogFilter{Start: 100, End: 100 + 27*3600, Username: "raw_name"}, false},
		"request id":             {usageLogFilter{Start: 100, End: 200, Username: "raw_name", RequestID: "r"}, false},
		"token":                  {usageLogFilter{Start: 100, End: 200, Username: "raw_name", TokenName: "t"}, false},
		"internal user id":       {usageLogFilter{Start: 100, End: 200, Username: "raw_name", UserID: 31}, false},
	}
	for name, tc := range cases {
		if got := usageLogsUseNameSpan(tc.f); got != tc.want {
			t.Fatalf("%s: got %v want %v", name, got, tc.want)
		}
	}
}

// Same isolated synthetic container contract as TestUsageLogsMySQLAggregateSemantics.
func TestUsageLogsMySQLNameSpanMatchesNativeRows(t *testing.T) {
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
	// ids are deliberately out of time order at both window edges, the name is
	// reused by another user, and one user carries another name in between.
	run("DROP DATABASE IF EXISTS usage_logs_name_span; CREATE DATABASE usage_logs_name_span; USE usage_logs_name_span;" +
		"CREATE TABLE logs(id BIGINT PRIMARY KEY,created_at BIGINT,type INT,quota BIGINT,user_id BIGINT,username VARCHAR(80),model_name VARCHAR(80),token_name VARCHAR(80),channel_id INT,`group` VARCHAR(80),request_id VARCHAR(80),upstream_request_id VARCHAR(80),INDEX idx_created_at_type(created_at,type),INDEX idx_logs_username(username));" +
		"INSERT INTO logs VALUES (1,101,2,1,31,'raw_name','m','t',7,'g','r1','s1')," +
		"(2,99,2,10,31,'raw_name','m','t',7,'g','r2','s2')," +
		"(3,150,5,100,31,'raw_name','m','t',9,'g','r3','s3')," +
		"(4,150,2,900,31,'interim','m','t',7,'g','r4','s4')," +
		"(5,175,2,-30,40,'raw_name','other','t',9,'h','r5','s5')," +
		"(6,201,2,700,31,'raw_name','m','t',7,'g','r6','s6')," +
		"(7,200,2,40,31,'raw_name','m','t',7,'g','r7','s7')," +
		"(8,120,2,5,50,'raw_Name','m','t',7,'g','r8','s8');")
	filters := []usageLogFilter{
		{Start: 100, End: 200, Username: "raw_name"},
		{Start: 100, End: 200, Username: "raw_name", Channel: 7},
		{Start: 100, End: 200, Username: "raw_name", Group: "g", ModelName: "m", Type: 5},
		{Start: 100, End: 200, Username: "missing"},
		{Start: 500, End: 600, Username: "raw_name"},
	}
	for i, f := range filters {
		for _, scope := range []usageLogWhereScope{usageLogWhereList, usageLogWhereStat} {
			w, err := buildUsageLogWhere(f, scope)
			if err != nil {
				t.Fatal(err)
			}
			for _, expression := range []string{"COUNT(*)", "COALESCE(SUM(quota),0)"} {
				q, args := usageLogsNameSpanSQL(f, w, expression)
				candidate := usageLogsSyntheticBind(t, q, args)
				original := usageLogsSyntheticBind(t, "SELECT "+expression+" FROM logs"+w.sql(), w.args)
				got := strings.Split(run("USE usage_logs_name_span;"+candidate+";"+original+";"), "\n")
				if len(got) != 2 || got[0] != got[1] {
					t.Fatalf("case %d scope %d %s differs: %v", i, scope, expression, got)
				}
			}
		}
	}
	w, _ := buildUsageLogWhere(filters[0], usageLogWhereList)
	q, args := usageLogsNameSpanSQL(filters[0], w, "COUNT(*)")
	plan := run("USE usage_logs_name_span; EXPLAIN FORMAT=TREE " + usageLogsSyntheticBind(t, q, args) + ";")
	if !strings.Contains(plan, "idx_logs_username over (username = 'raw_name' AND ") {
		t.Fatalf("name span does not range-scan the name index inside the id span:\n%s", plan)
	}
}
