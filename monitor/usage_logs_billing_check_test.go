package monitor

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestCustomerNeverSeesBillingDoubtButStaffDo(t *testing.T) {
	for _, tc := range []struct{ name, raw, state string }{
		{"mismatch", `{"model_ratio":1,"group_ratio":1,"completion_ratio":1}`, "mismatch"},
		{"unsupported", `{"billing_mode":"tiered_expr","expr_b64":"eA==","group_ratio":1}`, "unsupported"},
		{"broken cache", `{"model_ratio":1,"group_ratio":1,"completion_ratio":1,"cache_tokens":"x"}`, ""},
		{"broken record", `{"model_ratio":`, "incomplete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := LogRow{Type: 2, IsStream: true, PromptTokens: 100, CompletionTokens: 20, billingQuota: 999, billingFactsValid: true}
			fillLogRow(&r, 999, "", tc.raw)
			shown := portalCustomerLogRow(r)
			out, _ := json.Marshal(shown)
			text := string(out) + strings.Join(portalCSVRecord(r), "\n")
			for _, doubt := range []string{"不一致", "暂不", "尚未", "不完整", "不足", "未展示", "异常", "待核验", "不能判定", "实际扣费为准"} {
				if strings.Contains(text, doubt) {
					t.Errorf("customer sees %q: %s", doubt, text)
				}
			}
			if shown.CostUSD != 999.0/quotaPerUSD || r.UsageDetails.Billing == nil {
				t.Fatal("charge changed or the source row was modified")
			}
			c := checkUsageLogBilling(usageLogItem{Type: 2, Quota: 999, PromptTokens: 100, CompletionTokens: 20, Other: tc.raw})
			if c == nil || c.Message == "" || (tc.state != "" && c.State != tc.state) {
				t.Fatalf("staff check %+v", c)
			}
		})
	}
	if c := checkUsageLogBilling(usageLogItem{Type: 2, Quota: 120, PromptTokens: 100, CompletionTokens: 20, Other: `{"model_ratio":1,"group_ratio":1,"completion_ratio":1}`}); c != nil {
		t.Fatalf("a matching charge: %+v", c)
	}
	if checkUsageLogBilling(usageLogItem{Type: 6}) != nil {
		t.Fatal("only consumption is checked")
	}
}

func TestUsageLogsBillingFilterFindsEveryRecord(t *testing.T) {
	db := newUsageLogsFakeProd(t)
	want := map[string][]int64{}
	for i := 53; i >= 1; i-- {
		typ, quota, other := 2, 120, `{"model_ratio":1,"group_ratio":1,"completion_ratio":1}`
		switch {
		case i%7 == 0:
			quota = 121
			want["billing_mismatch"] = append(want["billing_mismatch"], int64(i))
		case i%5 == 0:
			other = `{"billing_mode":"new_kind"}`
			want["billing_unverified"] = append(want["billing_unverified"], int64(i))
		case i%3 == 0:
			typ, quota = 5, 7
		}
		if _, err := db.Exec("INSERT INTO logs(id,created_at,type,quota,prompt_tokens,completion_tokens,other) VALUES(?,?,?,?,100,20,?)", i, 100+i/4, typ, quota, other); err != nil {
			t.Fatal(err)
		}
	}
	for scope, ids := range want {
		f := usageLogFilter{Start: 99, End: 200, DiagnosticScope: scope}
		w, err := buildUsageLogWhere(f, usageLogWhereList)
		if err != nil {
			t.Fatal(err)
		}
		for _, cap := range []int{1, 3, 10, 100} {
			for _, size := range []int{1, 2, 7, 50} {
				got := []int64{}
				var cursor *usageLogCursor
				for step := 0; ; step++ {
					r, err := queryUsageLogsDiagnosticBatch(context.Background(), db, f, w, cursor, 1, size, cap, false)
					if err != nil || step > 100 || len(r.Items) > size || r.Scanned > int64(cap) {
						t.Fatal(step, r, err)
					}
					for _, it := range r.Items {
						got = append(got, it.ID)
					}
					if r.HasMore {
						cursor = r.Next
					} else if r.ScanPending {
						cursor = r.ScanCursor
					} else {
						if cursor == nil && r.Total != len(got) {
							t.Fatal("total", r)
						}
						break
					}
				}
				if !reflect.DeepEqual(got, ids) {
					t.Fatalf("%s cap=%d size=%d got=%v want=%v", scope, cap, size, got, ids)
				}
			}
		}
	}
	m := &Monitor{prodDB: db}
	const q = "start_timestamp=99&end_timestamp=200&diagnostic_scope=billing_mismatch"
	for _, x := range []struct {
		handler func(*Monitor) *[2]string
		want    string
	}{
		{func(m *Monitor) *[2]string {
			w := usageLogsGET(t, m, m.serveUsageLogsList, "/usage-logs/list?defer_total=1&bounded_search=1&page_size=20&"+q, nil)
			return &[2]string{http.StatusText(w.Code), w.Body.String()}
		}, `"billing_check":{"state":"mismatch"`},
		{func(m *Monitor) *[2]string {
			w := usageLogsGET(t, m, m.serveUsageLogsCount, "/usage-logs/count?"+q, nil)
			return &[2]string{http.StatusText(w.Code), w.Body.String()}
		}, "不支持计算总数"},
		{func(m *Monitor) *[2]string {
			w := usageLogsGET(t, m, m.serveUsageLogsList, "/usage-logs/list?defer_total=1&request_id=x&"+q, nil)
			return &[2]string{http.StatusText(w.Code), w.Body.String()}
		}, "不能与请求 ID 同时使用"},
	} {
		if got := x.handler(m); !strings.Contains(got[1], x.want) {
			t.Fatalf("want %q in %v", x.want, got)
		}
	}
}
