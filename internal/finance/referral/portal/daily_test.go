package portal

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func dailyCustomerFixture() Customer {
	n := "1100000"
	return Customer{Ref: strings.Repeat("a", 32), Alias: "示例客户", Month: "2026-11", Basis: "current-calculation", Coverage: "按组织已获准部分", AsOf: "1798100000", From: "2026-11-01", Until: "2026-12-01", DailyCostBasis: "after_company_adjustments", Days: []OrganizationDay{{Day: "2026-11-01", RevenueMicro: &n, RevenueStatus: "known", CostStatus: "pending"}}}
}

func TestDailyClientFieldsStatesDatesAndNoInternalIdentifiers(t *testing.T) {
	for _, kind := range []string{"valid", "cost-zero", "missing-known", "overflow", "exponent", "duplicate-day", "wrong-month", "mixed", "basis", "private-row", "duplicate-json"} {
		t.Run(kind, func(t *testing.T) {
			item := dailyCustomerFixture()
			str := func(s string) *string { return &s }
			switch kind {
			case "cost-zero":
				item.Days[0].CostMicro = str("0")
			case "missing-known":
				item.Days[0].RevenueMicro = nil
			case "overflow":
				item.Days[0].RevenueMicro = str("9223372036854775808")
			case "exponent":
				item.Days[0].RevenueMicro = str("1e6")
			case "duplicate-day":
				item.Days = append(item.Days, item.Days[0])
			case "wrong-month":
				item.Days[0].Day = "2026-12-01"
			case "mixed":
				item.UsageMicro = str("0")
			case "basis":
				item.DailyCostBasis = "infer"
			}
			b, _ := json.Marshal(Customers{Month: "2026-11", View: sampleToken, Items: []Customer{item}, Coverage: "仅获准部分"})
			raw := string(b)
			if kind == "private-row" {
				raw = strings.Replace(raw, `"day":`, `"user_id":"1","day":`, 1)
			}
			if kind == "duplicate-json" {
				raw = strings.Replace(raw, `"cost_micro":null`, `"cost_micro":null,"cost_micro":"0"`, 1)
			}
			calls := 0
			c := protocolClient(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.Path != Prefix+"/me/daily" || r.URL.Query().Get("limit") != "5" {
					t.Fatal("wrong daily route")
				}
				return response(200, raw), nil
			})
			out, err := c.Customers(t.Context(), sampleToken, "daily", CustomerQuery{Month: "2026-11", Limit: 5})
			if (err == nil) != (kind == "valid") || calls != 1 {
				t.Fatal(kind, out, err, calls)
			}
		})
	}
}

func TestDailyQueryHasSmallBoundAndNoTenantSelectors(t *testing.T) {
	q, err := businessQuery("/me/daily", "month=2026-11", false)
	if err != nil || q.Limit != 5 || !businessPath("/me/daily") || businessPurpose("/me/daily") != "daily" {
		t.Fatal(q, err)
	}
	for _, raw := range []string{"month=2026-11&limit=6", "month=2026-11&limit=05", "month=2026-11&user_id=1", "month=2026-11&agency_id=1", "month=2026-11&organization_id=1", "month=2026-11&site_id=main"} {
		if _, err := businessQuery("/me/daily", raw, false); err == nil {
			t.Fatal("selector/oversize accepted", raw)
		}
	}
	f := &businessFixture{}
	h := CoreHandler(f)
	w := coreRequest(h, "GET", Prefix+"/me/daily?month=2026-11&limit=5", "", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+sampleToken) })
	if w.Code != 200 || f.callsBusiness != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = coreRequest(h, "GET", Prefix+"/me/daily?month=2026-11", "", nil); w.Code != 401 {
		t.Fatal("unauthenticated daily", w.Code)
	}
	if w = coreRequest(h, "POST", Prefix+"/me/daily?month=2026-11", "{}", nil); w.Code != 405 {
		t.Fatal("daily mutation permitted", w.Code)
	}
}

func TestDailyMaximumPageFitsExistingTransportBound(t *testing.T) {
	item := dailyCustomerFixture()
	item.Alias = strings.Repeat("\"", 512)
	item.Coverage = strings.Repeat("覆", 128)
	max := "-9223372036854775808"
	item.Days = nil
	for i := 1; i <= 30; i++ {
		day := "2026-11-" + string(rune('0'+i/10)) + string(rune('0'+i%10))
		item.Days = append(item.Days, OrganizationDay{day, &max, &max, "provisional", "provisional"})
	}
	data := Customers{Month: "2026-11", View: sampleToken, NextCursor: sampleToken, Coverage: "已获准部分"}
	for i := 0; i < 5; i++ {
		data.Items = append(data.Items, item)
	}
	b, _ := json.Marshal(data)
	if len(b) >= 64<<10 {
		t.Fatal("daily page exceeds unchanged protocol cap", len(b))
	}
	c := protocolClient(func(*http.Request) (*http.Response, error) { return response(200, string(b)), nil })
	if _, err := c.Customers(t.Context(), sampleToken, "daily", CustomerQuery{Month: "2026-11", Limit: 5}); err != nil {
		t.Fatal(err)
	}
}
