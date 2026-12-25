package statement

import "testing"

func ptr(v string) *string { return &v }

func TestMonthlyMoneyBridge(t *testing.T) {
	v := View{RevenueMicro: "480000000", CostMicro: ptr("160000000"), ProfitMicro: ptr("320000000"), CostStatus: "allocated", CostBasis: "after_company_adjustments", Method: "profit", RateBPS: "2500"}
	if !Valid(&v, ptr("8000")) {
		t.Fatal("valid organization net profit rejected")
	}
	for _, change := range []func(*View){func(x *View) { x.ProfitMicro = ptr("319999999") }, func(x *View) { x.CostStatus = "actual" }, func(x *View) { x.Method = "paid" }, func(x *View) { x.RateBPS = "02500" }, func(x *View) { x.CostMicro = nil }, func(x *View) { x.RevenueMicro = "4.8e8" }} {
		x := v
		change(&x)
		if Valid(&x, ptr("8000")) {
			t.Fatal("inconsistent money accepted", x)
		}
	}
	if Valid(&v, ptr("8001")) || Valid(&v, nil) {
		t.Fatal("wrong or absent commission accepted")
	}
	v.CostStatus = "estimated"
	if !Valid(&v, ptr("8000")) {
		t.Fatal("explicit estimate rejected")
	}
	v.CostStatus, v.CostMicro, v.ProfitMicro = "pending", nil, nil
	if !Valid(&v, nil) || Valid(&v, ptr("0")) {
		t.Fatal("missing cost converted to zero commission")
	}
	v.Method, v.RateBPS = "revenue", "800"
	if !Valid(&v, ptr("3840")) || Valid(&v, nil) {
		t.Fatal("revenue-based commission depends on unknown cost")
	}
}

func TestMonthlyZeroLossRoundingAndOverflow(t *testing.T) {
	for _, test := range []struct{ revenue, cost, profit, rate, fen string }{{"0", "0", "0", "0", "0"}, {"200000000", "240000000", "-40000000", "2500", "0"}, {"50000", "0", "50000", "1000", "1"}, {"100000", "0", "100000", "1000", "1"}} {
		v := View{RevenueMicro: test.revenue, CostMicro: ptr(test.cost), ProfitMicro: ptr(test.profit), CostStatus: "allocated", CostBasis: "before_company_adjustments", Method: "profit", RateBPS: test.rate}
		if !Valid(&v, ptr(test.fen)) {
			t.Fatal("zero/loss/customer rounding", test)
		}
	}
	for _, pair := range [][2]string{{"9223372036854775807", "-1"}, {"-9223372036854775808", "1"}} {
		v := View{RevenueMicro: pair[0], CostMicro: ptr(pair[1]), ProfitMicro: ptr("0"), CostStatus: "allocated", CostBasis: "after_company_adjustments", Method: "profit", RateBPS: "0"}
		if Valid(&v, ptr("0")) {
			t.Fatal("overflow accepted")
		}
	}
}
