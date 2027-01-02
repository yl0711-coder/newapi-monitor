package monitor

import (
	"strings"
	"testing"
	"time"
)

func pendingBill(t *testing.T, override simplePlan, plans map[int64]simplePlan) *simpleSubscriptionBill {
	t.Helper()
	start, end := time.Unix(simpleCST(2026, 12, 1, 0), 0), time.Unix(simpleCST(2027, 1, 1, 0), 0)
	in := simpleOrgInput{Plans: plans, SubOverrides: map[int64]simplePlan{21: override}}
	in.Snapshot.Subscriptions = []simpleSubscription{
		{ID: 21, UserID: 202, PlanID: 3, Start: simpleCST(2026, 12, 30, 15), End: simpleCST(2027, 1, 30, 15), Status: "active"},
	}
	b, err := simpleBuildSubscriptionBill(in, []int64{202}, func(int64) simpleUserMonth { return simpleUserMonth{} }, start, end)
	if err != nil || b == nil || len(b.Orders) != 1 {
		t.Fatalf("bill: %+v %v", b, err)
	}
	return b
}

// A service in use without an agreed price is listed as 待确认: no amount, no
// 试用, and no total that reads as free.
func TestSimpleSubscriptionPendingPrice(t *testing.T) {
	_, overrides, err := SimpleSubscriptionConfig("", `{"21":{"name":"模型调用服务月卡","pending":true}}`)
	if err != nil {
		t.Fatal(err)
	}
	b := pendingBill(t, overrides[21], nil)
	if o := b.Orders[0]; !o.Pending || o.Trial || o.PriceCents != 0 || !o.Active {
		t.Fatalf("pending order: %+v", o)
	}
	p := monthlyStatement{Account: "示例客户", Members: []monthlyMemberStatement{{UserID: 202, Username: "demo"}}}
	sheet := simpleSubscriptionSheet(p, b)
	for _, want := range []string{"模型调用服务月卡", "合计金额大写：" + simplePendingAmount, simplePendingNote} {
		if !strings.Contains(sheet, want) {
			t.Fatalf("sheet misses %q", want)
		}
	}
	for _, bad := range []string{"试用", "0.00", "零元", "赠送", "ROUND(SUM(D"} {
		if strings.Contains(sheet, bad) {
			t.Fatalf("sheet shows %q", bad)
		}
	}

	// The quantity total is a count, not a ¥ amount.
	if !strings.Contains(sheet, `<c r="C6" s="3"><f>SUM(C5:C5)</f><v>1</v></c>`) {
		t.Fatalf("quantity total: %s", sheet)
	}

	// With a priced service next to it the total covers the priced one only.
	priced := b.Orders[0]
	priced.ID, priced.Pending, priced.PriceCents = 22, false, 1000000
	mixed := &simpleSubscriptionBill{Version: 1, Orders: []simpleSubscriptionOrder{priced, b.Orders[0]}}
	sheet = simpleSubscriptionSheet(p, mixed)
	for _, want := range []string{"人民币壹万元整", simplePendingAmount, simplePendingNote, "ROUND(SUM(D"} {
		if !strings.Contains(sheet, want) {
			t.Fatalf("mixed sheet misses %q", want)
		}
	}
	// A long period keeps the mark of its monthly bills.
	if m := mergePeriodSubscriptions([]*simpleSubscriptionBill{mixed}, time.Unix(simpleCST(2027, 2, 1, 0), 0)); !m.Orders[1].Pending || m.Orders[0].Pending {
		t.Fatalf("merged orders: %+v", m.Orders)
	}
}

// pending on one record wins over the plan's price; an agreed price ends it.
func TestSimpleSubscriptionPendingOverride(t *testing.T) {
	plans := map[int64]simplePlan{3: {Name: "月卡", PriceCents: 500000, Trial: true}}
	if o := pendingBill(t, simplePlan{Pending: true}, plans).Orders[0]; !o.Pending || o.Trial || o.PriceCents != 0 {
		t.Fatalf("pending over plan: %+v", o)
	}
	plans = map[int64]simplePlan{3: {Name: "月卡", Pending: true}}
	if o := pendingBill(t, simplePlan{PriceCents: 300000}, plans).Orders[0]; o.Pending || o.PriceCents != 300000 {
		t.Fatalf("agreed price: %+v", o)
	}
	for _, raw := range []string{`{"21":{"name":"a","pending":true,"trial":true}}`, `{"21":{"name":"a","pending":true,"price":"1.00"}}`, `{"21":{"name":"a","pending":true,"price":"0"}}`} {
		if _, _, err := SimpleSubscriptionConfig("", raw); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
}
