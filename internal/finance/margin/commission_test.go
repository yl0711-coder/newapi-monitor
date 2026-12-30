package margin

import (
	"math"
	"reflect"
	"testing"
)

func micro(v int64) *int64 { return &v }

func TestCommissionCustomerPositiveOnly(t *testing.T) {
	got, err := PreviewCommission(CNY, BeforeSharedCosts, 2500, []CustomerProfit{
		{CustomerID: "winner", ProfitMicroUnits: 1000 * MicroPerUnit},
		{CustomerID: "loser", ProfitMicroUnits: -400 * MicroPerUnit},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.CommissionCents != 25_000 || got.BasisProfitMicroUnits != 600*MicroPerUnit || got.RetainedProfitMicroUnits != 350*MicroPerUnit {
		t.Fatalf("losing customer offset commission: %+v", got)
	}
	if got.Customers[0].CommissionCents != 0 {
		t.Fatal("loser must not create a negative commission")
	}
}

func TestConfirmedDifferentAgencyResponsibilityPeriodsDoNotOffsetEachOther(t *testing.T) {
	// User decision 2026-11-22: same customer, A's period loses 400, B's
	// period earns 1000. This tests the arithmetic contract only; a settlement
	// service must still prove the dated source/ownership partition itself.
	a, err := PreviewCommission(CNY, BeforeSharedCosts, 2500, []CustomerProfit{{CustomerID: "same-customer", ProfitMicroUnits: -400 * MicroPerUnit}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := PreviewCommission(CNY, BeforeSharedCosts, 2500, []CustomerProfit{{CustomerID: "same-customer", ProfitMicroUnits: 1000 * MicroPerUnit}})
	if err != nil {
		t.Fatal(err)
	}
	if a.CommissionCents != 0 || b.CommissionCents != 25_000 {
		t.Fatal("other agency period capped/offset commission", a, b)
	}
	if a.RetainedProfitMicroUnits+b.RetainedProfitMicroUnits+(a.CommissionCents+b.CommissionCents)*MicroPerCent != 600*MicroPerUnit {
		t.Fatal("company profit plus commission no longer reconciles")
	}
}

func TestCommissionIndependentGoldenBothBases(t *testing.T) {
	customers := []CustomerProfit{
		{CustomerID: "A", ProfitMicroUnits: 250 * MicroPerUnit, SharedCostMicroUnits: micro(20 * MicroPerUnit)},
		{CustomerID: "B", ProfitMicroUnits: -40 * MicroPerUnit, SharedCostMicroUnits: micro(10 * MicroPerUnit)},
	}
	before, err := PreviewCommission(CNY, BeforeSharedCosts, 2500, customers)
	if err != nil {
		t.Fatal(err)
	}
	after, err := PreviewCommission(CNY, AfterSharedCosts, 2500, customers)
	if err != nil {
		t.Fatal(err)
	}
	// Customer-positive rule selected by the user. Agent-net 52.50 is NOT payable.
	if before.CommissionCents != 6250 || before.RetainedProfitMicroUnits != 147_500_000 {
		t.Fatalf("before %+v", before)
	}
	if after.CommissionCents != 5750 || after.RetainedProfitMicroUnits != 122_500_000 {
		t.Fatalf("after %+v", after)
	}
	customers[0], customers[1] = customers[1], customers[0]
	again, err := PreviewCommission(CNY, AfterSharedCosts, 2500, customers)
	if err != nil || !reflect.DeepEqual(after, again) {
		t.Fatalf("order: %+v %v", again, err)
	}
}

func TestCommissionMissingSharedCostIsNotZero(t *testing.T) {
	c := []CustomerProfit{{CustomerID: "A", ProfitMicroUnits: 100 * MicroPerUnit}}
	if _, err := PreviewCommission(CNY, BeforeSharedCosts, 2500, c); err != nil {
		t.Fatal(err)
	}
	if _, err := PreviewCommission(CNY, AfterSharedCosts, 2500, c); err == nil {
		t.Fatal("unknown overhead treated as zero")
	}
	c[0].SharedCostMicroUnits = micro(0)
	if got, err := PreviewCommission(CNY, AfterSharedCosts, 2500, c); err != nil || got.CommissionCents != 2500 {
		t.Fatalf("known zero %+v %v", got, err)
	}
}

func TestCommissionHalfUpAtMoneyPrecision(t *testing.T) {
	for _, tc := range []struct {
		name                string
		profit, rate, cents int64
	}{
		{"one point zero zero five", 1_005_000, 10_000, 101},
		{"below half", 1_004_999, 10_000, 100},
		{"half cent at quarter rate", 20_000, 2500, 1},
		{"below half at quarter rate", 19_999, 2500, 0},
		{"negative profit", -1_005_000, 10_000, 0},
		{"zero rate", 1_005_000, 0, 0},
		{"zero profit", 0, 2500, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := PreviewCommission(CNY, BeforeSharedCosts, tc.rate, []CustomerProfit{{CustomerID: "c", ProfitMicroUnits: tc.profit}})
			if err != nil || got.CommissionCents != tc.cents {
				t.Fatalf("%+v %v", got, err)
			}
			if got.RetainedProfitMicroUnits+got.CommissionCents*MicroPerCent != tc.profit {
				t.Fatal("retained + commission changed profit")
			}
		})
	}
}

func TestCommissionRoundPerCustomerNotPerAgent(t *testing.T) {
	got, err := PreviewCommission(CNY, BeforeSharedCosts, 10_000, []CustomerProfit{{CustomerID: "A", ProfitMicroUnits: 5000}, {CustomerID: "B", ProfitMicroUnits: 5000}})
	if err != nil || got.CommissionCents != 2 || got.RetainedProfitMicroUnits != -10_000 {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestCommissionLargeSignedTotalsAreOrderIndependent(t *testing.T) {
	customers := []CustomerProfit{{CustomerID: "A", ProfitMicroUnits: math.MaxInt64}, {CustomerID: "B", ProfitMicroUnits: 1}, {CustomerID: "C", ProfitMicroUnits: -1}}
	got, err := PreviewCommission(CNY, BeforeSharedCosts, 0, customers)
	if err != nil || got.BasisProfitMicroUnits != math.MaxInt64 || got.RetainedProfitMicroUnits != math.MaxInt64 {
		t.Fatalf("%+v %v", got, err)
	}
	customers[0], customers[2] = customers[2], customers[0]
	again, err := PreviewCommission(CNY, BeforeSharedCosts, 0, customers)
	if err != nil || !reflect.DeepEqual(got, again) {
		t.Fatalf("reordered: %+v %v", again, err)
	}
}

func TestCommissionInvalidAndOverflow(t *testing.T) {
	for _, tc := range []struct {
		name      string
		currency  Currency
		basis     CommissionBasis
		rate      int64
		customers []CustomerProfit
	}{
		{"currency", "", BeforeSharedCosts, 2500, nil},
		{"basis", CNY, "", 2500, nil},
		{"negative rate", CNY, BeforeSharedCosts, -1, nil},
		{"over rate", CNY, BeforeSharedCosts, 10001, nil},
		{"duplicate customer", CNY, BeforeSharedCosts, 2500, []CustomerProfit{{CustomerID: "A"}, {CustomerID: "A"}}},
		{"empty customer", CNY, BeforeSharedCosts, 2500, []CustomerProfit{{}}},
		{"ambiguous customer", CNY, BeforeSharedCosts, 2500, []CustomerProfit{{CustomerID: " A"}}},
		{"negative overhead", CNY, AfterSharedCosts, 2500, []CustomerProfit{{CustomerID: "A", SharedCostMicroUnits: micro(-1)}}},
		{"sum overflow", CNY, BeforeSharedCosts, 2500, []CustomerProfit{{CustomerID: "A", ProfitMicroUnits: math.MaxInt64}, {CustomerID: "B", ProfitMicroUnits: 1}}},
		{"negative overflow", CNY, AfterSharedCosts, 2500, []CustomerProfit{{CustomerID: "A", ProfitMicroUnits: math.MinInt64, SharedCostMicroUnits: micro(1)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := PreviewCommission(tc.currency, tc.basis, tc.rate, tc.customers); err == nil || !reflect.DeepEqual(got, CommissionPreview{}) {
				t.Fatalf("%+v %v", got, err)
			}
		})
	}
	got, err := PreviewCommission(USD, BeforeSharedCosts, 10_000, []CustomerProfit{{CustomerID: "max", ProfitMicroUnits: math.MaxInt64}})
	if err != nil || got.CommissionCents != 922337203685478 {
		t.Fatalf("large exact amount %+v %v", got, err)
	}
}
