package margin

import (
	"math"
	"testing"
)

func TestConvertMoneyExactSignedFXAndOverflow(t *testing.T) {
	for _, c := range []struct{ amount, num, den, want int64 }{
		{1_000_000, 73, 10, 7_300_000},
		{1, 1, 2, 1}, {-1, 1, 2, -1}, {1, 1, 3, 0}, {-1, 1, 3, 0},
		{1_005_000, 1, 1, 1_005_000}, // cents are not rounded before FX/aggregation
		{math.MinInt64, 1, 1, math.MinInt64}, {math.MaxInt64, 1, 1, math.MaxInt64},
		{math.MaxInt64, math.MaxInt64, math.MaxInt64, math.MaxInt64},
	} {
		got, err := ConvertMoney(MicroMoney{USD, c.amount}, CNY, c.num, c.den)
		if err != nil || got.Currency != CNY || got.Units != c.want {
			t.Fatal("exact FX changed amount", c, got, err)
		}
	}
	for _, c := range []struct {
		from, to         Currency
		amount, num, den int64
	}{
		{"", CNY, 1, 1, 1}, {USD, "", 1, 1, 1}, {CNY, CNY, 100, 1, 2},
		{USD, CNY, 0, 0, 1}, {USD, CNY, 0, 1, 0}, {USD, CNY, 1, -1, 2},
		{USD, CNY, math.MaxInt64, 2, 1}, {USD, CNY, math.MinInt64, 2, 1},
	} {
		if got, err := ConvertMoney(MicroMoney{c.from, c.amount}, c.to, c.num, c.den); err == nil || got != (MicroMoney{}) {
			t.Fatal("invalid FX accepted", c, got, err)
		}
	}
}
