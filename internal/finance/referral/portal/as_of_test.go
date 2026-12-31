//go:build linux || darwin

package portal

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestCurrentCalculationClientRequiresActualTimestamp(t *testing.T) {
	for _, tc := range []struct {
		name, basis, stamp string
		allowed            bool
	}{
		{"fixed-no-invented-time", "fixed-close", "", true},
		{"fixed-time-rejected", "fixed-close", "1798100000", false},
		{"current-observed-time", "current-calculation", "1798100000", true},
		{"current-missing", "current-calculation", "", false},
		{"zero", "current-calculation", "0", false},
		{"negative", "current-calculation", "-1", false},
		{"non-canonical", "current-calculation", "01798100000", false},
		{"exponent", "current-calculation", "1.7981e9", false},
		{"before-source-month", "current-calculation", "1796054399", false},
		{"outside-supported-calendar", "current-calculation", "253402300800", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			amount := "650000000"
			v := Customers{Month: "2026-12", View: sampleToken, Coverage: "synthetic month", Items: []Customer{{Ref: strings.Repeat("a", 32), Alias: "合成甲", Month: "2026-12", Basis: tc.basis, AsOf: tc.stamp, Coverage: "synthetic", UsageMicro: &amount}}}
			b, e := json.Marshal(v)
			if e != nil {
				t.Fatal(e)
			}
			c := protocolClient(func(*http.Request) (*http.Response, error) { return response(200, string(b)), nil })
			_, e = c.Customers(t.Context(), sampleToken, "usage", CustomerQuery{Month: "2026-12", Limit: 25})
			if (e == nil) != tc.allowed {
				t.Fatal("timestamp acceptance", e)
			}
		})
	}
}
