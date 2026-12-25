package portal

import (
	"net/http"
	"strings"
	"testing"
)

func TestMonthlyPublicProjectionStrictMoneyAndFields(t *testing.T) {
	base := `{"month":"2026-11","view":"` + sampleToken + `","items":[{"ref":"` + strings.Repeat("a", 32) + `","alias":"获准组织","month":"2026-11","basis":"fixed-close","coverage":"合成核对","from":"2026-11-01","until":"2026-12-01","estimate_fen":"8000","estimate_status":"estimate_not_payable","monthly":{"revenue_micro":"480000000","cost_micro":"160000000","profit_micro":"320000000"}}],"coverage":"获准部分"}`
	for _, tc := range []struct {
		name, body string
		valid      bool
	}{
		{"valid", base, true},
		{"wrong-margin", strings.Replace(base, `"320000000"`, `"320000001"`, 1), false},
		{"negative-share", strings.Replace(base, `"8000"`, `"-1"`, 1), false},
		{"exponent", strings.Replace(base, `"480000000"`, `"4.8e8"`, 1), false},
		{"cost-without-profit", strings.Replace(base, `"profit_micro":"320000000"`, `"profit_micro":null`, 1), false},
		{"supplier", strings.Replace(base, `"revenue_micro"`, `"supplier":"private","revenue_micro"`, 1), false},
		{"rate", strings.Replace(base, `"revenue_micro"`, `"rate_bps":"2500","revenue_micro"`, 1), false},
		{"method", strings.Replace(base, `"revenue_micro"`, `"method":"profit","revenue_micro"`, 1), false},
		{"cost-source", strings.Replace(base, `"revenue_micro"`, `"cost_status":"estimated","revenue_micro"`, 1), false},
		{"cost-basis", strings.Replace(base, `"revenue_micro"`, `"cost_basis":"after_company_adjustments","revenue_micro"`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := protocolClient(func(*http.Request) (*http.Response, error) { return response(200, tc.body), nil })
			out, err := client.Customers(t.Context(), sampleToken, "estimate", CustomerQuery{Month: "2026-11", Limit: 25})
			if (err == nil) != tc.valid {
				t.Fatal(out, err)
			}
		})
	}
	pending := strings.Replace(base, `"estimate_fen":"8000",`, "", 1)
	pending = strings.Replace(pending, `"cost_micro":"160000000"`, `"cost_micro":null`, 1)
	pending = strings.Replace(pending, `"profit_micro":"320000000"`, `"profit_micro":null`, 1)
	for _, purpose := range []string{"estimate", "usage", "roster", "daily"} {
		client := protocolClient(func(*http.Request) (*http.Response, error) { return response(200, pending), nil })
		limit := 25
		if purpose == "daily" {
			limit = 5
		}
		_, err := client.Customers(t.Context(), sampleToken, purpose, CustomerQuery{Month: "2026-11", Limit: limit})
		if (err == nil) != (purpose == "estimate") {
			t.Fatal("pending/wrong-purpose", purpose, err)
		}
	}
}
