//go:build linux || darwin

package portal

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestEstimateTypedClientRejectsScopeAndFieldConfusion(t *testing.T) {
	amount := "8000"
	valid := Customers{Month: "2026-11", View: sampleToken, Items: []Customer{{Ref: strings.Repeat("a", 32), Alias: "获准匿名收益", Month: "2026-11", Basis: "fixed-close", Coverage: "仅预计，非应付", EstimateFen: &amount, EstimateStatus: "estimate_not_payable"}}, Coverage: "仅获准部分"}
	raw, _ := json.Marshal(valid)
	for _, tc := range []struct {
		name, body string
		allow      bool
	}{
		{"valid", string(raw), true},
		{"zero", strings.Replace(string(raw), `"8000"`, `"0"`, 1), true},
		{"negative", strings.Replace(string(raw), `"8000"`, `"-1"`, 1), false},
		{"fraction", strings.Replace(string(raw), `"8000"`, `"80.00"`, 1), false},
		{"overflow", strings.Replace(string(raw), `"8000"`, `"9223372036854775808"`, 1), false},
		{"numeric", strings.Replace(string(raw), `"8000"`, `8000`, 1), false},
		{"confirmed-status", strings.Replace(string(raw), "estimate_not_payable", "confirmed", 1), false},
		{"private-rate", strings.Replace(string(raw), `"alias":`, `"rate_bps":"2500","alias":`, 1), false},
		{"mixed-usage", strings.Replace(string(raw), `"alias":`, `"usage_micro":"480000000","alias":`, 1), false},
		{"duplicate", strings.Replace(string(raw), `"estimate_fen":`, `"estimate_fen":"999999","estimate_fen":`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			c := protocolClient(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.Path != Prefix+"/me/earnings" || r.URL.Query().Get("agency_id") != "" {
					t.Fatal("wrong estimate route")
				}
				return response(200, tc.body), nil
			})
			_, e := c.Customers(t.Context(), sampleToken, "estimate", CustomerQuery{Month: "2026-11", Limit: 25})
			if (e == nil) != tc.allow || calls != 1 {
				t.Fatal("shape/precision guard", e, calls)
			}
		})
	}
	c := protocolClient(func(*http.Request) (*http.Response, error) { return response(200, string(raw)), nil })
	for _, purpose := range []string{"roster", "usage"} {
		if _, e := c.Customers(t.Context(), sampleToken, purpose, CustomerQuery{Month: "2026-11", Limit: 25}); e == nil {
			t.Fatal("earnings received via another field grant", purpose)
		}
	}
}

func TestEstimateEndpointCannotSelectTenantOrBypassWhitelist(t *testing.T) {
	f := &businessFixture{}
	h := CoreHandler(f)
	for _, q := range []string{"month=2026-11&agency_id=1", "month=2026-11&trial_id=x", "month=2026-11&month=2026-12", "month=2026-11&purpose=usage"} {
		before := f.callsBusiness
		w := coreRequest(h, "GET", Prefix+"/me/earnings?"+q, "", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+sampleToken) })
		if w.Code != 400 || f.callsBusiness != before {
			t.Fatal("estimate selector forwarded", q, w.Code)
		}
	}
	w := coreRequest(h, "GET", Prefix+"/me/estimate?month=2026-11", "", nil)
	if w.Code != 400 && w.Code != 404 {
		t.Fatal("non-whitelist spelling", w.Code)
	}
}
