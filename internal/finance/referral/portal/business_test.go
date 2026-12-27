package portal

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

type businessFixture struct {
	fakeAuth
	callsBusiness int
}

func (*businessFixture) Totals(context.Context, string) (Totals, error) {
	return Totals{Months: []MonthTotal{}}, nil
}
func (f *businessFixture) Months(_ context.Context, s string) (Months, error) {
	if f.err != nil {
		return Months{}, f.err
	}
	if s != sampleToken {
		return Months{}, ErrUnauthenticated
	}
	f.callsBusiness++
	return Months{Months: []string{"2026-11"}}, nil
}
func (f *businessFixture) Customers(_ context.Context, s, purpose string, q CustomerQuery) (Customers, error) {
	if s != sampleToken {
		return Customers{}, ErrUnauthenticated
	}
	f.callsBusiness++
	item := Customer{Ref: strings.Repeat("a", 32), Alias: "获准客户", Month: q.Month, Basis: "fixed-close", Coverage: "合成月度", From: "2026-11-01", Until: "2026-12-01"}
	if purpose == "usage" {
		n := "480000000"
		item.UsageMicro = &n
	}
	if purpose == "estimate" {
		n := "8000"
		item.EstimateFen = &n
		item.EstimateStatus = "estimate_not_payable"
	}
	return Customers{Month: q.Month, View: sampleToken, Items: []Customer{item}, Coverage: "仅获准部分"}, nil
}
func TestBusinessCoreTypedQueriesAndMethods(t *testing.T) {
	f := &businessFixture{}
	h := CoreHandler(f)
	for _, path := range []string{"/me/months", "/me/roster?month=2026-11", "/me/usage?month=2026-11&limit=1", "/me/earnings?month=2026-11&limit=1"} {
		w := coreRequest(h, "GET", Prefix+path, "", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+sampleToken) })
		if w.Code != 200 {
			t.Fatal(path, w.Code, w.Body.String())
		}
		if strings.Contains(w.Body.String(), "agency_id") || strings.Contains(w.Body.String(), "cost") {
			t.Fatal("private field leaked")
		}
	}
	for _, path := range []string{"/me/months?month=2026-11", "/me/usage", "/me/usage?month=2026-11&agency_id=1", "/me/usage?month=2026-11&month=2026-12", "/me/usage?month=2026-11&limit=0", "/me/usage?month=2026-11&limit=101", "/me/usage?month=2026-11&limit=01", "/me/usage?month=2026-11&cursor=" + sampleToken, "/me/usage?month=2026-11&view=bad", "/me/usage?month=2026-11&day=1"} {
		before := f.callsBusiness
		w := coreRequest(h, "GET", Prefix+path, "", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+sampleToken) })
		if w.Code != 400 || f.callsBusiness != before {
			t.Fatal("invalid query forwarded", path, w.Code)
		}
	}
	w := coreRequest(h, "POST", Prefix+"/me/usage?month=2026-11", "{}", nil)
	if w.Code != 405 {
		t.Fatal(w.Code)
	}
	w = coreRequest(h, "GET", Prefix+"/me/usage?month=2026-11", "", nil)
	if w.Code != 401 {
		t.Fatal(w.Code)
	}
}
func TestBusinessClientStrictShapeAndNoRetry(t *testing.T) {
	amount := "480000000"
	valid := Customers{Month: "2026-11", View: sampleToken, Items: []Customer{{Ref: strings.Repeat("a", 32), Alias: "获准客户", Month: "2026-11", Basis: "fixed-close", Coverage: "合成", UsageMicro: &amount}}, Coverage: "仅获准部分"}
	b, e := json.Marshal(valid)
	if e != nil {
		t.Fatal(e)
	}
	q := CustomerQuery{Month: "2026-11", Limit: 25}
	cases := []struct {
		name, body string
		ok         bool
	}{
		{"valid", string(b), true},
		{"duplicate-root", strings.Replace(string(b), "{", "{\"month\":\"2026-11\",", 1), false},
		{"duplicate-child", strings.Replace(string(b), "\"alias\":", "\"alias\":\"旧\",\"alias\":", 1), false},
		{"private-child", strings.Replace(string(b), "\"alias\":", "\"cost_micro\":\"10\",\"alias\":", 1), false},
		{"unexpected-root", strings.Replace(string(b), "{", "{\"agency_id\":\"1\",", 1), false},
		{"wrong-month", strings.ReplaceAll(string(b), "2026-11", "2026-12"), false},
		{"null-items", strings.Replace(string(b), stringMustJSON(valid.Items), "null", 1), false},
		{"fraction-amount", strings.Replace(string(b), "480000000", "4.8", 1), false},
		{"exponent-amount", strings.Replace(string(b), "480000000", "4e8", 1), false},
		{"overflow", strings.Replace(string(b), "480000000", "9223372036854775808", 1), false},
		{"trailing", string(b) + "{}", false},
	}
	for _, v := range cases {
		t.Run(v.name, func(t *testing.T) {
			calls := 0
			c := protocolClient(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != "GET" || r.URL.Host != "referral.core" || r.URL.Query().Get("agency_id") != "" || bearer(r) != sampleToken {
					t.Fatal("generic route or identity")
				}
				return response(200, v.body), nil
			})
			out, e := c.Customers(t.Context(), sampleToken, "usage", q)
			if (e == nil) != v.ok || calls != 1 {
				t.Fatal(out, e, calls)
			}
		})
	}
}
func stringMustJSON(v any) string {
	b, e := json.Marshal(v)
	if e != nil {
		panic(e)
	}
	return string(b)
}
func TestBusinessWebDoesNotForwardTenantSelectors(t *testing.T) {
	f := &businessFixture{}
	web, e := NewWeb(f, WebConfig{Origin: "https://finance.example"})
	if e != nil {
		t.Fatal(e)
	}
	for _, raw := range []string{"month=2026-11&principal_id=other", "month=2026-11&site_id=main", "month=2026-11&limit=101"} {
		w := webRequest(web, "GET", Prefix+"/me/earnings?"+raw, "", func(r *http.Request) { r.AddCookie(&http.Cookie{Name: SessionCookie, Value: sampleToken}) })
		if w.Code != 400 || f.callsBusiness != 0 {
			t.Fatal(fmt.Sprint(w.Code), raw)
		}
	}
}

func TestBusinessWebRevocationClearsSessionButOutageDoesNot(t *testing.T) {
	for _, scenario := range []struct {
		name    string
		err     error
		code    int
		cleared bool
	}{{"revoked", ErrForbidden, 403, true}, {"source-outage", ErrUnavailable, 503, false}} {
		t.Run(scenario.name, func(t *testing.T) {
			f := &businessFixture{fakeAuth: fakeAuth{err: scenario.err}}
			web, e := NewWeb(f, WebConfig{Origin: "https://finance.example"})
			if e != nil {
				t.Fatal(e)
			}
			w := webRequest(web, "GET", Prefix+"/me/months", "", func(r *http.Request) { r.AddCookie(&http.Cookie{Name: SessionCookie, Value: sampleToken}) })
			if w.Code != scenario.code {
				t.Fatal(w.Code)
			}
			cleared, fresh := false, false
			for _, c := range w.Result().Cookies() {
				if c.Name == SessionCookie && c.MaxAge < 0 {
					cleared = true
				}
				if c.Name == CSRFCookie && c.MaxAge >= 0 && c.Value != sampleCSRF && token(c.Value) {
					fresh = true
				}
			}
			if cleared != scenario.cleared || fresh != scenario.cleared {
				t.Fatal("incorrect reauthentication cookies", cleared, fresh)
			}
		})
	}
}
