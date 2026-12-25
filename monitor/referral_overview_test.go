package monitor

import (
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func TestReferralAgencyOverviewReadOnlyAndStrictQuery(t *testing.T) {
	f := referralHTTP(t, ident.Read)
	one := f.login(t, "one", nil)
	base := "/api/referral/v1/agencies/" + strings.Repeat("b", 32)
	for _, tc := range []struct {
		path   string
		status int
	}{
		{base + "/overview?month=2026-11", 200},
		{base + "/overview", 400},
		{base + "/overview?month=2026-13", 400},
		{base + "/overview?month=2026-1", 400},
		{base + "/overview?month=2026-11&month=2026-12", 400},
		{base + "/overview?month=2026-11&principal_id=" + strings.Repeat("c", 32), 400},
		{base + "/portal-preview?month=2026-11", 400},
		{base + "/portal-preview?month=2026-11&principal_id=" + strings.Repeat("f", 32), 404},
		{base + "/portal-preview?month=2026-11&principal_id=x", 400},
		{base + "/portal-preview?month=2026-11&principal_id=" + strings.Repeat("f", 32) + "&purpose=usage", 400},
		{"/api/referral/v1/agencies/" + strings.Repeat("c", 32) + "/overview?month=2026-11", 404},
	} {
		w := f.request("GET", tc.path, "", one, nil)
		if w.Code != tc.status {
			t.Fatalf("%s: %d want %d: %s", tc.path, w.Code, tc.status, w.Body.String())
		}
		if !strings.Contains(w.Header().Get("Cache-Control"), "no-store") {
			t.Fatal("financial response cacheable")
		}
	}
	for _, path := range []string{"/referral", "/referral/overview.js"} {
		w := f.request("GET", path, "", one, nil)
		want := 200
		if path == "/referral" {
			want = 302
		}
		if w.Code != want || path == "/referral" && w.Header().Get("Location") != "/#tab=referral" {
			t.Fatal(path, w.Code)
		}
	}
	f.authority.fail.Store(true)
	if w := f.request("GET", base+"/overview?month=2026-11", "", one, nil); w.Code != 503 {
		t.Fatal("authority failure exposed overview", w.Code)
	}
}
