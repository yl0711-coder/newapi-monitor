package siteusage

import (
	"encoding/json"
	"math"
	"testing"
)

func TestScopeRequiresExplicitCanonicalOrigin(t *testing.T) {
	for _, tc := range []struct{ site, epoch string }{
		{"", "1"}, {"hk.apibridge.link", "1"}, {"MAIN", "1"},
		{MainSite, ""}, {HongKongSite, "0"}, {HongKongSite, "-1"},
		{HongKongSite, "+1"}, {HongKongSite, "01"}, {HongKongSite, "1.0"},
		{HongKongSite, " 1"}, {HongKongSite, "9223372036854775808"},
	} {
		if _, err := ParseScope(tc.site, tc.epoch); err == nil {
			t.Errorf("accepted %#v", tc)
		}
	}
	for _, site := range []string{MainSite, HongKongSite} {
		if _, err := ParseScope(site, "9223372036854775807"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAccountKeysSeparateSitesAndOriginEpochs(t *testing.T) {
	keys := map[AccountRef]bool{}
	for _, scope := range []Scope{{MainSite, 1}, {HongKongSite, 1}, {HongKongSite, 2}} {
		a := AccountRef{scope, 7}
		if a.RequireKnown() != nil || keys[a] {
			t.Fatal("identity collision")
		}
		keys[a] = true
	}
}

func TestUnknownAccountDoesNotBecomeKnown(t *testing.T) {
	a := AccountRef{Scope{HongKongSite, 1}, 0}
	if a.Validate() != nil || a.RequireKnown() == nil {
		t.Fatal("unknown account semantics changed")
	}
	a.UserID = -1
	if a.Validate() == nil || (Scope{}).Validate() == nil {
		t.Fatal("invalid identity accepted")
	}
}

func TestIdentityJSONKeepsLargeIntegersAsStrings(t *testing.T) {
	want := AccountRef{Scope{HongKongSite, math.MaxInt64}, math.MaxInt64}
	b, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"site_id":"aliyun-hk","source_epoch":"9223372036854775807","user_id":"9223372036854775807"}` {
		t.Fatal(string(b))
	}
	var got AccountRef
	if err := json.Unmarshal(b, &got); err != nil || got != want {
		t.Fatal(got, err)
	}
	if json.Unmarshal([]byte(`{"site_id":"aliyun-hk","source_epoch":1,"user_id":7}`), &got) == nil {
		t.Fatal("numeric API IDs accepted")
	}
}
