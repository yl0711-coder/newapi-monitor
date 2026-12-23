package siteusage

import (
	"strings"
	"testing"
)

func TestMainLoginIdentity(t *testing.T) {
	for _, body := range []string{
		`{"success":true,"data":{"id":7,"username":"any"}}`,
		`{"success":true,"data":{"user":{"id":"7","role":100}}}`,
		`{"success":true,"data":{"id":7,"user":{"id":7}}}`,
	} {
		got, e := ParseMainLoginIdentity([]byte(body), 3)
		if e != nil || got.SiteID != MainSite || got.SourceEpoch != 3 || got.UserID != 7 {
			t.Fatal(got, e)
		}
	}
	got, e := ParseMainLoginIdentity([]byte(`{"success":true,"data":{"id":9223372036854775807}}`), 1)
	if e != nil || got.UserID != 9223372036854775807 {
		t.Fatal(got, e)
	}
}
func TestMainLoginIdentityRejectsAmbiguity(t *testing.T) {
	for _, body := range []string{
		`{"success":false,"data":{"id":7}}`,
		`{"success":true,"data":{"username":"7"}}`,
		`{"success":true,"data":{"id":0}}`,
		`{"success":true,"data":{"id":-1}}`,
		`{"success":true,"data":{"id":7.0}}`,
		`{"success":true,"data":{"id":"07"}}`,
		`{"success":true,"data":{"id":7e0}}`,
		`{"success":true,"data":{"id":9223372036854775808}}`,
		`{"success":true,"data":{"id":7,"id":8}}`,
		`{"success":true,"success":false,"data":{"id":7}}`,
		`{"success":true,"data":{"id":7,"user":{"id":8}}}`,
		`{"success":true,"data":{"id":7,"user":false}}`,
		`{"success":true,"data":{"id":7,"user":null}}`,
		`{"Success":true,"data":{"id":7}}`,
		`{"success":true,"data":{"id":7}}{}`,
		`{"success":true,"data":{"id":7,"extra":{"a":1,"a":2}}}`,
		"",
		strings.Repeat(" ", 32769),
	} {
		if got, e := ParseMainLoginIdentity([]byte(body), 1); e == nil || got != (AccountRef{}) {
			t.Fatal("accepted", got, e)
		}
	}
	if _, e := ParseMainLoginIdentity([]byte(`{"success":true,"data":{"id":7}}`), 0); e == nil {
		t.Fatal("no epoch")
	}
}
