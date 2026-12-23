package siteusage

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDirectoryVersionsRequireExplicitPositiveComponents(t *testing.T) {
	for _, v := range []DirectoryVersion{{}, {Term: 1}, {Seq: 1}, {Term: -1, Seq: 1}} {
		if v.Validate() == nil {
			t.Fatal("invalid version accepted", v)
		}
	}
	if err := (DirectoryVersion{Term: 1, Seq: 1}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestDirectoryVersionOrderAndJSONAreLossless(t *testing.T) {
	versions := []DirectoryVersion{{1, 2}, {1, 10}, {1, 9223372036854775807}, {2, 1}, {9223372036854775807, 9223372036854775807}}
	for i, v := range versions {
		for j, other := range versions {
			got := v.Compare(other)
			if i < j && got != -1 || i == j && got != 0 || i > j && got != 1 {
				t.Fatal("invalid lexicographic order", v, other, got)
			}
		}
	}
	b, err := json.Marshal(versions[len(versions)-1])
	if err != nil || string(b) != `{"term":"9223372036854775807","seq":"9223372036854775807"}` {
		t.Fatal(string(b), err)
	}
}

func TestDirectoryReferencesIncludeScopeVersionAndBinding(t *testing.T) {
	ref := DirectoryRef{Scope: Scope{HongKongSite, 1}, DirectoryVersion: DirectoryVersion{1, 1}, BindingID: "directory"}
	if err := ref.Validate(); err != nil {
		t.Fatal(err)
	}
	other := ref
	other.SiteID = MainSite
	if ref == other {
		t.Fatal("sites merged")
	}
	other = ref
	other.SourceEpoch = 2
	if ref == other {
		t.Fatal("source epochs merged")
	}
	for _, binding := range []string{"", "\x00", "\xff", strings.Repeat("x", 129)} {
		other = ref
		other.BindingID = binding
		if other.Validate() == nil {
			t.Fatal("invalid binding accepted")
		}
	}
	other = ref
	other.SourceEpoch = 0
	if other.Validate() == nil {
		t.Fatal("epoch defaulted")
	}
}
