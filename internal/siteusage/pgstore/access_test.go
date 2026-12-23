package pgstore

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

func testAccessSpec() AccessSpec {
	return AccessSpec{Scope: siteusage.Scope{SiteID: siteusage.HongKongSite, SourceEpoch: 1},
		Writer: "site_usage_test_writer", Report: "site_usage_test_report", Directory: "site_usage_test_directory",
		Ops: "site_usage_test_ops", ReaderOwner: "site_usage_test_reader_owner", ApprovalRef: "local-synthetic-only"}
}

func TestAccessRequiresDedicatedDistinctRolesAndExplicitHKScope(t *testing.T) {
	valid := testAccessSpec()
	if err := valid.validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*AccessSpec){
		func(s *AccessSpec) { s.Scope = siteusage.Scope{} },
		func(s *AccessSpec) { s.Scope.SiteID = siteusage.MainSite },
		func(s *AccessSpec) { s.ReaderOwner = s.Writer },
		func(s *AccessSpec) { s.Writer = "postgres" },
		func(s *AccessSpec) { s.Report = `site_usage_x";anything` },
		func(s *AccessSpec) { s.Ops = "site_usage_" + strings.Repeat("x", 53) },
		func(s *AccessSpec) { s.ApprovalRef = "" },
		func(s *AccessSpec) { s.ApprovalRef = " \t\n" },
		func(s *AccessSpec) { s.ApprovalRef = "\x00" },
		func(s *AccessSpec) { s.ApprovalRef = "\xff" },
	} {
		spec := valid
		change(&spec)
		if !errors.Is(spec.validate(), ErrAccessSpec) {
			t.Fatal("unsafe spec accepted")
		}
	}
}

func TestAccessBadArgumentsNeverOpenDatabase(t *testing.T) {
	if err := InstallAccess(context.Background(), nil, testAccessSpec()); !errors.Is(err, ErrAccessSpec) {
		t.Fatal(err)
	}
	if _, err := ReadScopeStatus(context.Background(), nil, siteusage.Scope{}); !errors.Is(err, ErrAccessSpec) {
		t.Fatal(err)
	}
}

func TestAccessFootprintsDoNotMergeCapabilities(t *testing.T) {
	function := "hk_scope_status_e1"
	for _, tc := range []struct {
		role, kind, schema, object, column, privilege string
		allowed                                       bool
	}{
		{"writer", "table", "site_usage", "accounts", "", "INSERT", true},
		{"writer", "table", "site_usage", "accounts", "", "UPDATE", false},
		{"writer", "column", "site_usage", "sites", "site_id", "UPDATE", true},
		{"writer", "column", "site_usage", "sites", "enabled", "UPDATE", false},
		{"writer", "table", "site_usage", "origins", "", "DELETE", false},
		{"writer", "table", "site_usage", "schema_migrations", "", "UPDATE", false},
		{"report", "table", "site_usage", "profile_versions", "", "SELECT", false},
		{"directory", "table", "site_usage", "profile_versions", "", "SELECT", false},
		{"ops", "table", "site_usage", "directory_chunks", "", "SELECT", false},
		{"reader_owner", "table", "site_usage", "origins", "", "SELECT", true},
		{"reader_owner", "table", "site_usage", "profile_versions", "", "SELECT", false},
		{"report", "function", "site_usage", function, "25 20", "EXECUTE", true},
		{"report", "function", "site_usage", function, "25", "EXECUTE", false},
		{"report", "schema", "public", "public", "", "CREATE", false},
	} {
		got := allowedRolePrivilege(accessRole{kind: tc.role}, tc.kind, tc.schema, tc.object, tc.column, tc.privilege, function)
		if got != tc.allowed {
			t.Fatal(tc, got)
		}
	}
}

func TestAccessDigestAndIdentifiersAreStableAndScoped(t *testing.T) {
	spec := testAccessSpec()
	other := spec
	other.ApprovalRef = "second-review"
	if accessDigest(spec) != accessDigest(other) {
		t.Fatal("same plan cannot be safely rechecked")
	}
	other.Scope.SourceEpoch = 2
	if accessDigest(spec) == accessDigest(other) {
		t.Fatal("epochs share a grant plan")
	}
	if quoteAccessIdentifier(`x"y`) != `"x""y"` || quoteAccessLiteral("x'y") != "'x''y'" {
		t.Fatal("SQL quoting failed")
	}
	if statusFunction(siteusage.Scope{SiteID: siteusage.HongKongSite, SourceEpoch: 9223372036854775807}) != "hk_scope_status_e9223372036854775807" {
		t.Fatal("large origin changed")
	}
}
