package monitor

import (
	"strings"
	"testing"
)

func TestLogChainWhereSearchesPlatformOrUpstreamRequestID(t *testing.T) {
	s := logChainScope{FromTs: 100, ToTs: 200, RequestID: "up-req-7"}
	where, args := logChainWhereWithRequestIDColumn(s, nil, "upstream_request_id")
	if !strings.Contains(where, "(request_id = ? OR upstream_request_id = ?)") {
		t.Fatalf("upstream request-id predicate missing: %s", where)
	}
	if len(args) < 4 || args[len(args)-2] != "up-req-7" || args[len(args)-1] != "up-req-7" {
		t.Fatalf("upstream request-id bindings missing or reordered: %#v", args)
	}

	legacyWhere, legacyArgs := logChainWhere(s, nil)
	if strings.Contains(legacyWhere, "upstream_request_id") {
		t.Fatalf("legacy capability-unknown query unexpectedly references optional column: %s", legacyWhere)
	}
	if len(legacyArgs) < 3 || legacyArgs[len(legacyArgs)-1] != "up-req-7" {
		t.Fatalf("legacy request-id binding changed: %#v", legacyArgs)
	}
}
