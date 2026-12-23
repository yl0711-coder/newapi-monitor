package pgstore

import (
	"context"
	"errors"
	"testing"
)

func TestAuthAccessPlanRequiresDistinctDedicatedRoles(t *testing.T) {
	good := AuthAccessSpec{"site_usage_a", "site_usage_b", "site_usage_c", "approval"}
	if good.validate() != nil {
		t.Fatal("valid plan")
	}
	for _, mutate := range []func(*AuthAccessSpec){func(s *AuthAccessSpec) { s.Read = s.Admin }, func(s *AuthAccessSpec) { s.Session = "postgres" }, func(s *AuthAccessSpec) { s.ApprovalRef = "a\nb" }} {
		s := good
		mutate(&s)
		if !errors.Is(s.validate(), ErrAccessSpec) {
			t.Fatal("bad plan")
		}
	}
	if !errors.Is(InstallAuthAccess(context.Background(), nil, good), ErrAccessSpec) {
		t.Fatal("nil DB")
	}
}
