package pgstore

import (
	"context"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
)

func TestControlledViewReaderRefusesMissingDBAndInvalidScope(t *testing.T) {
	s := su.Scope{SiteID: su.HongKongSite, SourceEpoch: 1}
	if _, e := (ControlledViewReader{}).LoadViewRevision(context.Background(), s); !errors.Is(e, ErrAccessSpec) {
		t.Fatal(e)
	}
	if _, e := ReadViewRevision(context.Background(), nil, su.Scope{}); !errors.Is(e, ErrAccessSpec) {
		t.Fatal(e)
	}
	if revisionFromStatus("not_a_scope_function") != "" {
		t.Fatal("unscoped function allowed")
	}
}
func TestAuthorizedViewReadRejectsMissingDependencyBeforeCallback(t *testing.T) {
	called := false
	callback := func(context.Context, ViewRevision) (int, error) { called = true; return 42, nil }
	_, _, e := WithAuthorizedViewRead(context.Background(), nil, su.SessionBinding{}, su.Scope{}, false, nil, nil, callback)
	if !errors.Is(e, ErrVersionReference) || called {
		t.Fatal(e, called)
	}
}
