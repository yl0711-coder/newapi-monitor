//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
	"time"
)

func TestPGReviewFrozenSourceAndTimeoutDelivery(t *testing.T) {
	for _, mode := range []string{"freeze", "timeout", "reverse"} {
		t.Run(mode, func(t *testing.T) {
			f, b, base, r := authRolesFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			q := &qualifiedFake{fakeLiveMain: base, q: su.MainQualification{Subject: b.Subject, SourceRevision: 7, Role: 10, Enabled: true}}
			bound, e := (AuthMaintenance{f.client(t, r.Session), q}).CreateQualifiedSession(ctx, su.MainCredential{Subject: b.Subject, SourceRevision: 7}, 1, "boundary_session", time.Hour)
			reviewOK(t, e)
			w, e := NewWriter(f.client(t, f.spec.Writer), hkScope, testWriterBudget())
			reviewOK(t, e)
			l := acquireTestLease(t, w, "boundary")
			reviewOK(t, w.EnsureViewState(ctx, l))
			loader := ControlledViewReader{f.client(t, f.spec.Report)}
			held, e := loader.LoadViewRevision(ctx, hkScope)
			reviewOK(t, e)
			if mode == "reverse" {
				_, _, e = w.ReviseView(ctx, l, ViewChange{ID: "before_read", Action: "global", ExpectedControl: 1, OwnerRef: "review", ApprovalRef: "review"})
				reviewOK(t, e)
			}
			called := false
			got, rev, e := WithAuthorizedViewRead(ctx, QualifiedAuthority{f.client(t, r.Read), q}, bound, hkScope, false, loader, &held, func(context.Context, ViewRevision) (int, error) {
				called = true
				if mode == "freeze" {
					execSQL(t, f.db, "UPDATE site_usage.origins SET state='frozen' WHERE site_id='aliyun-hk' AND source_epoch=1")
				} else {
					cancel()
				}
				return 42, nil
			})
			if e == nil || got != 0 || rev != (ViewRevision{}) {
				t.Fatal("unsafe delivery", got, rev, e)
			}
			if mode == "reverse" && called {
				t.Fatal("read revoked baseline")
			}
			if mode == "freeze" && !errors.Is(e, ErrVersionReference) {
				t.Fatal(e)
			}
		})
	}
}
