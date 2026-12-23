//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
	"time"
)

func TestPGAuthReinstallDoesNotUndoPrivilegeRevocation(t *testing.T) {
	f, _, _, s := authRolesFixture(t)
	ctx := context.Background()
	for _, change := range []struct{ revoke, restore, check, role string }{
		{"REVOKE SELECT ON site_usage.auth_session_sources FROM ", "GRANT SELECT ON site_usage.auth_session_sources TO ", "SELECT has_table_privilege($1,'site_usage.auth_session_sources','SELECT')", s.Read},
		{"REVOKE UPDATE(active) ON site_usage.auth_sessions FROM ", "GRANT UPDATE(active) ON site_usage.auth_sessions TO ", "SELECT has_column_privilege($1,'site_usage.auth_sessions','active','UPDATE')", s.Session},
	} {
		execSQL(t, f.db, change.revoke+quoteAccessIdentifier(change.role))
		if e := InstallAuthAccess(ctx, f.db, s); !errors.Is(e, ErrAccessUnsafe) {
			t.Fatal("revocation repaired", e)
		}
		var present bool
		reviewOK(t, f.db.QueryRow(change.check, change.role).Scan(&present))
		if present {
			t.Fatal("revoked privilege restored")
		}
		execSQL(t, f.db, change.restore+quoteAccessIdentifier(change.role))
		reviewOK(t, InstallAuthAccess(ctx, f.db, s))
	}
}
func TestPGAuthRuntimeRejectsRoleSwitch(t *testing.T) {
	f, b, m, s := authRolesFixture(t)
	ctx := context.Background()
	reader := f.client(t, s.Read)
	_, e := (ledgerAuthority{reader, m}).LoadAuthorization(ctx, b, hkScope)
	reviewOK(t, e)
	execSQL(t, reader, "SET ROLE "+quoteAccessIdentifier(s.Read))
	if _, e = (ledgerAuthority{reader, m}).LoadAuthorization(ctx, b, hkScope); !errors.Is(e, su.ErrAuthorityUnavailable) {
		t.Fatal(e)
	}
	execSQL(t, reader, "RESET ROLE")
	if _, e = (ledgerAuthority{reader, m}).LoadAuthorization(ctx, b, hkScope); e != nil {
		t.Fatal(e)
	}
}
func TestPGControlledViewReadComposesAuthAndRevisionReview(t *testing.T) {
	f, b, base, roles := authRolesFixture(t)
	ctx := context.Background()
	m := &qualifiedFake{fakeLiveMain: base, q: su.MainQualification{Subject: b.Subject, SourceRevision: 7, Role: 10, Enabled: true}}
	sessionDB := f.client(t, roles.Session)
	issue := AuthMutation{ID: "integrated_login", Subject: b.Subject, ApprovalRef: "login", Issue: &SessionIssue{PrincipalVersion: 1, SessionID: "integrated_session", TTL: time.Hour, Credential: su.MainCredential{Subject: b.Subject, SourceRevision: 7}}}
	receipt, e := (AuthMaintenance{sessionDB, m}).ExecuteAuth(ctx, issue)
	reviewOK(t, e)
	if receipt.Session == nil {
		t.Fatal(receipt)
	}
	auth := QualifiedAuthority{f.client(t, roles.Read), m}
	w, e := NewWriter(f.client(t, f.spec.Writer), hkScope, testWriterBudget())
	reviewOK(t, e)
	lease := acquireTestLease(t, w, "integrated")
	reviewOK(t, w.EnsureViewState(ctx, lease))
	report := f.client(t, f.spec.Report)
	loader := ControlledViewReader{DB: report}
	callback := func(ctx context.Context, v ViewRevision) (ScopeStatus, error) {
		return ReadScopeStatus(ctx, report, v.Scope)
	}
	value, held, e := WithAuthorizedViewRead(ctx, auth, *receipt.Session, hkScope, false, loader, nil, callback)
	reviewOK(t, e)
	if value.Scope != hkScope || held.Scope != hkScope {
		t.Fatal(value, held)
	}
	if _, e = report.ExecContext(ctx, "SELECT * FROM site_usage.view_state"); e == nil {
		t.Fatal("reader got raw view table")
	}
	steps, e := loadMigrations(migrationFiles)
	reviewOK(t, e)
	fn := "SELECT * FROM site_usage." + quoteAccessIdentifier(revisionFunction(hkScope)) + "($1,$2,$3,$4::jsonb)"
	_, e = report.ExecContext(ctx, fn, "main", int64(1), len(steps), readerManifest(steps))
	wantedPGState(t, e, "42501")
	_, e = report.ExecContext(ctx, fn, "aliyun-hk", int64(2), len(steps), readerManifest(steps))
	wantedPGState(t, e, "42501")
	_, e = report.ExecContext(ctx, fn, "aliyun-hk", int64(1), len(steps), "[]")
	wantedPGState(t, e, "55000")
	// A control change between buffered read and final review discards the value.
	change := ViewChange{ID: "reject_before_delivery", Action: "global", OwnerRef: "owner", ApprovalRef: "approved", ExpectedControl: 1}
	value, revision, e := WithAuthorizedViewRead(ctx, auth, *receipt.Session, hkScope, false, loader, &held, func(ctx context.Context, v ViewRevision) (ScopeStatus, error) {
		result, e := callback(ctx, v)
		if e != nil {
			return ScopeStatus{}, e
		}
		_, _, e = w.ReviseView(ctx, lease, change)
		return result, e
	})
	if !errors.Is(e, ErrViewRevoked) || value.Scope.SiteID != "" || revision.Scope.SiteID != "" {
		t.Fatal("buffer not discarded", value, revision, e)
	}
	// Fresh query sees the new revision; normal publication does not invalidate it.
	value, newHeld, e := WithAuthorizedViewRead(ctx, auth, *receipt.Session, hkScope, false, loader, nil, callback)
	reviewOK(t, e)
	if value.Scope != hkScope || newHeld.Global != held.Global+1 {
		t.Fatal(value, newHeld)
	}
	value, stable, e := WithAuthorizedViewRead(ctx, auth, *receipt.Session, hkScope, false, loader, &newHeld, func(ctx context.Context, v ViewRevision) (ScopeStatus, error) {
		result, e := callback(ctx, v)
		if e != nil {
			return ScopeStatus{}, e
		}
		e = w.withWriterTx(ctx, lease, func(ctx context.Context, tx *sql.Tx) error { return advanceVisibilityTx(ctx, tx, hkScope) })
		return result, e
	})
	reviewOK(t, e)
	if value.Scope != hkScope || stable != newHeld {
		t.Fatal("ordinary publish changed the held revision component", value, stable)
	}
	// Primary version changes during a read are also caught at the final gate.
	value, _, e = WithAuthorizedViewRead(ctx, auth, *receipt.Session, hkScope, false, loader, nil, func(ctx context.Context, v ViewRevision) (ScopeStatus, error) {
		result, e := callback(ctx, v)
		m.q.SourceRevision++
		return result, e
	})
	if !errors.Is(e, su.ErrUnauthenticated) || value.Scope.SiteID != "" {
		t.Fatal(value, e)
	}
}
