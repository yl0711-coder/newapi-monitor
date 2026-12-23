//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPGAuthCommandsDeniedToRuntimeRoles(t *testing.T) {
	f, b, m := authFixture(t)
	for _, role := range []string{f.spec.Writer, f.spec.Report, f.spec.Directory, f.spec.Ops} {
		a := AuthMaintenance{DB: f.client(t, role), Main: m}
		_, e := a.CreateSession(context.Background(), b.Subject, 1, "unauthorized_session", time.Hour)
		if role == f.spec.Writer {
			if !errors.Is(e, ErrAccessUnsafe) {
				t.Fatal(role, e)
			}
		} else {
			wantedPGState(t, e, "42501")
		}
	}
	var n int
	if e := f.db.QueryRow("SELECT count(*) FROM site_usage.auth_sessions WHERE session_id='unauthorized_session'").Scan(&n); e != nil || n != 0 {
		t.Fatal(n, e)
	}
}
func TestPGPrincipalRevokeRollsBackIfSessionUpdateFails(t *testing.T) {
	f, b, m := authFixture(t)
	// Synthetic failure: session revision is already at the bigint ceiling.
	execSQL(t, f.db, "ALTER TABLE site_usage.auth_sessions DISABLE TRIGGER auth_session_revision;UPDATE site_usage.auth_sessions SET revision=9223372036854775807;ALTER TABLE site_usage.auth_sessions ENABLE TRIGGER auth_session_revision")
	a := AuthMaintenance{DB: f.db, Main: m}
	wantedPGState(t, a.SetPrincipal(context.Background(), b.Subject, 1, false, "synthetic-fail"), "22003")
	var active bool
	var version int64
	if e := f.db.QueryRow("SELECT active,revision FROM site_usage.auth_principals WHERE user_id=7").Scan(&active, &version); e != nil || !active || version != 1 {
		t.Fatal("partial principal revocation", active, version, e)
	}
	if e := f.db.QueryRow("SELECT active,revision FROM site_usage.auth_sessions WHERE session_id=$1", b.SessionID).Scan(&active, &version); e != nil || !active || version != 9223372036854775807 {
		t.Fatal("partial session change", active, version, e)
	}
}
