package identity

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type backendFunc func(context.Context, string) (Session, error)

func (f backendFunc) Lookup(c context.Context, d string) (Session, error) { return f(c, d) }

type authorityFunc func(context.Context, Subject) (Qualification, error)

func (f authorityFunc) Qualify(c context.Context, s Subject) (Qualification, error) { return f(c, s) }

var testNow = time.Unix(1796083200, 0)
var financeToken = strings.Repeat("a", 64)

const monitorToken = "signed-monitor-login-instance-one"

func staffRow() Session {
	return Session{ID: "session-1", PrincipalID: "staff-1", PersonID: "person-1", ScopeRef: "scope-reviewed-1", Realm: Staff, Subject: Subject{"main", "e1", 101},
		GrantValidFrom: testNow.Unix(), GrantValidUntil: testNow.Add(24 * time.Hour).Unix(),
		Enabled: true, Capabilities: Read | Manage | Export, IssuedGrantRevision: 1, GrantRevision: 1, IssuedCredentialRevision: 1, CredentialRevision: 1,
		IssuedAuthorityVersion: 7, BoundMonitorDigest: Digest(monitorToken), IssuedRecoveryID: strings.Repeat("a", 32), RecoveryID: strings.Repeat("a", 32), RecoveryState: "active", IssuedAt: testNow, ExpiresAt: testNow.Add(8 * time.Hour)}
}
func agentRow() Session {
	s := staffRow()
	s.Realm = Agent
	s.Subject = Subject{}
	s.PersonID = ""
	s.GrantValidFrom, s.GrantValidUntil = 0, 0
	s.ScopeRef = ""
	s.AgencyID = "agency-1"
	s.AgencyEnabled = true
	s.IssuedAgencyRevision = 1
	s.AgencyRevision = 1
	s.Capabilities = PortalRead
	s.BoundMonitorDigest = ""
	s.IssuedAuthorityVersion = 0
	return s
}
func staffAuthority(_ context.Context, s Subject) (Qualification, error) {
	return Qualification{s, true, 100, 7}, nil
}
func newService(t *testing.T, row *Session, a Authority) *Service {
	t.Helper()
	s, e := New(backendFunc(func(_ context.Context, d string) (Session, error) {
		if d != Digest(financeToken) {
			t.Error("raw token passed to backend")
		}
		return *row, nil
	}), a)
	if e != nil {
		t.Fatal(e)
	}
	s.now = func() time.Time { return testNow }
	return s
}
func TestStaffUsesStableCurrentAuthorityEveryTime(t *testing.T) {
	row := staffRow()
	calls := 0
	a := authorityFunc(func(c context.Context, subject Subject) (Qualification, error) {
		calls++
		if _, ok := c.Deadline(); !ok {
			t.Error("no authority deadline")
		}
		if subject != row.Subject {
			t.Error("source key changed")
		}
		return staffAuthority(c, subject)
	})
	svc := newService(t, &row, a)
	for i := 0; i < 2; i++ {
		p, e := svc.AuthorizeStaff(context.Background(), financeToken, monitorToken, Read)
		if e != nil {
			t.Fatal(e)
		}
		if p.Principal() != row.PrincipalID || p.Person() != row.PersonID || p.Agency() != "" || p.Realm() != Staff {
			t.Fatal("wrong principal")
		}
		if e = p.Check(row, Read, testNow); e != nil {
			t.Fatal(e)
		}
	}
	if calls != 2 {
		t.Fatal("cached source qualification")
	}
}

func TestStaffDeletedSourceIsDenialNotInfrastructureError(t *testing.T) {
	row := staffRow()
	svc := newService(t, &row, authorityFunc(func(context.Context, Subject) (Qualification, error) { return Qualification{}, ErrUnauthenticated }))
	if _, e := svc.AuthorizeStaff(context.Background(), financeToken, monitorToken, Read); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
}

func TestConfirmedSourceRevocationIsDistinctFromTemporaryOrScopeFailure(t *testing.T) {
	for _, kind := range []string{"version", "deleted", "temporary", "capability", "wrong-monitor"} {
		t.Run(kind, func(t *testing.T) {
			row := staffRow()
			monitor := monitorToken
			need := Read
			a := authorityFunc(func(ctx context.Context, s Subject) (Qualification, error) {
				if kind == "deleted" {
					return Qualification{}, ErrUnauthenticated
				}
				if kind == "temporary" {
					return Qualification{}, ErrAuthorityUnavailable
				}
				q, e := staffAuthority(ctx, s)
				if kind == "version" {
					q.AuthVersion++
				}
				return q, e
			})
			if kind == "capability" {
				need = Approve
			}
			if kind == "wrong-monitor" {
				monitor = "wrong-instance"
			}
			svc := newService(t, &row, a)
			_, err := svc.AuthorizeStaff(context.Background(), financeToken, monitor, need)
			if err == nil {
				t.Fatal("missing expected rejection")
			}
			want := kind == "version" || kind == "deleted"
			if errors.Is(err, ErrCredentialRevoked) != want {
				t.Fatal("incorrect permanent invalidation class", kind, err)
			}
		})
	}
}
func TestStaffRevocationAndCrossSourceAreDenied(t *testing.T) {
	for _, kind := range []string{"disabled", "version", "epoch", "site", "same-name-other-id", "zero-version", "role", "authority-error", "authority-missing", "wrong-monitor-login", "portal-token"} {
		t.Run(kind, func(t *testing.T) {
			row := staffRow()
			q, _ := staffAuthority(context.Background(), row.Subject)
			var a Authority = authorityFunc(func(context.Context, Subject) (Qualification, error) {
				if kind == "authority-error" {
					return Qualification{}, errors.New("do not expose credential")
				}
				return q, nil
			})
			monitor := monitorToken
			switch kind {
			case "disabled":
				q.Enabled = false
			case "version":
				q.AuthVersion++
			case "zero-version":
				q.AuthVersion = 0
			case "epoch":
				q.Subject.SourceEpoch = "e2"
			case "site":
				q.Subject.SiteID = "hk"
			case "same-name-other-id":
				q.Subject.UserID = 102
			case "role":
				q.Role = 1
			case "authority-missing":
				a = nil
			case "wrong-monitor-login":
				monitor = "another-monitor-session"
			case "portal-token":
				row = agentRow()
			}
			svc := newService(t, &row, a)
			if _, e := svc.AuthorizeStaff(context.Background(), financeToken, monitor, Read); e == nil || strings.Contains(e.Error(), "credential") {
				t.Fatal(e)
			}
		})
	}
}
func TestOuterMonitorRoleCannotGrantWrite(t *testing.T) {
	row := staffRow()
	svc := newService(t, &row, authorityFunc(func(c context.Context, s Subject) (Qualification, error) {
		q, _ := staffAuthority(c, s)
		q.Role = 10
		return q, nil
	}))
	if _, e := svc.AuthorizeStaff(context.Background(), financeToken, monitorToken, Read|Export); e != nil {
		t.Fatal(e)
	}
	if _, e := svc.AuthorizeStaff(context.Background(), financeToken, monitorToken, Manage); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
}
func TestProofRejectsLocalRevocationAndCannotBeReused(t *testing.T) {
	row := staffRow()
	svc := newService(t, &row, authorityFunc(staffAuthority))
	p, e := svc.AuthorizeStaff(context.Background(), financeToken, monitorToken, Manage)
	if e != nil {
		t.Fatal(e)
	}
	changes := []struct {
		name  string
		apply func(*Session)
	}{
		{"grant", func(s *Session) { s.GrantRevision++ }},
		{"credential", func(s *Session) { s.CredentialRevision++ }},
		{"recovery", func(s *Session) { s.RecoveryID = strings.Repeat("b", 32) }},
		{"quarantine", func(s *Session) { s.RecoveryState = "quarantined" }},
		{"disabled", func(s *Session) { s.Enabled = false }},
		{"person", func(s *Session) { s.PersonID = "different-person" }},
		{"principal", func(s *Session) { s.PrincipalID = "different-principal" }},
		{"monitor", func(s *Session) { s.BoundMonitorDigest = Digest("different") }},
		{"session", func(s *Session) { s.ID = "different-session" }},
	}
	for _, c := range changes {
		t.Run(c.name, func(t *testing.T) {
			current := row
			c.apply(&current)
			if e = p.Check(current, Manage, testNow); !errors.Is(e, ErrForbidden) {
				t.Fatal(e)
			}
		})
	}
	for _, at := range []time.Time{testNow.Add(-time.Second), testNow.Add(time.Second), row.ExpiresAt} {
		if e = p.Check(row, Manage, at); !errors.Is(e, ErrForbidden) {
			t.Fatal("proof lifetime", at, e)
		}
	}
	if e = p.Check(row, Read, testNow); !errors.Is(e, ErrForbidden) {
		t.Fatal("proof broadened", e)
	}
	if e = (Proof{}).Check(row, Manage, testNow); !errors.Is(e, ErrForbidden) {
		t.Fatal("zero proof", e)
	}
}
func TestPauseThenEnableDoesNotReviveIssuedSession(t *testing.T) {
	row := staffRow()
	svc := newService(t, &row, authorityFunc(staffAuthority))
	row.Enabled = false
	row.GrantRevision++
	if _, e := svc.AuthorizeStaff(context.Background(), financeToken, monitorToken, Read); e == nil {
		t.Fatal(e)
	}
	row.Enabled = true
	if _, e := svc.AuthorizeStaff(context.Background(), financeToken, monitorToken, Read); e == nil {
		t.Fatal("old session revived")
	}
}

func TestSessionLifetimeBoundsApplyToBothRealms(t *testing.T) {
	for _, realm := range []Realm{Staff, Agent} {
		for _, boundary := range []string{"future", "zero-issued", "expired", "zero-life", "over-eight-hours", "valid-eight-hours"} {
			t.Run(string(realm)+"/"+boundary, func(t *testing.T) {
				row := staffRow()
				if realm == Agent {
					row = agentRow()
				}
				switch boundary {
				case "future":
					row.IssuedAt = testNow.Add(time.Second)
				case "zero-issued":
					row.IssuedAt = time.Time{}
				case "expired":
					row.IssuedAt = testNow.Add(-time.Hour)
					row.ExpiresAt = testNow
				case "zero-life":
					row.ExpiresAt = row.IssuedAt
				case "over-eight-hours":
					row.ExpiresAt = row.IssuedAt.Add(8*time.Hour + time.Second)
				}
				svc := newService(t, &row, authorityFunc(staffAuthority))
				var e error
				if realm == Staff {
					_, e = svc.AuthorizeStaff(context.Background(), financeToken, monitorToken, Read)
				} else {
					_, e = svc.AuthorizeAgent(context.Background(), financeToken)
				}
				if (e == nil) != (boundary == "valid-eight-hours") {
					t.Fatal("session lifetime boundary", e)
				}
			})
		}
	}
}
func TestAgentRealmHasNoSourceAuthorityOrAdminScope(t *testing.T) {
	row := agentRow()
	svc := newService(t, &row, authorityFunc(func(context.Context, Subject) (Qualification, error) {
		t.Fatal("agent called upstream")
		return Qualification{}, nil
	}))
	p, e := svc.AuthorizeAgent(context.Background(), financeToken)
	if e != nil || p.Agency() != "agency-1" || p.Person() != "" {
		t.Fatal(p, e)
	}
	if e = p.Check(row, PortalRead, testNow); e != nil {
		t.Fatal(e)
	}
	for _, change := range []func(*Session){
		func(s *Session) { s.AgencyEnabled = false },
		func(s *Session) { s.AgencyID = "" },
		func(s *Session) { s.Subject = Subject{"main", "e1", 101} },
		func(s *Session) { s.Capabilities |= Read },
		func(s *Session) { s.Realm = Staff },
		func(s *Session) { s.CredentialRevision++ },
		func(s *Session) { s.GrantRevision++ },
		func(s *Session) { s.RecoveryState = "quarantined" },
	} {
		original := row
		change(&row)
		if _, e = svc.AuthorizeAgent(context.Background(), financeToken); e == nil {
			t.Fatal("invalid portal state")
		}
		row = original
	}
	other := row
	other.AgencyID = "agency-2"
	if e = p.Check(other, PortalRead, testNow); e == nil {
		t.Fatal("cross-agency proof")
	}
}
func TestUnavailableBackendAndMalformedToken(t *testing.T) {
	if _, e := New(nil, nil); !errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
	var nilBackend backendFunc
	if _, e := New(nilBackend, nil); !errors.Is(e, ErrInvalid) {
		t.Fatal("typed nil backend accepted")
	}
	var nilAuthority authorityFunc
	row := staffRow()
	noAuthority := newService(t, &row, nilAuthority)
	if _, e := noAuthority.AuthorizeStaff(context.Background(), financeToken, monitorToken, Read); !errors.Is(e, ErrAuthorityUnavailable) {
		t.Fatal("typed nil authority", e)
	}
	called := false
	svc, _ := New(backendFunc(func(context.Context, string) (Session, error) {
		called = true
		return Session{}, errors.New("secret source DSN")
	}), nil)
	if _, e := svc.AuthorizeAgent(context.Background(), "invalid"); !errors.Is(e, ErrUnauthenticated) || called {
		t.Fatal(e)
	}
	if _, e := svc.AuthorizeAgent(context.Background(), financeToken); !errors.Is(e, ErrBackendUnavailable) || strings.Contains(e.Error(), "DSN") {
		t.Fatal(e)
	}
	token, e := NewToken()
	if e != nil || !tokenValid(token) || token == NewTokenString(t) {
		t.Fatal("token generation")
	}
}
func NewTokenString(t *testing.T) string {
	t.Helper()
	v, e := NewToken()
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func TestAuthorityTimeoutFailsClosed(t *testing.T) {
	row := staffRow()
	svc := newService(t, &row, authorityFunc(func(c context.Context, _ Subject) (Qualification, error) { <-c.Done(); return Qualification{}, c.Err() }))
	if _, e := svc.AuthorizeStaff(context.Background(), financeToken, monitorToken, Read); !errors.Is(e, ErrAuthorityUnavailable) {
		t.Fatal(e)
	}
}
