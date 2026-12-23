package siteusage

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type testAuthority struct {
	state AuthorizationState
	calls int
	err   error
}

func (a *testAuthority) LoadAuthorization(_ context.Context, b SessionBinding, s Scope) (AuthorizationState, error) {
	a.calls++
	return a.state, a.err
}
func validAuthority() *testAuthority {
	now := time.Unix(1800000000, 0).UTC()
	return &testAuthority{state: AuthorizationState{
		Binding: SessionBinding{Subject: AccountRef{Scope: Scope{SiteID: MainSite, SourceEpoch: 1}, UserID: 7}, SessionID: "synthetic_session_1", SessionVersion: 1},
		Scope:   Scope{SiteID: HongKongSite, SourceEpoch: 1}, Now: now,
		SessionExpiresAt: now.Add(time.Hour), GrantExpiresAt: now.Add(time.Hour),
		SessionActive: true, MainAdmin: true, MainRevision: 1, GrantRevision: 1, GrantActive: true, UsageRead: true,
	}}
}
func TestAuthorizationRejectsInvalidBindings(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*SessionBinding)
	}{
		{"empty", func(b *SessionBinding) { *b = SessionBinding{} }},
		{"hk_subject", func(b *SessionBinding) { b.Subject.SiteID = HongKongSite }},
		{"unknown_subject", func(b *SessionBinding) { b.Subject.UserID = 0 }},
		{"no_epoch", func(b *SessionBinding) { b.Subject.SourceEpoch = 0 }},
		{"no_session", func(b *SessionBinding) { b.SessionID = "" }},
		{"display_name", func(b *SessionBinding) { b.SessionID = "显示名" }},
		{"bad_reference", func(b *SessionBinding) { b.SessionID = "session\n" }},
		{"long", func(b *SessionBinding) { b.SessionID = strings.Repeat("a", 129) }},
		{"version_zero", func(b *SessionBinding) { b.SessionVersion = 0 }},
	} {
		t.Run(c.name, func(t *testing.T) {
			a := validAuthority()
			b := a.state.Binding
			c.change(&b)
			got, e := WithAuthorizedRead(context.Background(), a, b, a.state.Scope, false, func(context.Context) (string, error) { t.Fatal("read"); return "", nil })
			if !errors.Is(e, ErrUnauthenticated) || got != "" || a.calls != 0 {
				t.Fatal(got, e, a.calls)
			}
		})
	}
}
func TestAuthorizationEntryAndFinalChecks(t *testing.T) {
	cases := []struct {
		name   string
		change func(*AuthorizationState)
		want   error
	}{
		{"no_main_admin", func(s *AuthorizationState) { s.MainAdmin = false }, ErrForbidden},
		{"no_grant", func(s *AuthorizationState) { s.GrantActive = false }, ErrForbidden},
		{"no_usage", func(s *AuthorizationState) { s.UsageRead = false }, ErrForbidden},
		{"no_main_revision", func(s *AuthorizationState) { s.MainRevision = 0 }, ErrForbidden},
		{"no_grant_revision", func(s *AuthorizationState) { s.GrantRevision = 0 }, ErrForbidden},
		{"wrong_epoch", func(s *AuthorizationState) { s.Scope.SourceEpoch++ }, ErrForbidden},
		{"wrong_site", func(s *AuthorizationState) { s.Scope.SiteID = MainSite }, ErrForbidden},
		{"expired_grant", func(s *AuthorizationState) { s.GrantExpiresAt = s.Now }, ErrForbidden},
		{"expired_session", func(s *AuthorizationState) { s.SessionExpiresAt = s.Now }, ErrUnauthenticated},
		{"inactive_session", func(s *AuthorizationState) { s.SessionActive = false }, ErrUnauthenticated},
		{"different_subject", func(s *AuthorizationState) { s.Binding.Subject.UserID++ }, ErrUnauthenticated},
		{"different_main_epoch", func(s *AuthorizationState) { s.Binding.Subject.SourceEpoch++ }, ErrUnauthenticated},
		{"session_rev", func(s *AuthorizationState) { s.Binding.SessionVersion++ }, ErrUnauthenticated},
		{"session_id", func(s *AuthorizationState) { s.Binding.SessionID = "new" }, ErrUnauthenticated},
		{"unknown_time", func(s *AuthorizationState) { s.Now = time.Time{} }, ErrUnauthenticated},
	}
	for _, c := range cases {
		for _, final := range []bool{false, true} {
			phase := "entry"
			if final {
				phase = "final"
			}
			t.Run(c.name+"/"+phase, func(t *testing.T) {
				a := validAuthority()
				b, scope := a.state.Binding, a.state.Scope
				reads := 0
				if !final {
					c.change(&a.state)
				}
				got, e := WithAuthorizedRead(context.Background(), a, b, scope, false, func(context.Context) (string, error) {
					reads++
					c.change(&a.state)
					return "sensitive result", nil
				})
				if !errors.Is(e, c.want) || got != "" {
					t.Fatal(got, e)
				}
				want := 1
				if final {
					want = 2
				}
				if a.calls != want || reads != want-1 {
					t.Fatal(a.calls, reads)
				}
			})
		}
	}
}
func TestAuthorizationRevisionsAndFailureBoundaries(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*AuthorizationState)
		want   error
	}{
		{"ordinary_time", func(s *AuthorizationState) { s.Now = s.Now.Add(time.Second) }, nil},
		{"grant_regrant", func(s *AuthorizationState) { s.GrantRevision += 2 }, ErrAuthorizationChanged},
		{"main_regrant", func(s *AuthorizationState) { s.MainRevision += 2 }, ErrAuthorizationChanged},
		{"grant_lower", func(s *AuthorizationState) { s.GrantRevision++ }, ErrAuthorizationChanged},
		{"new_capability", func(s *AuthorizationState) { s.DirectoryRead = true }, ErrAuthorizationChanged},
		{"clock_back", func(s *AuthorizationState) { s.Now = s.Now.Add(-time.Second) }, ErrAuthorityUnavailable},
		{"extend_without_revision", func(s *AuthorizationState) { s.GrantExpiresAt = s.GrantExpiresAt.Add(time.Hour) }, ErrAuthorizationChanged},
	} {
		t.Run(c.name, func(t *testing.T) {
			a := validAuthority()
			got, e := WithAuthorizedRead(context.Background(), a, a.state.Binding, a.state.Scope, false, func(context.Context) (string, error) { c.change(&a.state); return "buffered", nil })
			if !errors.Is(e, c.want) || a.calls != 2 {
				t.Fatal(got, e, a.calls)
			}
			if c.want != nil && got != "" || c.want == nil && got != "buffered" {
				t.Fatal(got)
			}
		})
	}
	t.Run("directory", func(t *testing.T) {
		a := validAuthority()
		f := func(context.Context) (int, error) { return 3, nil }
		if got, e := WithAuthorizedRead(context.Background(), a, a.state.Binding, a.state.Scope, true, f); got != 0 || !errors.Is(e, ErrForbidden) {
			t.Fatal(got, e)
		}
		a.state.DirectoryRead = true
		if got, e := WithAuthorizedRead(context.Background(), a, a.state.Binding, a.state.Scope, true, f); got != 3 || e != nil {
			t.Fatal(got, e)
		}
	})
	t.Run("final_directory_revoke", func(t *testing.T) {
		a := validAuthority()
		a.state.DirectoryRead = true
		got, e := WithAuthorizedRead(context.Background(), a, a.state.Binding, a.state.Scope, true, func(context.Context) (int, error) { a.state.DirectoryRead = false; return 3, nil })
		if got != 0 || !errors.Is(e, ErrForbidden) {
			t.Fatal(got, e)
		}
	})
	t.Run("authority_error_redacted", func(t *testing.T) {
		a := validAuthority()
		a.err = errors.New("secret details")
		_, e := WithAuthorizedRead(context.Background(), a, a.state.Binding, a.state.Scope, false, func(context.Context) (int, error) { t.Fatal("read"); return 0, nil })
		if !errors.Is(e, ErrAuthorityUnavailable) || e.Error() != ErrAuthorityUnavailable.Error() || strings.Contains(e.Error(), "secret") {
			t.Fatal(e)
		}
	})
	t.Run("final_authority_failure", func(t *testing.T) {
		a := validAuthority()
		got, e := WithAuthorizedRead(context.Background(), a, a.state.Binding, a.state.Scope, false, func(context.Context) (int, error) { a.err = errors.New("offline"); return 3, nil })
		if got != 0 || !errors.Is(e, ErrAuthorityUnavailable) || e.Error() != ErrAuthorityUnavailable.Error() {
			t.Fatal(got, e)
		}
	})
	t.Run("cancel_during_read", func(t *testing.T) {
		a := validAuthority()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		got, e := WithAuthorizedRead(ctx, a, a.state.Binding, a.state.Scope, false, func(context.Context) (int, error) { cancel(); return 3, nil })
		if got != 0 || !errors.Is(e, ErrAuthorityUnavailable) || e.Error() != ErrAuthorityUnavailable.Error() || a.calls != 1 {
			t.Fatal(got, e, a.calls)
		}
	})
	t.Run("read_failure", func(t *testing.T) {
		a := validAuthority()
		failure := errors.New("query failed")
		got, e := WithAuthorizedRead(context.Background(), a, a.state.Binding, a.state.Scope, false, func(context.Context) (int, error) { return 3, failure })
		if got != 0 || !errors.Is(e, failure) || e.Error() != failure.Error() || a.calls != 1 {
			t.Fatal(got, e, a.calls)
		}
	})
	t.Run("invalid_scope", func(t *testing.T) {
		a := validAuthority()
		got, e := WithAuthorizedRead(context.Background(), a, a.state.Binding, Scope{SiteID: MainSite, SourceEpoch: 1}, false, func(context.Context) (int, error) { t.Fatal("read"); return 3, nil })
		if got != 0 || !errors.Is(e, ErrForbidden) || e.Error() != ErrForbidden.Error() || a.calls != 0 {
			t.Fatal(got, e, a.calls)
		}
	})
	t.Run("no_authority", func(t *testing.T) {
		a := validAuthority()
		got, e := WithAuthorizedRead[int](context.Background(), nil, a.state.Binding, a.state.Scope, false, nil)
		if got != 0 || !errors.Is(e, ErrAuthorityUnavailable) || e.Error() != ErrAuthorityUnavailable.Error() {
			t.Fatal(got, e)
		}
	})
}
