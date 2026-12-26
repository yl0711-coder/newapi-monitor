//go:build unix

package store

import (
	"context"
	"database/sql"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"strings"
	"sync"
	"testing"
	"time"
)

const fixturePassword = "synthetic-password-original"
const fixtureNewPassword = "synthetic-password-new-value"

type accountFixture struct {
	s          *Store
	options    Options
	accounts   *AgentAccounts
	auth       *ident.Service
	staffToken string
}

func accountsFixture(t *testing.T) *accountFixture {
	t.Helper()
	s, o, svc, staff, _ := authFixture(t, ident.Read|ident.Grant|ident.Manage)
	a, e := NewAgentAccounts(bg, s, ident.NewPasswords())
	if e != nil {
		t.Fatal(e)
	}
	return &accountFixture{s, o, a, svc, staff}
}
func (f *accountFixture) proof(t *testing.T) ident.Proof {
	t.Helper()
	p, e := f.auth.AuthorizeStaff(bg, f.staffToken, "monitor-instance-1", ident.Grant)
	if e != nil {
		t.Fatal(e)
	}
	return p
}
func (f *accountFixture) create(t *testing.T, login string) AccountDelivery {
	t.Helper()
	out, e := f.accounts.Create(bg, f.staffToken, f.proof(t), AccountCreate{"create:" + login, "fixture verified recipient", strings.Repeat("b", 32), login, "recipient-proof:fixture", 1, ""})
	if e != nil || out.ActivationToken == "" || out.Replayed {
		t.Fatal("account create", e)
	}
	return out
}
func (f *accountFixture) state(t *testing.T, id string) principalState {
	t.Helper()
	var p principalState
	e := f.s.Read(bg, func(tx *sql.Tx) error { var e error; p, e = principal(bg, tx, id); return e })
	if e != nil {
		t.Fatal(e)
	}
	return p
}
func (f *accountFixture) reset(t *testing.T, id, key string) AccountDelivery {
	t.Helper()
	p := f.state(t, id)
	out, e := f.accounts.Reset(bg, f.staffToken, f.proof(t), AccountReset{key, "fixture reset", id, "recipient-proof:rechecked", p.Credential, p.AgencyRevision})
	if e != nil || out.ActivationToken == "" {
		t.Fatal("reset", e)
	}
	return out
}
func (f *accountFixture) enabled(t *testing.T, id, key string, enabled bool) {
	t.Helper()
	p := f.state(t, id)
	if _, e := f.accounts.SetEnabled(bg, f.staffToken, f.proof(t), AccountEnable{key, "fixture account state", id, p.Credential, enabled}); e != nil {
		t.Fatal(e)
	}
}
func (f *accountFixture) activate(t *testing.T, d AccountDelivery) {
	t.Helper()
	if e := f.accounts.Activate(bg, d.ActivationToken, fixturePassword); e != nil {
		t.Fatal(e)
	}
}
func (f *accountFixture) login(t *testing.T, login, password string) SessionDelivery {
	t.Helper()
	d, e := f.accounts.Login(bg, login, password)
	if e != nil || !validDigest(d.Token) || !validDigest(d.CSRF) || d.Token == d.CSRF {
		t.Fatal("login", e)
	}
	return d
}
func TestAccountCreateActivationLoginAndRestart(t *testing.T) {
	f := accountsFixture(t)
	d := f.create(t, "Partner-One")
	if time.Until(d.ExpiresAt) > 15*time.Minute {
		t.Fatal("activation expiry")
	}
	if got, e := f.accounts.Login(bg, "partner-one", fixturePassword); e == nil || got.Token != "" {
		t.Fatal("unactivated login")
	}
	f.activate(t, d)
	if e := f.accounts.Activate(bg, d.ActivationToken, fixtureNewPassword); !errors.Is(e, ident.ErrUnauthenticated) {
		t.Fatal("activation reused", e)
	}
	session := f.login(t, " PARTNER-ONE ", fixturePassword)
	if _, e := f.auth.AuthorizeAgent(bg, session.Token); e != nil {
		t.Fatal(e)
	}
	f.s.Close()
	reopened, e := Open(bg, f.options)
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close()
	service, e := ident.New(reopened, nil)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = service.AuthorizeAgent(bg, session.Token); e != nil {
		t.Fatal("restart lost session", e)
	}
}
func TestAccountDeliveryReplayHasNoSecretsAndWrongInputConflicts(t *testing.T) {
	f := accountsFixture(t)
	in := AccountCreate{"same-command", "fixture recipient", strings.Repeat("b", 32), "partner-one", "recipient:one", 1, ""}
	first, e := f.accounts.Create(bg, f.staffToken, f.proof(t), in)
	if e != nil {
		t.Fatal(e)
	}
	replay, e := f.accounts.Create(bg, f.staffToken, f.proof(t), in)
	if e != nil || !replay.Replayed || replay.PrincipalID != first.PrincipalID || replay.ActivationToken != "" || !replay.ExpiresAt.IsZero() {
		t.Fatal("secret replay", e)
	}
	if count(t, f.s, "ref_activation") != 1 {
		t.Fatal("activation duplicated")
	}
	in.RecipientProof = "different-recipient"
	if _, e = f.accounts.Create(bg, f.staffToken, f.proof(t), in); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	in.Key = "different-command"
	in.Login = "PARTNER-ONE"
	if _, e = f.accounts.Create(bg, f.staffToken, f.proof(t), in); !errors.Is(e, ErrConflict) {
		t.Fatal("normalized duplicate", e)
	}
	if count(t, f.s, "ref_activation") != 1 {
		t.Fatal("partial conflict")
	}
}
func TestAccountScopePermissionAndReplayRevalidation(t *testing.T) {
	f := accountsFixture(t)
	in := AccountCreate{"create-one", "fixture", strings.Repeat("b", 32), "partner-one", "recipient-proof", 1, ""}
	wrong, e := f.auth.AuthorizeStaff(bg, f.staffToken, "monitor-instance-1", ident.Read)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = f.accounts.Create(bg, f.staffToken, wrong, in); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("wrong capability", e)
	}
	if e = f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "INSERT INTO ref_agency VALUES(?,'other',1,1)", strings.Repeat("d", 32))
		return e
	}); e != nil {
		t.Fatal(e)
	}
	other := in
	other.AgencyID = strings.Repeat("d", 32)
	if _, e = f.accounts.Create(bg, f.staffToken, f.proof(t), other); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("scope bypass", e)
	}
	if e = f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "INSERT INTO ref_scope_agency VALUES('explicit-scope-1',?)", other.AgencyID)
		return e
	}); e == nil {
		t.Fatal("sealed scope expanded")
	}
	p := f.proof(t)
	if _, e = f.accounts.Create(bg, f.staffToken, p, in); e != nil {
		t.Fatal(e)
	}
	if e = f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "UPDATE ref_staff SET enabled=0,credential_revision=credential_revision+1")
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if out, e := f.accounts.Create(bg, f.staffToken, p, in); !errors.Is(e, ident.ErrForbidden) || out.ActivationToken != "" {
		t.Fatal("revoked replay", e)
	}
}
func TestAccountResetAndEnableNeverRestoreOldSessions(t *testing.T) {
	f := accountsFixture(t)
	d := f.create(t, "partner-one")
	f.activate(t, d)
	old := f.login(t, "partner-one", fixturePassword)
	reset := f.reset(t, d.PrincipalID, "reset-one")
	if _, e := f.auth.AuthorizeAgent(bg, old.Token); e == nil {
		t.Fatal("reset kept session")
	}
	if e := f.accounts.Activate(bg, d.ActivationToken, fixturePassword); e == nil {
		t.Fatal("old activation")
	}
	if e := f.accounts.Activate(bg, reset.ActivationToken, fixtureNewPassword); e != nil {
		t.Fatal(e)
	}
	newer := f.login(t, "partner-one", fixtureNewPassword)
	if got, e := f.accounts.Login(bg, "partner-one", fixturePassword); e == nil || got.Token != "" {
		t.Fatal("old password worked")
	}
	f.enabled(t, d.PrincipalID, "disable", false)
	f.enabled(t, d.PrincipalID, "enable", true)
	if _, e := f.auth.AuthorizeAgent(bg, newer.Token); e == nil {
		t.Fatal("reenable revived old session")
	}
	f.login(t, "partner-one", fixtureNewPassword)
}
func TestAccountActivationExpiryAndRecovery(t *testing.T) {
	for _, mode := range []string{"expiry", "future", "recovery", "agency"} {
		t.Run(mode, func(t *testing.T) {
			f := accountsFixture(t)
			d := f.create(t, "partner-one")
			switch mode {
			case "expiry":
				f.accounts.now = func() time.Time { return d.ExpiresAt }
			case "future":
				f.accounts.now = func() time.Time { return d.ExpiresAt.Add(-16 * time.Minute) }
			case "recovery":
				r, _ := f.s.Recovery(bg)
				if _, e := f.s.BeginRecovery(bg, "operator", "recover", "fixture", RecoveryRequest{r.Incarnation, r.Epoch, "proof"}); e != nil {
					t.Fatal(e)
				}
				r, _ = f.s.Recovery(bg)
				if _, e := f.s.CompleteRecovery(bg, "operator", "clear", "checked", clearance(r)); e != nil {
					t.Fatal(e)
				}
			case "agency":
				if e := f.s.write(bg, func(c *sql.Conn) error {
					_, e := c.ExecContext(bg, "UPDATE ref_agency SET enabled=0,revision=revision+1; UPDATE ref_agency SET enabled=1,revision=revision+1")
					return e
				}); e != nil {
					t.Fatal(e)
				}
			}
			if e := f.accounts.Activate(bg, d.ActivationToken, fixturePassword); !errors.Is(e, ident.ErrUnauthenticated) {
				t.Fatal("invalid activation accepted", e)
			}
			if f.state(t, d.PrincipalID).Password != "" {
				t.Fatal("invalid activation wrote password")
			}
		})
	}
}
func TestAccountActivationRechecksAfterPasswordHash(t *testing.T) {
	f := accountsFixture(t)
	d := f.create(t, "partner-one")
	original := f.accounts.hash
	f.accounts.hash = func(ctx context.Context, password string) (string, error) {
		record, e := original(ctx, password)
		if e != nil {
			return "", e
		}
		f.reset(t, d.PrincipalID, "reset-during-hash")
		return record, nil
	}
	if e := f.accounts.Activate(bg, d.ActivationToken, fixturePassword); !errors.Is(e, ident.ErrUnauthenticated) {
		t.Fatal("stale activation committed", e)
	}
	if f.state(t, d.PrincipalID).Password != "" {
		t.Fatal("reset lost race")
	}
}
func TestAccountLoginRechecksAfterPasswordVerify(t *testing.T) {
	f := accountsFixture(t)
	d := f.create(t, "partner-one")
	f.activate(t, d)
	original := f.accounts.verify
	before := count(t, f.s, "ref_session")
	f.accounts.verify = func(ctx context.Context, record, password string) error {
		if e := original(ctx, record, password); e != nil {
			return e
		}
		f.reset(t, d.PrincipalID, "reset-during-login")
		return nil
	}
	if out, e := f.accounts.Login(bg, "partner-one", fixturePassword); !errors.Is(e, ident.ErrUnauthenticated) || out.Token != "" {
		t.Fatal("stale login committed", e)
	}
	if count(t, f.s, "ref_session") != before {
		t.Fatal("stale session inserted")
	}
}
func TestAccountPasswordChangeAndLogout(t *testing.T) {
	f := accountsFixture(t)
	d := f.create(t, "partner-one")
	f.activate(t, d)
	old := f.login(t, "partner-one", fixturePassword)
	if e := f.accounts.ChangePassword(bg, old.Token, strings.Repeat("0", 64), fixturePassword, fixtureNewPassword); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("csrf bypass", e)
	}
	if e := f.accounts.ChangePassword(bg, old.Token, old.CSRF, "incorrect-password", fixtureNewPassword); !errors.Is(e, ident.ErrUnauthenticated) {
		t.Fatal(e)
	}
	if e := f.accounts.ChangePassword(bg, old.Token, old.CSRF, fixturePassword, fixtureNewPassword); e != nil {
		t.Fatal(e)
	}
	if _, e := f.auth.AuthorizeAgent(bg, old.Token); e == nil {
		t.Fatal("old session after password")
	}
	current := f.login(t, "partner-one", fixtureNewPassword)
	if e := f.accounts.Logout(bg, current.Token, ""); e == nil {
		t.Fatal("logout accepted missing csrf")
	}
	if e := f.accounts.Logout(bg, current.Token, current.CSRF); e != nil {
		t.Fatal(e)
	}
	if _, e := f.auth.AuthorizeAgent(bg, current.Token); e == nil {
		t.Fatal("logout kept session")
	}
	if e := f.accounts.Logout(bg, current.Token, current.CSRF); e != nil {
		t.Fatal("logout replay", e)
	}
	if e := f.accounts.Logout(bg, f.staffToken, strings.Repeat("2", 64)); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("portal removed staff session", e)
	}
}
func TestAccountPasswordChangeRechecksAfterHash(t *testing.T) {
	f := accountsFixture(t)
	d := f.create(t, "partner-one")
	f.activate(t, d)
	session := f.login(t, "partner-one", fixturePassword)
	original := f.accounts.hash
	f.accounts.hash = func(ctx context.Context, password string) (string, error) {
		r, e := original(ctx, password)
		if e != nil {
			return "", e
		}
		f.enabled(t, d.PrincipalID, "disable-during-password", false)
		return r, nil
	}
	if e := f.accounts.ChangePassword(bg, session.Token, session.CSRF, fixturePassword, fixtureNewPassword); e == nil {
		t.Fatal("revoked password update")
	}
	if e := f.accounts.verify(bg, f.state(t, d.PrincipalID).Password, fixturePassword); e != nil {
		t.Fatal("old password unexpectedly replaced")
	}
}
func TestAccountLoginSessionBudgetAndNoPlainSecrets(t *testing.T) {
	f := accountsFixture(t)
	d := f.create(t, "partner-one")
	f.activate(t, d)
	first := f.login(t, "partner-one", fixturePassword)
	for i := 1; i < 8; i++ {
		f.login(t, "partner-one", fixturePassword)
	}
	// The ninth sign-in ends the oldest session and keeps the bound of eight.
	f.login(t, "partner-one", fixturePassword)
	var live int
	if e := f.s.Read(bg, func(tx *sql.Tx) error {
		return tx.QueryRow("SELECT count(*) FROM ref_session WHERE principal_id=?", d.PrincipalID).Scan(&live)
	}); e != nil || live != 8 {
		t.Fatal("session budget", live, e)
	}
	if e := f.s.Read(bg, func(tx *sql.Tx) error { _, e := ReadIdentitySession(bg, tx, ident.Digest(first.Token)); return e }); !errors.Is(e, ident.ErrUnauthenticated) {
		t.Fatal("oldest session still open", e)
	}
	first = f.login(t, "partner-one", fixturePassword)
	if e := f.accounts.verify(bg, f.state(t, d.PrincipalID).Password, fixturePassword); e != nil {
		t.Fatal(e)
	}
	if strings.Contains(f.state(t, d.PrincipalID).Password, fixturePassword) {
		t.Fatal("plain password stored")
	}
	var raw string
	e := f.s.Read(bg, func(tx *sql.Tx) error {
		return tx.QueryRow("SELECT token_digest FROM ref_activation WHERE principal_id=?", d.PrincipalID).Scan(&raw)
	})
	if e != nil || raw == d.ActivationToken || raw != ident.Digest(d.ActivationToken) {
		t.Fatal("activation stored in plain text")
	}
	var tokenDigest, csrfDigest string
	e = f.s.Read(bg, func(tx *sql.Tx) error {
		return tx.QueryRow("SELECT token_digest,csrf_digest FROM ref_session WHERE token_digest=?", ident.Digest(first.Token)).Scan(&tokenDigest, &csrfDigest)
	})
	if e != nil || tokenDigest != ident.Digest(first.Token) || csrfDigest != ident.Digest(first.CSRF) {
		t.Fatal("session material was not digested", e)
	}
	for _, table := range []string{"ref_audit", "ref_dedup"} {
		e = f.s.Read(bg, func(tx *sql.Tx) error {
			rows, e := tx.Query("SELECT * FROM " + table)
			if e != nil {
				return e
			}
			defer rows.Close()
			columns, e := rows.Columns()
			if e != nil {
				return e
			}
			for rows.Next() {
				values, pointers := make([]any, len(columns)), make([]any, len(columns))
				for i := range values {
					pointers[i] = &values[i]
				}
				if e = rows.Scan(pointers...); e != nil {
					return e
				}
				for _, value := range values {
					v, ok := value.(string)
					if !ok {
						continue
					}
					for _, secret := range []string{fixturePassword, d.ActivationToken, first.Token, first.CSRF} {
						if strings.Contains(v, secret) {
							t.Errorf("plaintext secret in %s", table)
						}
					}
				}
			}
			return rows.Err()
		})
		if e != nil {
			t.Fatal(e)
		}
	}
}
func TestAccountConcurrentActivationAtMostOnce(t *testing.T) {
	f := accountsFixture(t)
	d := f.create(t, "partner-one")
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); results <- f.accounts.Activate(bg, d.ActivationToken, fixturePassword) }()
	}
	wg.Wait()
	close(results)
	passed := 0
	for e := range results {
		if e == nil {
			passed++
		} else if !errors.Is(e, ErrBusy) && !errors.Is(e, ident.ErrUnauthenticated) {
			t.Fatal(e)
		}
	}
	if passed != 1 {
		t.Fatal("activation not unique")
	}
	if f.state(t, d.PrincipalID).Credential != 2 {
		t.Fatal("double credential advance")
	}
}
