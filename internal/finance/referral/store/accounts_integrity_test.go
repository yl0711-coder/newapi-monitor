//go:build unix

package store

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func TestAccountResetReplayAndStaleRevision(t *testing.T) {
	f := accountsFixture(t)
	d := f.create(t, "partner-one")
	p := f.state(t, d.PrincipalID)
	in := AccountReset{"reset-once", "verified reset", p.ID, "verified-recipient", p.Credential, p.AgencyRevision}
	first, e := f.accounts.Reset(bg, f.staffToken, f.proof(t), in)
	if e != nil || first.ActivationToken == "" {
		t.Fatal("first reset", e)
	}
	replay, e := f.accounts.Reset(bg, f.staffToken, f.proof(t), in)
	if e != nil || !replay.Replayed || replay.PrincipalID != p.ID || replay.ActivationToken != "" || !replay.ExpiresAt.IsZero() {
		t.Fatal("reset replay disclosed or repeated issue", e)
	}
	if count(t, f.s, "ref_activation") != 2 || f.state(t, p.ID).Credential != p.Credential+1 {
		t.Fatal("reset replay mutated state")
	}
	in.Key = "new-key-stale-version"
	if _, e = f.accounts.Reset(bg, f.staffToken, f.proof(t), in); !errors.Is(e, ErrConflict) {
		t.Fatal("stale revision accepted", e)
	}
	if e = f.accounts.Activate(bg, first.ActivationToken, fixturePassword); e != nil {
		t.Fatal("conflict consumed current activation", e)
	}
}

func TestAccountAuditFailuresRollbackAllIdentityWrites(t *testing.T) {
	for _, operation := range []string{"create", "activate", "login", "reset", "disable", "password", "logout"} {
		t.Run(operation, func(t *testing.T) {
			f := accountsFixture(t)
			var d AccountDelivery
			var session SessionDelivery
			if operation != "create" {
				d = f.create(t, "partner-one")
			}
			if operation == "login" || operation == "password" || operation == "logout" {
				f.activate(t, d)
			}
			if operation == "password" || operation == "logout" {
				session = f.login(t, "partner-one", fixturePassword)
			}
			var before principalState
			if d.PrincipalID != "" {
				before = f.state(t, d.PrincipalID)
			}
			tables := []string{"ref_principal", "ref_activation", "ref_session", "ref_audit", "ref_dedup"}
			counts := make([]int, len(tables))
			for i, table := range tables {
				counts[i] = count(t, f.s, table)
			}
			if e := f.s.write(bg, func(c *sql.Conn) error {
				_, e := c.ExecContext(bg, `CREATE TRIGGER test_fail_audit BEFORE INSERT ON ref_audit BEGIN SELECT RAISE(ABORT,'synthetic audit failure'); END`)
				return e
			}); e != nil {
				t.Fatal(e)
			}
			var e error
			switch operation {
			case "create":
				var out AccountDelivery
				out, e = f.accounts.Create(bg, f.staffToken, f.proof(t), AccountCreate{"failed-create", "verified recipient", strings.Repeat("b", 32), "partner-one", "recipient-proof", 1, ""})
				if out.ActivationToken != "" || out.PrincipalID != "" {
					t.Fatal("failed create returned delivery")
				}
			case "activate":
				e = f.accounts.Activate(bg, d.ActivationToken, fixturePassword)
			case "login":
				var out SessionDelivery
				out, e = f.accounts.Login(bg, "partner-one", fixturePassword)
				if out.Token != "" || out.CSRF != "" {
					t.Fatal("failed login returned session")
				}
			case "reset":
				var out AccountDelivery
				out, e = f.accounts.Reset(bg, f.staffToken, f.proof(t), AccountReset{"failed-reset", "verified recipient", before.ID, "recipient-proof", before.Credential, before.AgencyRevision})
				if out.ActivationToken != "" {
					t.Fatal("failed reset returned delivery")
				}
			case "disable":
				_, e = f.accounts.SetEnabled(bg, f.staffToken, f.proof(t), AccountEnable{"failed-disable", "fixture", before.ID, before.Credential, false})
			case "password":
				e = f.accounts.ChangePassword(bg, session.Token, session.CSRF, fixturePassword, fixtureNewPassword)
			case "logout":
				e = f.accounts.Logout(bg, session.Token, session.CSRF)
			}
			if e == nil {
				t.Fatal("audit failure was ignored")
			}
			for i, table := range tables {
				if count(t, f.s, table) != counts[i] {
					t.Fatalf("partial write to %s", table)
				}
			}
			if d.PrincipalID != "" && f.state(t, d.PrincipalID) != before {
				t.Fatal("credential partially updated")
			}
			if operation == "activate" {
				var consumed bool
				if e = f.s.Read(bg, func(tx *sql.Tx) error {
					return tx.QueryRow("SELECT consumed FROM ref_activation WHERE token_digest=?", ident.Digest(d.ActivationToken)).Scan(&consumed)
				}); e != nil || consumed {
					t.Fatal("activation partially consumed", e)
				}
			}
			if operation == "logout" {
				if _, e = f.auth.AuthorizeAgent(bg, session.Token); e != nil {
					t.Fatal("failed logout deleted session", e)
				}
			}
		})
	}
}

func TestAccountIssuedMaterialCannotBeExtendedOrRevived(t *testing.T) {
	f := accountsFixture(t)
	d := f.create(t, "partner-one")
	f.activate(t, d)
	session := f.login(t, "partner-one", fixturePassword)
	for _, q := range []string{
		"UPDATE ref_activation SET consumed=0",
		"UPDATE ref_activation SET expires_at=expires_at+1,issued_at=issued_at+1",
		"UPDATE ref_activation SET issued_agency_revision=issued_agency_revision+1",
		"UPDATE ref_activation SET recipient_proof='another-recipient'",
		"UPDATE ref_session SET expires_at=expires_at+1,issued_at=issued_at+1",
	} {
		if e := f.s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, q); return e }); e == nil {
			t.Fatal("immutable issued material was modified")
		}
	}
	if _, e := f.auth.AuthorizeAgent(bg, session.Token); e != nil {
		t.Fatal("rejected mutation damaged valid session", e)
	}
}

func TestVersionThreeUpgradeKeepsFactsButRejectsUnverifiedActivation(t *testing.T) {
	o := versionOne(t)
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	c, e := db.Conn(bg)
	if e != nil {
		db.Close()
		t.Fatal(e)
	}
	for i, script := range []string{recoverySQL, identitySQL} {
		if e = upgradeStep(bg, c, i+2, script, Identity{DatabaseID: o.DatabaseID}, o.Environment); e != nil {
			c.Close()
			db.Close()
			t.Fatal(e)
		}
	}
	r, e := ReadRecovery(bg, c)
	if e != nil {
		t.Fatal(e)
	}
	now := time.Now().Unix()
	for _, step := range []struct {
		query string
		args  []any
	}{
		{"INSERT INTO ref_agency VALUES(?,'legacy agency',1,1)", []any{strings.Repeat("b", 32)}},
		{"INSERT INTO ref_principal VALUES(?,?,'legacy-agent','',1,1,1)", []any{strings.Repeat("c", 32), strings.Repeat("b", 32)}},
		{"INSERT INTO ref_activation VALUES(?,?,1,?,?,?,0)", []any{ident.Digest(financeLegacyToken), strings.Repeat("c", 32), r.Incarnation, now, now + 900}},
	} {
		if _, e = c.ExecContext(bg, step.query, step.args...); e != nil {
			break
		}
	}
	c.Close()
	db.Close()
	if e != nil {
		t.Fatal(e)
	}
	result, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "v3-backup"))
	if e != nil || result.FromVersion != 3 || result.ToVersion != SchemaVersion {
		t.Fatal("v3 upgrade", e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	a, e := NewAgentAccounts(bg, s, ident.NewPasswords())
	if e != nil {
		t.Fatal(e)
	}
	if e = a.Activate(bg, financeLegacyToken, fixturePassword); !errors.Is(e, ident.ErrUnauthenticated) {
		t.Fatal("unverified legacy activation accepted", e)
	}
	if count(t, s, "ref_engine_lock") != 1 || count(t, s, "ref_activation") != 1 || count(t, s, "ref_principal") != 1 {
		t.Fatal("migration lost facts")
	}
}

const financeLegacyToken = "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"
