//go:build unix

package store

import (
	"database/sql"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"path/filepath"
	"strings"
	"testing"
)

func TestAccountDirectoryScopePaginationAndSecretExclusion(t *testing.T) {
	f := accountsFixture(t)
	for _, login := range []string{"account-one", "account-two", "account-three"} {
		f.create(t, login)
	}
	p := f.proof(t)
	agency := strings.Repeat("b", 32)
	first, e := f.s.Accounts(bg, f.staffToken, p, agency, "", 2)
	if e != nil || len(first.Items) != 2 || first.Next == "" {
		t.Fatal(first, e)
	}
	p = f.proof(t)
	next, e := f.s.Accounts(bg, f.staffToken, p, agency, first.Next, 2)
	if e != nil || len(next.Items) != 2 || next.Next != "" || next.Items[0].ID <= first.Items[1].ID {
		t.Fatal(next, e)
	}
	for _, v := range append(first.Items, next.Items...) {
		if v.CredentialRevision != 1 || v.Activated || !v.Enabled {
			t.Fatal(v)
		}
	}
	p, e = f.auth.AuthorizeStaff(bg, f.staffToken, "monitor-instance-1", ident.Read)
	if e != nil {
		t.Fatal(e)
	}
	agencies, e := f.s.Agencies(bg, f.staffToken, p, "", 10)
	if e != nil || len(agencies.Items) != 1 || agencies.Items[0].ID != agency {
		t.Fatal(agencies, e)
	}
	if _, e = f.s.Accounts(bg, f.staffToken, p, agency, "", 10); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("read proof became account management", e)
	}
	if _, e = f.s.Accounts(bg, f.staffToken, f.proof(t), strings.Repeat("d", 32), "", 10); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("unscoped agency", e)
	}
	for _, limit := range []int{0, 101} {
		if _, e = f.s.Accounts(bg, f.staffToken, f.proof(t), agency, "", limit); !errors.Is(e, ErrInvalid) {
			t.Fatal(e)
		}
	}
	if _, e = f.s.Accounts(bg, f.staffToken, f.proof(t), agency, "invalid", 1); !errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
}
func TestDirectoryRevocationCheckedInReadTransaction(t *testing.T) {
	f := accountsFixture(t)
	p := f.proof(t)
	if e := f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "UPDATE ref_staff SET enabled=0,credential_revision=credential_revision+1")
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if out, e := f.s.Accounts(bg, f.staffToken, p, strings.Repeat("b", 32), "", 20); e == nil || len(out.Items) != 0 {
		t.Fatal("stale proof returned data", e)
	}
}
func TestAccountDirectoryUsesBoundedIndex(t *testing.T) {
	s, _ := fixture(t)
	e := s.Read(bg, func(tx *sql.Tx) error {
		rows, e := tx.Query(`EXPLAIN QUERY PLAN SELECT id,login_norm,enabled,password_record<>'',credential_revision FROM ref_principal WHERE agency_id=? AND id>? ORDER BY id LIMIT ?`, strings.Repeat("b", 32), "", 26)
		if e != nil {
			return e
		}
		defer rows.Close()
		found := false
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if e = rows.Scan(&id, &parent, &unused, &detail); e != nil {
				return e
			}
			if strings.Contains(detail, "ref_principal_agency_page") {
				found = true
			}
			if strings.Contains(detail, "SCAN ref_principal") || strings.Contains(detail, "TEMP B-TREE") {
				t.Fatal(detail)
			}
		}
		if !found {
			t.Fatal("account directory index not selected")
		}
		return rows.Err()
	})
	if e != nil {
		t.Fatal(e)
	}
}
func TestVersionFiveDirectoryUpgradePreservesAccountsAndSnapshot(t *testing.T) {
	o := versionOne(t)
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	c, e := db.Conn(bg)
	if e != nil {
		t.Fatal(e)
	}
	for i, script := range []string{recoverySQL, identitySQL, accountsSQL, staffAccessSQL} {
		if e = upgradeStep(bg, c, i+2, script, Identity{DatabaseID: o.DatabaseID}, o.Environment); e != nil {
			t.Fatal(e)
		}
	}
	if _, e = c.ExecContext(bg, "INSERT INTO ref_agency VALUES(?,'fixture',1,1)", strings.Repeat("b", 32)); e != nil {
		t.Fatal(e)
	}
	if _, e = c.ExecContext(bg, "INSERT INTO ref_principal VALUES(?,?,'legacy-agent','',1,1,1)", strings.Repeat("c", 32), strings.Repeat("b", 32)); e != nil {
		t.Fatal(e)
	}
	_ = c.Close()
	_ = db.Close()
	if _, e = Open(bg, o); !errors.Is(e, ErrSchema) {
		t.Fatal("implicitly upgraded V5", e)
	}
	r, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "snapshots"))
	if e != nil || r.FromVersion != 5 || r.ToVersion != SchemaVersion {
		t.Fatal(r, e)
	}
	old, e := openDB(bg, r.BackupPath, true)
	if e != nil {
		t.Fatal(e)
	}
	defer old.Close()
	var version, n int
	if e = old.QueryRow("PRAGMA user_version").Scan(&version); e != nil || version != 5 {
		t.Fatal(version, e)
	}
	if e = old.QueryRow("SELECT count(*) FROM ref_principal").Scan(&n); e != nil || n != 1 {
		t.Fatal(n, e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if count(t, s, "ref_principal") != 1 || count(t, s, "ref_audit") != 1 {
		t.Fatal("upgrade changed existing facts")
	}
}
