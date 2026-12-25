//go:build unix

package store

import (
	"database/sql"
	"errors"
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func TestStaffDirectoryScopesPagesAndFreshProof(t *testing.T) {
	f := staffAccessFixture(t)
	seen := map[string]bool{}
	after := ""
	for {
		page, e := f.s.StaffDirectory(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), ident.Grant, after, 1)
		if e != nil {
			t.Fatal(e)
		}
		for _, p := range page.Items {
			if seen[p.ID] || p.UserID < 101 || p.UserID > 104 || p.SiteID != "main" || p.SourceEpoch != "e1" || len(p.Agencies) != 1 || p.Agencies[0] != strings.Repeat("b", 32) {
				t.Fatal(p)
			}
			seen[p.ID] = true
		}
		if page.Next == "" {
			break
		}
		after = page.Next
	}
	if len(seen) != 4 {
		t.Fatal("incomplete directory", seen)
	}
	empty, e := f.s.StaffDirectory(bg, f.tokens[105].Token, f.proof(t, 105, ident.Approve), ident.Approve, "", 25)
	if e != nil || len(empty.Items) != 0 {
		t.Fatal("empty scope global staff", e, empty)
	}
	stale := f.proof(t, 101, ident.Grant)
	if e = f.s.RevokeStaffBound(bg, f.monitors[101], f.tokens[101].Token); e != nil {
		t.Fatal(e)
	}
	if _, e = f.s.StaffDirectory(bg, f.tokens[101].Token, stale, ident.Grant, "", 25); e == nil {
		t.Fatal("revoked proof read staff")
	}
}
func TestStaffGrantDetailsRequiresFullOldAndNewScope(t *testing.T) {
	f := staffAccessFixture(t)
	in := f.request(t, 103)
	out := f.approve(t, in)
	d, e := f.s.GrantDetails(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), ident.Grant, out.Resource)
	if e != nil || d.TargetID != in.StaffID || d.State != "approved" || len(d.Agencies) != 1 {
		t.Fatal(d, e)
	}
	if _, e = f.s.GrantDetails(bg, f.tokens[105].Token, f.proof(t, 105, ident.Approve), ident.Approve, out.Resource); !errors.Is(e, ErrNotFound) {
		t.Fatal("other approver read", e)
	}
	if _, e = f.s.GrantDetails(bg, f.tokens[106].Token, f.proof(t, 106, ident.Grant), ident.Grant, out.Resource); !errors.Is(e, ErrNotFound) {
		t.Fatal("outside scope read", e)
	}
	if _, e = f.s.GrantDetails(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), ident.Approve, out.Resource); e != nil {
		t.Fatal("owner cannot inspect", e)
	}
	if _, e = f.s.StaffDirectory(bg, f.tokens[103].Token, f.proof(t, 103, ident.Read), ident.Read, "", 25); !errors.Is(e, ErrInvalid) {
		t.Fatal("read alone", e)
	}
}

func TestStaffDirectoryRejectsDifferentSourceAndInvalidPages(t *testing.T) {
	f := staffAccessFixture(t)
	original := f.person(t, 103)
	otherID := strings.Repeat("e", 32)
	if e := f.s.write(bg, func(c *sql.Conn) error {
		for _, stmt := range []string{
			`INSERT INTO ref_staff SELECT ?,'hk',source_epoch,user_id,person_id,enabled,grant_revision,credential_revision FROM ref_staff WHERE id=?`,
			`INSERT INTO ref_grant_rev SELECT ?,revision,capabilities,scope_ref,actor,reason FROM ref_grant_rev WHERE staff_id=?`,
			`INSERT INTO ref_grant_validity SELECT ?,revision,scope_ref,valid_from,valid_until,approval_ref,approved_by FROM ref_grant_validity WHERE staff_id=?`,
		} {
			if _, e := c.ExecContext(bg, stmt, otherID, original.ID); e != nil {
				return e
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	page, e := f.s.StaffDirectory(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), ident.Grant, "", 25)
	if e != nil || len(page.Items) != 4 {
		t.Fatal(page, e)
	}
	if e = f.s.CheckStaffTarget(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), ident.Approve, otherID); !errors.Is(e, ErrNotFound) {
		t.Fatal("cross-source target", e)
	}
	for _, input := range []struct {
		after string
		limit int
	}{{"", 0}, {"", 101}, {"bad", 25}} {
		if _, e = f.s.StaffDirectory(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), ident.Grant, input.after, input.limit); !errors.Is(e, ErrInvalid) {
			t.Fatal(input, e)
		}
	}
}
