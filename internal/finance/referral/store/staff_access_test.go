//go:build unix

package store

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

type staffAuthorityFunc func(context.Context, ident.Subject) (ident.Qualification, error)

func (f staffAuthorityFunc) Qualify(ctx context.Context, s ident.Subject) (ident.Qualification, error) {
	return f(ctx, s)
}

type staffFixture struct {
	s        *Store
	access   *StaffAccess
	issuer   *StaffSessions
	auth     *ident.Service
	tokens   map[int64]SessionDelivery
	monitors map[int64]string
}

func staffAccessFixture(t *testing.T) *staffFixture {
	t.Helper()
	s, _ := fixture(t)
	if e := s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "INSERT INTO ref_agency VALUES(?,'fixture agency',1,1)", strings.Repeat("b", 32))
		return e
	}); e != nil {
		t.Fatal(e)
	}
	now := time.Now().Unix()
	entries := []StaffBootstrapEntry{}
	for i, caps := range []ident.Capability{ident.Read | ident.Grant, ident.Read | ident.Approve | ident.Grant, ident.Read | ident.Manage,
		ident.Read | ident.Manage, ident.Read | ident.Approve, ident.Read | ident.Grant} {
		person := "person-" + strconv.Itoa(i)
		if i == 3 {
			person = "person-2" // A second account is not another natural person.
		}
		agencies := []string{strings.Repeat("b", 32)}
		if i >= 4 {
			agencies = nil
		}
		entries = append(entries, StaffBootstrapEntry{ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: int64(101 + i)}, person, caps, agencies, now - 60, now + 86400})
	}
	if _, e := s.BootstrapStaff(bg, "offline-operator", "first-roster", "approved fixture", StaffBootstrap{"approved-roster", "independent-owner", entries}); e != nil {
		t.Fatal(e)
	}
	issuer, e := NewStaffSessions(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	access, e := NewStaffAccess(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	auth, e := ident.New(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	f := &staffFixture{s, access, issuer, auth, map[int64]SessionDelivery{}, map[int64]string{}}
	for i := range entries {
		f.login(t, int64(101+i))
	}
	return f
}

func (f *staffFixture) login(t *testing.T, uid int64) SessionDelivery {
	t.Helper()
	monitor, e := ident.NewToken()
	if e != nil {
		t.Fatal(e)
	}
	in := StaffLogin{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: uid}, SourceVersion: 7, Role: 100, MonitorToken: monitor, MonitorExpiresAt: time.Now().Add(12 * time.Hour)}
	out, e := f.issuer.Issue(bg, in)
	if e != nil {
		t.Fatal("staff login", e)
	}
	f.tokens[uid], f.monitors[uid] = out, monitor
	return out
}

func (f *staffFixture) person(t *testing.T, uid int64) staffState {
	t.Helper()
	var row staffState
	if e := f.s.Read(bg, func(tx *sql.Tx) error {
		var e error
		row, e = staffBySubject(bg, tx, ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: uid})
		return e
	}); e != nil {
		t.Fatal(e)
	}
	return row
}

func (f *staffFixture) proof(t *testing.T, uid int64, need ident.Capability) ident.Proof {
	t.Helper()
	p, e := f.auth.AuthorizeStaff(bg, f.tokens[uid].Token, f.monitors[uid], need)
	if e != nil {
		t.Fatal(e)
	}
	return p
}

func (f *staffFixture) request(t *testing.T, uid int64) StaffGrantRequest {
	p := f.person(t, uid)
	return StaffGrantRequest{"approve-" + strconv.FormatInt(uid, 10), "fixture approval", p.ID, "signed-decision", p.Grant, p.Credential,
		true, ident.Read, []string{strings.Repeat("b", 32)}, time.Now().Unix() - 10, time.Now().Add(time.Hour).Unix()}
}

func (f *staffFixture) approve(t *testing.T, in StaffGrantRequest) Outcome {
	t.Helper()
	out, e := f.access.ApproveGrant(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), in)
	if e != nil {
		t.Fatal(e)
	}
	return out
}

func TestStaffBootstrapIsAtomicAndSealed(t *testing.T) {
	s, _ := fixture(t)
	now := time.Now().Unix()
	in := StaffBootstrap{"approval", "another-person", []StaffBootstrapEntry{{ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 101}, "person-one", ident.Read | ident.Grant, nil, now - 1, now + 3600}}}
	first, e := s.BootstrapStaff(bg, "operator", "first", "verified roster", in)
	if e != nil {
		t.Fatal(e)
	}
	replay, e := s.BootstrapStaff(bg, "operator", "first", "verified roster", in)
	if e != nil || !replay.Replayed || first.Resource != replay.Resource || count(t, s, "ref_staff") != 1 || count(t, s, "ref_session") != 0 {
		t.Fatal("bootstrap replay", e)
	}
	if _, e = s.BootstrapStaff(bg, "operator", "second", "cannot rerun", in); !errors.Is(e, ErrConflict) {
		t.Fatal("bootstrap reopened", e)
	}
	if e = s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, "DELETE FROM ref_staff_bootstrap"); return e }); e == nil {
		t.Fatal("bootstrap seal removed")
	}
	other, _ := fixture(t)
	in.Entries[0].Agencies = []string{strings.Repeat("d", 32)} // Missing FK after scope insert.
	if _, e = other.BootstrapStaff(bg, "operator", "failed", "invalid roster", in); e == nil {
		t.Fatal("missing agency accepted")
	}
	for _, table := range []string{"ref_staff", "ref_staff_bootstrap", "ref_scope", "ref_grant_rev", "ref_audit", "ref_dedup"} {
		if count(t, other, table) != 0 {
			t.Fatal("partial bootstrap", table)
		}
	}
}

func TestStaffGrantApprovalApplyAndReplay(t *testing.T) {
	f := staffAccessFixture(t)
	in := f.request(t, 103)
	old := f.person(t, 103)
	approved := f.approve(t, in)
	if f.person(t, 103) != old {
		t.Fatal("approval changed permissions")
	}
	out, e := f.access.ApplyGrant(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), "apply", "approved change", approved.Resource)
	if e != nil || out.Resource != old.ID {
		t.Fatal(e)
	}
	current := f.person(t, 103)
	if current.Grant != old.Grant+1 || current.Credential != old.Credential+1 || current.Caps != ident.Read {
		t.Fatal("grant not atomically advanced")
	}
	if _, e = f.auth.AuthorizeStaff(bg, f.tokens[103].Token, f.monitors[103], ident.Read); e == nil {
		t.Fatal("old staff session revived")
	}
	again, e := f.access.ApplyGrant(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), "apply", "approved change", approved.Resource)
	if e != nil || !again.Replayed || again.Resource != out.Resource {
		t.Fatal("grant replay", e)
	}
	if _, e = f.access.ApplyGrant(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), "other-key", "cannot consume twice", approved.Resource); !errors.Is(e, ErrConflict) {
		t.Fatal("approval used twice", e)
	}
	f.login(t, 103)
	f.proof(t, 103, ident.Read)
	if _, e = f.auth.AuthorizeStaff(bg, f.tokens[103].Token, f.monitors[103], ident.Manage); e == nil {
		t.Fatal("new session inherited old capability")
	}
	// Already applied results require the executor's CURRENT permission, not
	// re-approval or another source lookup for the historical approver.
	f.access.authority = staffAuthorityFunc(func(context.Context, ident.Subject) (ident.Qualification, error) {
		t.Error("replay queried historical approver authority")
		return ident.Qualification{}, errors.New("source unavailable")
	})
	beforeAudit := count(t, f.s, "ref_audit")
	again, e = f.access.ApplyGrant(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), "apply", "approved change", approved.Resource)
	if e != nil || !again.Replayed || again.Resource != out.Resource || count(t, f.s, "ref_audit") != beforeAudit {
		t.Fatal("historical replay failed or rewrote state", e)
	}
}

func TestStaffGrantRejectsSelfAliasesSameApproverAndOutOfScope(t *testing.T) {
	f := staffAccessFixture(t)
	in := f.request(t, 102)
	if _, e := f.access.ApproveGrant(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), in); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("self approval", e)
	}
	in = f.request(t, 103)
	in.Agencies = nil
	if _, e := f.access.ApproveGrant(bg, f.tokens[105].Token, f.proof(t, 105, ident.Approve), in); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("new empty scope bypassed old scope", e)
	}
	approved := f.approve(t, in)
	if _, e := f.access.ApplyGrant(bg, f.tokens[102].Token, f.proof(t, 102, ident.Grant), "same-approver", "separate people", approved.Resource); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("approver executed own approval", e)
	}
	if _, e := f.access.ApplyGrant(bg, f.tokens[106].Token, f.proof(t, 106, ident.Grant), "outside", "scope check", approved.Resource); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("executor outside target scope", e)
	}
	// The second login belongs to the SAME natural person as the target.
	if e := f.s.write(bg, func(c *sql.Conn) error {
		id := f.person(t, 104).ID
		if _, e := c.ExecContext(bg, "INSERT INTO ref_grant_rev SELECT staff_id,2,?,scope_ref,actor,reason FROM ref_grant_rev WHERE staff_id=? AND revision=1", int64(ident.Read|ident.Grant), id); e != nil {
			return e
		}
		if _, e := c.ExecContext(bg, "INSERT INTO ref_grant_validity SELECT staff_id,2,scope_ref,valid_from,valid_until,approval_ref,approved_by FROM ref_grant_validity WHERE staff_id=? AND revision=1", id); e != nil {
			return e
		}
		_, e := c.ExecContext(bg, "UPDATE ref_staff SET grant_revision=2,credential_revision=2 WHERE id=?", id)
		return e
	}); e != nil {
		t.Fatal(e)
	}
	f.login(t, 104)
	if _, e := f.access.ApplyGrant(bg, f.tokens[104].Token, f.proof(t, 104, ident.Grant), "alias", "same person", approved.Resource); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("alias self grant", e)
	}
}

func TestStaffDisableThenEnableDoesNotRestoreIssuedSessions(t *testing.T) {
	f := staffAccessFixture(t)
	oldToken, oldMonitor := f.tokens[103].Token, f.monitors[103]
	for _, enabled := range []bool{false, true} {
		in := f.request(t, 103)
		in.Key = "approve-disabled-" + strconv.FormatBool(enabled)
		in.Enabled = enabled
		approved := f.approve(t, in)
		if _, e := f.access.ApplyGrant(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), "apply-disabled-"+strconv.FormatBool(enabled), "approved account state", approved.Resource); e != nil {
			t.Fatal(e)
		}
		if _, e := f.auth.AuthorizeStaff(bg, oldToken, oldMonitor, ident.Read); e == nil {
			t.Fatal("old staff session restored")
		}
	}
	f.login(t, 103)
	f.proof(t, 103, ident.Read)
}

func TestStaffGrantRevokedApprovalAndAuthorityChangeBlockApply(t *testing.T) {
	for _, fault := range []string{"revoked", "source-version", "source-disabled", "source-role", "source-error", "local-approver", "recovery"} {
		t.Run(fault, func(t *testing.T) {
			f := staffAccessFixture(t)
			approved := f.approve(t, f.request(t, 103))
			before := f.person(t, 103)
			proof := f.proof(t, 101, ident.Grant)
			if fault == "revoked" {
				if _, e := f.access.RevokeApproval(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), "revoke", "approval withdrawn", approved.Resource); e != nil {
					t.Fatal(e)
				}
			} else {
				f.access.authority = staffAuthorityFunc(func(ctx context.Context, s ident.Subject) (ident.Qualification, error) {
					q, _ := (testAuthority{}).Qualify(ctx, s)
					switch fault {
					case "source-version":
						q.AuthVersion++
					case "source-disabled":
						q.Enabled = false
					case "source-role":
						q.Role = 10
					case "source-error":
						return q, errors.New("synthetic authority unavailable")
					case "local-approver":
						id := f.person(t, 102).ID
						if e := f.s.write(bg, func(c *sql.Conn) error {
							_, e := c.ExecContext(bg, "UPDATE ref_staff SET enabled=0,credential_revision=credential_revision+1 WHERE id=?", id)
							return e
						}); e != nil {
							t.Fatal(e)
						}
					case "recovery":
						r, e := f.s.Recovery(bg)
						if e != nil {
							t.Fatal(e)
						}
						if _, e = f.s.BeginRecovery(bg, "operator", "recover", "fixture", RecoveryRequest{r.Incarnation, r.Epoch, "proof"}); e != nil {
							t.Fatal(e)
						}
					}
					return q, nil
				})
			}
			if _, e := f.access.ApplyGrant(bg, f.tokens[101].Token, proof, "apply", "must reject", approved.Resource); e == nil {
				t.Fatal("stale approval applied")
			}
			if f.person(t, 103) != before {
				t.Fatal("failed grant changed target")
			}
		})
	}
}

func TestStaffGrantConcurrentApplicationAndAuditRollback(t *testing.T) {
	f := staffAccessFixture(t)
	approved := f.approve(t, f.request(t, 103))
	proof := f.proof(t, 101, ident.Grant)
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, key := range []string{"one", "two"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, e := f.access.ApplyGrant(bg, f.tokens[101].Token, proof, key, "concurrent", approved.Resource)
			results <- e
		}()
	}
	wg.Wait()
	close(results)
	passed := 0
	for e := range results {
		if e == nil {
			passed++
		} else if !errors.Is(e, ErrBusy) && !errors.Is(e, ErrConflict) {
			t.Fatal(e)
		}
	}
	if passed != 1 || f.person(t, 103).Grant != 2 {
		t.Fatal("grant applied more than once")
	}
	other := f.approve(t, f.request(t, 104))
	before := f.person(t, 104)
	if e := f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "CREATE TRIGGER test_fail_grant_audit BEFORE INSERT ON ref_audit BEGIN SELECT RAISE(ABORT,'synthetic failure'); END")
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if _, e := f.access.ApplyGrant(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), "fail", "rollback", other.Resource); e == nil {
		t.Fatal("audit failure ignored")
	}
	if f.person(t, 104) != before {
		t.Fatal("partial grant")
	}
	if e := f.s.Read(bg, func(tx *sql.Tx) error {
		a, e := readGrantApproval(bg, tx, other.Resource)
		if e == nil && a.State != "approved" {
			t.Fatal("approval partially consumed")
		}
		return e
	}); e != nil {
		t.Fatal(e)
	}
}

func TestStaffIssuanceRequiresCredentialVersionAndRevokesMatchedPair(t *testing.T) {
	f := staffAccessFixture(t)
	before := count(t, f.s, "ref_session")
	in := StaffLogin{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 103}, SourceVersion: 0, Role: 100, MonitorToken: "new-unique-monitor-login", MonitorExpiresAt: time.Now().Add(2 * time.Hour)}
	if _, e := f.issuer.Issue(bg, in); e == nil || count(t, f.s, "ref_session") != before {
		t.Fatal("missing version filled from later read")
	}
	in.SourceVersion = 7
	in.PreviousMonitor, in.PreviousToken = f.monitors[103], f.tokens[103].Token
	out, e := f.issuer.Issue(bg, in)
	if e != nil || out.ExpiresAt.After(in.MonitorExpiresAt) {
		t.Fatal(e)
	}
	if _, e = f.auth.AuthorizeStaff(bg, f.tokens[103].Token, f.monitors[103], ident.Read); e == nil {
		t.Fatal("account switch kept previous finance session")
	}
	if e = f.issuer.CheckCSRF(bg, in.MonitorToken, out.Token, out.CSRF); e != nil {
		t.Fatal(e)
	}
	if e = f.issuer.CheckCSRF(bg, "other-monitor-login", out.Token, out.CSRF); e == nil {
		t.Fatal("session binding ignored")
	}
	if e = f.issuer.RevokeBound(bg, "other-monitor-login", out.Token); e != nil {
		t.Fatal(e)
	}
	if _, e = f.auth.AuthorizeStaff(bg, out.Token, in.MonitorToken, ident.Read); e != nil {
		t.Fatal("mismatched logout removed valid session", e)
	}
	if e = f.issuer.RevokeBound(bg, in.MonitorToken, out.Token); e != nil {
		t.Fatal(e)
	}
	if _, e = f.auth.AuthorizeStaff(bg, out.Token, in.MonitorToken, ident.Read); e == nil {
		t.Fatal("logout left session")
	}
}

// Closed browsers never log out, so a ninth sign-in must not lock staff out.
func TestStaffNinthSignInEndsOldestSessionOnly(t *testing.T) {
	f := staffAccessFixture(t)
	other := f.tokens[101]
	in := StaffLogin{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 103}, SourceVersion: 7, Role: 100, MonitorExpiresAt: time.Now().Add(2 * time.Hour)}
	var last SessionDelivery
	for i := range 8 { // The fixture already holds one session for 103.
		in.MonitorToken = "browser-" + strconv.Itoa(i)
		out, e := f.issuer.Issue(bg, in)
		if e != nil {
			t.Fatal("sign-in refused", i, e)
		}
		last = out
	}
	if _, e := f.auth.AuthorizeStaff(bg, f.tokens[103].Token, f.monitors[103], ident.Read); !errors.Is(e, ident.ErrUnauthenticated) {
		t.Fatal("oldest session still open", e)
	}
	if _, e := f.auth.AuthorizeStaff(bg, last.Token, in.MonitorToken, ident.Read); e != nil {
		t.Fatal("newest session unusable", e)
	}
	if _, e := f.auth.AuthorizeStaff(bg, other.Token, f.monitors[101], ident.Read); e != nil {
		t.Fatal("another manager was signed out", e)
	}
	var live int
	if e := f.s.Read(bg, func(tx *sql.Tx) error {
		return tx.QueryRow("SELECT count(*) FROM ref_session WHERE realm='staff' AND staff_id=?", f.person(t, 103).ID).Scan(&live)
	}); e != nil || live != 8 {
		t.Fatal("session budget", live, e)
	}
}

func TestStaffSourceRaceAndTypedNilFailClosed(t *testing.T) {
	f := staffAccessFixture(t)
	var missing staffAuthorityFunc
	if _, e := NewStaffAccess(f.s, missing); e == nil {
		t.Fatal("typed nil source")
	}
	if _, e := NewStaffSessions(f.s, missing); e == nil {
		t.Fatal("typed nil session source")
	}
	f.issuer.authority = staffAuthorityFunc(func(ctx context.Context, s ident.Subject) (ident.Qualification, error) {
		id := f.person(t, 103).ID
		if e := f.s.write(bg, func(c *sql.Conn) error {
			_, e := c.ExecContext(bg, "UPDATE ref_staff SET enabled=0,credential_revision=credential_revision+1 WHERE id=?", id)
			return e
		}); e != nil {
			t.Fatal(e)
		}
		return (testAuthority{}).Qualify(ctx, s)
	})
	before := count(t, f.s, "ref_session")
	if out, e := f.issuer.Issue(bg, StaffLogin{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 103}, SourceVersion: 7, Role: 100, MonitorToken: "new-login", MonitorExpiresAt: time.Now().Add(time.Hour)}); e == nil || out.Token != "" || count(t, f.s, "ref_session") != before {
		t.Fatal("revoked staff issued session", e)
	}
}
