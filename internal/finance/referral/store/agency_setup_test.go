//go:build unix

package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

type setupFixture struct {
	*staffFixture
	setup   *AgencySetup
	mandate string
	options Options
}

func agencySetupFixture(t *testing.T) *setupFixture {
	t.Helper()
	s, o := fixture(t)
	now := time.Now().Unix()
	entries := []StaffBootstrapEntry{}
	members := []SetupMember{}
	for i := 0; i < 4; i++ {
		subject := ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: int64(101 + i)}
		person := "setup-person-" + strconv.Itoa(i)
		entries = append(entries, StaffBootstrapEntry{Subject: subject, PersonID: person, Capabilities: setupActions, Agencies: nil, ValidFrom: now - 60, ValidUntil: now + 86400})
		if i < 3 {
			members = append(members, SetupMember{subject, person, setupActions})
		}
	}
	if _, e := s.BootstrapStaff(bg, "operator", "staff", "approved staff", StaffBootstrap{"staff-proof", "independent-owner", entries}); e != nil {
		t.Fatal(e)
	}
	issuer, e := NewStaffSessions(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	auth, e := ident.New(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	f := &setupFixture{staffFixture: &staffFixture{s: s, issuer: issuer, auth: auth, tokens: map[int64]SessionDelivery{}, monitors: map[int64]string{}}, options: o}
	f.setup, e = NewAgencySetup(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	r, e := s.Recovery(bg)
	if e != nil {
		t.Fatal(e)
	}
	out, e := s.InstallSetupMandate(bg, "operator", "mandate", "independent limited mandate", SetupMandate{DatabaseID: s.id.DatabaseID, Environment: s.id.Environment, RecoveryID: r.Incarnation, ApprovalRef: "setup-proof", ApprovedBy: "independent-owner", SiteID: "main", SourceEpoch: "e1", ValidFrom: now - 1, ValidUntil: now + 3600, MaxCases: 4, Members: members})
	if e != nil {
		t.Fatal(e)
	}
	f.mandate = out.Resource
	for i := 0; i < 4; i++ {
		f.login(t, int64(101+i))
	}
	return f
}
func (f *setupFixture) propose(t *testing.T, ref string) Outcome {
	t.Helper()
	out, e := f.setup.Propose(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), SetupProposal{Key: "propose-" + ref, Reason: "verified introduction", MandateID: f.mandate, BusinessRef: ref, Name: "synthetic agency " + ref, EvidenceRef: "intro-proof"})
	if e != nil {
		t.Fatal(e)
	}
	return out
}
func (f *setupFixture) approveCase(t *testing.T, id string) Outcome {
	t.Helper()
	out, e := f.setup.Approve(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), SetupApprovalRequest{Key: "approve-" + id, Reason: "independent decision", CaseID: id, EvidenceRef: "approval-proof", ExpectedCase: 1})
	if e != nil {
		t.Fatal(e)
	}
	return out
}
func (f *setupFixture) create(t *testing.T, ref string) (Outcome, Outcome) {
	t.Helper()
	c := f.propose(t, ref)
	a := f.approveCase(t, c.Resource)
	out, e := f.setup.Execute(bg, f.tokens[103].Token, f.proof(t, 103, ident.Grant), "execute-"+a.Resource, "execute exact decision", a.Resource)
	if e != nil {
		t.Fatal(e)
	}
	return c, out
}
func (f *setupFixture) firstScope(t *testing.T, caseID string, target int64) Outcome {
	t.Helper()
	st := f.person(t, target)
	out, e := f.setup.Approve(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), SetupApprovalRequest{Key: "scope-" + caseID, Reason: "explicit first range", CaseID: caseID, TargetID: st.ID, EvidenceRef: "first-scope-proof", ExpectedCase: 3, ExpectedGrant: st.Grant, ExpectedCredential: st.Credential})
	if e != nil {
		t.Fatal(e)
	}
	return out
}

func TestAgencySetupEmptyStartTwoAgenciesAndFirstScope(t *testing.T) {
	f := agencySetupFixture(t)
	if count(t, f.s, "ref_agency") != 0 {
		t.Fatal("not an empty agency baseline")
	}
	caseA, a := f.create(t, "A")
	_, b := f.create(t, "B")
	if a.Resource == b.Resource || count(t, f.s, "ref_agency") != 2 {
		t.Fatal(a, b)
	}
	for _, uid := range []int64{101, 102, 103} {
		page, e := f.s.Agencies(bg, f.tokens[uid].Token, f.proof(t, uid, ident.Read), "", 25)
		if e != nil || len(page.Items) != 0 {
			t.Fatal("creation granted directory", uid, page, e)
		}
	}
	before := f.person(t, 101)
	approval := f.firstScope(t, caseA.Resource, 101)
	if f.person(t, 101) != before {
		t.Fatal("approval applied scope")
	}
	out, e := f.setup.Execute(bg, f.tokens[103].Token, f.proof(t, 103, ident.Grant), "scope-execute", "independent grant", approval.Resource)
	if e != nil || out.Resource != before.ID {
		t.Fatal(out, e)
	}
	if _, e = f.auth.AuthorizeStaff(bg, f.tokens[101].Token, f.monitors[101], ident.Read); e == nil {
		t.Fatal("old session survived scope grant")
	}
	f.login(t, 101)
	page, e := f.s.Agencies(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), "", 25)
	if e != nil || len(page.Items) != 1 || page.Items[0].ID != a.Resource {
		t.Fatal(page, e)
	}
	after := f.person(t, 101)
	if before.Caps != after.Caps || before.ValidFrom != after.ValidFrom || before.ValidUntil != after.ValidUntil || after.Grant != before.Grant+1 || after.Credential != before.Credential+1 {
		t.Fatal("first scope changed more than approved", before, after)
	}
	replay, e := f.setup.Execute(bg, f.tokens[103].Token, f.proof(t, 103, ident.Grant), "scope-execute", "independent grant", approval.Resource)
	if e != nil || !replay.Replayed || replay.Resource != out.Resource {
		t.Fatal(replay, e)
	}
	if _, e = f.setup.Execute(bg, f.tokens[103].Token, f.proof(t, 103, ident.Grant), "scope-new-key", "cannot repeat", approval.Resource); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
}
func TestAgencySetupRequiresThreePeopleAndExactVersions(t *testing.T) {
	f := agencySetupFixture(t)
	c := f.propose(t, "A")
	if _, e := f.setup.Approve(bg, f.tokens[101].Token, f.proof(t, 101, ident.Approve), SetupApprovalRequest{Key: "self", Reason: "self approval denied", CaseID: c.Resource, EvidenceRef: "proof", ExpectedCase: 1}); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal(e)
	}
	approval := f.approveCase(t, c.Resource)
	for _, uid := range []int64{101, 102, 104} {
		if _, e := f.setup.Execute(bg, f.tokens[uid].Token, f.proof(t, uid, ident.Grant), "invalid-"+strconv.FormatInt(uid, 10), "separation", approval.Resource); !errors.Is(e, ident.ErrForbidden) {
			t.Fatal(uid, e)
		}
	}
	if count(t, f.s, "ref_agency") != 0 {
		t.Fatal("invalid execution created an agency")
	}
	if _, e := f.setup.Execute(bg, f.tokens[103].Token, f.proof(t, 103, ident.Grant), "valid", "independent", approval.Resource); e != nil {
		t.Fatal(e)
	}
	st := f.person(t, 102)
	if _, e := f.setup.Approve(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), SetupApprovalRequest{Key: "self-target", Reason: "no self grants", CaseID: c.Resource, TargetID: st.ID, EvidenceRef: "proof", ExpectedCase: 3, ExpectedGrant: st.Grant, ExpectedCredential: st.Credential}); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal(e)
	}
	st = f.person(t, 101)
	if _, e := f.setup.Approve(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), SetupApprovalRequest{Key: "stale", Reason: "stale version", CaseID: c.Resource, TargetID: st.ID, EvidenceRef: "proof", ExpectedCase: 3, ExpectedGrant: 99, ExpectedCredential: st.Credential}); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
}
func TestAgencySetupRevocationExpiryAndRecoveryFence(t *testing.T) {
	for _, kind := range []string{"approval", "mandate", "expiry", "recovery", "source"} {
		t.Run(kind, func(t *testing.T) {
			f := agencySetupFixture(t)
			c := f.propose(t, "A")
			app := f.approveCase(t, c.Resource)
			proof := f.proof(t, 103, ident.Grant)
			switch kind {
			case "approval":
				if _, e := f.setup.RevokeApproval(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), "revoke", "withdraw approval", app.Resource); e != nil {
					t.Fatal(e)
				}
			case "mandate":
				if _, e := f.setup.RevokeMandate(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), "revoke", "withdraw commissioning", f.mandate); e != nil {
					t.Fatal(e)
				}
			case "expiry":
				f.setup.now = func() time.Time { return time.Now().Add(2 * time.Hour) }
			case "source":
				f.setup.authority = staffAuthorityFunc(func(_ context.Context, s ident.Subject) (ident.Qualification, error) {
					return ident.Qualification{Subject: s, Enabled: false, Role: 100, AuthVersion: 8}, nil
				})
			case "recovery":
				r, e := f.s.Recovery(bg)
				if e != nil {
					t.Fatal(e)
				}
				if _, e = f.s.BeginRecovery(bg, "operator", "recovery", "restore fence", RecoveryRequest{r.Incarnation, r.Epoch, "restore-proof"}); e != nil {
					t.Fatal(e)
				}
			}
			if _, e := f.setup.Execute(bg, f.tokens[103].Token, proof, "execute", "must reject", app.Resource); e == nil {
				t.Fatal("executed invalid authority")
			}
			if count(t, f.s, "ref_agency") != 0 {
				t.Fatal("partial agency")
			}
		})
	}
}
func TestAgencySetupConcurrentReplayAndAuditRollback(t *testing.T) {
	f := agencySetupFixture(t)
	c := f.propose(t, "A")
	app := f.approveCase(t, c.Resource)
	var wg sync.WaitGroup
	outs := make(chan Outcome, 2)
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, e := f.auth.AuthorizeStaff(bg, f.tokens[103].Token, f.monitors[103], ident.Grant)
			if e != nil {
				errs <- e
				return
			}
			out, e := f.setup.Execute(bg, f.tokens[103].Token, p, "same-command", "exact duplicate", app.Resource)
			outs <- out
			errs <- e
		}()
	}
	wg.Wait()
	close(outs)
	close(errs)
	for e := range errs {
		if e != nil && !errors.Is(e, ErrBusy) {
			t.Fatal(e)
		}
	}
	var resource string
	for o := range outs {
		if o.Resource == "" {
			continue
		}
		if resource != "" && o.Resource != resource {
			t.Fatal("duplicate result")
		}
		resource = o.Resource
	}
	if count(t, f.s, "ref_agency") != 1 {
		t.Fatal("double agency")
	}
	replayed, e := f.setup.Execute(bg, f.tokens[103].Token, f.proof(t, 103, ident.Grant), "same-command", "exact duplicate", app.Resource)
	if e != nil || !replayed.Replayed || replayed.Resource != resource {
		t.Fatal("busy caller cannot reconcile the original command", replayed, e)
	}
	c = f.propose(t, "B")
	app = f.approveCase(t, c.Resource)
	if e := f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "CREATE TRIGGER fail_setup_audit BEFORE INSERT ON ref_audit BEGIN SELECT RAISE(ABORT,'synthetic audit failure'); END")
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if _, e := f.setup.Execute(bg, f.tokens[103].Token, f.proof(t, 103, ident.Grant), "failed-write", "audit rollback", app.Resource); e == nil {
		t.Fatal("ignored audit failure")
	}
	if count(t, f.s, "ref_agency") != 1 || count(t, f.s, "ref_setup_agency") != 1 {
		t.Fatal("partial failed write")
	}
}
func TestAgencySetupVersionSixUpgradeAndSealedRoster(t *testing.T) {
	o := versionOne(t)
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	c, e := db.Conn(bg)
	if e != nil {
		t.Fatal(e)
	}
	for i, script := range migrationScripts()[1:6] {
		if e = upgradeStep(bg, c, i+2, script, Identity{DatabaseID: o.DatabaseID}, o.Environment); e != nil {
			t.Fatal(e)
		}
	}
	_ = c.Close()
	_ = db.Close()
	if _, e = Open(bg, o); !errors.Is(e, ErrSchema) {
		t.Fatal("implicit V6 upgrade", e)
	}
	out, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "snapshots"))
	if e != nil || out.FromVersion != 6 || out.ToVersion != SchemaVersion {
		t.Fatal(out, e)
	}
	backup, e := openDB(bg, out.BackupPath, true)
	if e != nil {
		t.Fatal(e)
	}
	defer backup.Close()
	var v int
	if e = backup.QueryRow("PRAGMA user_version").Scan(&v); e != nil || v != 6 {
		t.Fatal(v, e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if count(t, s, "ref_engine_lock") != 1 || count(t, s, "ref_setup_mandate") != 0 {
		t.Fatal("upgrade changed old facts")
	}
	f := agencySetupFixture(t)
	for _, stmt := range []string{"DELETE FROM ref_staff_bootstrap", "DELETE FROM ref_setup_seal", "UPDATE ref_setup_member SET actions=1", "UPDATE ref_setup_mandate SET max_cases=32"} {
		if e = f.s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, stmt); return e }); e == nil {
			t.Fatal("changed sealed evidence", stmt)
		}
	}
}

func TestAgencySetupReopenDoesNotImplicitlyGrantAndMandateDoesNotControlOldRights(t *testing.T) {
	f := agencySetupFixture(t)
	c, agency := f.create(t, "A")
	if e := f.s.Close(); e != nil {
		t.Fatal(e)
	}
	s, e := Open(bg, f.options)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	f.s = s
	f.setup, e = NewAgencySetup(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	f.auth, e = ident.New(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	f.issuer, e = NewStaffSessions(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	for _, uid := range []int64{101, 102, 103} {
		page, e := s.Agencies(bg, f.tokens[uid].Token, f.proof(t, uid, ident.Read), "", 25)
		if e != nil || len(page.Items) != 0 {
			t.Fatal("reopen granted access", uid, page, e)
		}
	}
	app := f.firstScope(t, c.Resource, 101)
	if _, e = f.setup.Execute(bg, f.tokens[103].Token, f.proof(t, 103, ident.Grant), "first", "explicit scope", app.Resource); e != nil {
		t.Fatal(e)
	}
	f.login(t, 101)
	if _, e = f.setup.RevokeMandate(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), "revoke-root", "no future setup", f.mandate); e != nil {
		t.Fatal(e)
	}
	page, e := s.Agencies(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), "", 25)
	if e != nil || len(page.Items) != 1 || page.Items[0].ID != agency.Resource {
		t.Fatal("revoking setup erased normal rights", page, e)
	}
	if _, e = f.setup.Propose(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), SetupProposal{Key: "after-revoke", Reason: "must deny", MandateID: f.mandate, BusinessRef: "B", Name: "B", EvidenceRef: "proof"}); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal(e)
	}
}
func TestAgencySetupScopeWriteFailuresRollBackEntireGrant(t *testing.T) {
	for _, table := range []string{"ref_scope", "ref_scope_agency", "ref_grant_rev", "ref_grant_validity", "ref_staff", "ref_setup_approval", "ref_audit"} {
		t.Run(table, func(t *testing.T) {
			f := agencySetupFixture(t)
			c, _ := f.create(t, "A")
			app := f.firstScope(t, c.Resource, 101)
			before := f.person(t, 101)
			oldScopes := count(t, f.s, "ref_scope")
			oldGrants := count(t, f.s, "ref_grant_rev")
			action := "INSERT"
			if table == "ref_staff" || table == "ref_setup_approval" {
				action = "UPDATE"
			}
			if e := f.s.write(bg, func(c *sql.Conn) error {
				_, e := c.ExecContext(bg, "CREATE TRIGGER fail_setup_write BEFORE "+action+" ON "+table+" BEGIN SELECT RAISE(ABORT,'synthetic write failure'); END")
				return e
			}); e != nil {
				t.Fatal(e)
			}
			if _, e := f.setup.Execute(bg, f.tokens[103].Token, f.proof(t, 103, ident.Grant), "scope-fail", "all or nothing", app.Resource); e == nil {
				t.Fatal("write failure accepted")
			}
			if f.person(t, 101) != before || count(t, f.s, "ref_scope") != oldScopes || count(t, f.s, "ref_grant_rev") != oldGrants {
				t.Fatal("partial grant")
			}
			if _, e := f.auth.AuthorizeStaff(bg, f.tokens[101].Token, f.monitors[101], ident.Read); e != nil {
				t.Fatal("rolled-back grant invalidated old session", e)
			}
			var state string
			if e := f.s.Read(bg, func(tx *sql.Tx) error {
				return tx.QueryRow("SELECT state FROM ref_setup_approval WHERE id=?", app.Resource).Scan(&state)
			}); e != nil || state != "approved" {
				t.Fatal(state, e)
			}
		})
	}
}
func TestAgencySetupConcurrentScopeReplayAndImmutableBusinessKey(t *testing.T) {
	f := agencySetupFixture(t)
	c, _ := f.create(t, "A")
	app := f.firstScope(t, c.Resource, 101)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, e := f.auth.AuthorizeStaff(bg, f.tokens[103].Token, f.monitors[103], ident.Grant)
			if e == nil {
				_, e = f.setup.Execute(bg, f.tokens[103].Token, p, "scope-race", "same command", app.Resource)
			}
			errs <- e
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil && !errors.Is(e, ErrBusy) {
			t.Fatal(e)
		}
	}
	if f.person(t, 101).Grant != 2 {
		t.Fatal("replayed scope incremented grant")
	}
	if replay, e := f.setup.Execute(bg, f.tokens[103].Token, f.proof(t, 103, ident.Grant), "scope-race", "same command", app.Resource); e != nil || !replay.Replayed {
		t.Fatal("busy scope caller cannot reconcile", replay, e)
	}
	if _, e := f.setup.Execute(bg, f.tokens[103].Token, f.proof(t, 103, ident.Grant), "scope-race", "different input reason", app.Resource); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	f.login(t, 101)
	other := f.propose(t, "A-duplicate")
	if e := f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "UPDATE ref_setup_case SET business_ref='A' WHERE id=?", other.Resource)
		return e
	}); e == nil {
		t.Fatal("edited immutable proposal")
	}
	if _, e := f.setup.Propose(bg, f.tokens[104].Token, f.proof(t, 104, ident.Manage), SetupProposal{Key: "outsider", Reason: "not a member", MandateID: f.mandate, BusinessRef: "C", Name: "C", EvidenceRef: "proof"}); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal(e)
	}
}
