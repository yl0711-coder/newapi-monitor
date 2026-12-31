//go:build unix

package store

import (
	"context"
	"database/sql"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type contractFixture struct {
	*staffFixture
	contracts *ContractTerms
	options   Options
}

func contractFixtureFor(t *testing.T) *contractFixture {
	return contractFixtureAgencies(t, false)
}
func contractFixtureAgencies(t *testing.T, multiple bool, extra ...ident.Capability) *contractFixture {
	return contractFixtureEnvironment(t, multiple, "synthetic", extra...)
}
func contractFixtureEnvironment(t *testing.T, multiple bool, environment string, extra ...ident.Capability) *contractFixture {
	t.Helper()
	s, options := fixtureEnvironment(t, environment)
	agency := strings.Repeat("b", 32)
	if e := s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "INSERT INTO ref_agency VALUES(?,'synthetic partner',1,1)", agency)
		if e == nil && multiple {
			_, e = c.ExecContext(bg, "INSERT INTO ref_agency VALUES(?,'second synthetic partner',1,1)", strings.Repeat("c", 32))
		}
		return e
	}); e != nil {
		t.Fatal(e)
	}
	now := time.Now().Unix()
	entries := []StaffBootstrapEntry{}
	for i := 0; i < 4; i++ {
		agencies := []string{agency}
		if i == 3 {
			agencies = nil
		}
		if multiple {
			if i < 2 {
				agencies = append(agencies, strings.Repeat("c", 32))
			}
			if i == 3 {
				agencies = []string{strings.Repeat("c", 32)}
			}
		}
		person := []string{"author", "approver", "author", "outsider"}[i]
		caps := ident.Read | ident.Manage | ident.Approve
		for _, e := range extra {
			caps |= e
		}
		entries = append(entries, StaffBootstrapEntry{ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: int64(101 + i)}, person, caps, agencies, now - 60, now + 86400})
	}
	if _, e := s.BootstrapStaff(bg, "operator", "roster", "approved synthetic staff", StaffBootstrap{"roster-proof", "owner", entries}); e != nil {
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
	service, e := NewContractTerms(s, testAuthority{}, "main", "e1")
	if e != nil {
		t.Fatal(e)
	}
	f := &contractFixture{&staffFixture{s: s, issuer: issuer, auth: auth, tokens: map[int64]SessionDelivery{}, monitors: map[int64]string{}}, service, options}
	for i := 0; i < 4; i++ {
		f.login(t, int64(101+i))
	}
	return f
}
func termDay(t *testing.T, s string) int64 {
	t.Helper()
	v, e := terms.ParseDay(s, false)
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func contractProposal(t *testing.T, key string, base, rate int64) DefaultProposal {
	t.Helper()
	return DefaultProposal{Key: key, Reason: "explicit synthetic terms", AgencyID: strings.Repeat("b", 32), EvidenceRef: "synthetic-signed-evidence", ExpectedRevision: base, Intervals: []terms.Interval{{From: termDay(t, "2026-11-01"), Until: terms.EndOfTime, Method: terms.Paid, RateBPS: rate, PolicyRef: "synthetic-only-policy", AgreementRef: "synthetic-contract"}}}
}
func (f *contractFixture) propose(t *testing.T, in DefaultProposal) Outcome {
	t.Helper()
	out, e := f.contracts.ProposeDefault(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in)
	if e != nil {
		t.Fatal(e)
	}
	return out
}
func (f *contractFixture) approve(t *testing.T, id string) Outcome {
	t.Helper()
	out, e := f.contracts.Approve(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), TermDecision{"approve-" + id, "independent approval", id, "approval-evidence"})
	if e != nil {
		t.Fatal(e)
	}
	return out
}
func (f *contractFixture) activate(t *testing.T, id string) Outcome {
	t.Helper()
	out, e := f.contracts.Activate(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), "activate-"+id, "activate exact terms", id)
	if e != nil {
		t.Fatal(e)
	}
	return out
}
func TestContractDefaultPersistentApprovalAndHistory(t *testing.T) {
	f := contractFixtureFor(t)
	agency := strings.Repeat("b", 32)
	page, e := f.contracts.Defaults(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), agency, 0, 1)
	if e != nil || page.HeadRevision != 0 || len(page.Items) != 0 {
		t.Fatal(page, e)
	}
	a := f.propose(t, contractProposal(t, "default-a", 0, 800))
	f.approve(t, a.Resource)
	page, e = f.contracts.Defaults(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), agency, 0, 1)
	if e != nil || page.HeadID != "" {
		t.Fatal("approval prematurely activated", page, e)
	}
	f.activate(t, a.Resource)
	b := f.propose(t, contractProposal(t, "default-b", 1, 1000))
	f.approve(t, b.Resource)
	f.activate(t, b.Resource)
	page, e = f.contracts.Defaults(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), agency, 0, 1)
	if e != nil || page.HeadID != b.Resource || page.HeadRevision != 2 || len(page.Items) != 1 || page.Next != 2 {
		t.Fatal(page, e)
	}
	older, e := f.contracts.Defaults(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), agency, page.Next, 1)
	if e != nil || len(older.Items) != 1 || older.Items[0].ID != a.Resource || older.Next != 0 {
		t.Fatal(older, e)
	}
	r, e := f.contracts.Revision(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), a.Resource)
	if e != nil || r.Intervals[0].RateBPS != 800 || r.Approval.State != "used" {
		t.Fatal(r, e)
	}
	replay := f.activate(t, b.Resource)
	if !replay.Replayed {
		t.Fatal(replay)
	}
	// Reopen the on-disk store and reissue credentials; no cached contracts.
	o := f.options
	if e = f.s.Close(); e != nil {
		t.Fatal(e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	f.s = s
	f.issuer.s = s
	f.auth, e = ident.New(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	f.contracts, e = NewContractTerms(s, testAuthority{}, "main", "e1")
	if e != nil {
		t.Fatal(e)
	}
	f.login(t, 101)
	current, e := f.contracts.Revision(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), b.Resource)
	if e != nil || current.Intervals[0].RateBPS != 1000 || current.PreviousID != a.Resource {
		t.Fatal(current, e)
	}
}
func TestContractPermissionsCASAndReplay(t *testing.T) {
	f := contractFixtureFor(t)
	in := contractProposal(t, "first", 0, 800)
	a := f.propose(t, in)
	out, e := f.contracts.ProposeDefault(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in)
	if e != nil || !out.Replayed || out.Resource != a.Resource {
		t.Fatal(out, e)
	}
	in.Intervals[0].RateBPS = 900
	if _, e = f.contracts.ProposeDefault(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	for _, uid := range []int64{101, 103, 104} {
		if _, e = f.contracts.Approve(bg, f.tokens[uid].Token, f.proof(t, uid, ident.Approve), TermDecision{"invalid", "cannot self approve", a.Resource, "evidence"}); !errors.Is(e, ident.ErrForbidden) {
			t.Fatal(uid, e)
		}
	}
	if _, e = f.contracts.Activate(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), "early", "no approval", a.Resource); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
	b := f.propose(t, contractProposal(t, "competing", 0, 1000))
	f.approve(t, a.Resource)
	f.approve(t, b.Resource)
	f.activate(t, a.Resource)
	if _, e = f.contracts.Activate(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), "stale-head", "old expected head", b.Resource); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	if _, e = f.contracts.ProposeDefault(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), contractProposal(t, "stale-propose", 0, 1000)); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	for _, read := range []bool{false, true} {
		var e error
		if read {
			_, e = f.contracts.Revision(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read), a.Resource)
		} else {
			_, e = f.contracts.ProposeDefault(bg, f.tokens[104].Token, f.proof(t, 104, ident.Manage), contractProposal(t, "no-scope", 1, 900))
		}
		if !errors.Is(e, ident.ErrForbidden) {
			t.Fatal(read, e)
		}
	}
}
func TestContractApprovalFences(t *testing.T) {
	for _, kind := range []string{"revoke", "approver-disabled", "approver-version", "source-version", "source-unavailable", "recovery", "agency-paused", "qualification-expired", "real-policy-unset"} {
		t.Run(kind, func(t *testing.T) {
			f := contractFixtureFor(t)
			a := f.propose(t, contractProposal(t, "first", 0, 800))
			f.approve(t, a.Resource)
			switch kind {
			case "revoke":
				if _, e := f.contracts.RevokeApproval(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), "revoke", "withdraw approval", a.Resource); e != nil {
					t.Fatal(e)
				}
			case "approver-disabled", "approver-version":
				if e := f.s.write(bg, func(c *sql.Conn) error {
					query := "UPDATE ref_staff SET enabled=0,credential_revision=credential_revision+1 WHERE user_id=102"
					if kind == "approver-version" {
						query = "UPDATE ref_staff SET credential_revision=credential_revision+1 WHERE user_id=102"
					}
					_, e := c.ExecContext(bg, query)
					return e
				}); e != nil {
					t.Fatal(e)
				}
			case "source-version", "source-unavailable":
				f.contracts.authority = staffAuthorityFunc(func(_ context.Context, s ident.Subject) (ident.Qualification, error) {
					if kind == "source-unavailable" {
						return ident.Qualification{}, errors.New("unavailable")
					}
					return ident.Qualification{Subject: s, Enabled: true, Role: 100, AuthVersion: 8}, nil
				})
			case "recovery":
				if e := f.s.write(bg, func(c *sql.Conn) error {
					_, e := c.ExecContext(bg, "UPDATE ref_recovery SET incarnation=? WHERE singleton=1", strings.Repeat("f", 32))
					return e
				}); e != nil {
					t.Fatal(e)
				}
			case "agency-paused":
				if e := f.s.write(bg, func(c *sql.Conn) error {
					_, e := c.ExecContext(bg, "UPDATE ref_agency SET enabled=0,revision=revision+1")
					return e
				}); e != nil {
					t.Fatal(e)
				}
			case "qualification-expired":
				start := time.Now()
				calls := 0
				f.contracts.now = func() time.Time {
					calls++
					if calls > 1 {
						return start.Add(2 * time.Second)
					}
					return start
				}
			case "real-policy-unset":
				f.s.id.Environment = "real"
			}
			// Recovery changes can already invalidate the caller, which is correct.
			p, e := f.auth.AuthorizeStaff(bg, f.tokens[101].Token, f.monitors[101], ident.Manage)
			if e == nil {
				_, e = f.contracts.Activate(bg, f.tokens[101].Token, p, "activate", "must not activate", a.Resource)
			}
			if e == nil {
				t.Fatal("invalid approval activated")
			}
			var n int
			if e := f.s.Read(bg, func(tx *sql.Tx) error { return tx.QueryRow("SELECT count(*) FROM ref_timeline_head").Scan(&n) }); e != nil || n != 0 {
				t.Fatal(n, e)
			}
		})
	}
}
func TestContractAtomicAuditAndConcurrentHead(t *testing.T) {
	for _, action := range []string{"terms.propose-default", "terms.approve", "terms.activate", "terms.revoke-approval"} {
		t.Run(action, func(t *testing.T) {
			f := contractFixtureFor(t)
			var id string
			if action != "terms.propose-default" {
				id = f.propose(t, contractProposal(t, "first", 0, 800)).Resource
			}
			if action == "terms.activate" || action == "terms.revoke-approval" {
				f.approve(t, id)
			}
			tables := []string{"ref_timeline_key", "ref_timeline_rev", "ref_timeline_interval", "ref_timeline_approval", "ref_timeline_head", "ref_dedup", "ref_audit"}
			before := []int{}
			for _, table := range tables {
				before = append(before, count(t, f.s, table))
			}
			if e := f.s.write(bg, func(c *sql.Conn) error {
				_, e := c.ExecContext(bg, `CREATE TRIGGER fail_contract_audit BEFORE INSERT ON ref_audit WHEN NEW.action='`+action+`' BEGIN SELECT RAISE(ABORT,'injected'); END;`)
				return e
			}); e != nil {
				t.Fatal(e)
			}
			var e error
			switch action {
			case "terms.propose-default":
				_, e = f.contracts.ProposeDefault(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), contractProposal(t, "fail", 0, 800))
			case "terms.approve":
				_, e = f.contracts.Approve(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), TermDecision{"fail", "audit fails", id, "evidence"})
			case "terms.activate":
				_, e = f.contracts.Activate(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), "fail", "audit fails", id)
			case "terms.revoke-approval":
				_, e = f.contracts.RevokeApproval(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), "fail", "audit fails", id)
			}
			if e == nil {
				t.Fatal("fault ignored")
			}
			after := []int{}
			for _, table := range tables {
				after = append(after, count(t, f.s, table))
			}
			if !reflect.DeepEqual(before, after) {
				t.Fatal(before, after)
			}
			if id != "" && (action == "terms.activate" || action == "terms.revoke-approval") {
				var app TermApproval
				if e = f.s.Read(bg, func(tx *sql.Tx) error { var e error; app, e = readTermApproval(bg, tx, id); return e }); e != nil || app.State != "approved" {
					t.Fatal(app, e)
				}
			}
		})
	}
	f := contractFixtureFor(t)
	a := f.propose(t, contractProposal(t, "A", 0, 800))
	b := f.propose(t, contractProposal(t, "B", 0, 1000))
	f.approve(t, a.Resource)
	f.approve(t, b.Resource)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, id := range []string{a.Resource, b.Resource} {
		p := f.proof(t, 101, ident.Manage)
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			_, e := f.contracts.Activate(context.Background(), f.tokens[101].Token, p, "concurrent-"+id, "competing heads", id)
			errs <- e
		}(id)
	}
	wg.Wait()
	close(errs)
	success := 0
	for e := range errs {
		if e == nil {
			success++
		} else if !errors.Is(e, ErrBusy) && !errors.Is(e, ErrConflict) {
			t.Fatal(e)
		}
	}
	if success != 1 || count(t, f.s, "ref_timeline_head") != 1 {
		t.Fatal(success)
	}
}

func TestContractMutationsDuringApproverQualification(t *testing.T) {
	for _, kind := range []string{"approval-revoked", "approver-credential-changed", "competing-head", "caller-credential-changed"} {
		t.Run(kind, func(t *testing.T) {
			f := contractFixtureFor(t)
			a := f.propose(t, contractProposal(t, "first", 0, 800))
			f.approve(t, a.Resource)
			var other string
			if kind == "competing-head" {
				other = f.propose(t, contractProposal(t, "other", 0, 1000)).Resource
				f.approve(t, other)
			}
			f.contracts.authority = staffAuthorityFunc(func(_ context.Context, s ident.Subject) (ident.Qualification, error) {
				switch kind {
				case "approval-revoked":
					if _, e := f.contracts.RevokeApproval(bg, f.tokens[102].Token, f.proof(t, 102, ident.Approve), "race-revoke", "withdraw during qualification", a.Resource); e != nil {
						t.Fatal(e)
					}
				case "approver-credential-changed", "caller-credential-changed":
					uid := 102
					if kind == "caller-credential-changed" {
						uid = 101
					}
					if e := f.s.write(bg, func(c *sql.Conn) error {
						_, e := c.ExecContext(bg, "UPDATE ref_staff SET credential_revision=credential_revision+1 WHERE user_id=?", uid)
						return e
					}); e != nil {
						t.Fatal(e)
					}
				case "competing-head":
					fresh, e := NewContractTerms(f.s, testAuthority{}, "main", "e1")
					if e != nil {
						t.Fatal(e)
					}
					if _, e = fresh.Activate(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), "race-other", "activate competing revision", other); e != nil {
						t.Fatal(e)
					}
				}
				return ident.Qualification{Subject: s, Enabled: true, Role: 100, AuthVersion: 7}, nil
			})
			if _, e := f.contracts.Activate(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), "race-first", "must recheck after network", a.Resource); e == nil {
				t.Fatal("stale qualification activated")
			}
			var head string
			_ = f.s.Read(bg, func(tx *sql.Tx) error {
				return tx.QueryRow("SELECT revision_id FROM ref_timeline_head LIMIT 1").Scan(&head)
			})
			if head == a.Resource {
				t.Fatal("stale candidate became head")
			}
			if kind == "competing-head" && head != other {
				t.Fatal(head)
			}
		})
	}
}
