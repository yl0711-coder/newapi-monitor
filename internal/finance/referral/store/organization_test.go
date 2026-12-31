//go:build unix

package store

import (
	"context"
	"database/sql"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
	"strings"
	"testing"
	"time"
)

func (f *contractFixture) observe(t *testing.T, group, base int64, name string, members []int64) OrganizationVersion {
	t.Helper()
	snapshot := source.DirectorySnapshot{DirectoryEpoch: "directory-e1", SiteID: "main", SourceEpoch: "e1", GroupID: group, Name: name, Members: members, ObservedAt: time.Now().Unix()}
	_, d, e := snapshot.Canonical()
	if e != nil {
		t.Fatal(e)
	}
	out, e := f.contracts.ObserveOrganization(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), OrganizationObservation{Key: "observe-" + d, Reason: "explicit observation not history", AgencyID: strings.Repeat("b", 32), EvidenceRef: "synthetic-directory-proof", ExpectedDigest: d, ExpectedRevision: base, Snapshot: snapshot})
	if e != nil {
		t.Fatal(e)
	}
	v, e := f.contracts.OrganizationVersion(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), out.Resource)
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func (f *contractFixture) proposal(t *testing.T, in TimelineProposal) TermRevision {
	t.Helper()
	out, e := f.contracts.ProposeTimeline(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in)
	if e != nil {
		t.Fatal(e)
	}
	v, e := f.contracts.Revision(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), out.Resource)
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func timelineInput(target TimelineTarget, org OrganizationVersion, key string, base int64, in []terms.Interval) TimelineProposal {
	return TimelineProposal{Key: key, Reason: "explicit synthetic agreement", EvidenceRef: "independent-business-evidence", Target: target, ExpectedRevision: base, DirectoryVersions: map[string]string{org.OrganizationID: org.ID}, Intervals: in}
}
func TestOrganizationObservationRenameRetireAndIsolation(t *testing.T) {
	f := contractFixtureFor(t)
	a := f.observe(t, 17, 0, "Company A", []int64{2, 1})
	b := f.observe(t, 17, 1, "Company renamed", []int64{1})
	if a.OrganizationID != b.OrganizationID || a.ID == b.ID || b.PreviousID != a.ID || len(a.Members) != 2 || b.Revision != 2 {
		t.Fatal(a, b)
	}
	old, e := f.contracts.OrganizationVersion(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), a.ID)
	if e != nil || old.Name != "Company A" || len(old.Members) != 2 {
		t.Fatal(old, e)
	}
	snapshot := source.DirectorySnapshot{DirectoryEpoch: "directory-e1", SiteID: "main", SourceEpoch: "e1", GroupID: 17, Deleted: true, ObservedAt: time.Now().Unix()}
	_, d, e := snapshot.Canonical()
	if e != nil {
		t.Fatal(e)
	}
	out, e := f.contracts.ObserveOrganization(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), OrganizationObservation{Key: "retire", Reason: "directory deletion observed", AgencyID: strings.Repeat("b", 32), EvidenceRef: "retirement-observation", ExpectedDigest: d, ExpectedRevision: 2, Snapshot: snapshot})
	if e != nil {
		t.Fatal(e)
	}
	v, e := f.contracts.OrganizationVersion(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), out.Resource)
	if e != nil || !v.Deleted || len(v.Members) != 0 || v.Revision != 3 {
		t.Fatal(v, e)
	}
	if _, e = f.contracts.OrganizationVersion(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read), a.ID); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal(e)
	}
	page, e := f.contracts.Organizations(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), strings.Repeat("b", 32), "", 25)
	if e != nil || len(page.Items) != 1 || page.Items[0].ID != v.ID {
		t.Fatal(page, e)
	}
	if count(t, f.s, "ref_timeline_rev") != 0 || count(t, f.s, "ref_timeline_head") != 0 {
		t.Fatal("observation invented financial membership")
	}
}
func TestOrganizationResponsibilityOverrideAndMembership(t *testing.T) {
	f := contractFixtureFor(t)
	org := f.observe(t, 17, 0, "Synthetic customer", []int64{1, 2})
	agency := strings.Repeat("b", 32)
	start, mid, end := termDay(t, "2026-11-01"), termDay(t, "2026-11-16"), termDay(t, "2026-12-01")
	target := TimelineTarget{Kind: terms.Assignment, OrganizationID: org.OrganizationID}
	r := f.proposal(t, timelineInput(target, org, "assign", 0, []terms.Interval{{From: start, Until: end, AgencyID: agency, AgreementRef: "contract", RenumberRef: "explicit-renumber-policy", RenewalRef: "explicit-renewal-policy"}}))
	f.approve(t, r.ID)
	f.activate(t, r.ID)
	over := f.proposal(t, timelineInput(TimelineTarget{Kind: terms.Override, OrganizationID: org.OrganizationID, AgencyID: agency}, org, "override", 0, []terms.Interval{{From: start, Until: mid, Method: terms.Profit, RateBPS: 2500, PolicyRef: "synthetic-policy", AgreementRef: "special-agreement"}}))
	f.approve(t, over.ID)
	f.activate(t, over.ID)
	member := f.proposal(t, timelineInput(TimelineTarget{Kind: terms.Membership, UserID: 1}, org, "member", 0, []terms.Interval{{From: start, Until: end, OrganizationID: org.OrganizationID}}))
	f.approve(t, member.ID)
	f.activate(t, member.ID)
	for _, id := range []string{r.ID, over.ID, member.ID} {
		v, e := f.contracts.Revision(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), id)
		if e != nil || v.Approval.State != "used" || len(v.DirectoryVersions) != 1 {
			t.Fatal(v, e)
		}
	}
	list, e := f.contracts.Timelines(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), target, 0, 25)
	if e != nil || list.HeadID != r.ID {
		t.Fatal(list, e)
	}
}
func TestTimelineDirectoryChangeFencesAndMissingConditions(t *testing.T) {
	f := contractFixtureFor(t)
	org := f.observe(t, 17, 0, "Customer A", []int64{1})
	start := termDay(t, "2026-11-01")
	in := timelineInput(TimelineTarget{Kind: terms.Assignment, OrganizationID: org.OrganizationID}, org, "missing-terms", 0, []terms.Interval{{From: start, Until: terms.EndOfTime, AgencyID: strings.Repeat("b", 32), AgreementRef: "contract"}})
	if _, e := f.contracts.ProposeTimeline(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); !errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
	in.Target = TimelineTarget{Kind: terms.Membership, UserID: 1}
	in.Key = "member"
	in.Intervals = []terms.Interval{{From: start, Until: terms.EndOfTime, OrganizationID: org.OrganizationID}}
	r := f.proposal(t, in)
	f.approve(t, r.ID)
	f.observe(t, 17, 1, "Changed directory", []int64{1, 2})
	if _, e := f.contracts.Activate(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), "stale-observation", "must reconsider observed change", r.ID); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	if count(t, f.s, "ref_timeline_head") != 0 {
		t.Fatal("stale directory activated")
	}
}
func TestOrganizationAuditRollbackAndObservationCAS(t *testing.T) {
	f := contractFixtureFor(t)
	org := f.observe(t, 17, 0, "A", []int64{1})
	snapshot := source.DirectorySnapshot{DirectoryEpoch: "directory-e1", SiteID: "main", SourceEpoch: "e1", GroupID: 17, Name: "B", Members: []int64{2}, ObservedAt: time.Now().Unix()}
	_, d, e := snapshot.Canonical()
	if e != nil {
		t.Fatal(e)
	}
	in := OrganizationObservation{Key: "change", Reason: "explicit change", AgencyID: strings.Repeat("b", 32), EvidenceRef: "proof", ExpectedDigest: d, ExpectedRevision: 0, Snapshot: snapshot}
	if _, e = f.contracts.ObserveOrganization(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	if e = f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(context.Background(), `CREATE TRIGGER fail_observation BEFORE INSERT ON ref_audit WHEN NEW.action='organization.observe' BEGIN SELECT RAISE(ABORT,'fault'); END`)
		return e
	}); e != nil {
		t.Fatal(e)
	}
	in.ExpectedRevision = 1
	if _, e = f.contracts.ObserveOrganization(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); e == nil {
		t.Fatal("fault ignored")
	}
	if count(t, f.s, "ref_org_version") != 1 || count(t, f.s, "ref_org_member") != 1 {
		t.Fatal("partial observation retained")
	}
	v, e := f.contracts.OrganizationVersion(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), org.ID)
	if e != nil || v.Name != "A" {
		t.Fatal(v, e)
	}
}

func TestTimelineMidMonthTransferRequiresBothScopes(t *testing.T) {
	f := contractFixtureAgencies(t, true)
	org := f.observe(t, 17, 0, "A customer", []int64{1})
	start, mid, end := termDay(t, "2026-11-01"), termDay(t, "2026-11-16"), termDay(t, "2026-12-01")
	a, b := strings.Repeat("b", 32), strings.Repeat("c", 32)
	target := TimelineTarget{Kind: terms.Assignment, OrganizationID: org.OrganizationID}
	i := terms.Interval{From: start, Until: end, AgencyID: a, AgreementRef: "contract-A", RenumberRef: "renumber-A", RenewalRef: "renewal-A"}
	first := f.proposal(t, timelineInput(target, org, "first", 0, []terms.Interval{i}))
	f.approve(t, first.ID)
	f.activate(t, first.ID)
	i.Until = mid
	j := terms.Interval{From: mid, Until: end, AgencyID: b, AgreementRef: "contract-B", RenumberRef: "renumber-B", RenewalRef: "renewal-B"}
	in := timelineInput(target, org, "transfer", 1, []terms.Interval{i, j})
	if _, e := f.contracts.ProposeTimeline(bg, f.tokens[103].Token, f.proof(t, 103, ident.Manage), in); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("A-only stole B scope", e)
	}
	second := f.proposal(t, in)
	f.approve(t, second.ID)
	page, e := f.contracts.Timelines(bg, f.tokens[103].Token, f.proof(t, 103, ident.Read), target, 0, 25)
	if e != nil || len(page.Items) != 1 || page.Items[0].ID != first.ID {
		t.Fatal("foreign draft leaked or old readable timeline lost", page, e)
	}
	if _, e = f.contracts.Activate(bg, f.tokens[103].Token, f.proof(t, 103, ident.Manage), "single-scope", "not enough scope", second.ID); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal(e)
	}
	if _, e = f.contracts.OrganizationVersion(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read), org.ID); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("B read organization before approved responsibility", e)
	}
	f.activate(t, second.ID)
	if _, e = f.contracts.OrganizationVersion(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read), org.ID); e != nil {
		t.Fatal("approved B context missing", e)
	}
	old, e := f.contracts.Revision(bg, f.tokens[103].Token, f.proof(t, 103, ident.Read), first.ID)
	if e != nil || len(old.Intervals) != 1 || old.Intervals[0].AgencyID != a {
		t.Fatal(old, e)
	}
	current, e := f.contracts.Revision(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), second.ID)
	if e != nil {
		t.Fatal(e)
	}
	at, ok := terms.At(current.Intervals, mid-1)
	if !ok || at.AgencyID != a {
		t.Fatal(at)
	}
	at, ok = terms.At(current.Intervals, mid)
	if !ok || at.AgencyID != b {
		t.Fatal(at)
	}
}
func TestMembershipUnlinkKeepsPriorHistoryAndNeedsScope(t *testing.T) {
	f := contractFixtureFor(t)
	org := f.observe(t, 17, 0, "Customer", []int64{1})
	target := TimelineTarget{Kind: terms.Membership, UserID: 1}
	first := f.proposal(t, timelineInput(target, org, "member", 0, []terms.Interval{{From: termDay(t, "2026-11-01"), Until: terms.EndOfTime, OrganizationID: org.OrganizationID}}))
	f.approve(t, first.ID)
	f.activate(t, first.ID)
	removed := f.proposal(t, timelineInput(target, org, "clear", 1, []terms.Interval{}))
	f.approve(t, removed.ID)
	f.activate(t, removed.ID)
	v, e := f.contracts.Revision(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), removed.ID)
	if e != nil || len(v.Intervals) != 0 || v.PreviousID != first.ID {
		t.Fatal(v, e)
	}
	if _, e = f.contracts.Revision(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read), removed.ID); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal(e)
	}
}
func TestOrganizationRetiredIDCannotSilentlyRebind(t *testing.T) {
	f := contractFixtureFor(t)
	org := f.observe(t, 17, 0, "Before deletion", []int64{1})
	s := source.DirectorySnapshot{DirectoryEpoch: "directory-e1", SiteID: "main", SourceEpoch: "e1", GroupID: 17, Deleted: true, ObservedAt: time.Now().Unix()}
	_, d, e := s.Canonical()
	if e != nil {
		t.Fatal(e)
	}
	in := OrganizationObservation{Key: "retire", Reason: "deletion observed", AgencyID: strings.Repeat("b", 32), EvidenceRef: "evidence", ExpectedDigest: d, ExpectedRevision: 1, Snapshot: s}
	if _, e = f.contracts.ObserveOrganization(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); e != nil {
		t.Fatal(e)
	}
	in.Key = "reused-id"
	in.ExpectedRevision = 2
	in.Snapshot.Deleted = false
	in.Snapshot.Name = "Different company"
	in.Snapshot.Members = []int64{9}
	_, in.ExpectedDigest, e = in.Snapshot.Canonical()
	if e != nil {
		t.Fatal(e)
	}
	if _, e = f.contracts.ObserveOrganization(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); !errors.Is(e, ErrConflict) {
		t.Fatal("retired id silently rebound", e)
	}
	prior, e := f.contracts.OrganizationVersion(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), org.ID)
	if e != nil || prior.Name != "Before deletion" {
		t.Fatal(prior, e)
	}
}
