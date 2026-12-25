//go:build unix

package store

import (
	"database/sql"
	"errors"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

type publicationFixture struct {
	*contractFixture
	org                     OrganizationVersion
	batch, principal, agent string
	auth                    *ident.Service
	until                   int64
}

func publicationFixtureFor(t *testing.T, sourceText ...string) *publicationFixture {
	t.Helper()
	f := contractFixtureAgencies(t, false, ident.Prepare, ident.Review, ident.Publish, ident.Grant)
	org := f.observe(t, 17, 0, "内部客户长名称", []int64{1, 2})
	consumptionHistories(t, f, org, "ready")
	var batch string
	if len(sourceText) > 0 {
		batch = consumptionSourceText(t, f.s, "e1", sourceText[0])
	} else {
		batch = consumptionSourceVariant(t, f.s, "e1", true)
	}
	accounts, e := NewAgentAccounts(bg, f.s, ident.NewPasswords())
	if e != nil {
		t.Fatal(e)
	}
	delivery, e := accounts.Create(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountCreate{Key: "open-agent", Reason: "synthetic", AgencyID: strings.Repeat("b", 32), Login: "partner-one", RecipientProof: "verified-synthetic-person", ExpectedAgencyRevision: 1})
	if e != nil {
		t.Fatal(e)
	}
	if e = accounts.Activate(bg, delivery.ActivationToken, "synthetic-passphrase-long"); e != nil {
		t.Fatal(e)
	}
	login, e := accounts.Login(bg, "partner-one", "synthetic-passphrase-long")
	if e != nil {
		t.Fatal(e)
	}
	auth, e := ident.New(f.s, nil)
	if e != nil {
		t.Fatal(e)
	}
	return &publicationFixture{f, org, batch, delivery.PrincipalID, login.Token, auth, time.Now().Add(time.Hour).Unix()}
}
func (f *publicationFixture) request(purpose, key string, base int64) PublicationRequest {
	return PublicationRequest{Key: key, Reason: "synthetic disclosure", AgencyID: strings.Repeat("b", 32), OrganizationID: f.org.OrganizationID, PrincipalID: f.principal, Purpose: purpose, Alias: "获准简称", ConsentRef: "explicit-synthetic-disclosure", ExpectedRevision: base, ValidFrom: time.Now().Unix() - 60, ValidUntil: f.until - 60}
}
func (f *publicationFixture) review(t *testing.T, in PublicationRequest) string {
	t.Helper()
	_, hash, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until)
	if e != nil {
		t.Fatal(e)
	}
	out, e := f.contracts.CreatePublicationReview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until, hash)
	if e != nil {
		t.Fatal(e)
	}
	return out.Resource
}
func (f *publicationFixture) approvePublication(t *testing.T, id string) {
	t.Helper()
	for _, step := range []struct {
		kind string
		cap  ident.Capability
	}{{"verify", ident.Review}, {"approve", ident.Approve}} {
		if _, e := f.contracts.DecidePublication(bg, f.tokens[102].Token, f.proof(t, 102, step.cap), step.kind+id, "independent synthetic check", id, step.kind, "verified source/recipient/fields"); e != nil {
			t.Fatal(e)
		}
	}
}
func (f *publicationFixture) read(t *testing.T, purpose string, refs []string) (PublishedSet, error) {
	t.Helper()
	p, e := f.auth.AuthorizeAgent(bg, f.agent)
	if e != nil {
		return PublishedSet{}, e
	}
	return f.contracts.PublishedCustomers(bg, f.agent, p, "2026-11", purpose, refs)
}
func TestPublicationReviewPublishWithdrawAndNoRevival(t *testing.T) {
	f := publicationFixtureFor(t)
	in := f.request("usage", "usage", 0)
	preview, _, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until)
	if e != nil || preview.UsageMicro == nil || *preview.UsageMicro != "480000000" || count(t, f.s, "ref_publication_review") != 0 {
		t.Fatal(preview, e)
	}
	id := f.review(t, in)
	if _, e = f.contracts.DecidePublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Approve), "self", "self", id, "approve", "no"); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("self approved", e)
	}
	if _, e = f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish", "before review", id); e == nil {
		t.Fatal("unapproved published")
	}
	before, e := f.read(t, "usage", nil)
	if e != nil || len(before.Items) != 0 {
		t.Fatal(before, e)
	}
	f.approvePublication(t, id)
	edition, e := f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish", "reviewed fields", id)
	if e != nil {
		t.Fatal(e)
	}
	same, e := f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish", "reviewed fields", id)
	if e != nil || !same.Replayed || same.Resource != edition.Resource {
		t.Fatal(same, e)
	}
	got, e := f.read(t, "usage", nil)
	if e != nil || len(got.Items) != 1 || got.Items[0].Alias != "获准简称" || *got.Items[0].UsageMicro != "480000000" {
		t.Fatal(got, e)
	}
	accounts, e := NewAgentAccounts(bg, f.s, ident.NewPasswords())
	if e != nil {
		t.Fatal(e)
	}
	other, e := accounts.Create(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountCreate{Key: "another-recipient", Reason: "same agency is not same audience", AgencyID: in.AgencyID, Login: "partner-other", RecipientProof: "another-verified-person", ExpectedAgencyRevision: 1})
	if e != nil {
		t.Fatal(e)
	}
	if e = accounts.Activate(bg, other.ActivationToken, "synthetic-password-for-other"); e != nil {
		t.Fatal(e)
	}
	otherSession, e := accounts.Login(bg, "partner-other", "synthetic-password-for-other")
	if e != nil {
		t.Fatal(e)
	}
	otherProof, e := f.auth.AuthorizeAgent(bg, otherSession.Token)
	if e != nil {
		t.Fatal(e)
	}
	if outsider, e := f.contracts.PublishedCustomers(bg, otherSession.Token, otherProof, "2026-11", "usage", nil); e != nil || len(outsider.Items) != 0 {
		t.Fatal("same agency got another audience data", outsider, e)
	}
	if _, e = f.contracts.PublishedCustomers(bg, otherSession.Token, otherProof, "2026-11", "usage", got.Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("foreign fixed refs exposed", e)
	}
	if _, e = f.contracts.WithdrawPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "withdraw", "correct disclosure", in.AgencyID, in.OrganizationID, "2026-11", "usage", 1); e != nil {
		t.Fatal(e)
	}
	if _, e = f.read(t, "usage", got.Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("old view survived withdraw", e)
	}
	empty, e := f.read(t, "usage", nil)
	if e != nil || len(empty.Items) != 0 {
		t.Fatal(empty, e)
	}
	if _, e = f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "republish-old", "must reapprove", id); e == nil {
		t.Fatal("old approval revived")
	}
}

func TestPublicationReviewContextIdentifiesRecipientAndExpiresWithoutChangingPlan(t *testing.T) {
	f := publicationFixtureFor(t)
	in := f.request("usage", "context", 0)
	id := f.review(t, in)
	read := func() PublicationReview {
		t.Helper()
		r, _, e := f.contracts.ReadPublicationReview(bg, f.tokens[102].Token, f.proof(t, 102, ident.Read), id)
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	r := read()
	if r.RecipientLogin != "partner-one" || r.AgencyName == "" || r.PrincipalID != f.principal || r.Plan.From != in.ValidFrom || r.Plan.Until != in.ValidUntil || !r.ContextValid {
		t.Fatal("incomplete review context", r.RecipientLogin, r.ContextValid)
	}
	original := r.Plan.hash()
	f.contracts.now = func() time.Time { return time.Unix(in.ValidUntil, 0) }
	r = read()
	if r.ContextValid || r.Plan.hash() != original || r.Digest != original {
		t.Fatal("expiry changed plan or left context valid")
	}
}
func TestPublicationSeparatePurposesRecipientAndDependency(t *testing.T) {
	f := publicationFixtureFor(t)
	in := f.request("roster", "roster", 0)
	id := f.review(t, in)
	f.approvePublication(t, id)
	if _, e := f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish-roster", "only roster", id); e != nil {
		t.Fatal(e)
	}
	roster, e := f.read(t, "roster", nil)
	if e != nil || len(roster.Items) != 1 || roster.Items[0].UsageMicro != nil {
		t.Fatal("roster exposed money", roster, e)
	}
	usage, e := f.read(t, "usage", nil)
	if e != nil || len(usage.Items) != 0 {
		t.Fatal("purpose expanded", usage, e)
	}
	f.observe(t, 17, 1, "目录变动", []int64{1, 2})
	if _, e = f.read(t, "roster", roster.Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("old dependencies stayed visible", e)
	}
	current, e := f.read(t, "roster", nil)
	if e != nil || len(current.Items) != 0 {
		t.Fatal("stale member shown", current, e)
	}
}
func TestPublicationFinalWriteFaultsDoNotLeakPartialLive(t *testing.T) {
	for _, table := range []string{"ref_edition_item", "ref_edition_membership", "ref_edition_guard", "ref_edition_seal", "ref_edition_live", "ref_publication_adoption", "ref_audit", "ref_dedup"} {
		t.Run(table, func(t *testing.T) {
			f := publicationFixtureFor(t)
			id := f.review(t, f.request("usage", "usage", 0))
			f.approvePublication(t, id)
			if e := f.s.write(bg, func(c *sql.Conn) error {
				_, e := c.ExecContext(bg, "CREATE TRIGGER pub_fault BEFORE INSERT ON "+table+" BEGIN SELECT RAISE(ABORT,'publication fault'); END")
				return e
			}); e != nil {
				t.Fatal(e)
			}
			if _, e := f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish", "reviewed", id); e == nil {
				t.Fatal("fault not injected")
			}
			if count(t, f.s, "ref_edition") != 0 || count(t, f.s, "ref_edition_item") != 0 || count(t, f.s, "ref_edition_live") != 0 || count(t, f.s, "ref_publication_adoption") != 0 {
				t.Fatal("partial publication")
			}
			if e := f.s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, "DROP TRIGGER pub_fault"); return e }); e != nil {
				t.Fatal(e)
			}
			if _, e := f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish", "reviewed", id); e != nil {
				t.Fatal(e)
			}
		})
	}
}
func TestPublicationSourcePermitExpiryAndPreviewChangeReject(t *testing.T) {
	f := publicationFixtureFor(t)
	in := f.request("usage", "usage", 0)
	_, hash, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until)
	if e != nil {
		t.Fatal(e)
	}
	in.Alias = "changed after preview"
	if _, e = f.contracts.CreatePublicationReview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until, hash); !errors.Is(e, ErrConflict) {
		t.Fatal("preview changed", e)
	}
	for _, purpose := range []string{"estimate", "bill"} {
		in.Purpose = purpose
		if _, _, e = f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until); e == nil {
			t.Fatal("unimplemented purpose opened")
		}
	}
}

func TestPublicationOrdinaryAdditionPreservesPinnedViewAndUnselectedSlot(t *testing.T) {
	f := publicationFixtureFor(t)
	first := f.request("usage", "first", 0)
	id := f.review(t, first)
	f.approvePublication(t, id)
	if _, e := f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish-first", "first", id); e != nil {
		t.Fatal(e)
	}
	pinned, e := f.read(t, "usage", nil)
	if e != nil {
		t.Fatal(e)
	}
	org := f.observe(t, 18, 0, "另一组织", []int64{99})
	from, to := termDay(t, "2026-11-01"), termDay(t, "2026-12-01")
	for _, in := range []TimelineProposal{
		timelineInput(TimelineTarget{Kind: terms.Assignment, OrganizationID: org.OrganizationID}, org, "second-assignment", 0, []terms.Interval{{From: from, Until: to, AgencyID: first.AgencyID, AgreementRef: "signed", RenumberRef: "explicit", RenewalRef: "explicit"}}),
		timelineInput(TimelineTarget{Kind: terms.Membership, UserID: 99}, org, "second-member", 0, []terms.Interval{{From: from, Until: to, OrganizationID: org.OrganizationID}}),
	} {
		r := f.proposal(t, in)
		f.approve(t, r.ID)
		f.activate(t, r.ID)
	}
	second := f.request("usage", "second", 1)
	second.OrganizationID = org.OrganizationID
	second.Alias = "另一客户"
	id = f.review(t, second)
	f.approvePublication(t, id)
	if _, e = f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish-second", "second", id); e != nil {
		t.Fatal(e)
	}
	old, e := f.read(t, "usage", pinned.Refs)
	if e != nil || len(old.Items) != 1 {
		t.Fatal("ordinary addition invalidated old view", e)
	}
	all, e := f.read(t, "usage", nil)
	if e != nil || len(all.Items) != 2 {
		t.Fatal("unselected slot lost", all, e)
	}
	var other []string
	for _, item := range all.Items {
		if item.Alias == "另一客户" {
			other = []string{item.Ref}
		}
	}
	first.Key = "replace-first"
	first.ExpectedRevision = 2
	first.Alias = "重新批准的简称"
	id = f.review(t, first)
	f.approvePublication(t, id)
	if _, e = f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "replace", "replace", id); e != nil {
		t.Fatal(e)
	}
	if _, e = f.read(t, "usage", pinned.Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("replaced link survived", e)
	}
	if e = f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "INSERT INTO ref_edition_membership SELECT old.id,m.agency_id,m.month,m.purpose,m.org_id,m.item_id FROM ref_edition old JOIN ref_edition_membership m ON m.agency_id=old.agency_id AND m.month=old.month AND m.purpose=old.purpose WHERE old.revision=1 AND m.org_id=? LIMIT 1", org.OrganizationID)
		return e
	}); e == nil || !strings.Contains(e.Error(), "sealed edition membership") {
		t.Fatal("sealed membership accepted append")
	}
	if got, e := f.read(t, "usage", other); e != nil || len(got.Items) != 1 {
		t.Fatal("unselected old view invalidated", got, e)
	}
}

func TestPublicationDisableEnableDoesNotReviveOldDisclosure(t *testing.T) {
	f := publicationFixtureFor(t)
	in := f.request("usage", "one", 0)
	id := f.review(t, in)
	f.approvePublication(t, id)
	if _, e := f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish", "test", id); e != nil {
		t.Fatal(e)
	}
	pinned, e := f.read(t, "usage", nil)
	if e != nil {
		t.Fatal(e)
	}
	accounts, e := NewAgentAccounts(bg, f.s, ident.NewPasswords())
	if e != nil {
		t.Fatal(e)
	}
	for i, enabled := range []bool{false, true} {
		_, e = accounts.SetEnabled(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountEnable{Key: []string{"disable", "enable"}[i], Reason: "test lifecycle", PrincipalID: f.principal, ExpectedCredentialRevision: int64(2 + i), Enabled: enabled})
		if e != nil {
			t.Fatal(e)
		}
	}
	session, e := accounts.Login(bg, "partner-one", "synthetic-passphrase-long")
	if e != nil {
		t.Fatal(e)
	}
	f.agent = session.Token
	if _, e = f.read(t, "usage", pinned.Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("old consent revived", e)
	}
	got, e := f.read(t, "usage", nil)
	if e != nil || len(got.Items) != 0 {
		t.Fatal("old disclosure appeared", got, e)
	}
}
