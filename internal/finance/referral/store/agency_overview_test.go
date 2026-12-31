package store

import (
	"errors"
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func TestAgencyOverviewOnlyActivatedAssignmentsAndRecipientMetadata(t *testing.T) {
	f := contractFixtureFor(t)
	agency := strings.Repeat("b", 32)
	org := f.observe(t, 17, 0, "客户组织", []int64{1, 2})
	read := func(month string) (AgencyOverview, error) {
		return f.contracts.AgencyOverview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), agency, month)
	}
	out, e := read("2026-11")
	if e != nil || len(out.Organizations) != 0 || len(out.Recipients) != 0 {
		t.Fatal("observation became assignment", out, e)
	}
	consumptionHistories(t, f, org, "ready")
	out, e = read("2026-11")
	if e != nil || len(out.Organizations) != 1 || out.Organizations[0].Name != "客户组织" || out.Organizations[0].GroupID != 17 || out.Organizations[0].ID != org.OrganizationID {
		t.Fatal(out, e)
	}
	for _, month := range []string{"2026-10", "2026-12"} {
		out, e = read(month)
		if e != nil || len(out.Organizations) != 0 {
			t.Fatal("half-open assignment leaked into another month", month, e)
		}
	}
	if _, e = read("2026-13"); e == nil {
		t.Fatal("invalid month accepted")
	}
	if _, e = f.contracts.AgencyOverview(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read), agency, "2026-11"); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("scope bypass", e)
	}
}

func TestStaffPublishedPreviewRejectsOtherScopesRecipientsAndRealms(t *testing.T) {
	f, in := estimateFixture(t, 2500)
	in.MonthlyConsentRef = "synthetic-monthly-fields"
	estimatePublish(t, f, in)
	admin := func(token string, p ident.Proof, agency, principal string) (PublishedSet, error) {
		return f.contracts.PreviewPublishedCustomers(bg, token, p, agency, principal, "2026-11")
	}
	if _, e := admin(f.tokens[104].Token, f.proof(t, 104, ident.Read), in.AgencyID, f.principal); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("unscoped staff read financial view", e)
	}
	agentProof, e := f.auth.AuthorizeAgent(bg, f.agent)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = admin(f.agent, agentProof, in.AgencyID, f.principal); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("agent used admin path", e)
	}
	if _, e = admin(f.tokens[101].Token, f.proof(t, 101, ident.Read), in.AgencyID, strings.Repeat("f", 32)); !errors.Is(e, ErrNotFound) {
		t.Fatal("nonexistent recipient", e)
	}
	if _, e = admin(f.tokens[101].Token, f.proof(t, 101, ident.Read), strings.Repeat("c", 32), f.principal); e == nil {
		t.Fatal("wrong agency accepted")
	}
	accounts, e := NewAgentAccounts(bg, f.s, ident.NewPasswords())
	if e != nil {
		t.Fatal(e)
	}
	out, e := f.contracts.AgencyOverview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), in.AgencyID, "2026-11")
	if e != nil || len(out.Recipients) != 1 || out.Recipients[0].ID != f.principal || out.Recipients[0].Login != "partner-one" || !out.Recipients[0].Activated {
		t.Fatal(out, e)
	}
	for i, enabled := range []bool{false, true} {
		_, e = accounts.SetEnabled(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountEnable{Key: []string{"off", "on"}[i], Reason: "preview lifecycle", PrincipalID: f.principal, ExpectedCredentialRevision: int64(2 + i), Enabled: enabled})
		if e != nil {
			t.Fatal(e)
		}
		got, e := admin(f.tokens[101].Token, f.proof(t, 101, ident.Read), in.AgencyID, f.principal)
		if !enabled && !errors.Is(e, ErrNotFound) {
			t.Fatal("disabled recipient visible", e)
		}
		if enabled && (e != nil || len(got.Items) != 0) {
			t.Fatal("old publication revived", got, e)
		}
	}
}
