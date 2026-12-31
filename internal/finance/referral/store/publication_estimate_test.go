//go:build unix

package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

func estimateFixture(t *testing.T, rate int64, sourceText ...string) (*publicationFixture, PublicationRequest) {
	t.Helper()
	f := publicationFixtureFor(t, sourceText...)
	trialDefault(t, f.contractFixture, 0, rate, terms.Profit)
	v := trialRun(t, f.contractFixture, trialRequest(f.org.OrganizationID), f.batch)
	in := f.request("estimate", "estimate", 0)
	in.TrialID, in.CostEvidenceRef, in.PolicyAcceptanceRef, in.InferenceConsentRef = v.ID, "synthetic-complete-cost-and-shared-pool", "synthetic-signed-cost-policy", "synthetic-consent-including-cross-page-history-inference"
	return f, in
}
func estimatePublish(t *testing.T, f *publicationFixture, in PublicationRequest) string {
	t.Helper()
	id := f.review(t, in)
	f.approvePublication(t, id)
	if _, e := f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish-"+id, "reviewed synthetic estimate", id); e != nil {
		t.Fatal(e)
	}
	return id
}
func TestEstimateIndependentDisclosureAndWithdraw(t *testing.T) {
	f, in := estimateFixture(t, 2500)
	if set, e := f.read(t, "estimate", nil); e != nil || len(set.Items) != 0 {
		t.Fatal("trial silently disclosed", e)
	}
	item, _, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until)
	if e != nil || item.EstimateFen == nil || *item.EstimateFen != "8000" || item.UsageMicro != nil || item.EstimateStatus != "estimate_not_payable" {
		t.Fatal(item, e)
	}
	raw, _ := json.Marshal(item)
	for _, word := range []string{"CostEvidenceRef", "synthetic-complete", "trial_id", "2500", "160000000", "profit", "rate_bps", "PolicyRef"} {
		if strings.Contains(string(raw), word) {
			t.Fatal("private evidence leaked", word)
		}
	}
	id := estimatePublish(t, f, in)
	got, e := f.read(t, "estimate", nil)
	if e != nil || len(got.Items) != 1 || *got.Items[0].EstimateFen != "8000" {
		t.Fatal(got, e)
	}
	for _, purpose := range []string{"roster", "usage"} {
		set, e := f.read(t, purpose, nil)
		if e != nil || len(set.Items) != 0 {
			t.Fatal("estimate grants other purpose", purpose, e)
		}
	}
	if _, e = f.contracts.WithdrawPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "withdraw", "synthetic revoke", in.AgencyID, in.OrganizationID, "2026-11", "estimate", 1); e != nil {
		t.Fatal(e)
	}
	if _, e = f.read(t, "estimate", got.Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("old estimate view survived", e)
	}
	if set, e := f.read(t, "estimate", nil); e != nil || len(set.Items) != 0 {
		t.Fatal("withdrawal ignored", e)
	}
	if _, e = f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "revive", "old review", id); !errors.Is(e, ErrConflict) {
		t.Fatal("old approval restored", e)
	}
	v, e := f.contracts.ReadTrial(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), in.TrialID, f.batch, in.AgencyID)
	if e != nil || v.Status != "reference_only" || *v.CommissionFen != 8000 {
		t.Fatal("disclosure changed underlying financial status", e)
	}
}
func TestEstimateZeroStillRequiresEveryIndependentEvidence(t *testing.T) {
	f, in := estimateFixture(t, 0)
	for _, missing := range []string{"trial", "cost", "policy", "inference"} {
		t.Run(missing, func(t *testing.T) {
			bad := in
			switch missing {
			case "trial":
				bad.TrialID = ""
			case "cost":
				bad.CostEvidenceRef = ""
			case "policy":
				bad.PolicyAcceptanceRef = ""
			case "inference":
				bad.InferenceConsentRef = ""
			}
			if _, _, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), bad, f.batch, f.until); e == nil {
				t.Fatal("zero bypassed evidence")
			}
		})
	}
	estimatePublish(t, f, in)
	got, e := f.read(t, "estimate", nil)
	if e != nil || len(got.Items) != 1 || got.Items[0].EstimateFen == nil || *got.Items[0].EstimateFen != "0" {
		t.Fatal("approved zero treated as unknown", e)
	}
	bad := in
	bad.Purpose = "usage"
	if bad.valid() {
		t.Fatal("estimate-only evidence accepted for usage")
	}
}
func TestEstimateScopedRulesAndUnrelatedAddition(t *testing.T) {
	f, in := estimateFixture(t, 2500)
	estimatePublish(t, f, in)
	before, e := f.read(t, "estimate", nil)
	if e != nil {
		t.Fatal(e)
	}
	other := f.observe(t, 18, 0, "unrelated customer", []int64{99})
	r := f.proposal(t, timelineInput(TimelineTarget{Kind: terms.Membership, UserID: 99}, other, "unrelated-member", 0, []terms.Interval{{From: termDay(t, "2026-11-01"), Until: termDay(t, "2026-12-01"), OrganizationID: other.OrganizationID}}))
	f.approve(t, r.ID)
	f.activate(t, r.ID)
	if got, e := f.read(t, "estimate", before.Refs); e != nil || len(got.Items) != 1 || *got.Items[0].EstimateFen != "8000" {
		t.Fatal("unrelated addition interrupted pinned earnings", e)
	}
	usage := f.request("usage", "usage", 0)
	estimatePublish(t, f, usage)
	trialDefault(t, f.contractFixture, 1, 5000, terms.Profit)
	if _, e = f.read(t, "estimate", before.Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("rule change kept estimate valid", e)
	}
	if got, e := f.read(t, "usage", nil); e != nil || len(got.Items) != 1 || *got.Items[0].UsageMicro != "480000000" {
		t.Fatal("rule change removed independently permitted usage", e)
	}
	if _, _, e = f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until); !errors.Is(e, ErrConflict) {
		t.Fatal("stale saved trial used", e)
	}
}
func TestEstimateRejectsZeroValueQuotedOrUnknownRows(t *testing.T) {
	base := "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n" +
		"a,来源,1,g,u,1,300.000000,100.000000,agreed_allocation,usage,\n" +
		"a,来源,2,g,u,1,200.000000,60.000000,agreed_allocation,usage,\n" +
		"a,来源,1,g,u,1,-20.000000,0.000000,agreed_allocation,usage,\n"
	for _, row := range []string{"a,来源,1,g,u,1,0.000000,0.000000,quote_estimate,usage,bill_pending\n", "a,来源,1,g,u,1,0.000000,0.000000,unknown,usage,no_rates\n"} {
		f, in := estimateFixture(t, 2500, base+row)
		if _, _, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until); !errors.Is(e, ErrConflict) {
			t.Fatal("zero-quality row bypassed cost evidence", e)
		}
	}
}
func TestEstimateBindingInsertFailureRollsBackReviewAndAudit(t *testing.T) {
	f, in := estimateFixture(t, 2500)
	_, hash, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until)
	if e != nil {
		t.Fatal(e)
	}
	n, a := count(t, f.s, "ref_publication_review"), count(t, f.s, "ref_audit")
	if e = f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, `CREATE TRIGGER fail_estimate BEFORE INSERT ON ref_publication_estimate BEGIN SELECT RAISE(ABORT,'injected'); END`)
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if _, e = f.contracts.CreatePublicationReview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until, hash); e == nil {
		t.Fatal("fault accepted")
	}
	if count(t, f.s, "ref_publication_review") != n || count(t, f.s, "ref_audit") != a || count(t, f.s, "ref_publication_estimate") != 0 {
		t.Fatal("partial estimate review")
	}
}
func TestEstimatePreviewRejectsWrongTrialAndChangedEvidence(t *testing.T) {
	f, in := estimateFixture(t, 2500)
	bad := in
	bad.TrialID = strings.Repeat("e", 32)
	if _, _, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), bad, f.batch, f.until); !errors.Is(e, ErrNotFound) {
		t.Fatal("unknown trial", e)
	}
	_, hash, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until)
	if e != nil {
		t.Fatal(e)
	}
	bad = in
	bad.InferenceConsentRef = "different-recipient-or-scope"
	if _, e = f.contracts.CreatePublicationReview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), bad, f.batch, f.until, hash); !errors.Is(e, ErrConflict) {
		t.Fatal("changed inference evidence adopted old preview", e)
	}
}

func TestEstimateWithdrawalSurvivesReopen(t *testing.T) {
	f, in := estimateFixture(t, 2500)
	estimatePublish(t, f, in)
	before, e := f.read(t, "estimate", nil)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = f.contracts.WithdrawPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "withdraw-before-stop", "synthetic restart guard", in.AgencyID, in.OrganizationID, "2026-11", "estimate", 1); e != nil {
		t.Fatal(e)
	}
	if e = f.s.Close(); e != nil {
		t.Fatal(e)
	}
	reopenPublicationFixture(t, f)
	if set, e := f.read(t, "estimate", nil); e != nil || len(set.Items) != 0 {
		t.Fatal("restart revived withdrawn estimate", e)
	}
	if _, e = f.read(t, "estimate", before.Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("restart revived old item refs", e)
	}
}
