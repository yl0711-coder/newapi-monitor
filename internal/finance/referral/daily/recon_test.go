package daily

import (
	"bytes"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

func reconProjectionFixture() recon.DailyBatch {
	return recon.DailyBatch{SHA256: strings.Repeat("a", 64),
		Monthly: recon.Batch{SiteID: testScope.SiteID, SourceEpoch: testScope.SourceEpoch, Month: testScope.Month, Basis: "current-calculation"},
		Rows: []recon.DailyRow{
			{Identity: recon.Row{UserID: 1, CustomerName: "synthetic-login", Source: "usage", Kind: "agreed_allocation"}, Day: "2026-12-24", RevenueMicro: 100,
				RevenueStatus: "covered", CostStatus: "allocated", BeforeMicro: amount(70), AfterMicro: amount(50)},
			{Identity: recon.Row{UserID: 2, CustomerName: "underlying-account-two", Source: "usage", Kind: "agreed_allocation"}, Day: "2026-12-24", RevenueMicro: 200,
				RevenueStatus: "covered", CostStatus: "allocated", BeforeMicro: amount(80), AfterMicro: nil, Reasons: []string{"monthly_adjustment_unsliced"}},
		},
		Remainders: []recon.DailyRemainder{{AfterMicro: amount(60), OwnPool: 20}},
	}
}

func TestDailyReconExplicitBasisAndNoDistributionOfMonthlyAdjustments(t *testing.T) {
	b := reconProjectionFixture()
	out, err := AggregateRecon(t.Context(), b, fixture(t), "after_company_adjustments")
	if err != nil || len(out.Rows) != 1 || out.Rows[0].Name != "示例客户" || *out.Rows[0].RevenueMicro != 300 || out.Rows[0].CostMicro != nil || out.Rows[0].CostStatus != "pending" || out.Rows[0].KnownCostMicro != 50 {
		t.Fatal("month balance was divided into daily cost", out, err)
	}
	out, err = AggregateRecon(t.Context(), b, fixture(t), "before_company_adjustments")
	if err != nil || *out.Rows[0].CostMicro != 150 || out.Rows[0].CostStatus != "allocated" {
		t.Fatal("explicit before basis lost", out, err)
	}
	if b.Rows[1].AfterMicro != nil || *b.Remainders[0].AfterMicro != 60 {
		t.Fatal("source mutated")
	}
}

func TestDailyReconRetainsProvisionalAndPendingEvidence(t *testing.T) {
	b := reconProjectionFixture()
	b.Rows = b.Rows[:1]
	b.Rows[0].RevenueStatus, b.Rows[0].CostStatus = "provisional", "provisional"
	out, err := AggregateRecon(t.Context(), b, fixture(t), "after_company_adjustments")
	if err != nil || out.Rows[0].RevenueStatus != "provisional" || out.Rows[0].CostStatus != "provisional" || *out.Rows[0].CostMicro != 50 {
		t.Fatal("provisional became final", out, err)
	}
	b.Rows[0].CostStatus = "pending"
	out, err = AggregateRecon(t.Context(), b, fixture(t), "after_company_adjustments")
	if err != nil || out.Rows[0].CostMicro != nil || out.Rows[0].KnownCostMicro != 0 || out.Rows[0].CostStatus != "pending" {
		t.Fatal("pending numeric cost became known", out, err)
	}
	for _, change := range []func(*recon.DailyBatch){
		func(b *recon.DailyBatch) { b.Monthly.SourceEpoch = "wrong-epoch" },
		func(b *recon.DailyBatch) { b.Rows[0].RevenueStatus = "final-ish" },
		func(b *recon.DailyBatch) { b.Rows[0].CostStatus = "final-ish" },
		func(b *recon.DailyBatch) { b.Monthly.Basis = "fixed-close" },
	} {
		next := reconProjectionFixture()
		change(&next)
		if _, err := AggregateRecon(t.Context(), next, fixture(t), "after_company_adjustments"); !errors.Is(err, ErrInvalid) {
			t.Fatal("wrong scope or state accepted", err)
		}
	}
	if _, err := AggregateRecon(t.Context(), b, fixture(t), ""); !errors.Is(err, ErrInvalid) {
		t.Fatal("implicit cost-basis selection accepted", err)
	}
}

func TestDailyProviderToOrganizationPipeline(t *testing.T) {
	body, err := os.ReadFile("../source/recon/testdata/daily-provider-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	p := recon.Permit{SiteID: "main-fixture", SourceEpoch: "demo-e1", NamespaceProof: "fixture-cross-team-binding", Month: "2026-11", ProducerBuild: "synthetic-v1", ManifestSHA256: strings.Repeat("a", 64),
		FactsSHA256: "ec4c90872c424e46c90d56d0291e49688314a19af1a8821bfff8747185658b4b"}
	b, err := recon.Daily(t.Context(), p, "b626f876048d2bdff51995767253fd0593ea04fdea7a5e4a40bb0784b202ee2a", recon.Artifact{Body: bytes.NewReader(body), Header: http.Header{"Content-Type": {"application/json"}}})
	if err != nil {
		t.Fatal(err)
	}
	scope := Scope{p.SiteID, p.SourceEpoch, p.Month}
	from, until := at(t, "2026-11-01"), at(t, "2026-12-01")
	third := strings.Repeat("e", 32)
	h := Histories{Scope: scope, Organizations: []Organization{{testOrg, "示例客户"}, {testOtherOrg, "客户乙"}, {third, "客户丙"}}}
	for _, m := range []struct {
		user int64
		org  string
	}{{1, testOrg}, {6, testOrg}, {2, testOtherOrg}, {3, testOtherOrg}, {4, testOtherOrg}, {5, third}, {7, third}} {
		h.Memberships = append(h.Memberships, Membership{m.user, []terms.Interval{{From: from, Until: until, OrganizationID: m.org}}})
	}
	for _, org := range []string{testOrg, testOtherOrg, third} {
		agency := testAgency
		if org == third {
			agency = testOtherAgency
		}
		h.Responsibilities = append(h.Responsibilities, Responsibility{org, []terms.Interval{{From: from, Until: until, AgencyID: agency, AgreementRef: "fixture-approved"}}})
	}
	out, err := AggregateRecon(t.Context(), b, h, "after_company_adjustments")
	if err != nil || len(out.Rows) != 4 || len(out.Unassigned) != 0 {
		t.Fatal("source artifact did not reach organization groups", out, err)
	}
	a, next, other, unknown := out.Rows[0], out.Rows[1], out.Rows[2], out.Rows[3]
	if a.Name != "示例客户" || a.Day != "2026-11-01" || *a.RevenueMicro != 1200000 || *a.CostMicro != 280001 || a.CostStatus != "provisional" || a.Facts != 2 {
		t.Fatal("organization aggregation or provisional status lost", a)
	}
	if next.Name != "示例客户" || next.Day != "2026-11-02" || *next.RevenueMicro != 2500000 || *next.CostMicro != 750002 {
		t.Fatal("cross-midnight shares changed", next)
	}
	if *other.RevenueMicro != 700000 || other.CostMicro != nil || other.KnownCostMicro != 100000 || other.CostStatus != "pending" {
		t.Fatal("month-only adjustments leaked into day total", other)
	}
	if unknown.AgencyID != testOtherAgency || *unknown.RevenueMicro != 40000 || unknown.CostMicro != nil {
		t.Fatal("unknown costs or other agency mixed", unknown)
	}
}
