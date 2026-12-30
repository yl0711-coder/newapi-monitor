//go:build unix

package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func dailyOrganizationFixture(t *testing.T, history string) (*contractFixture, OrganizationVersion, string, int64) {
	t.Helper()
	f := contractFixtureAgencies(t, false, ident.Prepare)
	org := f.observe(t, 17, 0, "示例客户", []int64{1, 2})
	consumptionHistories(t, f, org, history)
	a, p, id := dailyOriginal(t, 0)
	l := dailySourceLease(t, f, p, id)
	if _, err := f.s.ImportDailySynthetic(bg, a, p, id, l, 0, dailyAuthority(t, f)); err != nil {
		t.Fatal(err)
	}
	return f, org, id, time.Now().Unix() + 3600
}

func dailyOrganizationRequest(org, key string) DailyOrganizationRequest {
	return DailyOrganizationRequest{Key: key, Reason: "synthetic daily projection", AgencyID: strings.Repeat("b", 32), OrganizationID: org, CostBasis: "after_company_adjustments"}
}

func dailyOrganizationRun(t *testing.T, f *contractFixture, in DailyOrganizationRequest, source string, until int64, authorize func(context.Context) (ident.Proof, error)) (Outcome, error) {
	t.Helper()
	p := f.proof(t, 101, ident.Prepare)
	job, err := f.contracts.EnqueueDailyOrganization(bg, f.tokens[101].Token, p, in, source, until)
	if err != nil {
		return Outcome{}, err
	}
	l, err := f.s.ClaimRecon(bg, job.Resource, "daily-org-worker", DailyOrganizationJobInput(p.Principal(), in, source, until))
	if err != nil {
		return Outcome{}, err
	}
	return f.contracts.CalculateDailyOrganizationSynthetic(bg, f.tokens[101].Token, p, in, source, l, until, authorize)
}

func TestDailyOrganizationUsesMonitorNameGroupsAccountsAndReusesSnapshot(t *testing.T) {
	f, org, source, until := dailyOrganizationFixture(t, "ready")
	auth := func(context.Context) (ident.Proof, error) { return f.proof(t, 101, ident.Prepare), nil }
	in := dailyOrganizationRequest(org.OrganizationID, "first")
	out, err := dailyOrganizationRun(t, f, in, source, until, auth)
	if err != nil {
		t.Fatal(err)
	}
	view, err := f.contracts.ReadDailyOrganization(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), out.Resource, in.AgencyID, org.OrganizationID)
	if err != nil || view.Name != "示例客户" || view.Status != "ready" || len(view.Rows) != 2 {
		t.Fatal(view, err)
	}
	a, b := view.Rows[0], view.Rows[1]
	if a.Name != "示例客户" || *a.RevenueMicro != 1100000 || a.CostMicro != nil || a.CostStatus != "pending" || *b.RevenueMicro != 2500000 || *b.CostMicro != 750002 {
		t.Fatal("organization/day totals or cost status wrong", view.Rows)
	}
	in.Key = "same-economics-new-command"
	again, err := dailyOrganizationRun(t, f, in, source, until, auth)
	if err != nil || again.Resource != out.Resource || count(t, f.s, "ref_day_org_snapshot") != 1 {
		t.Fatal("unchanged snapshot duplicated", again, err)
	}
	if _, err = f.contracts.ReadDailyOrganization(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read), out.Resource, in.AgencyID, org.OrganizationID); err == nil {
		t.Fatal("outside scope read")
	}
	f.observe(t, 17, 1, "示例客户新名称", []int64{1, 2})
	stale, err := f.contracts.ReadDailyOrganization(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), out.Resource, in.AgencyID, org.OrganizationID)
	if err != nil || stale.Status != "stale" || len(stale.Rows) != 0 {
		t.Fatal("directory change left old amounts visible", stale, err)
	}
	in.Key = "changed-directory"
	pending, err := dailyOrganizationRun(t, f, in, source, until, auth)
	if err != nil {
		t.Fatal(err)
	}
	view, err = f.contracts.ReadDailyOrganization(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), pending.Resource, in.AgencyID, org.OrganizationID)
	if err != nil || view.Status != "pending" || len(view.Rows) != 0 {
		t.Fatal("old approvals adopted new directory", view, err)
	}
}

func TestDailyOrganizationMissingHistoryNeverShowsPartialCustomerTotal(t *testing.T) {
	for _, scenario := range []string{"missing-membership", "missing-assignment"} {
		t.Run(scenario, func(t *testing.T) {
			f, org, source, until := dailyOrganizationFixture(t, scenario)
			in := dailyOrganizationRequest(org.OrganizationID, "missing-history")
			out, err := dailyOrganizationRun(t, f, in, source, until, func(context.Context) (ident.Proof, error) { return f.proof(t, 101, ident.Prepare), nil })
			if err != nil {
				t.Fatal(err)
			}
			view, err := f.contracts.ReadDailyOrganization(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), out.Resource, in.AgencyID, org.OrganizationID)
			if err != nil || view.Status != "pending" || view.Reason != "organization_history_unavailable" || len(view.Rows) != 0 {
				t.Fatal("missing account omitted from organization total", view, err)
			}
		})
	}
}

func TestDailyOrganizationRevocationAndHistoryRaceCannotCommit(t *testing.T) {
	for _, scenario := range []string{"revoked", "directory-race"} {
		t.Run(scenario, func(t *testing.T) {
			f, org, source, until := dailyOrganizationFixture(t, "ready")
			in := dailyOrganizationRequest(org.OrganizationID, "race")
			_, err := dailyOrganizationRun(t, f, in, source, until, func(context.Context) (ident.Proof, error) {
				if scenario == "revoked" {
					return ident.Proof{}, ident.ErrForbidden
				}
				f.observe(t, 17, 1, "改名", []int64{1, 2})
				return f.proof(t, 101, ident.Prepare), nil
			})
			if scenario == "revoked" && !errors.Is(err, ident.ErrForbidden) || scenario == "directory-race" && !errors.Is(err, ErrConflict) {
				t.Fatal("stale command committed", err)
			}
			if count(t, f.s, "ref_day_org_snapshot") != 0 {
				t.Fatal("failed calculation published data")
			}
		})
	}
}
