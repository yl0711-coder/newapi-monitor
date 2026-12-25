package daily

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

var testScope = Scope{"fixture-main", "fixture-epoch", "2026-12"}

const testOrg = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const testOtherOrg = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
const testAgency = "cccccccccccccccccccccccccccccccc"
const testOtherAgency = "dddddddddddddddddddddddddddddddd"

func at(t *testing.T, day string) int64 {
	t.Helper()
	n, err := terms.ParseDay(day, false)
	if err != nil {
		t.Fatal(err)
	}
	return n
}
func amount(n int64) *int64 { return &n }
func fixture(t *testing.T) Histories {
	t.Helper()
	from, until := at(t, "2026-12-01"), at(t, "2027-01-01")
	return Histories{Scope: testScope,
		Organizations: []Organization{{testOrg, "示例客户"}, {testOtherOrg, "示例客户"}},
		Memberships: []Membership{
			{1, []terms.Interval{{From: from, Until: until, OrganizationID: testOrg}}},
			{2, []terms.Interval{{From: from, Until: until, OrganizationID: testOrg}}},
			{3, []terms.Interval{{From: from, Until: until, OrganizationID: testOtherOrg}}},
		},
		Responsibilities: []Responsibility{
			{testOrg, []terms.Interval{{From: from, Until: until, AgencyID: testAgency, AgreementRef: "fixture-approved"}}},
			{testOtherOrg, []terms.Interval{{From: from, Until: until, AgencyID: testOtherAgency, AgreementRef: "fixture-approved"}}},
		}}
}
func fact(ref string, user, revenue, cost int64) Fact {
	return Fact{Ref: ref, Day: "2026-12-24", Source: "usage", CostKind: "agreed_allocation", UserID: user, RevenueMicro: revenue, CostMicro: amount(cost)}
}

func TestDailyOrganizationCombinesAccountsWithoutMergingNames(t *testing.T) {
	facts := []Fact{fact("one", 1, 300000000, 100000000), fact("two", 2, 200000000, 60000000), fact("refund", 1, -20000000, -1000000), fact("other", 3, 75000000, 25000000)}
	out, err := Aggregate(t.Context(), testScope, facts, fixture(t))
	if err != nil || len(out.Rows) != 2 || len(out.Unassigned) != 0 {
		t.Fatal(out, err)
	}
	a, b := out.Rows[0], out.Rows[1]
	if a.Name != "示例客户" || a.OrganizationID != testOrg || a.AgencyID != testAgency || *a.RevenueMicro != 480000000 || *a.CostMicro != 159000000 || a.Facts != 3 || a.CostStatus != "allocated" {
		t.Fatal(a)
	}
	if b.OrganizationID != testOtherOrg || b.AgencyID != testOtherAgency || *b.RevenueMicro != 75000000 {
		t.Fatal("same-name organizations merged", b)
	}
	// An account username cannot enter the result: it is not an input field.
	raw, err := json.Marshal(out.Rows)
	if err != nil || strings.Contains(string(raw), "UserID") || strings.Contains(string(raw), "synthetic-login") || strings.Contains(string(raw), "one") {
		t.Fatal("source identity escaped organization result", err)
	}
	slices.Reverse(facts)
	again, err := Aggregate(t.Context(), testScope, facts, fixture(t))
	if err != nil || !reflect.DeepEqual(out, again) {
		t.Fatal("ordering changed totals", err)
	}
}

func TestDailyUnknownPartialAndZeroEstimateNeverBecomeKnownZero(t *testing.T) {
	for _, kind := range []string{"unknown", "agreed_allocation", "quote_estimate"} {
		t.Run(kind, func(t *testing.T) {
			f := fact("unknown", 2, -100, 0)
			f.CostKind, f.CostMicro, f.CostUnavailableReason = kind, nil, "month adjustment cannot be attributed to a day"
			f.RevenueIncomplete = true
			out, err := Aggregate(t.Context(), testScope, []Fact{fact("known", 1, 100, 50), f}, fixture(t))
			if err != nil || len(out.Rows) != 1 {
				t.Fatal(out, err)
			}
			r := out.Rows[0]
			if r.RevenueMicro != nil || r.RevenueStatus != "partial" || r.KnownRevenueMicro != 0 || r.CostMicro != nil || r.CostStatus != "pending" || r.KnownCostMicro != 50 || r.UnknownCostFacts != 1 {
				t.Fatal("partial data presented as a full total", r)
			}
		})
	}
	f := fact("estimate-zero", 1, 0, 0)
	f.CostKind = "quote_estimate"
	out, err := Aggregate(t.Context(), testScope, []Fact{f}, fixture(t))
	if err != nil || out.Rows[0].CostStatus != "estimated" || out.Rows[0].CostMicro == nil || *out.Rows[0].CostMicro != 0 {
		t.Fatal("zero estimate lost its evidence type", out, err)
	}
}

func TestDailySubscriptionSeparatedFromWalletAndCost(t *testing.T) {
	f := Fact{Ref: "subscription", Day: "2026-12-24", UserID: 1, Source: "subscription", CostKind: "no_cost", RevenueMicro: 12000000}
	out, err := Aggregate(t.Context(), testScope, []Fact{fact("usage", 1, 100000000, 50000000), f}, fixture(t))
	if err != nil || *out.Rows[0].RevenueMicro != 100000000 || *out.Rows[0].SubscriptionMicro != 12000000 || *out.Rows[0].CostMicro != 50000000 {
		t.Fatal("subscription implicitly changed wallet basis", out, err)
	}
	out, err = Aggregate(t.Context(), testScope, []Fact{f}, fixture(t))
	if err != nil || out.Rows[0].RevenueMicro != nil || out.Rows[0].CostMicro != nil || out.Rows[0].CostStatus != "not_applicable" || *out.Rows[0].SubscriptionMicro != 12000000 {
		t.Fatal("no_cost became free procurement", out, err)
	}
}

func TestDailyHistoricalMembershipAndResponsibilityAtMidnight(t *testing.T) {
	h := fixture(t)
	boundary := at(t, "2026-12-24")
	from, until := at(t, "2026-12-01"), at(t, "2027-01-01")
	h.Memberships[0].Intervals = []terms.Interval{{From: from, Until: boundary, OrganizationID: testOrg}, {From: boundary, Until: until, OrganizationID: testOtherOrg}}
	f1, f2 := fact("before", 1, 100, 50), fact("after", 1, 200, 60)
	f1.Day = "2026-12-23"
	out, err := Aggregate(t.Context(), testScope, []Fact{f1, f2}, h)
	if err != nil || len(out.Rows) != 2 || out.Rows[0].OrganizationID != testOrg || *out.Rows[0].RevenueMicro != 100 || out.Rows[1].OrganizationID != testOtherOrg || *out.Rows[1].RevenueMicro != 200 {
		t.Fatal("today's membership rewrote yesterday", out, err)
	}
	h = fixture(t)
	h.Responsibilities[0].Intervals = []terms.Interval{{From: from, Until: boundary, AgencyID: testAgency, AgreementRef: "old"}, {From: boundary, Until: until, AgencyID: testOtherAgency, AgreementRef: "new"}}
	out, err = Aggregate(t.Context(), testScope, []Fact{f1, f2}, h)
	if err != nil || out.Rows[0].AgencyID != testAgency || out.Rows[1].AgencyID != testOtherAgency {
		t.Fatal("responsibility ignored effective date", out, err)
	}
}

func TestDailyMissingHistoryRetainedInInternalControls(t *testing.T) {
	h := fixture(t)
	h.Memberships[0].Intervals = nil
	h.Responsibilities[1].Intervals = nil
	out, err := Aggregate(t.Context(), testScope, []Fact{fact("missing-member", 1, 100, 50), fact("missing-agent", 3, 200, 60)}, h)
	if err != nil || len(out.Rows) != 0 || len(out.Unassigned) != 2 || out.Unassigned[0].RevenueMicro != 100 || out.Unassigned[1].RevenueMicro != 200 {
		t.Fatal("unassigned data dropped or guessed", out, err)
	}
	if out.Unassigned[0].Reason != "membership_unavailable" || out.Unassigned[1].Reason != "responsibility_unavailable" {
		t.Fatal(out.Unassigned)
	}
}

func TestDailyRefusesBadScopeHistoryFactAndOverflow(t *testing.T) {
	for _, scenario := range []string{"epoch", "duplicate-org", "duplicate-member", "duplicate-responsibility", "unknown-org", "overlap", "midday", "duplicate-fact", "month", "day", "cost-shape", "cost-reason", "source", "subscription-cost", "overflow"} {
		t.Run(scenario, func(t *testing.T) {
			h, fs := fixture(t), []Fact{fact("one", 1, 100, 50)}
			scope := testScope
			switch scenario {
			case "epoch":
				h.Scope.SourceEpoch = "rebuilt-epoch"
			case "duplicate-org":
				h.Organizations = append(h.Organizations, h.Organizations[0])
			case "duplicate-member":
				h.Memberships = append(h.Memberships, h.Memberships[0])
			case "duplicate-responsibility":
				h.Responsibilities = append(h.Responsibilities, h.Responsibilities[0])
			case "unknown-org":
				h.Memberships[0].Intervals[0].OrganizationID = strings.Repeat("e", 32)
			case "overlap":
				h.Memberships[0].Intervals = append(h.Memberships[0].Intervals, h.Memberships[0].Intervals[0])
			case "midday":
				h.Memberships[0].Intervals[0].From = at(t, "2026-12-24") + 1
			case "duplicate-fact":
				fs = append(fs, fs[0])
			case "month":
				scope.Month = "2026-1"
			case "day":
				fs[0].Day = "2026-11-30"
			case "cost-shape":
				fs[0].CostKind = "unknown"
			case "cost-reason":
				fs[0].CostMicro = nil
			case "source":
				fs[0].Source = "recon:unmatched"
			case "subscription-cost":
				fs[0].Source, fs[0].CostKind = "subscription", "no_cost"
			case "overflow":
				fs = []Fact{fact("max", 1, math.MaxInt64, 50), fact("plus-one", 2, 1, 50)}
			}
			out, err := Aggregate(t.Context(), scope, fs, h)
			if !errors.Is(err, ErrInvalid) || len(out.Rows) != 0 || len(out.Unassigned) != 0 {
				t.Fatal("invalid input returned partial financial data", out, err)
			}
		})
	}
}

func TestDailyCancellationEmptyAndSignedControl(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Aggregate(ctx, testScope, nil, fixture(t)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	out, err := Aggregate(t.Context(), testScope, nil, fixture(t))
	if err != nil || len(out.Rows) != 0 || len(out.Unassigned) != 0 {
		t.Fatal("no facts invented zero days", out, err)
	}
	facts := []Fact{fact("max", 1, math.MaxInt64, 0), fact("one", 2, 1, 0), fact("reverse", 1, -1, 0)}
	out, err = Aggregate(t.Context(), testScope, facts, fixture(t))
	if err != nil || *out.Rows[0].RevenueMicro != math.MaxInt64 {
		t.Fatal("intermediate integer overflow", out, err)
	}
}
