//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

func dailyPublicationFixture(t *testing.T) (*publicationFixture, PublicationRequest) {
	t.Helper()
	f := publicationFixtureFor(t)
	archive, permit, id := dailyOriginal(t, 0)
	lease := dailySourceLease(t, f.contractFixture, permit, id)
	if _, err := f.s.ImportDailySynthetic(bg, archive, permit, id, lease, 0, dailyAuthority(t, f.contractFixture)); err != nil {
		t.Fatal(err)
	}
	f.batch = id
	view, err := dailyOrganizationRun(t, f.contractFixture, dailyOrganizationRequest(f.org.OrganizationID, "daily-view"), id, f.until, func(context.Context) (ident.Proof, error) { return f.proof(t, 101, ident.Prepare), nil })
	if err != nil {
		t.Fatal(err)
	}
	in := f.request("daily", "daily-review", 0)
	in.Alias = "内部客户长名称"
	in.DailySnapshotID = view.Resource
	in.DailyCostConsentRef = "synthetic-explicit-cost-disclosure"
	in.DailyBasisConsentRef = "synthetic-post-adjustment-basis-and-inference"
	return f, in
}

func TestDailyPublicationApprovedOrganizationOnlyAndWithdraw(t *testing.T) {
	f, in := dailyPublicationFixture(t)
	preview, _, err := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until)
	if err != nil || len(preview.Days) != 2 || preview.Alias != in.Alias || *preview.Days[0].RevenueMicro != "1100000" || preview.Days[0].CostMicro != nil || preview.Days[0].CostStatus != "pending" || *preview.Days[1].CostMicro != "750002" {
		t.Fatal(preview, err)
	}
	raw, _ := json.Marshal(preview)
	for _, forbidden := range []string{"user_id", "SourceUsers", "OrganizationID", "AgencyID", "KnownCost", "250001", "supplier", "bill_buckets", "own_pool"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatal("internal field leaked", forbidden)
		}
	}
	id := f.review(t, in)
	if _, err = f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "early", "no approval", id); err == nil {
		t.Fatal("unapproved daily published")
	}
	f.approvePublication(t, id)
	if _, err = f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish-daily", "approved fields", id); err != nil {
		t.Fatal(err)
	}
	set, err := f.read(t, "daily", nil)
	if err != nil || len(set.Items) != 1 || len(set.Items[0].Days) != 2 {
		t.Fatal(set, err)
	}
	for _, purpose := range []string{"usage", "roster", "estimate"} {
		got, e := f.read(t, purpose, nil)
		if e != nil || len(got.Items) != 0 {
			t.Fatal("daily expanded old purpose", purpose, got, e)
		}
	}
	if _, err = f.contracts.WithdrawPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "withdraw-day", "revoke cost view", in.AgencyID, in.OrganizationID, "2026-11", "daily", 1); err != nil {
		t.Fatal(err)
	}
	if _, err = f.read(t, "daily", set.Refs); !errors.Is(err, ErrNotFound) {
		t.Fatal("fixed view survived withdrawal", err)
	}
	if _, err = f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "republish", "old approval must not revive", id); err == nil {
		t.Fatal("old disclosure revived")
	}
}

func TestDailyPublicationRequiresExplicitCostBasisAndMonitorName(t *testing.T) {
	f, in := dailyPublicationFixture(t)
	for _, kind := range []string{"cost-consent", "basis-consent", "snapshot", "account-name", "wrong-batch", "legacy-purpose", "unknown-snapshot"} {
		t.Run(kind, func(t *testing.T) {
			bad := in
			batch := f.batch
			switch kind {
			case "cost-consent":
				bad.DailyCostConsentRef = ""
			case "basis-consent":
				bad.DailyBasisConsentRef = ""
			case "snapshot":
				bad.DailySnapshotID = ""
			case "account-name":
				bad.Alias = "synthetic-login"
			case "wrong-batch":
				batch = strings.Repeat("a", 64)
			case "legacy-purpose":
				bad.Purpose = "usage"
			case "unknown-snapshot":
				bad.DailySnapshotID = strings.Repeat("a", 32)
			}
			if _, _, err := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), bad, batch, f.until); err == nil {
				t.Fatal("invalid disclosure accepted")
			}
		})
	}
	if count(t, f.s, "ref_publication_review") != 0 {
		t.Fatal("preview persisted")
	}
}

func TestDailyPublicationDirectoryChangeInvalidatesFrozenDisclosure(t *testing.T) {
	f, in := dailyPublicationFixture(t)
	id := f.review(t, in)
	f.approvePublication(t, id)
	if _, err := f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish-day", "synthetic", id); err != nil {
		t.Fatal(err)
	}
	set, err := f.read(t, "daily", nil)
	if err != nil || len(set.Items) != 1 {
		t.Fatal(set, err)
	}
	f.observe(t, 17, 1, "更新组织", []int64{1, 2})
	if _, err = f.read(t, "daily", set.Refs); !errors.Is(err, ErrNotFound) {
		t.Fatal("history change left amounts visible", err)
	}
	got, err := f.read(t, "daily", nil)
	if err != nil || len(got.Items) != 0 {
		t.Fatal(got, err)
	}
}

func TestDailyPublicShapeRejectsUnknownZeroAndMixedFields(t *testing.T) {
	amount := "0"
	p := PublicCustomer{Month: "2026-11", Basis: "current-calculation", From: "2026-11-01", Until: "2026-12-01", DailyCostBasis: "after_company_adjustments", Days: []PublicOrganizationDay{{Day: "2026-11-01", RevenueMicro: &amount, RevenueStatus: "known", CostStatus: "pending"}}}
	if !publicPurposeValid(p, "daily") {
		t.Fatal("valid zero/missing distinction refused")
	}
	for _, purpose := range []string{"roster", "usage", "estimate"} {
		if publicPurposeValid(p, purpose) {
			t.Fatal("daily accepted as old purpose")
		}
	}
	for _, kind := range []string{"missing-revenue", "unknown-cost-zero", "duplicate", "out-of-month", "mixed", "basis"} {
		q := p
		q.Days = append([]PublicOrganizationDay{}, p.Days...)
		switch kind {
		case "missing-revenue":
			q.Days[0].RevenueMicro = nil
		case "unknown-cost-zero":
			q.Days[0].CostMicro = &amount
		case "duplicate":
			q.Days = append(q.Days, q.Days[0])
		case "out-of-month":
			q.Days[0].Day = "2026-12-01"
		case "mixed":
			q.UsageMicro = &amount
		case "basis":
			q.DailyCostBasis = "unspecified"
		}
		if publicPurposeValid(q, "daily") {
			t.Fatal("invalid daily accepted", kind)
		}
	}
}

func TestDailyPublicationBindingFailureRollsBackReview(t *testing.T) {
	f, in := dailyPublicationFixture(t)
	_, hash, err := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "CREATE TRIGGER daily_binding_fault BEFORE INSERT ON ref_publication_daily BEGIN SELECT RAISE(ABORT,'synthetic binding failure'); END")
		return e
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = f.contracts.CreatePublicationReview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until, hash); err == nil {
		t.Fatal("failed binding accepted")
	}
	if count(t, f.s, "ref_publication_review") != 0 || count(t, f.s, "ref_publication_daily") != 0 {
		t.Fatal("partly linked review persisted")
	}
}
