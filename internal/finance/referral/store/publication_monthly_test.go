package store

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/statement"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

func TestMonthlyStatementExplicitDisclosureMoneyAndWithdrawal(t *testing.T) {
	base := "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n" +
		"a,来源,1,g,private-upstream,1,300.000000,100.000000,agreed_allocation,usage,\n" +
		"a,来源,2,g,private-upstream,1,200.000000,60.000000,agreed_allocation,usage,\n" +
		"a,来源,1,g,private-upstream,1,-20.000000,0.000000,agreed_allocation,usage,\n"
	for _, kind := range []string{"allocated", "estimated", "pending"} {
		t.Run(kind, func(t *testing.T) {
			data := base
			if kind == "estimated" {
				data += "a,来源,1,g,private-upstream,1,0.000000,0.000000,quote_estimate,usage,bill_pending\n"
			}
			if kind == "pending" {
				data = strings.Replace(data, "60.000000,agreed_allocation", "0.000000,unknown", 1)
			}
			f := publicationFixtureFor(t, data)
			trialDefault(t, f.contractFixture, 0, 2500, terms.Profit)
			v := trialRun(t, f.contractFixture, trialRequest(f.org.OrganizationID), f.batch)
			in := f.request("estimate", "monthly", 0)
			in.TrialID, in.CostEvidenceRef, in.PolicyAcceptanceRef, in.InferenceConsentRef = v.ID, "synthetic-cost-quality-proof", "synthetic-policy", "synthetic-inference-consent"
			if kind == "allocated" {
				old, _, err := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until)
				if err != nil || old.Monthly != nil {
					t.Fatal("old approval acquired monthly fields", err)
				}
			}
			in.MonthlyConsentRef = "synthetic-specific-monthly-cost-profit-and-rule-consent"
			item, _, err := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until)
			if err != nil || item.Monthly == nil || item.Monthly.CostStatus != kind || item.Monthly.RevenueMicro != "480000000" || !statement.Valid(item.Monthly, item.EstimateFen) {
				t.Fatal("monthly preview", item, err)
			}
			if kind == "pending" {
				if item.EstimateFen != nil || item.Monthly.CostMicro != nil || item.Monthly.ProfitMicro != nil {
					t.Fatal("unknown replaced by zero")
				}
			} else if *item.EstimateFen != "8000" || *item.Monthly.CostMicro != "160000000" || *item.Monthly.ProfitMicro != "320000000" {
				t.Fatal("organization money changed")
			}
			estimatePublish(t, f, in)
			got, err := f.read(t, "estimate", nil)
			if err != nil || len(got.Items) != 1 || !statement.Valid(got.Items[0].Monthly, got.Items[0].EstimateFen) {
				t.Fatal("not readable after independent publication", err)
			}
			admin, err := f.contracts.PreviewPublishedCustomers(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), in.AgencyID, f.principal, "2026-11")
			if err != nil || !reflect.DeepEqual(admin, got) {
				t.Fatal("Monitor and Finance published views differ", err)
			}
			raw, _ := json.Marshal(got.Items[0])
			for _, secret := range []string{"private-upstream", "source_epoch", "user_id", "synthetic-specific", "CostEvidenceRef", "trial_id"} {
				if strings.Contains(string(raw), secret) {
					t.Fatal("private source leaked", secret)
				}
			}
			for _, purpose := range []string{"usage", "roster"} {
				other, err := f.read(t, purpose, nil)
				if err != nil || len(other.Items) != 0 {
					t.Fatal("monthly expanded another purpose", err)
				}
			}
			if _, err = f.contracts.WithdrawPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "withdraw-monthly", "revoke test disclosure", in.AgencyID, in.OrganizationID, "2026-11", "estimate", 1); err != nil {
				t.Fatal(err)
			}
			if _, err = f.read(t, "estimate", got.Refs); !errors.Is(err, ErrNotFound) {
				t.Fatal("old monthly link remained valid", err)
			}
			admin, err = f.contracts.PreviewPublishedCustomers(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), in.AgencyID, f.principal, "2026-11")
			if err != nil || len(admin.Items) != 0 {
				t.Fatal("Monitor retained withdrawn Finance statement", err)
			}
		})
	}
}

func TestMonthlyFieldsRequireOwnPurposeAndConsent(t *testing.T) {
	f, in := estimateFixture(t, 2500)
	in.MonthlyConsentRef = "synthetic-monthly-consent"
	item, _, err := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), in, f.batch, f.until)
	if err != nil {
		t.Fatal(err)
	}
	for _, purpose := range []string{"usage", "roster", "daily"} {
		if publicPurposeValid(item, purpose) {
			t.Fatal("monthly fields allowed under wrong purpose", purpose)
		}
	}
	bad := in
	bad.Purpose = "usage"
	if bad.valid() {
		t.Fatal("monthly consent accepted outside estimate purpose")
	}
	bad = in
	bad.MonthlyConsentRef = " \n"
	if bad.valid() {
		t.Fatal("invalid explicit monthly consent accepted")
	}
}
