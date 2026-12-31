//go:build unix

package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

func consumptionSource(t *testing.T, s *Store, epoch string) string {
	return consumptionSourceVariant(t, s, epoch, false)
}
func consumptionSourceVariant(t *testing.T, s *Store, epoch string, known bool) string {
	t.Helper()
	data := "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n" +
		"label,来源名称,1,g,private-upstream,1,300.000000,1.000000,agreed_allocation,usage,\n" +
		"label,来源名称,2,g,private-upstream,1,200.000000,0.000000,unknown,usage,\n" +
		"label,来源名称,1,g,private-upstream,1,-20.000000,0.000000,agreed_allocation,usage,\n" +
		"label,来源名称,1,,,0,12.000000,0.000000,no_cost,subscription,\n" +
		",公司,0,,private-upstream,0,0.000000,10.000000,agreed_allocation,recon:unmatched,\n" +
		"other,另一户,99,g,private-upstream,1,50.000000,0.000000,unknown,usage,\n"
	if known {
		data = strings.ReplaceAll(data, "300.000000,1.000000,agreed_allocation", "300.000000,100.000000,agreed_allocation")
		data = strings.ReplaceAll(data, "200.000000,0.000000,unknown", "200.000000,60.000000,agreed_allocation")
	}
	return consumptionSourceText(t, s, epoch, data)
}
func consumptionSourceText(t *testing.T, s *Store, epoch, data string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "source")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	a, e := recon.OpenArchive(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	sum := sha256.Sum256([]byte(data))
	p := recon.Permit{SiteID: "main", SourceEpoch: epoch, NamespaceProof: "synthetic", Month: "2026-11", ProducerBuild: "fixture", ManifestSHA256: strings.Repeat("a", 64), Sequence: 2, FactsSHA256: hex.EncodeToString(sum[:])}
	rec, _, e := a.Receive(bg, p, recon.Artifact{Body: bytes.NewBufferString(data), Header: http.Header{"Content-Type": {"text/csv"}, "X-Recon-Close-Seq": {"2"}, "X-Recon-Facts-Sha256": {p.FactsSHA256}}}, nil)
	if e != nil {
		t.Fatal(e)
	}
	l := reconLease(t, s, p, rec.ID)
	if _, e = s.ImportReconChunksSynthetic(bg, a, p, rec.ID, l, 0); e != nil {
		t.Fatal(e)
	}
	return rec.ID
}
func consumptionHistories(t *testing.T, f *contractFixture, org OrganizationVersion, scenario string) {
	t.Helper()
	agency := strings.Repeat("b", 32)
	from, mid, to := termDay(t, "2026-11-01"), termDay(t, "2026-11-16"), termDay(t, "2026-12-01")
	assign := []terms.Interval{{From: from, Until: to, AgencyID: agency, AgreementRef: "signed", RenumberRef: "renumber", RenewalRef: "renew"}}
	if scenario == "mid-agent" {
		assign[0].Until = mid
		assign = append(assign, terms.Interval{From: mid, Until: to, AgencyID: strings.Repeat("c", 32), AgreementRef: "changed", RenumberRef: "renumber", RenewalRef: "renew"})
	}
	if scenario != "missing-assignment" {
		r := f.proposal(t, timelineInput(TimelineTarget{Kind: terms.Assignment, OrganizationID: org.OrganizationID}, org, "assignment", 0, assign))
		f.approve(t, r.ID)
		f.activate(t, r.ID)
	}
	for _, user := range []int64{1, 2} {
		if user == 2 && scenario == "missing-membership" {
			continue
		}
		end := to
		if user == 2 && scenario == "partial-membership" {
			end = mid
		}
		r := f.proposal(t, timelineInput(TimelineTarget{Kind: terms.Membership, UserID: user}, org, "member-"+string(rune('0'+user)), 0, []terms.Interval{{From: from, Until: end, OrganizationID: org.OrganizationID}}))
		f.approve(t, r.ID)
		f.activate(t, r.ID)
	}
}
func TestConsumptionMultiAccountRefundAndScope(t *testing.T) {
	f := contractFixtureFor(t)
	org := f.observe(t, 17, 0, "核对客户", []int64{1, 2})
	consumptionHistories(t, f, org, "ready")
	id := consumptionSource(t, f.s, "e1")
	got, e := f.contracts.ConsumptionSynthetic(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), strings.Repeat("b", 32), org.OrganizationID, id)
	if e != nil || got.Status != "ready" || got.UsageMicro == nil || *got.UsageMicro != 480000000 || got.SubscriptionMicro == nil || *got.SubscriptionMicro != 12000000 || got.Accounts != 2 {
		t.Fatal(got, e)
	}
	if _, e = f.contracts.ConsumptionSynthetic(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read), strings.Repeat("b", 32), org.OrganizationID, id); e == nil {
		t.Fatal("outside scope")
	}
	// An observation is not historical finance membership and an unrelated
	// source customer label is never used as the organization key.
	org2 := f.observe(t, 18, 0, "核对客户", []int64{99})
	other, e := f.contracts.ConsumptionSynthetic(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), strings.Repeat("b", 32), org2.OrganizationID, id)
	if e != nil || other.Status != "pending" || other.UsageMicro != nil {
		t.Fatal("same name adopted by source label", other, e)
	}
}
func TestConsumptionHistoryGapsNeverProrate(t *testing.T) {
	for _, scenario := range []string{"missing-membership", "partial-membership", "missing-assignment", "mid-agent", "directory-changed"} {
		t.Run(scenario, func(t *testing.T) {
			f := contractFixtureAgencies(t, true)
			org := f.observe(t, 17, 0, "客户", []int64{1, 2})
			consumptionHistories(t, f, org, scenario)
			id := consumptionSource(t, f.s, "e1")
			if scenario == "directory-changed" {
				f.observe(t, 17, 1, "改名客户", []int64{1, 2})
			}
			got, e := f.contracts.ConsumptionSynthetic(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), strings.Repeat("b", 32), org.OrganizationID, id)
			if e != nil || got.Status != "pending" || got.Reason == "" || got.UsageMicro != nil || got.SubscriptionMicro != nil {
				t.Fatal("pending became amount", got, e)
			}
		})
	}
}
func TestConsumptionWrongSourceEpochIsNotFound(t *testing.T) {
	f := contractFixtureFor(t)
	org := f.observe(t, 17, 0, "客户", []int64{1, 2})
	consumptionHistories(t, f, org, "ready")
	id := consumptionSource(t, f.s, "different")
	if _, e := f.contracts.ConsumptionSynthetic(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), strings.Repeat("b", 32), org.OrganizationID, id); !errors.Is(e, ErrNotFound) {
		t.Fatal("cross epoch", e)
	}
}
