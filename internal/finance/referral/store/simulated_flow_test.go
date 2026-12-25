//go:build linux || darwin

package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

func flowValue[T any](v T, e error) T {
	if e != nil {
		panic(e)
	}
	return v
}

func TestEstimateCurrentStatusNeverApprovesMissingEvidence(t *testing.T) {
	for _, tc := range []struct {
		basis, status, reason string
		allowed               bool
	}{
		{"fixed-close", "ready", "", true},
		{"current-calculation", "provisional", "source_in_progress", true},
		{"current-calculation", "pending", "cost_unknown", false},
		{"current-calculation", "pending", "membership_requires_slices", false},
		{"current-calculation", "provisional", "cost_unknown", false},
		{"current-calculation", "ready", "", false},
		{"fixed-close", "provisional", "source_in_progress", false},
		{"fixed-close", "ready", "cost_unknown", false},
		{"unexpected", "ready", "", false},
	} {
		t.Run(tc.basis+"-"+tc.status+"-"+tc.reason, func(t *testing.T) {
			if estimateSourceReady(tc.basis, ConsumptionView{Status: tc.status, Reason: tc.reason}) != tc.allowed {
				t.Fatal("wrong source-state allowance")
			}
		})
	}
}

type simulatedCustomer struct {
	org                                OrganizationVersion
	agency, alias                      string
	novUsage, decUsage, novFen, decFen int64
}

// All identities, contracts, source bytes and financial values here are
// synthetic. The fixture never reads the private real-data review directory.
func TestSimulatedAgencyTwoMonthsDefaultOverridePublishAndWithdraw(t *testing.T) {
	f := contractFixtureAgencies(t, true, ident.Prepare, ident.Review, ident.Publish, ident.Grant)
	a, b := strings.Repeat("b", 32), strings.Repeat("c", 32)
	customers := []simulatedCustomer{
		{org: f.observe(t, 17, 0, "合成甲公司", []int64{1, 2}), agency: a, alias: "合成甲", novUsage: 480000000, decUsage: 650000000, novFen: 6400, decFen: 8000},
		{org: f.observe(t, 18, 0, "合成乙公司", []int64{3}), agency: a, alias: "合成乙", novUsage: 200000000, decUsage: 300000000, novFen: 3000, decFen: 5000},
		{org: f.observe(t, 19, 0, "合成丙公司", []int64{99}), agency: b, alias: "合成丙", novUsage: 100000000, decUsage: 75000000, novFen: 2400, decFen: 2000},
	}
	from, to := termDay(t, "2026-11-01"), termDay(t, "2027-01-01")
	for _, c := range customers {
		in := timelineInput(TimelineTarget{Kind: terms.Assignment, OrganizationID: c.org.OrganizationID}, c.org, "assign-"+c.alias, 0, []terms.Interval{{From: from, Until: to, AgencyID: c.agency, AgreementRef: "synthetic-contract", RenewalRef: "synthetic-renewal", RenumberRef: "synthetic-renumber"}})
		r := f.proposal(t, in)
		f.approve(t, r.ID)
		f.activate(t, r.ID)
		for _, uid := range c.org.Members {
			in = timelineInput(TimelineTarget{Kind: terms.Membership, UserID: uid}, c.org, fmt.Sprintf("member-%d", uid), 0, []terms.Interval{{From: from, Until: to, OrganizationID: c.org.OrganizationID}})
			r = f.proposal(t, in)
			f.approve(t, r.ID)
			f.activate(t, r.ID)
		}
	}
	for n, agency := range []string{a, b} {
		in := DefaultProposal{Key: fmt.Sprintf("default-%d", n), Reason: "explicit synthetic policy only", AgencyID: agency, EvidenceRef: "synthetic-default", Intervals: []terms.Interval{{From: from, Until: to, Method: terms.Profit, RateBPS: []int64{2000, 4000}[n], PolicyRef: "synthetic-policy", AgreementRef: "synthetic-contract"}}}
		r := flowValue(f.contracts.ProposeDefault(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in))
		f.approve(t, r.Resource)
		f.activate(t, r.Resource)
	}
	// Customer B's 25% override, not the agency's default 20%.
	c := customers[1]
	rule := f.proposal(t, timelineInput(TimelineTarget{Kind: terms.Override, OrganizationID: c.org.OrganizationID, AgencyID: a}, c.org, "special-beta", 0, []terms.Interval{{From: from, Until: to, Method: terms.Profit, RateBPS: 2500, PolicyRef: "synthetic-policy", AgreementRef: "synthetic-special"}}))
	f.approve(t, rule.ID)
	f.activate(t, rule.ID)
	accounts := flowValue(NewAgentAccounts(bg, f.s, ident.NewPasswords()))
	auth := flowValue(ident.New(f.s, nil))
	principals, tokens := map[string]string{}, map[string]string{}
	for n, agency := range []string{a, b} {
		login := fmt.Sprintf("synthetic-partner-%d", n)
		delivery := flowValue(accounts.Create(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountCreate{Key: login, Reason: "synthetic named recipient", AgencyID: agency, Login: login, RecipientProof: "synthetic-recipient", ExpectedAgencyRevision: 1}))
		if e := accounts.Activate(bg, delivery.ActivationToken, "synthetic-passphrase-for-regression"); e != nil {
			t.Fatal(e)
		}
		session := flowValue(accounts.Login(bg, login, "synthetic-passphrase-for-regression"))
		principals[agency], tokens[agency] = delivery.PrincipalID, session.Token
	}
	until := time.Now().Add(time.Hour).Unix()
	read := func(agency, month, purpose string, refs []string) (PublishedSet, error) {
		p, e := auth.AuthorizeAgent(bg, tokens[agency])
		if e != nil {
			return PublishedSet{}, e
		}
		return f.contracts.PublishedCustomers(bg, tokens[agency], p, month, purpose, refs)
	}
	batchByMonth := map[string]string{}
	revisions := map[string]int64{}
	reviewBySlot := map[string]string{}
	inputBySlot := map[string]PublicationRequest{}
	for _, month := range []string{"2026-11", "2026-12"} {
		batch := simulatedMonthSource(t, f, month)
		batchByMonth[month] = batch
		for _, c := range customers {
			in := TrialRequest{Key: month + c.alias, Reason: "synthetic scenario only", AgencyID: c.agency, OrganizationID: c.org.OrganizationID, CostBasis: "after_company_adjustments"}
			trial := trialRun(t, f, in, batch)
			want := c.novFen
			if month == "2026-12" {
				want = c.decFen
			}
			if trial.Status != "reference_only" || trial.CommissionFen == nil || *trial.CommissionFen != want {
				t.Fatal("default/override trial", c.alias, month, trial)
			}
			for _, purpose := range []string{"roster", "usage", "estimate"} {
				key := c.agency + month + purpose
				request := PublicationRequest{Key: month + c.alias + purpose, Reason: "synthetic controlled disclosure", AgencyID: c.agency, OrganizationID: c.org.OrganizationID, PrincipalID: principals[c.agency], Purpose: purpose, Alias: c.alias, ConsentRef: "synthetic-named-period-fields", ExpectedRevision: revisions[key], ValidFrom: time.Now().Unix() - 1, ValidUntil: until - 60}
				if purpose == "estimate" {
					request.TrialID, request.CostEvidenceRef, request.PolicyAcceptanceRef, request.InferenceConsentRef = trial.ID, "synthetic-complete-cost-pool", "synthetic-profit-policy", "synthetic-inference-consent"
				}
				_, hash, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), request, batch, until)
				if e != nil {
					t.Fatal("publication preview", month, c.alias, purpose, e)
				}
				review := flowValue(f.contracts.CreatePublicationReview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), request, batch, until, hash))
				// Creation alone never publishes; the author cannot self-approve.
				if _, e = f.contracts.DecidePublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Approve), "self-"+review.Resource, "invalid self approval", review.Resource, "approve", "synthetic"); !errors.Is(e, ident.ErrForbidden) {
					t.Fatal("self approved", e)
				}
				for _, step := range []struct {
					kind string
					need ident.Capability
				}{{"verify", ident.Review}, {"approve", ident.Approve}} {
					flowValue(f.contracts.DecidePublication(bg, f.tokens[102].Token, f.proof(t, 102, step.need), step.kind+review.Resource, "independent synthetic check", review.Resource, step.kind, "synthetic-evidence"))
				}
				flowValue(f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish-"+review.Resource, "publish synthetic approved fields", review.Resource))
				revisions[key]++
				slot := month + c.alias + purpose
				reviewBySlot[slot], inputBySlot[slot] = review.Resource, request
			}
		}
	}
	sets := map[string]PublishedSet{}
	for _, month := range []string{"2026-11", "2026-12"} {
		for _, agency := range []string{a, b} {
			for _, purpose := range []string{"roster", "usage", "estimate"} {
				set := flowValue(read(agency, month, purpose, nil))
				wantCount := 2
				if agency == b {
					wantCount = 1
				}
				if len(set.Items) != wantCount {
					t.Fatal("scoped customers incomplete", month, purpose, len(set.Items))
				}
				for _, item := range set.Items {
					var expected *simulatedCustomer
					for n := range customers {
						if customers[n].agency == agency && customers[n].alias == item.Alias {
							expected = &customers[n]
						}
					}
					if expected == nil || item.Month != month {
						t.Fatal("cross tenant/month")
					}
					usage, fen := expected.novUsage, expected.novFen
					if month == "2026-12" {
						usage, fen = expected.decUsage, expected.decFen
					}
					if month == "2026-11" && (item.Basis != "fixed-close" || item.AsOf != "") || month == "2026-12" && (item.Basis != "current-calculation" || item.AsOf != "1798100000") {
						t.Fatal("lost source version/time", item)
					}
					if purpose == "usage" && (item.UsageMicro == nil || *item.UsageMicro != fmt.Sprint(usage)) || purpose == "estimate" && (item.EstimateFen == nil || *item.EstimateFen != fmt.Sprint(fen)) || purpose == "roster" && (item.UsageMicro != nil || item.EstimateFen != nil) {
						t.Fatal("amount/purpose mismatch", item)
					}
					encoded := flowValue(json.Marshal(item))
					for _, private := range []string{"cost_micro", "rate_bps", "synthetic-complete-cost", "synthetic-policy", expected.org.OrganizationID} {
						if bytes.Contains(encoded, []byte(private)) {
							t.Fatal("private data in projection")
						}
					}
				}
				sets[agency+month+purpose] = set
			}
		}
	}
	if _, e := read(a, "2026-12", "usage", sets[a+"2026-11usage"].Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("cross-month refs accepted", e)
	}
	if _, e := read(a, "2026-11", "usage", sets[b+"2026-11usage"].Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("cross-agency refs accepted", e)
	}
	if _, e := read(a, "2026-11", "estimate", sets[a+"2026-11usage"].Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("cross-purpose refs accepted", e)
	}
	// Withdraw only A/alpha/December/estimate. Neither November, approved
	// usage nor the other agency is implicitly withdrawn or recalculated.
	old := sets[a+"2026-12estimate"]
	flowValue(f.contracts.WithdrawPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "withdraw-dec-alpha", "synthetic revoke", a, customers[0].org.OrganizationID, "2026-12", "estimate", 2))
	if _, e := read(a, "2026-12", "estimate", old.Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("old pinned set survived", e)
	}
	remaining := flowValue(read(a, "2026-12", "estimate", nil))
	if len(remaining.Items) != 1 || remaining.Items[0].Alias != "合成乙" || *remaining.Items[0].EstimateFen != "5000" {
		t.Fatal("withdrawal crossed selected slot", remaining)
	}
	for _, key := range []struct{ agency, month, purpose string }{{a, "2026-11", "estimate"}, {a, "2026-12", "usage"}, {b, "2026-12", "estimate"}} {
		before := sets[key.agency+key.month+key.purpose]
		after := flowValue(read(key.agency, key.month, key.purpose, before.Refs))
		if len(after.Items) != len(before.Items) {
			t.Fatal("unrelated grant affected")
		}
	}
	oldReview := reviewBySlot["2026-12合成甲estimate"]
	if _, e := f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "revive-without-new-review", "must refuse", oldReview); !errors.Is(e, ErrConflict) {
		t.Fatal("old approval revived", e)
	}
	request := inputBySlot["2026-12合成甲estimate"]
	request.Key = "fresh-dec-alpha"
	request.ExpectedRevision = 3
	_, hash, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), request, batchByMonth["2026-12"], until)
	if e != nil {
		t.Fatal(e)
	}
	fresh := flowValue(f.contracts.CreatePublicationReview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), request, batchByMonth["2026-12"], until, hash))
	for _, step := range []struct {
		kind string
		need ident.Capability
	}{{"verify", ident.Review}, {"approve", ident.Approve}} {
		flowValue(f.contracts.DecidePublication(bg, f.tokens[102].Token, f.proof(t, 102, step.need), step.kind+fresh.Resource, "fresh independent synthetic consent", fresh.Resource, step.kind, "synthetic-new-consent"))
	}
	flowValue(f.contracts.PublishPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "publish-fresh", "new reviewed permission", fresh.Resource))
	if _, e := read(a, "2026-12", "estimate", old.Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("old view revived after fresh approval", e)
	}
	// Reopen the Linux test store; do not reseed or republish anything.
	if e := f.s.Close(); e != nil {
		t.Fatal(e)
	}
	f.s = flowValue(Open(bg, f.options))
	defer f.s.Close()
	f.contracts = flowValue(NewContractTerms(f.s, testAuthority{}, "main", "e1"))
	auth = flowValue(ident.New(f.s, nil))
	for _, month := range []string{"2026-11", "2026-12"} {
		for _, agency := range []string{a, b} {
			set := flowValue(read(agency, month, "estimate", nil))
			expected := 2
			if agency == b {
				expected = 1
			}
			if len(set.Items) != expected {
				t.Fatal("restart lost reviewed projection")
			}
		}
	}
	if _, e := read(a, "2026-12", "estimate", old.Refs); !errors.Is(e, ErrNotFound) {
		t.Fatal("restart revived withdrawn links", e)
	}
}

func simulatedMonthSource(t *testing.T, f *contractFixture, month string, uncertain ...string) string {
	t.Helper()
	data := "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n"
	if month == "2026-11" {
		data += "raw-a,来源甲,1,g,synthetic-upstream,1,300.000000,100.000000,agreed_allocation,usage,\nraw-a,来源甲,2,g,synthetic-upstream,1,200.000000,60.000000,agreed_allocation,usage,\nraw-a,来源甲,1,g,synthetic-upstream,1,-20.000000,0.000000,agreed_allocation,usage,\nraw-b,来源乙,3,g,synthetic-upstream,1,200.000000,80.000000,agreed_allocation,usage,\nraw-c,来源丙,99,g,synthetic-upstream,1,100.000000,40.000000,agreed_allocation,usage,\nraw-a,来源甲,1,,,0,12.000000,0.000000,no_cost,subscription,\n,公司,0,,synthetic-upstream,0,0.000000,10.000000,agreed_allocation,recon:unmatched,\n"
	} else {
		data += "raw-a,来源甲,1,g,synthetic-upstream,1,600.000000,200.000000,agreed_allocation,usage,\nraw-a,来源甲,2,g,synthetic-upstream,1,100.000000,50.000000,agreed_allocation,usage,\nraw-a,来源甲,1,g,synthetic-upstream,1,-50.000000,0.000000,agreed_allocation,usage,\nraw-b,来源乙,3,g,synthetic-upstream,1,300.000000,100.000000,agreed_allocation,usage,\nraw-c,来源丙,99,g,synthetic-upstream,1,75.000000,25.000000,agreed_allocation,usage,\nraw-a,来源甲,1,,,0,15.000000,0.000000,no_cost,subscription,\n,公司,0,,synthetic-upstream,0,0.000000,8.000000,agreed_allocation,recon:unmatched,\n"
	}
	if len(uncertain) > 0 {
		reason := "bill_pending"
		if uncertain[0] == "unknown" {
			reason = "no_rates"
		}
		data += "raw-a,来源甲,1,g,synthetic-upstream,1,0.000000,0.000000," + uncertain[0] + ",usage," + reason + "\n"
	}
	sum := sha256.Sum256([]byte(data))
	hash := hex.EncodeToString(sum[:])
	p := recon.Permit{SiteID: "main", SourceEpoch: "e1", NamespaceProof: "synthetic-only", Month: month, ProducerBuild: "synthetic-flow", ManifestSHA256: strings.Repeat("a", 64), Sequence: 2, FactsSHA256: hash}
	facts := recon.Artifact{Body: strings.NewReader(data), Header: http.Header{"Content-Type": {"text/csv"}, "X-Recon-Close-Seq": {"2"}, "X-Recon-Facts-Sha256": {hash}}}
	var evidence *recon.Artifact
	if month == "2026-12" {
		p.Sequence, p.FactsSHA256 = 0, ""
		facts.Header.Del("X-Recon-Close-Seq")
		users := []any{}
		for _, u := range []struct {
			id, revenue, cost int64
			customer          string
		}{{1, 565000000, 200000000, "raw-a"}, {2, 100000000, 50000000, "raw-a"}, {3, 300000000, 100000000, "raw-b"}, {99, 75000000, 25000000, "raw-c"}} {
			unknownRows := 0
			if u.id == 1 && len(uncertain) > 0 && uncertain[0] == "unknown" {
				unknownRows = 1
			}
			users = append(users, map[string]any{"user_id": u.id, "customer_ids": []string{u.customer}, "revenue": u.revenue, "actual_cost": u.cost, "estimated_cost": 0, "unknown_cost_revenue": 0, "unknown_cost_rows": unknownRows, "known_cost_margin": u.revenue - u.cost, "company_own_pool_cost": 0, "company_margin_floor_cost": 0, "before_company_cost": nil, "before_company_known_cost_margin": nil, "cost_evidence_complete": false, "cost_evidence_gaps": []any{}})
		}
		doc := map[string]any{"schema_version": 1, "month": month, "computed_at": 1798100000, "currency": "CNY", "units_per_yuan": 1000000, "cost_basis": "after_company_adjustments", "usage": map[string]any{"Expected": 576, "Synced": 576, "Final": 552, "Failed": 0, "Stale": 0, "Unfinal": 24, "UnfinalFirst": 0, "Missing": nil, "Since": 0, "Revisions": 0}, "usage_final": false, "actual_bills_complete": false, "costs_attributed": false, "sampling_status": "pending", "exact_request_matching": false, "adjustment_trace_available": false, "facts_sha256": hash, "closed": nil, "users": users, "suppliers": []any{}, "possible_shared_bill_sources": []any{}, "confirmed_shared_bill_sources": []any{}, "company": []any{map[string]any{"source": "recon:unmatched", "cost": 8000000}}, "checks": []any{}, "limitations": []string{"synthetic-only"}, "evidence_gaps": []any{}, "bill_progress": []any{}, "cost_evidence_assessment": map[string]any{"strict_cost_ready": false, "reasons": []string{"synthetic_reference_only"}, "snapshot_closable_under_existing_policy": true, "scope": "current_calculation_only"}}
		raw := flowValue(json.Marshal(doc))
		evidence = &recon.Artifact{Body: bytes.NewReader(raw), Header: http.Header{"Content-Type": {"application/json"}, "X-Recon-Audit-Schema": {"1"}, "X-Recon-Basis": {"current-calculation"}, "X-Recon-Computed-At": {"1798100000"}, "X-Recon-Facts-Sha256": {hash}}}
	}
	dir := filepath.Join(t.TempDir(), "originals")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	archive := flowValue(recon.OpenArchive(dir))
	defer archive.Close()
	receipt, _, e := archive.Receive(bg, p, facts, evidence)
	if e != nil {
		t.Fatal(e)
	}
	job := flowValue(f.contracts.EnqueueRecon(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), strings.Repeat("b", 32), "source-"+month, "synthetic month import", p, receipt.ID, 0))
	lease := flowValue(f.s.ClaimRecon(bg, job.Resource, "simulated-worker", ReconJobInput(p, receipt.ID)))
	flowValue(f.s.ImportReconChunksSynthetic(bg, archive, p, receipt.ID, lease, 0))
	before := count(t, f.s, "ref_source_fact")
	replay := flowValue(f.s.ImportReconChunksSynthetic(bg, archive, p, receipt.ID, lease, 0))
	if !replay.Replayed || count(t, f.s, "ref_source_fact") != before {
		t.Fatal("source replay duplicated facts")
	}
	return receipt.ID
}

func TestEstimateCurrentZeroValueUncertaintyStillBlocksPublication(t *testing.T) {
	for _, kind := range []string{"unknown", "quote_estimate"} {
		t.Run(kind, func(t *testing.T) {
			f := contractFixtureAgencies(t, false, ident.Prepare, ident.Review, ident.Publish, ident.Grant)
			org := f.observe(t, 17, 0, "合成缺证客户", []int64{1, 2})
			from, to := termDay(t, "2026-12-01"), termDay(t, "2027-01-01")
			p := f.proposal(t, timelineInput(TimelineTarget{Kind: terms.Assignment, OrganizationID: org.OrganizationID}, org, "assign-dec", 0, []terms.Interval{{From: from, Until: to, AgencyID: strings.Repeat("b", 32), AgreementRef: "synthetic-contract", RenewalRef: "synthetic-renewal", RenumberRef: "synthetic-renumber"}}))
			f.approve(t, p.ID)
			f.activate(t, p.ID)
			for _, id := range []int64{1, 2} {
				p = f.proposal(t, timelineInput(TimelineTarget{Kind: terms.Membership, UserID: id}, org, fmt.Sprintf("member-%d", id), 0, []terms.Interval{{From: from, Until: to, OrganizationID: org.OrganizationID}}))
				f.approve(t, p.ID)
				f.activate(t, p.ID)
			}
			trialDefault(t, f, 0, 2500, terms.Profit)
			batch := simulatedMonthSource(t, f, "2026-12", kind)
			trial := trialRun(t, f, trialRequest(org.OrganizationID), batch)
			accounts := flowValue(NewAgentAccounts(bg, f.s, ident.NewPasswords()))
			delivery := flowValue(accounts.Create(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountCreate{Key: "unverified-agent", Reason: "synthetic only", AgencyID: strings.Repeat("b", 32), Login: "synthetic-unverified", RecipientProof: "synthetic-person", ExpectedAgencyRevision: 1}))
			until := time.Now().Add(time.Hour).Unix()
			request := PublicationRequest{Key: "must-not-publish", Reason: "test zero uncertainty", AgencyID: strings.Repeat("b", 32), OrganizationID: org.OrganizationID, PrincipalID: delivery.PrincipalID, Purpose: "estimate", Alias: "合成缺证客户", ConsentRef: "synthetic-consent", ValidFrom: time.Now().Unix() - 1, ValidUntil: until - 60, TrialID: trial.ID, CostEvidenceRef: "synthetic-claim-cannot-override-raw-quality", PolicyAcceptanceRef: "synthetic-policy", InferenceConsentRef: "synthetic-consent"}
			if _, _, e := f.contracts.PublicationPreview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), request, batch, until); !errors.Is(e, ErrConflict) {
				t.Fatal("provisional source bypassed raw uncertainty", e)
			}
			if count(t, f.s, "ref_publication_review") != 0 || count(t, f.s, "ref_edition_item") != 0 {
				t.Fatal("uncertain source disclosed")
			}
		})
	}
}
