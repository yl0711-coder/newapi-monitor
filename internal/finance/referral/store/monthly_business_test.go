package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/statement"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

// Real-mode security paths, with synthetic originals and qualifications only.
// This does not constitute actual New API authority or customer-data acceptance.
func TestRealModeMonthlyBusinessAndAdmissionRevocation(t *testing.T) {
	f := contractFixtureEnvironment(t, false, "real", ident.Prepare, ident.Review, ident.Publish, ident.Grant)
	proposal := contractProposal(t, "must-not-write", 0, 2500)
	if _, err := f.contracts.ProposeDefault(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), proposal); !errors.Is(err, ident.ErrForbidden) {
		t.Fatal("unregistered source allowed real write", err)
	}
	if count(t, f.s, "ref_timeline_rev") != 0 {
		t.Fatal("rejected write left a revision")
	}
	recovery, err := f.s.Recovery(bg)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := f.s.RegisterSourceBinding(bg, "fixture-owner", "source", "synthetic namespace proof", SourceBinding{Schema: "referral-source-binding/1", DatabaseID: f.options.DatabaseID, RecoveryID: recovery.Incarnation, SiteID: "main", SourceEpoch: "e1", NamespaceProof: "synthetic", LocatorSHA256: digest("synthetic-location"), EvidenceRef: "synthetic-source-approval", ApprovedBy: "fixture-source-owner", HistoryFrom: termDay(t, "2026-11-01"), HistoryUntil: termDay(t, "2027-01-01")})
	if err != nil {
		t.Fatal(err)
	}
	org := f.observe(t, 17, 0, "合成真实模式组织", []int64{1, 2})
	consumptionHistories(t, f, org, "ready")
	trialDefault(t, f, 0, 800, terms.Revenue)
	archivePath := filepath.Join(t.TempDir(), "originals")
	if err = os.Mkdir(archivePath, 0700); err != nil {
		t.Fatal(err)
	}
	archive, err := recon.OpenArchive(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	data := "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n" +
		"a,来源,1,g,secret-supplier,1,300.000000,100.000000,agreed_allocation,usage,\n" +
		"a,来源,2,g,secret-supplier,1,200.000000,60.000000,agreed_allocation,usage,\n" +
		"a,来源,1,g,secret-supplier,1,-20.000000,0.000000,agreed_allocation,usage,\n" +
		"x,其他组织,99,g,secret-supplier,1,999.000000,50.000000,agreed_allocation,usage,\n"
	permit := recon.Permit{SiteID: "main", SourceEpoch: "e1", NamespaceProof: "synthetic", Month: "2026-11", ProducerBuild: "synthetic-fixture-build", ManifestSHA256: digest("fixture-manifest"), Sequence: 2, FactsSHA256: digest(data)}
	rr, _, err := archive.Receive(bg, permit, recon.Artifact{Body: bytes.NewBufferString(data), Header: http.Header{"Content-Type": {"text/csv"}, "X-Recon-Close-Seq": {"2"}, "X-Recon-Facts-Sha256": {permit.FactsSHA256}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	in := ImportAdmission{Schema: "referral-import-admission/1", Kind: "monthly", DatabaseID: f.options.DatabaseID, RecoveryID: recovery.Incarnation, BindingID: binding.Resource, AgencyID: strings.Repeat("b", 32), PersonID: "author", ApprovalRef: "fixture-month-approval", ApprovedBy: "fixture-business-owner", ReceiptID: rr.ID, EvidenceSHA256: rr.EvidenceSHA256, Permit: permit, ValidFrom: now - 60, ValidUntil: now + 3600}
	admitted, err := f.s.InstallImportAdmission(bg, "fixture-owner", "admit-month", "synthetic data adoption", in)
	if err != nil {
		t.Fatal(err)
	}
	authorize := func(ctx context.Context) (func(*sql.Conn) error, error) {
		p := f.proof(t, 101, ident.Prepare)
		return func(c *sql.Conn) error {
			return f.contracts.RequireAgency(ctx, c, f.tokens[101].Token, p, ident.Prepare, in.AgencyID, true)
		}, nil
	}
	job, err := f.s.EnqueueApprovedMonthly(bg, "author", "enqueue-month", "approved synthetic month", admitted.Resource, authorize)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := f.s.ClaimRecon(bg, job.Resource, "real-fixture-worker", ReconJobInput(permit, rr.ID))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.s.ImportMonthlyApproved(bg, archive, admitted.Resource, lease, authorize); err != nil {
		t.Fatal(err)
	}
	if _, err = f.s.ImportReconGuardedSynthetic(bg, archive, permit, rr.ID, lease, 0, authorize); !errors.Is(err, ErrInvalid) {
		t.Fatal("old synthetic entry accepts real database", err)
	}
	trial := trialRun(t, f, trialRequest(org.OrganizationID), rr.ID)
	if trial.Status != "reference_only" || trial.CommissionFen == nil || *trial.CommissionFen != 3840 || trial.Consumption.UsageMicro == nil || *trial.Consumption.UsageMicro != 480000000 || trial.ProfitMicro == nil || *trial.ProfitMicro != 320000000 {
		t.Fatal("real-mode organization net revenue trial", trial)
	}
	accounts, err := NewAgentAccounts(bg, f.s, ident.NewPasswords())
	if err != nil {
		t.Fatal(err)
	}
	delivery, err := accounts.Create(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountCreate{Key: "account", Reason: "synthetic recipient", AgencyID: in.AgencyID, Login: "monthly-real-fixture", RecipientProof: "synthetic-person", ExpectedAgencyRevision: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err = accounts.Activate(bg, delivery.ActivationToken, "synthetic-fixture-password"); err != nil {
		t.Fatal(err)
	}
	login, err := accounts.Login(bg, "monthly-real-fixture", "synthetic-fixture-password")
	if err != nil {
		t.Fatal(err)
	}
	auth, err := ident.New(f.s, nil)
	if err != nil {
		t.Fatal(err)
	}
	pub := &publicationFixture{contractFixture: f, org: org, batch: rr.ID, principal: delivery.PrincipalID, agent: login.Token, auth: auth, until: in.ValidUntil}
	request := pub.request("estimate", "publish-month", 0)
	request.TrialID = trial.ID
	request.CostEvidenceRef = "synthetic-bill-allocation"
	request.PolicyAcceptanceRef = "synthetic-net-consumption-policy"
	request.InferenceConsentRef = "synthetic-inference-consent"
	request.MonthlyConsentRef = "synthetic-explicit-monthly-cost-profit-rule-disclosure"
	estimatePublish(t, pub, request)
	set, err := pub.read(t, "estimate", nil)
	if err != nil || len(set.Items) != 1 || !statement.Valid(set.Items[0].Monthly, set.Items[0].EstimateFen) {
		t.Fatal("monthly result not visible to correct account", set, err)
	}
	if *set.Items[0].EstimateFen != "3840" || set.Items[0].Monthly.Method != "revenue" {
		t.Fatal("wrong commission method")
	}
	raw, _ := json.Marshal(set.Items[0])
	if strings.Contains(string(raw), "secret-supplier") || strings.Contains(string(raw), "user_id") {
		t.Fatal("source identifiers escaped")
	}
	if _, err = f.s.RevokeSourceAdmission(bg, "owner", "revoke", "fixture data adoption withdrawn", admitted.Resource, "fixture-revocation", false); err != nil {
		t.Fatal(err)
	}
	if _, err = pub.read(t, "estimate", set.Refs); !errors.Is(err, ErrNotFound) {
		t.Fatal("revoked admission retained pinned view", err)
	}
	current, err := pub.read(t, "estimate", nil)
	if err != nil || len(current.Items) != 0 {
		t.Fatal("revoked content still listed", err)
	}
	in.ApprovalRef = "fixture-new-approval"
	replacement, err := f.s.InstallImportAdmission(bg, "owner", "new-admit", "new consent, not old publication revival", in)
	if err != nil || replacement.Resource == admitted.Resource {
		t.Fatal(err)
	}
	if got, err := pub.read(t, "estimate", nil); err != nil || len(got.Items) != 0 {
		t.Fatal("new admission resurrected old publication", err)
	}
}
