//go:build unix

package store

import (
	"bytes"
	"database/sql"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

func previousMonth(back int) string {
	now := time.Now().In(time.FixedZone("CST", 8*3600))
	return time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, now.Location()).AddDate(0, -back, 0).Format("2006-01")
}

const earningsHeader = "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n"

type earningsFixture struct {
	*contractFixture
	archive *recon.Archive
}

func earningsFixtureFor(t *testing.T, environment string) *earningsFixture {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "close")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	a, e := recon.OpenArchive(dir)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = a.Close() })
	return &earningsFixture{contractFixtureEnvironment(t, false, environment, ident.Grant), a}
}
func (f *earningsFixture) receipt(t *testing.T, month string, seq int64, rows string) recon.Receipt {
	t.Helper()
	p, e := f.contracts.EarningsPermit(bg, month)
	if e != nil {
		t.Fatal(e)
	}
	p.Sequence, p.FactsSHA256 = seq, digest(earningsHeader+rows)
	r, _, e := f.archive.Receive(bg, p, recon.Artifact{Body: bytes.NewBufferString(earningsHeader + rows), Header: http.Header{"Content-Type": {"text/csv"}, "X-Recon-Close-Seq": {strconv.FormatInt(seq, 10)}, "X-Recon-Facts-Sha256": {p.FactsSHA256}}}, nil)
	if e != nil {
		t.Fatal(e)
	}
	return r
}
func (f *earningsFixture) close(t *testing.T, month string, seq int64, rows string) {
	t.Helper()
	if e := f.contracts.ImportClose(bg, f.archive, f.receipt(t, month, seq, rows)); e != nil {
		t.Fatal(e)
	}
}
func (f *earningsFixture) agency(t *testing.T, key, method string, rate int64, groups ...int64) string {
	t.Helper()
	id := managementSave(t, f.contractFixture, ManagementAgencySave{Key: key, Name: "代理" + key, Method: method, RateBPS: rate}).Resource
	for _, g := range groups {
		f.link(t, id, g, 0)
	}
	return id
}
func (f *earningsFixture) link(t *testing.T, agency string, group, revision int64) {
	t.Helper()
	if _, e := f.contracts.SaveManagementAssociation(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), ManagementAssociationSave{Key: "link-" + strconv.FormatInt(group, 10) + "-" + strconv.FormatInt(revision, 10), AgencyID: agency, DirectoryEpoch: "dir", SnapshotDigest: strings.Repeat("a", 64), GroupID: group, ExpectedRevision: revision}); e != nil {
		t.Fatal(e)
	}
}
func (f *earningsFixture) generate(t *testing.T, agency, month string, customers ...EarningsCustomer) error {
	t.Helper()
	plan, e := f.contracts.FirstEarningsPlan(bg, agency, month)
	if e != nil {
		return e
	}
	return f.contracts.GenerateEarnings(bg, month, plan, customers)
}
func (f *earningsFixture) recalculate(t *testing.T, user int64, agency, month, key string, version int64, customers ...EarningsCustomer) (Outcome, error) {
	t.Helper()
	plan, e := f.contracts.EarningsPlan(bg, agency)
	if e != nil {
		t.Fatal(e)
	}
	return f.contracts.RecalculateEarnings(bg, f.tokens[user].Token, f.proof(t, user, ident.Manage), key, month, version, plan, customers)
}
func (f *earningsFixture) detail(t *testing.T, agency, month string) EarningsMonth {
	t.Helper()
	v, e := f.contracts.EarningsDetail(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), agency, month)
	if e != nil {
		t.Fatal(e)
	}
	return v
}

// partner opens an account exactly as a manager does for an agency which was
// created on the page and belongs to no separately approved finance scope.
func (f *earningsFixture) partner(t *testing.T, agency, login string) (AccountDelivery, *AgentAccounts, string) {
	t.Helper()
	accounts, e := NewAgentAccounts(bg, f.s, ident.NewPasswords())
	if e != nil {
		t.Fatal(e)
	}
	d, e := accounts.Create(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountCreate{Key: login, Reason: "开通", AgencyID: agency, Login: login, RecipientProof: "电话核对", ExpectedAgencyRevision: 1})
	if e != nil {
		t.Fatal(e)
	}
	if e = accounts.Activate(bg, d.ActivationToken, "synthetic-partner-password"); e != nil {
		t.Fatal(e)
	}
	s, e := accounts.Login(bg, login, "synthetic-partner-password")
	if e != nil {
		t.Fatal(e)
	}
	return d, accounts, s.Token
}
func (f *earningsFixture) view(t *testing.T, session, month string) ([]EarningsItem, []string, error) {
	t.Helper()
	auth, e := ident.New(f.s, nil)
	if e != nil {
		t.Fatal(e)
	}
	p, e := auth.AuthorizeAgent(bg, session)
	if e != nil {
		return nil, nil, e
	}
	items, _, e := f.contracts.PartnerEarnings(bg, session, p, month, nil)
	if e != nil {
		return nil, nil, e
	}
	months, _, e := f.contracts.PartnerMonths(bg, session, p)
	return items, months, e
}
func customerOf(group int64, name string) EarningsCustomer {
	return EarningsCustomer{DirectoryEpoch: "dir", GroupID: group, Name: name}
}
func number(v *int64) string {
	if v == nil {
		return "pending"
	}
	return strconv.FormatInt(*v, 10)
}

const (
	knownRows   = "11,A,1,g,u,1,300.000000,100.000000,agreed_allocation,usage,\n11,A,1,g,u,1,-20.000000,0.000000,agreed_allocation,usage,\n"
	planRows    = "15,P,5,,,0,120.000000,0.000000,no_cost,subscription,\n15,P,5,g,u,1,0.000000,70.000000,agreed_allocation,usage,\n"
	unknownRows = "12,B,2,g,u,1,200.000000,0.000000,unknown,usage,no_rates\n"
	lossRows    = "13,C,3,g,u,1,10.000000,15.000000,quote_estimate,usage,bill_pending\n"
	companyRows = ",公司,0,,u,0,0.000000,10.000000,agreed_allocation,recon:unmatched,\n"
)

func TestEarningsMoneyUnknownLossAndIdleCustomer(t *testing.T) {
	f, month := earningsFixtureFor(t, "synthetic"), previousMonth(1)
	agency := f.agency(t, "one", "profit", 2500, 11, 12, 13, 14)
	f.close(t, month, 1, knownRows+unknownRows+lossRows+companyRows)
	if e := f.generate(t, agency, month, customerOf(11, "甲"), customerOf(12, "乙"), customerOf(13, "丙"), customerOf(14, "丁")); e != nil {
		t.Fatal(e)
	}
	v := f.detail(t, agency, month)
	want := [][]string{{"280000000", "100000000", "180000000", "4500", "allocated"}, {"200000000", "pending", "pending", "pending", "pending"}, {"10000000", "15000000", "-5000000", "0", "estimated"}, {"0", "0", "0", "0", "allocated"}}
	for i, x := range v.Items {
		got := []string{strconv.FormatInt(x.RevenueMicro, 10), number(x.CostMicro), number(x.ProfitMicro), number(x.Estimated), x.CostStatus}
		if strings.Join(got, "|") != strings.Join(want[i], "|") {
			t.Fatal(x.Name, got, want[i])
		}
	}
	if v.State != "shown" || v.PendingCustomers != 1 || v.Customers != 4 || v.EstimateFen != "4500" {
		t.Fatal(v)
	}
	other := f.agency(t, "two", "revenue", 800)
	f.link(t, other, 12, 1) // Moved after the month was already counted.
	if _, e := f.recalculate(t, 101, other, month, "overlap", 0, customerOf(12, "乙")); !errors.Is(e, ErrEarningsOverlap) {
		t.Fatal("one customer counted for two agencies", e)
	}
	if count(t, f.s, "ref_earnings_head") != 1 || count(t, f.s, "ref_earnings_edition") != 1 {
		t.Fatal("rejected agency left partial data")
	}
}

func TestEarningsRevenueShareWithoutCostAndNetRefund(t *testing.T) {
	f, month := earningsFixtureFor(t, "synthetic"), previousMonth(1)
	agency := f.agency(t, "one", "revenue", 800, 12, 14)
	f.close(t, month, 1, unknownRows+"14,D,4,g,u,1,-5.000000,0.000000,agreed_allocation,usage,\n")
	if e := f.generate(t, agency, month, customerOf(12, "乙"), customerOf(14, "退款")); e != nil {
		t.Fatal(e)
	}
	v := f.detail(t, agency, month)
	if number(v.Items[0].Estimated) != "1600" || v.Items[0].CostMicro != nil || v.Items[1].Estimated != nil {
		t.Fatal(v.Items)
	}
}

// A plan customer's cost sits in usage and its revenue in subscription rows.
// Both count, as in Recon's totals; the undecided share is never a number.
func TestSubscriptionCustomerMatchesReconAndShareWaits(t *testing.T) {
	f, month := earningsFixtureFor(t, "synthetic"), previousMonth(1)
	agency := f.agency(t, "one", "profit", 2500, 15, 11)
	f.close(t, month, 1, knownRows+planRows+companyRows)
	if e := f.generate(t, agency, month, customerOf(15, "套餐"), customerOf(11, "普通")); e != nil {
		t.Fatal(e)
	}
	v := f.detail(t, agency, month)
	plan := v.Items[0]
	if plan.RevenueMicro != 120_000_000 || number(plan.CostMicro) != "70000000" || number(plan.ProfitMicro) != "50000000" || plan.Estimated != nil {
		t.Fatal(plan)
	}
	if v.PendingCustomers != 1 || v.EstimateFen != "4500" {
		t.Fatal(v)
	}
	if item, e := earningsItem("revenue", 800, customerMoney{revenue: 120_000_000, cost: 70_000_000, plan: true}); e != nil || item.Estimated != nil {
		t.Fatal("undecided subscription share became a number", item, e)
	}
}

// Before this change any one of these edits removed the already shown month.
func TestShownMonthSurvivesLaterChanges(t *testing.T) {
	f, month := earningsFixtureFor(t, "synthetic"), previousMonth(1)
	agency := f.agency(t, "one", "profit", 2500, 11)
	f.close(t, month, 1, knownRows)
	if e := f.generate(t, agency, month, customerOf(11, "原客户名")); e != nil {
		t.Fatal(e)
	}
	d, accounts, session := f.partner(t, agency, "partner-one")
	check := func(when, amount string) {
		t.Helper()
		items, months, e := f.view(t, session, month)
		if e != nil || len(items) != 1 || items[0].Name != "原客户名" || number(items[0].Estimated) != amount || len(months) != 1 || months[0] != month {
			t.Fatal(when, items, months, e)
		}
	}
	check("generated", "4500")
	managementSave(t, f.contractFixture, ManagementAgencySave{Key: "edit", AgencyID: agency, Name: "新代理名", Method: "revenue", RateBPS: 100, ExpectedRevision: 1})
	check("rate changed", "4500")
	f.link(t, "", 11, 1)
	check("customer unlinked", "4500")
	auth, _ := ident.New(f.s, nil)
	if _, e := auth.AuthorizeAgent(bg, session); e != nil {
		t.Fatal(e)
	}
	if _, e := accounts.Reset(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountReset{Key: "reset", Reason: "重置", PrincipalID: d.PrincipalID, RecipientProof: "电话核对", ExpectedCredentialRevision: 2, ExpectedAgencyRevision: 1}); e != nil {
		t.Fatal(e)
	}
	if _, _, e := f.view(t, session, month); e == nil {
		t.Fatal("old login survived password reset")
	}
	_, _, session = f.partner(t, agency, "partner-two")
	check("password reset and second login", "4500")
	// A newer close changes only the amounts, under the frozen rule and name.
	f.close(t, month, 2, "11,A,1,g,u,1,300.000000,60.000000,agreed_allocation,usage,\n")
	work, e := f.contracts.EarningsPending(bg)
	if e != nil || len(work) != 1 || work[0].First || work[0].AgencyID != agency {
		t.Fatal(work, e)
	}
	if e = f.contracts.RefreshEarnings(bg, agency, month); e != nil {
		t.Fatal(e)
	}
	check("new close", "6000")
	v := f.detail(t, agency, month)
	if v.Version != 2 || v.Sequence != 2 || v.Method != "profit" || v.RateBPS != 2500 || v.Kind != "new_close" || count(t, f.s, "ref_earnings_edition") != 2 {
		t.Fatal(v)
	}
	if e = f.contracts.RefreshEarnings(bg, agency, month); e != nil || count(t, f.s, "ref_earnings_edition") != 2 {
		t.Fatal("same close produced another version", e)
	}
	if work, e = f.contracts.EarningsPending(bg); e != nil || len(work) != 0 {
		t.Fatal(work, e)
	}
}

func TestRecalculatePauseAndScope(t *testing.T) {
	f, month := earningsFixtureFor(t, "synthetic"), previousMonth(1)
	agency := f.agency(t, "one", "profit", 2500, 11)
	if _, e := f.recalculate(t, 101, agency, month, "early", 0, customerOf(11, "甲")); !errors.Is(e, ErrEarningsUnready) {
		t.Fatal("trial month was generated", e)
	}
	f.close(t, month, 1, knownRows)
	if e := f.generate(t, agency, month, customerOf(11, "甲")); e != nil {
		t.Fatal(e)
	}
	_, _, session := f.partner(t, agency, "partner-one")
	managementSave(t, f.contractFixture, ManagementAgencySave{Key: "edit", AgencyID: agency, Name: "代理one", Method: "profit", RateBPS: 1000, ExpectedRevision: 1})
	first, e := f.recalculate(t, 101, agency, month, "redo", 1, customerOf(11, "甲改名"))
	if e != nil || first.Replayed {
		t.Fatal(e)
	}
	again, e := f.recalculate(t, 101, agency, month, "redo", 1, customerOf(11, "目录又变了"))
	if e != nil || !again.Replayed || count(t, f.s, "ref_earnings_edition") != 2 {
		t.Fatal("retry recalculated twice", e)
	}
	if _, e = f.recalculate(t, 101, agency, month, "stale", 1, customerOf(11, "甲")); !errors.Is(e, ErrConflict) {
		t.Fatal("stale page overwrote a newer result", e)
	}
	if _, e = f.recalculate(t, 104, agency, month, "outsider", 2, customerOf(11, "甲")); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("outsider recalculated", e)
	}
	if _, e = f.contracts.EarningsDetail(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read), agency, month); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("outsider read amounts", e)
	}
	if items, _, e := f.view(t, session, month); e != nil || items[0].Name != "甲改名" || number(items[0].Estimated) != "1800" {
		t.Fatal(items, e)
	}
	pause := func(key string, v bool) {
		if _, e := f.contracts.PauseEarnings(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), key, agency, month, v); e != nil {
			t.Fatal(e)
		}
	}
	pause("pause", true)
	if items, months, e := f.view(t, session, month); e != nil || len(items) != 0 || len(months) != 0 {
		t.Fatal("paused month still visible", items, months, e)
	}
	// A newer close while paused must not make the month visible by itself.
	f.close(t, month, 2, knownRows+companyRows)
	if e = f.contracts.RefreshEarnings(bg, agency, month); e != nil {
		t.Fatal(e)
	}
	if items, _, _ := f.view(t, session, month); len(items) != 0 {
		t.Fatal("new close resumed a paused month")
	}
	pause("resume", false)
	if items, _, e := f.view(t, session, month); e != nil || len(items) != 1 {
		t.Fatal(items, e)
	}
	v := f.detail(t, agency, month)
	actions := []string{}
	for _, x := range v.Events {
		actions = append(actions, x.Action)
	}
	for _, want := range []string{"earnings.generate", "earnings.recalculate", "earnings.pause", "earnings.refresh", "earnings.resume"} {
		if !strings.Contains(strings.Join(actions, " "), want) {
			t.Fatal("missing history", want, actions)
		}
	}
	for _, statement := range []string{"UPDATE ref_earnings_edition SET rate_bps=1", "DELETE FROM ref_earnings_item", "UPDATE ref_earnings_item SET estimate_fen=1", "DELETE FROM ref_earnings_close", "INSERT INTO ref_earnings_item SELECT '" + strings.Repeat("f", 32) + "',edition_id,99,'dir',99,'x',0,0,0,0,'allocated' FROM ref_earnings_item LIMIT 1"} {
		if e := f.s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, statement); return e }); e == nil {
			t.Fatal("history is mutable", statement)
		}
	}
}

// Later setup never silently shows an old month, and more than twelve months
// must not break the month list as it did before.
func TestAutomaticScopeAndLongHistory(t *testing.T) {
	f := earningsFixtureFor(t, "synthetic")
	agency := f.agency(t, "one", "profit", 2500, 11)
	_, _, session := f.partner(t, agency, "partner-one")
	for i := 14; i >= 1; i-- {
		f.close(t, previousMonth(i), 1, strings.ReplaceAll(knownRows, "300.000000", strconv.Itoa(300+i)+".000000"))
	}
	work, e := f.contracts.EarningsPending(bg)
	if e != nil || len(work) != 1 || work[0].Month != previousMonth(1) || !work[0].First {
		t.Fatal("old months would appear by themselves", work, e)
	}
	for i := 14; i >= 1; i-- {
		if _, e := f.recalculate(t, 101, agency, previousMonth(i), "month-"+strconv.Itoa(i), 0, customerOf(11, "甲")); e != nil {
			t.Fatal(e)
		}
	}
	if _, months, e := f.view(t, session, previousMonth(14)); e != nil || len(months) != 14 || months[0] != previousMonth(1) {
		t.Fatal(months, e)
	}
	// Linked after adoption: explicit only.
	f.contracts.now = func() time.Time { return time.Now().Add(time.Minute) }
	f.agency(t, "late", "profit", 2500, 12)
	f.contracts.now = time.Now
	if work, e = f.contracts.EarningsPending(bg); e != nil || len(work) != 0 {
		t.Fatal("late agency received an earlier close", work, e)
	}
}

func TestRealEarningsRequireRegisteredUnrevokedSource(t *testing.T) {
	f, month := earningsFixtureFor(t, "real"), previousMonth(1)
	agency := f.agency(t, "one", "profit", 2500, 11)
	if _, e := f.contracts.EarningsPermit(bg, month); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("unregistered source accepted", e)
	}
	recovery, e := f.s.Recovery(bg)
	if e != nil {
		t.Fatal(e)
	}
	from, _ := earningsMonth(month)
	binding, e := f.s.RegisterSourceBinding(bg, "owner", "source", "approved", SourceBinding{Schema: "referral-source-binding/1", DatabaseID: f.options.DatabaseID, RecoveryID: recovery.Incarnation, SiteID: "main", SourceEpoch: "e1", NamespaceProof: "proof", LocatorSHA256: digest("location"), EvidenceRef: "evidence", ApprovedBy: "owner", HistoryFrom: from.Unix(), HistoryUntil: from.AddDate(1, 0, 0).Unix()})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = f.contracts.EarningsPermit(bg, previousMonth(2)); !errors.Is(e, ErrIdentity) {
		t.Fatal("month before approved history accepted", e)
	}
	f.close(t, month, 1, knownRows)
	if e = f.generate(t, agency, month, customerOf(11, "甲")); e != nil {
		t.Fatal(e)
	}
	_, _, session := f.partner(t, agency, "partner-one")
	next := f.receipt(t, month, 2, knownRows)
	if _, e = f.s.RevokeSourceAdmission(bg, "owner", "revoke", "stop", binding.Resource, "evidence", true); e != nil {
		t.Fatal(e)
	}
	if e = f.contracts.ImportClose(bg, f.archive, next); e == nil {
		t.Fatal("revoked source imported")
	}
	if _, e = f.recalculate(t, 101, agency, month, "after-revoke", 1, customerOf(11, "甲")); e == nil {
		t.Fatal("revoked source recalculated")
	}
	if items, _, e := f.view(t, session, month); e != nil || len(items) != 1 {
		t.Fatal("already shown result disappeared", items, e)
	}
}

func TestCloseImportResumesAndRejectsChangedVersion(t *testing.T) {
	f, month := earningsFixtureFor(t, "synthetic"), previousMonth(1)
	r := f.receipt(t, month, 1, knownRows)
	if e := f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "CREATE TRIGGER fail_chunk BEFORE INSERT ON ref_source_chunk BEGIN SELECT RAISE(ABORT,'injected'); END")
		return e
	}); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 5; i++ { // More failures than a manual job's attempt budget.
		if e := f.contracts.ImportClose(bg, f.archive, r); e == nil {
			t.Fatal("injected failure ignored")
		}
	}
	if seq, _ := f.contracts.AdoptedClose(bg, month); seq != 0 {
		t.Fatal("partial close adopted")
	}
	if e := f.s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, "DROP TRIGGER fail_chunk"); return e }); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 2; i++ {
		if e := f.contracts.ImportClose(bg, f.archive, r); e != nil {
			t.Fatal(e)
		}
	}
	if count(t, f.s, "ref_earnings_close") != 1 || count(t, f.s, "ref_source_fact") != 2 {
		t.Fatal("retry duplicated facts")
	}
	if _, e := f.contracts.AdoptImportedClose(bg, month, 1, strings.Repeat("e", 64)); !errors.Is(e, ErrConflict) {
		t.Fatal("same version with other contents accepted", e)
	}
	if e := f.contracts.ImportClose(bg, f.archive, f.receipt(t, month, 1, lossRows)); e == nil {
		t.Fatal("same version replaced")
	}
}

func TestManagerOpensAccountOnlyForOwnCreatedAgency(t *testing.T) {
	f := earningsFixtureFor(t, "synthetic")
	agency := f.agency(t, "one", "profit", 2500, 11)
	f.partner(t, agency, "partner-one")
	if page, e := f.s.Accounts(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), agency, "", 25); e != nil || len(page.Items) != 1 {
		t.Fatal(page, e)
	}
	accounts, e := NewAgentAccounts(bg, f.s, ident.NewPasswords())
	if e != nil {
		t.Fatal(e)
	}
	in := AccountCreate{Key: "x", Reason: "开通", AgencyID: agency, Login: "partner-x", RecipientProof: "x", ExpectedAgencyRevision: 1}
	if _, e = accounts.Create(bg, f.tokens[104].Token, f.proof(t, 104, ident.Grant), in); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("other manager opened an account", e)
	}
	if _, e = f.s.Accounts(bg, f.tokens[104].Token, f.proof(t, 104, ident.Grant), agency, "", 25); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("other manager listed accounts", e)
	}
}

func TestColleagueCanTakeOverUnlinkedCustomer(t *testing.T) {
	f := earningsFixtureFor(t, "synthetic")
	shared := strings.Repeat("b", 32)
	f.link(t, shared, 17, 0)
	f.link(t, "", 17, 1)
	got, e := f.contracts.ManagementCatalog(bg, f.tokens[102].Token, f.proof(t, 102, ident.Read))
	if e != nil || len(got.Groups) != 1 || got.Groups[0].Revision != 2 {
		t.Fatal(got.Groups, e)
	}
	if _, e = f.contracts.SaveManagementAssociation(bg, f.tokens[102].Token, f.proof(t, 102, ident.Manage), ManagementAssociationSave{Key: "take", AgencyID: shared, DirectoryEpoch: "dir", SnapshotDigest: strings.Repeat("a", 64), GroupID: 17, ExpectedRevision: 2}); e != nil {
		t.Fatal(e)
	}
	f.link(t, "", 17, 3)
	if got, e = f.contracts.ManagementCatalog(bg, f.tokens[104].Token, f.proof(t, 104, ident.Read)); e != nil || len(got.Groups) != 0 {
		t.Fatal("outsider sees the customer", got.Groups, e)
	}
}

// Edits made after the close was adopted, even within the same second, do not
// reach the automatic first result; edits made just before it do. A manager can
// still apply the current settings by recalculating.
func TestFirstResultUsesSettingsFromAdoption(t *testing.T) {
	f, m := earningsFixtureFor(t, "synthetic"), previousMonth(1)
	now := time.Now()
	f.s.now = func() time.Time { return now }
	f.contracts.now = f.s.now
	a, b := f.agency(t, "early", "profit", 2500, 11), f.agency(t, "other", "profit", 1000)
	edit := func(key string, rate, revision int64) {
		managementSave(t, f.contractFixture, ManagementAgencySave{Key: key, AgencyID: a, Name: "代理early", Method: "profit", RateBPS: rate, ExpectedRevision: revision})
	}
	edit("just-before", 2000, 1)
	f.close(t, m, 1, knownRows+lossRows+strings.ReplaceAll(unknownRows, "0.000000,unknown,usage,no_rates", "50.000000,agreed_allocation,usage,"))
	edit("just-after", 9000, 2)
	f.link(t, a, 12, 0) // Late customer.
	f.link(t, b, 11, 1) // Moved away before the first result was written.
	work, e := f.contracts.EarningsPending(bg)
	if e != nil || len(work) != 1 || work[0].AgencyID != a || !work[0].First {
		t.Fatal(work, e)
	}
	plan, e := f.contracts.FirstEarningsPlan(bg, a, m)
	if e != nil || len(plan.Groups) != 1 || plan.Groups[0].GroupID != 11 || plan.RateBPS != 2000 {
		t.Fatal(plan, e)
	}
	if e = f.contracts.GenerateEarnings(bg, m, plan, []EarningsCustomer{customerOf(11, "Org"), customerOf(12, "Late")}); !errors.Is(e, ErrInvalid) {
		t.Fatal("late customer accepted", e)
	}
	if e = f.contracts.GenerateEarnings(bg, m, plan, []EarningsCustomer{customerOf(11, "Org")}); e != nil {
		t.Fatal(e)
	}
	if v := f.detail(t, a, m); v.Customers != 1 || v.EstimateFen != "3600" || v.RateBPS != 2000 {
		t.Fatal(v)
	}
	if work, e = f.contracts.EarningsPending(bg); e != nil || len(work) != 0 {
		t.Fatal("the new agency silently received a finalized month", work, e)
	}
	if _, e = f.recalculate(t, 101, a, m, "manual", 1, customerOf(12, "Late")); e != nil {
		t.Fatal(e)
	}
	if v := f.detail(t, a, m); v.Customers != 1 || v.Items[0].GroupID != 12 || v.RateBPS != 9000 {
		t.Fatal(v)
	}
}
