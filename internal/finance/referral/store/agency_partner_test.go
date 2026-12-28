//go:build unix

package store

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

const originalPassword, ownPassword = "synthetic-original-password", "synthetic-partner-choice"

type partnerFixture struct {
	*earningsFixture
	accounts *AgentAccounts
	agencyID string
}

// partnerFixtureFor creates agency and login together, as the page does.
func partnerFixtureFor(t *testing.T) *partnerFixture {
	t.Helper()
	f := &partnerFixture{earningsFixture: earningsFixtureFor(t, "synthetic")}
	var e error
	if f.accounts, e = NewAgentAccounts(bg, f.s, ident.NewPasswords()); e != nil {
		t.Fatal(e)
	}
	out, e := f.save(t, "new", "代理甲", "Partner-East")
	if e != nil {
		t.Fatal(e)
	}
	f.agencyID = out.Resource
	return f
}
func (f *partnerFixture) record(t *testing.T, password string) string {
	t.Helper()
	v, e := f.accounts.HashPassword(bg, password)
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func (f *partnerFixture) save(t *testing.T, key, name, login string) (Outcome, error) {
	t.Helper()
	return f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage|ident.Grant), ManagementAgencySave{Key: key, Name: name, Method: "profit", RateBPS: 2500, Login: login, OriginalRecord: f.record(t, originalPassword)})
}
func (f *partnerFixture) loginState(t *testing.T, agency string) string {
	t.Helper()
	list, e := f.contracts.ManagementCatalog(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read))
	if e != nil {
		t.Fatal(e)
	}
	for _, v := range list.Agencies {
		if v.ID == agency {
			return v.LoginState
		}
	}
	t.Fatal("agency is not listed")
	return ""
}
func (f *partnerFixture) account(t *testing.T) AccountSummary {
	t.Helper()
	page, e := f.s.Accounts(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), f.agencyID, "", 25)
	if e != nil || len(page.Items) != 1 {
		t.Fatal(page, e)
	}
	return page.Items[0]
}
func (f *partnerFixture) login(t *testing.T, password string, ok bool) SessionDelivery {
	t.Helper()
	d, e := f.accounts.Login(bg, "partner-east", password)
	if ok && e != nil || !ok && !errors.Is(e, ident.ErrUnauthenticated) {
		t.Fatal("login", ok, e)
	}
	return d
}
func (f *partnerFixture) signedIn(t *testing.T, d SessionDelivery) bool {
	t.Helper()
	auth, e := ident.New(f.s, nil)
	if e != nil {
		t.Fatal(e)
	}
	_, e = auth.AuthorizeAgent(bg, d.Token)
	return e == nil
}
func (f *partnerFixture) enable(t *testing.T, key string, on bool) error {
	t.Helper()
	var revision int64
	if e := f.s.Read(bg, func(tx *sql.Tx) error { var e error; _, revision, e = agencyState(bg, tx, f.agencyID); return e }); e != nil {
		t.Fatal(e)
	}
	_, e := f.contracts.SetManagementAgencyEnabled(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), ManagementAgencyEnable{Key: key, AgencyID: f.agencyID, Enabled: on, ExpectedAgency: revision})
	return e
}

func TestPartnerOwnAndOriginalPasswordsBothWork(t *testing.T) {
	f := partnerFixtureFor(t)
	if a := f.account(t); a.Login != "partner-east" || !a.Activated || a.OwnPassword || !a.OriginalPassword || a.LastLoginAt != 0 {
		t.Fatal(a)
	}
	if count(t, f.s, "ref_activation") != 0 {
		t.Fatal("activation code created")
	}
	f.login(t, "synthetic-wrong-password", false)
	first := f.login(t, originalPassword, true)
	if a := f.account(t); a.LastLoginAt == 0 || !a.LastLoginOriginal {
		t.Fatal(a)
	}
	if e := f.accounts.ChangePassword(bg, first.Token, first.CSRF, "synthetic-wrong-password", ownPassword); !errors.Is(e, ident.ErrUnauthenticated) {
		t.Fatal("wrong current password", e)
	}
	if e := f.accounts.ChangePassword(bg, first.Token, first.CSRF, originalPassword, ownPassword); e != nil {
		t.Fatal(e)
	}
	if f.signedIn(t, first) {
		t.Fatal("old session survived")
	}
	own := f.login(t, ownPassword, true)
	if a := f.account(t); !a.OwnPassword || !a.OriginalPassword || a.LastLoginOriginal {
		t.Fatal(a)
	}
	f.login(t, originalPassword, true)
	if a := f.account(t); !a.LastLoginOriginal {
		t.Fatal(a)
	}
	// The manager replaces the original one: the partner's own still works.
	set := func(key string, record string, clear bool, revision int64) error {
		_, e := f.accounts.SetPassword(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountPassword{Key: key, Reason: "修改", PrincipalID: f.account(t).ID, ExpectedCredentialRevision: revision, ClearOwn: clear, OriginalRecord: record})
		return e
	}
	revision := f.account(t).CredentialRevision
	next := f.record(t, "synthetic-original-second")
	if e := set("replace", next, false, revision); e != nil {
		t.Fatal(e)
	}
	if f.signedIn(t, own) {
		t.Fatal("session survived a password change")
	}
	f.login(t, originalPassword, false)
	f.login(t, "synthetic-original-second", true)
	f.login(t, ownPassword, true)
	if e := set("stale", next, false, revision); !errors.Is(e, ErrConflict) {
		t.Fatal("stale revision accepted", e)
	}
	if e := set("clear", "", true, revision+1); e != nil {
		t.Fatal(e)
	}
	f.login(t, ownPassword, false)
	f.login(t, "synthetic-original-second", true)
	if e := set("nothing", "", false, revision+2); !errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
	outsider := AccountPassword{Key: "outsider", Reason: "修改", PrincipalID: f.account(t).ID, ExpectedCredentialRevision: revision + 2, OriginalRecord: next}
	if _, e := f.accounts.SetPassword(bg, f.tokens[104].Token, f.proof(t, 104, ident.Grant), outsider); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("other manager changed the password", e)
	}
	// Neither passwords nor their records reach the change history.
	var leaked int
	if e := f.s.Read(bg, func(tx *sql.Tx) error {
		return tx.QueryRow("SELECT (SELECT count(*) FROM ref_management_change WHERE payload LIKE '%argon2%' OR payload LIKE '%synthetic-original%')+(SELECT count(*) FROM ref_audit WHERE reason LIKE '%argon2%')").Scan(&leaked)
	}); e != nil || leaked != 0 {
		t.Fatal("password in history", leaked, e)
	}
}

func TestLastOwnPasswordCannotBeClearedWithoutOriginal(t *testing.T) {
	f := earningsFixtureFor(t, "synthetic")
	d, accounts, _ := f.partner(t, f.agency(t, "one", "profit", 2500), "partner-one")
	_, e := accounts.SetPassword(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountPassword{Key: "clear", Reason: "清除", PrincipalID: d.PrincipalID, ExpectedCredentialRevision: 2, ClearOwn: true})
	if !errors.Is(e, ErrInvalid) {
		t.Fatal("account left without any password", e)
	}
	if _, e = accounts.Login(bg, "partner-one", "synthetic-partner-password"); e != nil {
		t.Fatal(e)
	}
}

func TestAgencyWithLoginIsAllOrNothing(t *testing.T) {
	f := partnerFixtureFor(t)
	agencies, logins := count(t, f.s, "ref_agency"), count(t, f.s, "ref_principal")
	if _, e := f.save(t, "same-login", "代理乙", "PARTNER-EAST"); !errors.Is(e, ErrLoginTaken) || !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	if _, e := f.save(t, "same-name", "代理甲", "partner-west"); !errors.Is(e, ErrNameTaken) {
		t.Fatal(e)
	}
	if count(t, f.s, "ref_agency") != agencies || count(t, f.s, "ref_principal") != logins {
		t.Fatal("rejected creation left data")
	}
	if out, e := f.save(t, "new", "代理甲", "partner-east"); e != nil || !out.Replayed || out.Resource != f.agencyID {
		t.Fatal("retry of the same command", out, e)
	}
	// Opening a login needs the account right, not only the management right.
	in := ManagementAgencySave{Key: "no-grant", Name: "代理丙", Method: "profit", RateBPS: 2500, Login: "partner-north", OriginalRecord: "x"}
	if _, e := f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal(e)
	}
	catalog := func(user int64) string {
		c, e := f.contracts.ManagementCatalog(bg, f.tokens[user].Token, f.proof(t, user, ident.Read))
		if e != nil {
			t.Fatal(e)
		}
		for _, a := range c.Agencies {
			if a.ID == f.agencyID {
				return a.Logins
			}
		}
		return "missing"
	}
	if got := catalog(101); got != "partner-east" {
		t.Fatal(got)
	}
	if got := catalog(104); got != "missing" {
		t.Fatal("outsider sees the agency", got)
	}
}

func TestStoppedAgencyKeepsHistoryAndGetsNothingNew(t *testing.T) {
	f := partnerFixtureFor(t)
	f.link(t, f.agencyID, 11, 0)
	old, late := previousMonth(2), previousMonth(1)
	f.close(t, old, 1, knownRows)
	if _, e := f.recalculate(t, 101, f.agencyID, old, "old", 0, customerOf(11, "甲公司")); e != nil {
		t.Fatal(e)
	}
	session := f.login(t, originalPassword, true)
	before := f.detail(t, f.agencyID, old)
	if e := f.enable(t, "stop", false); e != nil {
		t.Fatal(e)
	}
	if e := f.enable(t, "stop-again", false); !errors.Is(e, ErrConflict) {
		t.Fatal("stopped twice", e)
	}
	if f.signedIn(t, session) {
		t.Fatal("session survived stopping")
	}
	f.login(t, originalPassword, false)
	f.close(t, late, 1, knownRows)
	if work, e := f.contracts.EarningsPending(bg); e != nil || len(work) != 0 {
		t.Fatal("stopped agency gets new earnings", work, e)
	}
	if after := f.detail(t, f.agencyID, old); after.EstimateFen != before.EstimateFen || after.Version != before.Version || after.State != "shown" {
		t.Fatal("history changed", after)
	}
	c, e := f.contracts.ManagementCatalog(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read))
	if e != nil || len(c.Groups) != 1 || c.Groups[0].AgencyID != f.agencyID {
		t.Fatal("customer link lost", c.Groups, e)
	}
	if e = f.enable(t, "start", true); e != nil {
		t.Fatal(e)
	}
	if f.signedIn(t, session) {
		t.Fatal("old session came back")
	}
	f.login(t, originalPassword, true)
	if work, e := f.contracts.EarningsPending(bg); e != nil || len(work) != 0 {
		t.Fatal("month closed while stopped was filled in silently", work, e)
	}
	if _, e = f.contracts.SetManagementAgencyEnabled(bg, f.tokens[104].Token, f.proof(t, 104, ident.Manage), ManagementAgencyEnable{Key: "outsider", AgencyID: f.agencyID, ExpectedAgency: 3}); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("outsider stopped the agency", e)
	}
}

func TestEarningsTotalsWaitForUnknownCost(t *testing.T) {
	f := earningsFixtureFor(t, "synthetic")
	known, mixed := f.agency(t, "one", "profit", 2500, 11, 13), f.agency(t, "two", "profit", 2500, 12)
	month := previousMonth(1)
	f.close(t, month, 1, knownRows+unknownRows+lossRows)
	if e := f.generate(t, known, month, customerOf(11, "甲"), customerOf(13, "丙")); e != nil {
		t.Fatal(e)
	}
	if e := f.generate(t, mixed, month, customerOf(12, "乙")); e != nil {
		t.Fatal(e)
	}
	// 280+10 revenue, 100+15 cost. The loss of 5 is part of the profit total but
	// counts as 0 in the share and is not taken from the other customer.
	v := f.detail(t, known, month)
	if *v.RevenueMicro != "290000000" || *v.CostMicro != "115000000" || *v.ProfitMicro != "175000000" || v.EstimateFen != "4500" {
		t.Fatal(*v.RevenueMicro, *v.CostMicro, *v.ProfitMicro, v.EstimateFen)
	}
	v = f.detail(t, mixed, month)
	if *v.RevenueMicro != "200000000" || v.CostMicro != nil || v.ProfitMicro != nil || v.PendingCustomers != 1 {
		t.Fatal(v)
	}
}

func TestUpgradeToOriginalPasswordKeepsAccounts(t *testing.T) {
	f := earningsFixtureFor(t, "synthetic")
	f.partner(t, f.agency(t, "one", "profit", 2500), "partner-one")
	o := f.options
	if e := f.s.Close(); e != nil {
		t.Fatal(e)
	}
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec("ALTER TABLE ref_management_agency DROP COLUMN ruled; ALTER TABLE ref_earnings_edition DROP COLUMN ruled; DROP INDEX ref_audit_actor; DROP TABLE ref_principal_original; DELETE FROM ref_schema_migration WHERE version>=20; UPDATE ref_control SET min_reader=19,min_writer=19; PRAGMA user_version=19;"); e != nil {
		t.Fatal(e)
	}
	_ = db.Close()
	if s, e := Open(bg, o); e == nil {
		_ = s.Close()
		t.Fatal("old database opened without an upgrade")
	}
	r, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "backup"))
	if e != nil || r.FromVersion != 19 || r.ToVersion != SchemaVersion {
		t.Fatal(r, e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	accounts, e := NewAgentAccounts(bg, s, ident.NewPasswords())
	if e != nil {
		t.Fatal(e)
	}
	if _, e = accounts.Login(bg, "partner-one", "synthetic-partner-password"); e != nil {
		t.Fatal("existing password lost", e)
	}
}

// Everything saved before optional rules had one, and must keep it exactly.
func TestUpgradeToOptionalRuleKeepsRulesAndAmounts(t *testing.T) {
	f, month := earningsFixtureFor(t, "synthetic"), previousMonth(1)
	agency := f.agency(t, "one", "profit", 2500, 11)
	f.close(t, month, 1, knownRows)
	if e := f.generate(t, agency, month, customerOf(11, "甲")); e != nil {
		t.Fatal(e)
	}
	o := f.options
	if e := f.s.Close(); e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(o.Directory, "referral.sqlite")
	db, e := openDB(bg, path, false)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec("ALTER TABLE ref_management_agency DROP COLUMN ruled; ALTER TABLE ref_earnings_edition DROP COLUMN ruled; DELETE FROM ref_schema_migration WHERE version=21; UPDATE ref_control SET min_reader=20,min_writer=20; PRAGMA user_version=20;"); e != nil {
		t.Fatal(e)
	}
	_ = db.Close()
	r, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "backup"))
	if e != nil || r.FromVersion != 20 || r.ToVersion != 21 {
		t.Fatal(r, e)
	}
	// The backup must open as is: a rollback only puts it back.
	saved, e := openDB(bg, r.BackupPath, false)
	if e != nil {
		t.Fatal(e)
	}
	var mode string
	var version int
	if e = errors.Join(saved.QueryRow("PRAGMA journal_mode").Scan(&mode), saved.QueryRow("PRAGMA user_version").Scan(&version), saved.Close()); e != nil || mode != "wal" || version != 20 {
		t.Fatal(mode, version, e)
	}
	plain, e := openDB(bg, path, false) // A daily backup comes back without WAL.
	if e != nil {
		t.Fatal(e)
	}
	if e = errors.Join(plain.QueryRow("PRAGMA journal_mode=DELETE").Scan(&mode), plain.Close()); e != nil || mode != "delete" {
		t.Fatal(mode, e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	var got string
	if e = s.Read(bg, func(tx *sql.Tx) error {
		return tx.QueryRowContext(bg, "SELECT m.method||m.rate_bps||m.ruled||'/'||e.method||e.rate_bps||e.ruled||'/'||i.estimate_fen FROM ref_management_agency m JOIN ref_earnings_edition e ON e.agency_id=m.agency_id JOIN ref_earnings_item i ON i.edition_id=e.id").Scan(&got)
	}); e != nil || got != "profit25001/profit25001/4500" {
		t.Fatal(got, e)
	}
}

func TestAgencyEditRenamesLoginWithoutDuplicates(t *testing.T) {
	f := partnerFixtureFor(t)
	if _, e := f.save(t, "second", "Partner Two", "partner-west"); e != nil {
		t.Fatal(e)
	}
	revision := int64(1)
	edit := func(key, name, login, password string) error {
		t.Helper()
		in := ManagementAgencySave{Key: key, AgencyID: f.agencyID, Name: name, Method: "profit", RateBPS: 2500, ExpectedRevision: revision, Login: login, ExpectedLoginState: f.loginState(t, f.agencyID)}
		if password != "" {
			in.OriginalRecord = f.record(t, password)
		}
		_, e := f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage|ident.Grant), in)
		if e == nil {
			revision++
		}
		return e
	}
	session := f.login(t, originalPassword, true)
	if e := edit("same", "代理甲", "partner-east", ""); e != nil {
		t.Fatal("own name and login must not count as duplicates", e)
	}
	if !f.signedIn(t, session) {
		t.Fatal("unchanged login ended the session")
	}
	// A record saved by the earlier version still has the narrower stored key.
	if e := f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "UPDATE ref_management_agency SET name_key='partner two' WHERE name='Partner Two'")
		return e
	}); e != nil {
		t.Fatal(e)
	}
	// Upper case, full width, spaces and invisible characters stay the same name.
	for i, name := range []string{"PARTNER two", "Partner  Two", "PartnerTwo", "Ｐａｒｔｎｅｒ Two", "Partner\u200bTwo"} {
		if e := edit("name-"+string(rune('a'+i)), name, "partner-east", ""); !errors.Is(e, ErrNameTaken) {
			t.Fatal(name, e)
		}
	}
	if e := edit("login", "新名字", " PARTNER-WEST ", ""); !errors.Is(e, ErrLoginTaken) {
		t.Fatal(e)
	}
	if f.account(t).Login != "partner-east" || !f.signedIn(t, session) {
		t.Fatal("refused edit changed the login")
	}
	if e := edit("rename", "新名字", "partner-north", ""); e != nil {
		t.Fatal(e)
	}
	if f.signedIn(t, session) {
		t.Fatal("session survived a new login")
	}
	f.login(t, originalPassword, false) // The former login no longer works.
	if _, e := f.accounts.Login(bg, "partner-north", originalPassword); e != nil {
		t.Fatal("password lost by renaming", e)
	}
	if e := edit("password", "新名字", "partner-north", "synthetic-original-second"); e != nil {
		t.Fatal(e)
	}
	if _, e := f.accounts.Login(bg, "partner-north", originalPassword); !errors.Is(e, ident.ErrUnauthenticated) {
		t.Fatal(e)
	}
	if _, e := f.accounts.Login(bg, "partner-north", "synthetic-original-second"); e != nil {
		t.Fatal(e)
	}
	// A stopped agency keeps its name and login reserved; freed ones are reusable.
	if e := f.enable(t, "stop", false); e != nil {
		t.Fatal(e)
	}
	if _, e := f.save(t, "stopped-name", "新名字", "partner-new"); !errors.Is(e, ErrNameTaken) {
		t.Fatal(e)
	}
	if _, e := f.save(t, "stopped-login", "代理丙", "partner-north"); !errors.Is(e, ErrLoginTaken) {
		t.Fatal(e)
	}
	if _, e := f.save(t, "freed", "代理甲", "partner-east"); e != nil {
		t.Fatal(e)
	}
	in := ManagementAgencySave{Key: "no-grant", AgencyID: f.agencyID, Name: "新名字", Method: "profit", RateBPS: 2500, ExpectedRevision: revision, Login: "partner-south"}
	if _, e := f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), in); !errors.Is(e, ident.ErrForbidden) {
		t.Fatal("login renamed without the account right", e)
	}
}

func TestAgencyEditOpensFirstLoginAndRefusesUnclearOnes(t *testing.T) {
	f := partnerFixtureFor(t)
	out := managementSave(t, f.contractFixture, ManagementAgencySave{Key: "plain", Name: strings.Repeat("长", 128), Method: "profit", RateBPS: 2500})
	edit := func(key, record string, revision int64, login string) error {
		_, e := f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage|ident.Grant), ManagementAgencySave{Key: key, AgencyID: out.Resource, Name: "代理丁", Method: "profit", RateBPS: 2500, ExpectedRevision: revision, Login: login, ExpectedLoginState: f.loginState(t, out.Resource), OriginalRecord: record})
		return e
	}
	if e := edit("no-password", "", 1, "partner-first"); !errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
	record := f.record(t, originalPassword)
	if e := edit("first", record, 1, "partner-first"); e != nil {
		t.Fatal(e)
	}
	if _, e := f.accounts.Login(bg, "partner-first", originalPassword); e != nil {
		t.Fatal(e)
	}
	if _, e := f.accounts.Create(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountCreate{Key: "extra", Reason: "second", AgencyID: out.Resource, Login: "partner-extra", ExpectedAgencyRevision: 1, RecipientProof: "电话核对"}); e != nil {
		t.Fatal(e)
	}
	if e := edit("unclear", "", 2, "partner-other"); !errors.Is(e, ErrInvalid) {
		t.Fatal("renamed one of several logins", e)
	}
	managed := ManagementAgencySave{Key: "too-long", Name: strings.Repeat("长", 129), Method: "profit", RateBPS: 2500}
	if _, e := f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage), managed); !errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
}

func TestCloseAdoptedInTheSecondOfResumingStaysManual(t *testing.T) {
	f := partnerFixtureFor(t)
	f.link(t, f.agencyID, 11, 0)
	now := time.Now()
	f.s.now = func() time.Time { return now }
	f.contracts.now = f.s.now
	if e := f.enable(t, "pause", false); e != nil {
		t.Fatal(e)
	}
	f.close(t, previousMonth(1), 1, knownRows)
	if e := f.enable(t, "restore", true); e != nil {
		t.Fatal(e)
	}
	if work, e := f.contracts.EarningsPending(bg); e != nil || len(work) != 0 {
		t.Fatal("a close from the stopped period was generated", work, e)
	}
}

// A form that was open before someone else opened or changed the login must not
// take that login over. The list shows only managers with the account right.
func TestStaleFormNeverChangesTheLogin(t *testing.T) {
	f := partnerFixtureFor(t)
	record := f.record(t, "synthetic-draft-password")
	save := func(key, agency, state string) error {
		_, e := f.contracts.SaveManagementAgency(bg, f.tokens[101].Token, f.proof(t, 101, ident.Manage|ident.Grant), ManagementAgencySave{Key: key, AgencyID: agency, Name: "改名", Method: "revenue", RateBPS: 100, ExpectedRevision: 1, Login: "draft-user", ExpectedLoginState: state, OriginalRecord: record})
		return e
	}
	// The same first login, opened by two managers.
	plain := managementSave(t, f.contractFixture, ManagementAgencySave{Key: "plain", Name: "代理乙", Method: "profit", RateBPS: 2500}).Resource
	before := f.loginState(t, plain)
	open := func(key, login string) error {
		_, e := f.accounts.Create(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountCreate{Key: key, Reason: "开通", AgencyID: plain, Login: login, ExpectedAgencyRevision: 1, OriginalRecord: f.record(t, originalPassword)})
		return e
	}
	if e := open("open", "actual-user"); e != nil {
		t.Fatal(e)
	}
	if e := open("open-again", "second-user"); !errors.Is(e, ErrConflict) {
		t.Fatal("a second first login was opened", e)
	}
	if e := save("stale-open", plain, before); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	if _, e := f.accounts.Login(bg, "actual-user", originalPassword); e != nil {
		t.Fatal("stale form changed the login", e)
	}
	// A password changed in the details, or by the partner.
	before = f.loginState(t, f.agencyID)
	account := f.account(t)
	if _, e := f.accounts.SetPassword(bg, f.tokens[101].Token, f.proof(t, 101, ident.Grant), AccountPassword{Key: "reset", Reason: "修改", PrincipalID: account.ID, ExpectedCredentialRevision: account.CredentialRevision, OriginalRecord: f.record(t, ownPassword)}); e != nil {
		t.Fatal(e)
	}
	if e := save("stale-password", f.agencyID, before); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	f.login(t, ownPassword, true)
	list, e := f.contracts.ManagementCatalog(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read))
	if e != nil {
		t.Fatal(e)
	}
	for _, v := range list.Agencies {
		if v.Name == "改名" || v.Method == "revenue" {
			t.Fatal("refused form saved its other fields", v)
		}
	}
	if e = save("fresh", f.agencyID, f.loginState(t, f.agencyID)); e != nil {
		t.Fatal(e)
	}
}

// Work that was picked up before the agency was stopped and resumed is refused
// by the write itself, not only left out of the next list.
func TestQueuedFirstResultIsRefusedAfterStop(t *testing.T) {
	f, m := partnerFixtureFor(t), previousMonth(1)
	f.link(t, f.agencyID, 11, 0)
	f.close(t, m, 1, knownRows)
	work, e := f.contracts.EarningsPending(bg)
	if e != nil || len(work) != 1 {
		t.Fatal(work, e)
	}
	plan, e := f.contracts.FirstEarningsPlan(bg, f.agencyID, m)
	if e != nil {
		t.Fatal(e)
	}
	queued := func() error {
		return f.contracts.GenerateEarnings(bg, m, plan, []EarningsCustomer{customerOf(11, "A")})
	}
	for _, on := range []bool{false, true} {
		if e = f.enable(t, strconv.FormatBool(on), on); e != nil {
			t.Fatal(e)
		}
		if e = queued(); !errors.Is(e, ErrEarningsUnready) {
			t.Fatal(on, e)
		}
	}
	if v := f.detail(t, f.agencyID, m); v.State != "not_generated" {
		t.Fatal(v.State)
	}
}
