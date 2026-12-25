//go:build linux || darwin

package referral

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/portal"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

// fakeRecon follows the provider's real /close.csv contract: newest version
// without seq, pinned detail with seq, and 404 while a month is still open.
type fakeRecon struct {
	mu     sync.Mutex
	closes map[string][]string
	down   bool
	paths  []string
}

func (f *fakeRecon) add(month, rows string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes[month] = append(f.closes[month], "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n"+rows)
}
func (f *fakeRecon) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.paths = append(f.paths, r.URL.Path)
	if f.down {
		w.WriteHeader(500)
		return
	}
	all, q := f.closes[r.URL.Query().Get("m")], r.URL.Query()
	seq := len(all)
	if q.Has("seq") {
		seq, _ = strconv.Atoi(q.Get("seq"))
	}
	if r.URL.Path != "/close.csv" || seq < 1 || seq > len(all) {
		http.Error(w, "not finalized", 404)
		return
	}
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("X-Recon-Close-Seq", strconv.Itoa(seq))
	w.Header().Set("X-Recon-Facts-SHA256", hashImport([]byte(all[seq-1])))
	if q.Get("detail") == "1" {
		_, _ = w.Write([]byte(all[seq-1]))
	} else {
		_, _ = w.Write([]byte("summary\n"))
	}
}

type autoAuthority struct{}

func (autoAuthority) Qualify(_ context.Context, s ident.Subject) (ident.Qualification, error) {
	return ident.Qualification{Subject: s, Enabled: true, Role: 100, AuthVersion: 7}, nil
}

type autoDirectory struct {
	mu     sync.Mutex
	groups map[int64]source.DirectorySnapshot
	down   bool
	bad    int64 // Only this group fails.
}

func (d *autoDirectory) set(id int64, name string, members ...int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.groups[id] = source.DirectorySnapshot{DirectoryEpoch: "dir", SiteID: "main", SourceEpoch: "e1", GroupID: id, Name: name, Members: members}
}
func (d *autoDirectory) Snapshot(_ context.Context, id int64) (source.DirectorySnapshot, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.down || id == d.bad {
		return source.DirectorySnapshot{}, ident.ErrBackendUnavailable
	}
	s, ok := d.groups[id]
	if !ok {
		s = source.DirectorySnapshot{DirectoryEpoch: "dir", SiteID: "main", SourceEpoch: "e1", GroupID: id, Deleted: true}
	}
	s.ObservedAt = time.Now().Unix()
	return s, nil
}

type autoFixture struct {
	*Runtime
	recon                *fakeRecon
	dir                  *autoDirectory
	agent                *agentAuth
	token, csrf, monitor string
	month                string
}

func autoFixtureFor(t *testing.T) *autoFixture {
	t.Helper()
	ctx, now := t.Context(), time.Now()
	o := store.Options{Directory: filepath.Join(t.TempDir(), "referral"), Environment: "synthetic"}
	id, e := store.Initialize(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	o.DatabaseID = id.DatabaseID
	s, e := store.Open(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.BootstrapStaff(ctx, "op", "staff", "fixture", store.StaffBootstrap{ApprovalRef: "roster", ApprovedBy: "owner", Entries: []store.StaffBootstrapEntry{
		{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 101}, PersonID: "one", Capabilities: ident.Read | ident.Manage | ident.Grant, ValidFrom: now.Unix() - 60, ValidUntil: now.Unix() + 3600}}}); e != nil {
		t.Fatal(e)
	}
	_ = s.Close()
	r, e := Open(ctx, Config{Enabled: true, Store: o})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = r.Close() })
	if e = r.ConfigureStaff(autoAuthority{}, "main", "e1"); e != nil {
		t.Fatal(e)
	}
	f := &autoFixture{Runtime: r, recon: &fakeRecon{closes: map[string][]string{}}, dir: &autoDirectory{groups: map[int64]source.DirectorySnapshot{}}, monitor: "monitor-session"}
	local := now.In(time.FixedZone("CST", 8*3600))
	f.month = time.Date(local.Year(), local.Month(), 1, 0, 0, 0, 0, local.Location()).AddDate(0, -1, 0).Format("2006-01")
	server := httptest.NewServer(f.recon)
	t.Cleanup(server.Close)
	if e = r.ConfigureEarnings(server.URL, filepath.Join(o.Directory, "recon-close")); e != nil {
		t.Fatal(e)
	}
	// Set the directory directly: tests run each check themselves.
	r.directory = f.dir
	d, e := r.IssueStaff(ctx, store.StaffLogin{Subject: r.StaffSubject(101), SourceVersion: 7, Role: 100, MonitorToken: f.monitor, MonitorExpiresAt: now.Add(time.Hour)})
	if e != nil {
		t.Fatal(e)
	}
	f.token, f.csrf = d.Token, d.CSRF
	auth, e := ident.New(r.store, nil)
	if e != nil {
		t.Fatal(e)
	}
	f.agent = &agentAuth{accounts: r.accounts, authorization: auth, business: &agentBusiness{contracts: r.contracts, store: r.store, auth: auth}}
	return f
}
func (f *autoFixture) agency(t *testing.T, name, method string, rate int64, groups ...int64) string {
	t.Helper()
	out, e := f.SaveManagementAgency(t.Context(), f.token, f.monitor, f.csrf, store.ManagementAgencySave{Key: name, Name: name, Method: method, RateBPS: rate})
	if e != nil {
		t.Fatal(e)
	}
	for _, g := range groups {
		if _, e = f.SaveManagementAssociation(t.Context(), f.token, f.monitor, f.csrf, store.ManagementAssociationSave{Key: name + strconv.FormatInt(g, 10), AgencyID: out.Resource, GroupID: g}); e != nil {
			t.Fatal(e)
		}
	}
	return out.Resource
}

// partner goes through the same HTTP boundary as the Finance process.
func (f *autoFixture) partner(t *testing.T, agency, login string) func(string) *httptest.ResponseRecorder {
	t.Helper()
	d, e := f.CreateAccount(t.Context(), f.token, f.monitor, f.csrf, store.AccountCreate{Key: login, Reason: "开通", AgencyID: agency, Login: login, RecipientProof: "电话核对", ExpectedAgencyRevision: 1})
	if e != nil {
		t.Fatal(e)
	}
	h := portal.CoreHandler(f.agent)
	if w := callAgentHTTP(h, "/auth/activate", `{"token":"`+d.ActivationToken+`","password":"synthetic-partner-password"}`, "", ""); w.Code != 200 {
		t.Fatal(w.Code)
	}
	w := callAgentHTTP(h, "/auth/login", `{"login":"`+login+`","password":"synthetic-partner-password"}`, "", "")
	var s portal.Session
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &s) != nil {
		t.Fatal(w.Code)
	}
	return func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", "http://referral.core"+portal.Prefix+path, nil)
		r.Header.Set("Authorization", "Bearer "+s.Token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
}

const autoRows = "11,A,1,g,secret-supplier,1,300.000000,100.000000,agreed_allocation,usage,\n12,B,2,g,secret-supplier,1,200.000000,0.000000,unknown,usage,no_rates\n"

func TestFinalizedMonthAppearsInFinanceWithoutManualPublication(t *testing.T) {
	f := autoFixtureFor(t)
	f.dir.set(11, "甲公司", 1)
	f.dir.set(12, "乙公司", 2)
	f.dir.set(13, "丙公司", 3)
	first := f.agency(t, "代理一", "profit", 2500, 11, 12)
	second := f.agency(t, "代理二", "revenue", 800, 13)
	one, two := f.partner(t, first, "partner-one"), f.partner(t, second, "partner-two")
	path := "/me/earnings?limit=100&month=" + f.month
	if e := f.updateEarnings(t.Context(), time.Now()); e != nil {
		t.Fatal(e)
	}
	if w := one("/me/months"); w.Code != 200 || strings.Contains(w.Body.String(), f.month) {
		t.Fatal("open month shown", w.Body.String())
	}
	f.recon.add(f.month, autoRows+"13,C,3,g,secret-supplier,1,50.000000,10.000000,agreed_allocation,usage,\n")
	if e := f.updateEarnings(t.Context(), time.Now()); e != nil {
		t.Fatal(e)
	}
	w := one(path)
	var page portal.Customers
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Items) != 2 {
		t.Fatal(w.Code, w.Body.String())
	}
	a, b := page.Items[0], page.Items[1]
	if a.Alias != "甲公司" || a.Monthly.RevenueMicro != "300000000" || *a.Monthly.CostMicro != "100000000" || *a.Monthly.ProfitMicro != "200000000" || *a.EstimateFen != "5000" {
		t.Fatal(w.Body.String())
	}
	if b.Alias != "乙公司" || b.Monthly.RevenueMicro != "200000000" || b.Monthly.CostMicro != nil || b.Monthly.ProfitMicro != nil || b.EstimateFen != nil {
		t.Fatal("unknown cost must stay unconfirmed", w.Body.String())
	}
	for _, private := range []string{"rate", "2500", "method", "cost_status", "cost_basis", "secret-supplier", "丙公司", "user", "group", "sequence", "version", "分摊", "暂估"} {
		if strings.Contains(w.Body.String(), private) {
			t.Fatal("partner response explains or leaks", private, w.Body.String())
		}
	}
	if w = two(path); w.Code != 200 || !strings.Contains(w.Body.String(), "丙公司") || strings.Contains(w.Body.String(), "甲公司") || !strings.Contains(w.Body.String(), `"estimate_fen":"400"`) {
		t.Fatal("agencies are not isolated", w.Body.String())
	}
	if w = two(path + "&view=" + page.View); w.Code != 404 {
		t.Fatal("another partner reused a view", w.Code)
	}
	report, e := f.ManagementReport(t.Context(), f.token, f.monitor, f.month)
	if e != nil || report.Earnings[first].EstimateFen != "5000" || report.Earnings[first].PendingCustomers != 1 || *report.Customers[0].RevenueMicro != 300000000 {
		t.Fatal(report, e)
	}
	// Repeated checks make no further version and do not download again.
	before := len(f.recon.paths)
	if e = f.updateEarnings(t.Context(), time.Now()); e != nil {
		t.Fatal(e)
	}
	if len(f.recon.paths)-before != earningsMonths {
		t.Fatal("unchanged close downloaded again")
	}
	for _, p := range f.recon.paths {
		if p != "/close.csv" {
			t.Fatal("trial interface was read", p)
		}
	}
	// New close: amounts change, names stay as first shown.
	f.dir.set(11, "甲公司改名", 1, 55)
	f.recon.add(f.month, strings.ReplaceAll(autoRows, "0.000000,unknown,usage,no_rates", "120.000000,agreed_allocation,usage,")+"13,C,3,g,s,1,50.000000,10.000000,agreed_allocation,usage,\n")
	if e = f.updateEarnings(t.Context(), time.Now()); e != nil {
		t.Fatal(e)
	}
	if w = one(path); !strings.Contains(w.Body.String(), `"甲公司"`) || !strings.Contains(w.Body.String(), `"estimate_fen":"2000"`) {
		t.Fatal(w.Body.String())
	}
	if w = one(path + "&view=" + page.View); w.Code != 404 {
		t.Fatal("two versions could be mixed while paging", w.Code)
	}
}

func TestManagerRecalculatesAndPausesThroughRuntime(t *testing.T) {
	f := autoFixtureFor(t)
	f.dir.set(11, "甲公司", 1)
	agency := f.agency(t, "代理一", "profit", 2500, 11)
	partner := f.partner(t, agency, "partner-one")
	f.recon.add(f.month, autoRows)
	if e := f.updateEarnings(t.Context(), time.Now()); e != nil {
		t.Fatal(e)
	}
	path := "/me/earnings?limit=100&month=" + f.month
	report, e := f.ManagementReport(t.Context(), f.token, f.monitor, f.month)
	if e != nil {
		t.Fatal(e)
	}
	var revision int64
	for _, a := range report.Catalog.Agencies {
		if a.ID == agency {
			revision = a.Revision
		}
	}
	if _, e = f.SaveManagementAgency(t.Context(), f.token, f.monitor, f.csrf, store.ManagementAgencySave{Key: "rate", AgencyID: agency, Name: "代理一", Method: "profit", RateBPS: 5000, ExpectedRevision: revision}); e != nil {
		t.Fatal(e)
	}
	if w := partner(path); !strings.Contains(w.Body.String(), `"estimate_fen":"5000"`) {
		t.Fatal("rate change rewrote a shown month", w.Body.String())
	}
	if _, e = f.RecalculateEarnings(t.Context(), f.token, f.monitor, f.csrf, "again", agency, f.month, 1); e != nil {
		t.Fatal(e)
	}
	if w := partner(path); !strings.Contains(w.Body.String(), `"estimate_fen":"10000"`) {
		t.Fatal(w.Body.String())
	}
	if _, e = f.PauseEarnings(t.Context(), f.token, f.monitor, f.csrf, "pause", agency, f.month, true); e != nil {
		t.Fatal(e)
	}
	if w := partner(path); strings.Contains(w.Body.String(), "甲公司") {
		t.Fatal("paused month still shown", w.Code, w.Body.String())
	}
	if w := partner("/me/months"); w.Code != 200 || strings.Contains(w.Body.String(), f.month) {
		t.Fatal("paused month still listed", w.Body.String())
	}
	if _, e = f.PauseEarnings(t.Context(), f.token, f.monitor, f.csrf, "resume", agency, f.month, false); e != nil {
		t.Fatal(e)
	}
	if w := partner(path); !strings.Contains(w.Body.String(), "甲公司") {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestOneAgencyProblemAndOutagesDoNotSpread(t *testing.T) {
	f := autoFixtureFor(t)
	f.dir.set(11, "甲", 1)
	f.dir.set(12, "乙", 4)
	f.dir.set(13, "丙", 2)
	f.agency(t, "代理一", "profit", 2500, 11)
	two := f.agency(t, "代理二", "profit", 2500, 12)
	three := f.agency(t, "代理三", "profit", 2500, 13)
	f.recon.add(f.month, autoRows)
	f.recon.down = true
	if e := f.updateEarnings(t.Context(), time.Now()); earningsProblem(e) != "RECON_UNAVAILABLE" {
		t.Fatal(e)
	}
	f.recon.down, f.dir.down = false, true
	if e := f.updateEarnings(t.Context(), time.Now()); !errors.Is(e, ident.ErrBackendUnavailable) {
		t.Fatal("directory outage dropped customers", e)
	}
	f.dir.down, f.dir.bad = false, 12
	_ = f.updateEarnings(t.Context(), time.Now())
	work, e := f.contracts.EarningsPending(t.Context())
	if e != nil || len(work) != 1 || work[0].AgencyID != two {
		t.Fatal("only the affected agency may wait", work, e)
	}
	f.dir.bad = 0
	if e = f.updateEarnings(t.Context(), time.Now()); e != nil {
		t.Fatal(e)
	}
	// A customer moved after its month was counted stays with the first agency.
	if _, e = f.SaveManagementAssociation(t.Context(), f.token, f.monitor, f.csrf, store.ManagementAssociationSave{Key: "move", AgencyID: three, GroupID: 12, ExpectedRevision: 1}); e != nil {
		t.Fatal(e)
	}
	if _, e = f.RecalculateEarnings(t.Context(), f.token, f.monitor, f.csrf, "take", three, f.month, 1); !errors.Is(e, store.ErrEarningsOverlap) {
		t.Fatal("one customer counted for two agencies", e)
	}
}

func TestPartnerViewsAreBoundedPerSession(t *testing.T) {
	f := autoFixtureFor(t)
	f.dir.set(11, "甲", 1)
	f.dir.set(13, "丙", 2)
	one := f.partner(t, f.agency(t, "代理一", "profit", 2500, 11), "partner-one")
	two := f.partner(t, f.agency(t, "代理二", "profit", 2500, 13), "partner-two")
	f.recon.add(f.month, autoRows)
	if e := f.updateEarnings(t.Context(), time.Now()); e != nil {
		t.Fatal(e)
	}
	path := "/me/earnings?limit=100&month=" + f.month
	for i := 0; i < 300; i++ {
		if w := one(path); w.Code != 200 {
			t.Fatal("refresh limited", i, w.Code)
		}
	}
	if w := two(path); w.Code != 200 {
		t.Fatal("one partner's refreshes blocked another", w.Code)
	}
	if n := len(f.agent.business.views); n > 2*maxSessionViews {
		t.Fatal("views not bounded", n)
	}
}

func TestAutomaticWorkerStartsAndStopsWithRuntime(t *testing.T) {
	f := autoFixtureFor(t)
	f.dir.set(11, "甲", 1)
	agency := f.agency(t, "代理一", "profit", 2500, 11)
	f.recon.add(f.month, autoRows)
	f.startEarnings()
	deadline := time.Now().Add(15 * time.Second)
	for f.EarningsStatus().CheckedAt == 0 {
		if time.Now().After(deadline) {
			t.Fatal("worker did not run")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if v, _, e := f.EarningsDetail(t.Context(), f.token, f.monitor, agency, f.month); e != nil || v.State != "shown" {
		t.Fatal(v, e)
	}
	if e := f.Close(); e != nil {
		t.Fatal(e)
	}
}

func TestReconAddressMustBePrivate(t *testing.T) {
	r, _, _ := agentRuntimeFixture(t)
	if e := r.ConfigureStaff(autoAuthority{}, "main", "e1"); e != nil {
		t.Fatal(e)
	}
	for _, origin := range []string{"https://recon:8095", "http://8.8.8.8:8095", "http://recon.example.com", "http://user@recon:8095", "http://recon:8095/path", "http://"} {
		if e := r.ConfigureEarnings(origin, filepath.Join(t.TempDir(), "a")); e == nil {
			t.Fatal("accepted", origin)
		}
		if r.ownedArchive != nil {
			_ = r.ownedArchive.Close()
			r.ownedArchive = nil
		}
	}
	if e := r.ConfigureEarnings("http://recon:8095", filepath.Join(t.TempDir(), "b")); e != nil {
		t.Fatal(e)
	}
}

func TestAutomaticEarningsSettings(t *testing.T) {
	env := map[string]string{"MONITOR_REFERRAL_ENABLED": "true", "MONITOR_REFERRAL_RECON_URL": "http://recon:8095", "MONITOR_REFERRAL_RECON_ARCHIVE": "/private/closes"}
	get := func(k string) string { return env[k] }
	c, e := ConfigFromEnv(get)
	if e != nil || !c.AutomaticEarnings || c.CloseOrigin != "http://recon:8095" || c.CloseArchive != "/private/closes" {
		t.Fatal(c, e)
	}
	env["MONITOR_REFERRAL_AUTO_EARNINGS"] = "false"
	if c, e = ConfigFromEnv(get); e != nil || c.AutomaticEarnings {
		t.Fatal(c, e)
	}
	env["MONITOR_REFERRAL_AUTO_EARNINGS"] = "maybe"
	if _, e = ConfigFromEnv(get); e == nil {
		t.Fatal("unclear setting accepted")
	}
}
