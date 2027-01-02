//go:build linux || darwin

package referral

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/portal"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

// fakeRecon follows the provider's real /close.csv contract: newest version
// without seq, pinned detail with seq, and 404 while a month is still open.
// An open month is served as the /audit.json and /export.csv pair instead.
type fakeRecon struct {
	mu     sync.Mutex
	closes map[string][]string
	down   bool
	paths  []string
	open   map[string]string // rows of the running calculation
	at     int64             // its computation time
	torn   int               // exports still to be served from another calculation
}

const factsHeader = "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n"

func (f *fakeRecon) add(month, rows string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes[month] = append(f.closes[month], factsHeader+rows)
}
func (f *fakeRecon) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.paths = append(f.paths, r.URL.Path)
	if f.down {
		w.WriteHeader(500)
		return
	}
	if r.URL.Path == "/audit.json" || r.URL.Path == "/export.csv" {
		f.serveOpen(w, r)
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

func (f *fakeRecon) serveOpen(w http.ResponseWriter, r *http.Request) {
	month := r.URL.Query().Get("m")
	body := []byte(factsHeader + f.open[month])
	if r.URL.Path == "/export.csv" {
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		if f.torn > 0 {
			f.torn--
			body = append(body, "11,A,1,g,s,1,1.000000,0.000000,agreed_allocation,usage,\n"...)
		}
		_, _ = w.Write(body)
		return
	}
	at := f.at
	if at == 0 {
		at = time.Now().Unix()
	}
	users := []any{}
	for i, line := range strings.Split(strings.TrimSpace(f.open[month]), "\n") {
		c := strings.Split(line, ",")
		if len(c) != 11 {
			continue
		}
		micro := func(s string) int64 { n, _ := strconv.ParseInt(strings.Replace(s, ".", "", 1), 10, 64); return n }
		revenue, cost, actual, quote, unknown, rows := micro(c[6]), micro(c[7]), int64(0), int64(0), int64(0), 0
		switch c[8] {
		case "quote_estimate":
			quote = cost
		case "unknown":
			unknown, rows = revenue, 1
		default:
			actual = cost
		}
		id, _ := strconv.ParseInt(c[2], 10, 64)
		if id < 1 {
			panic("one row per user expected, row " + strconv.Itoa(i))
		}
		users = append(users, map[string]any{"user_id": id, "customer_ids": []string{c[0]}, "revenue": revenue, "actual_cost": actual, "estimated_cost": quote, "unknown_cost_revenue": unknown, "unknown_cost_rows": rows, "known_cost_margin": revenue - cost - unknown, "company_own_pool_cost": 0, "company_margin_floor_cost": 0, "before_company_cost": cost, "before_company_known_cost_margin": revenue - cost - unknown, "cost_evidence_complete": false, "cost_evidence_gaps": []any{}})
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Recon-Audit-Schema", "1")
	w.Header().Set("X-Recon-Basis", "current-calculation")
	w.Header().Set("X-Recon-Computed-At", strconv.FormatInt(at, 10))
	w.Header().Set("X-Recon-Facts-SHA256", hashImport(body))
	_ = json.NewEncoder(w).Encode(map[string]any{
		"schema_version": 1, "month": month, "computed_at": at, "currency": "CNY", "units_per_yuan": 1000000, "cost_basis": "after_company_adjustments", "usage": map[string]any{"Expected": 619, "Synced": 619, "Final": 595, "Failed": 0, "Stale": 0, "Unfinal": 0, "UnfinalFirst": 0, "Missing": nil, "Since": 0, "Revisions": 0}, "usage_final": false, "actual_bills_complete": false, "costs_attributed": false, "sampling_status": "pending", "exact_request_matching": false, "adjustment_trace_available": true, "facts_sha256": hashImport(body), "closed": nil,
		"users": users, "suppliers": []any{}, "possible_shared_bill_sources": nil, "confirmed_shared_bill_sources": []any{}, "company": []any{}, "checks": []any{}, "limitations": []string{"open month"}, "evidence_gaps": []any{}, "bill_progress": []any{}, "purchase_rate_gaps": []any{}, "unpriced_usage": []any{},
		"cost_evidence_assessment": map[string]any{"strict_cost_ready": false, "reasons": []string{"usage_not_final"}, "snapshot_closable_under_existing_policy": false, "scope": "current_calculation_only"}})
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
	f := &autoFixture{Runtime: r, recon: &fakeRecon{closes: map[string][]string{}, open: map[string]string{}}, dir: &autoDirectory{groups: map[int64]source.DirectorySnapshot{}}, monitor: "monitor-session"}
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
	out, e := f.SaveManagementAgency(t.Context(), f.token, f.monitor, f.csrf, store.ManagementAgencySave{Key: name, Name: name, Method: method, RateBPS: rate}, "")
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
	if len(f.recon.paths)-before != earningsMonths+2 { // One audit/export pair for the current month.
		t.Fatal("unchanged close downloaded again")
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
	if _, e = f.SaveManagementAgency(t.Context(), f.token, f.monitor, f.csrf, store.ManagementAgencySave{Key: "rate", AgencyID: agency, Name: "代理一", Method: "profit", RateBPS: 5000, ExpectedRevision: revision}, ""); e != nil {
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

// Recon restarts with Monitor. The first checks come quickly; a long outage and
// every other problem keep the normal pace.
func TestEarningsRetryAfterRestart(t *testing.T) {
	down := fmt.Errorf("x: %w", recon.ErrUnavailable)
	var got []time.Duration
	for n := 1; n <= 6; n++ {
		got = append(got, earningsWait(down, n))
	}
	want := []time.Duration{15 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, earningsRetry, earningsRetry}
	if !slices.Equal(got, want) || earningsWait(nil, 0) != earningsInterval || earningsWait(store.ErrEarningsUnready, 1) != earningsRetry {
		t.Fatal(got)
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

func TestOpenMonthShowsRunningAmountsUntilClose(t *testing.T) {
	f := autoFixtureFor(t)
	current := time.Now().In(time.FixedZone("CST", 8*3600)).Format("2006-01")
	f.dir.set(11, "甲公司", 1)
	f.dir.set(12, "乙公司", 2)
	f.dir.set(13, "丙公司", 3)
	first := f.agency(t, "代理一", "profit", 2500, 11, 12)
	second := f.agency(t, "代理二", "profit", 2500, 13)
	one, two := f.partner(t, first, "partner-one"), f.partner(t, second, "partner-two")
	update := func() {
		t.Helper()
		if e := f.updateEarnings(t.Context(), time.Now()); e != nil {
			t.Fatal(e)
		}
	}
	f.recon.open[current], f.recon.open[f.month] = autoRows, autoRows
	f.recon.torn = 1 // Recon recalculated between the two reads once.
	update()
	for _, month := range []string{current, f.month} {
		w := one("/me/earnings?limit=100&month=" + month)
		var page portal.Customers
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Items) != 2 {
			t.Fatal(month, w.Code, w.Body.String())
		}
		a, b := page.Items[0], page.Items[1]
		if a.Basis != "current-calculation" || a.AsOf == "" || a.Monthly.RevenueMicro != "300000000" || *a.Monthly.ProfitMicro != "200000000" || *a.EstimateFen != "5000" || b.Monthly.CostMicro != nil || b.EstimateFen != nil {
			t.Fatal(w.Body.String())
		}
		for _, private := range []string{"rate", "2500", "method", "secret-supplier", "user", "group", "agreed"} {
			if strings.Contains(w.Body.String(), private) {
				t.Fatal("open month leaks", private, w.Body.String())
			}
		}
		if w = two("/me/earnings?limit=100&month=" + month); strings.Contains(w.Body.String(), "A") && strings.Contains(w.Body.String(), "300000000") {
			t.Fatal("agencies are not isolated", w.Body.String())
		}
	}
	if w := one("/me/months"); !strings.Contains(w.Body.String(), current) || !strings.Contains(w.Body.String(), f.month) {
		t.Fatal(w.Body.String())
	}
	if w := two("/me/months"); strings.Contains(w.Body.String(), current) {
		t.Fatal("agency without usage got an open month", w.Body.String())
	}
	v, _, e := f.EarningsDetail(t.Context(), f.token, f.monitor, first, current)
	if e != nil || v.State != "provisional" || v.Version != 0 || v.EstimateFen != "5000" || v.PendingCustomers != 1 || v.RecordedAt == 0 {
		t.Fatal(v, e)
	}
	report, e := f.ManagementReport(t.Context(), f.token, f.monitor, current)
	if e != nil || report.Customers[0].RevenueMicro == nil || *report.Customers[0].RevenueMicro != 300000000 || report.Customers[2].RevenueMicro != nil {
		t.Fatal(report.Customers, e)
	}
	// An outage keeps the last amounts with their own time.
	path := "/me/earnings?limit=100&month=" + f.month
	f.recon.down = true
	if e := f.updateEarnings(t.Context(), time.Now()); earningsProblem(e) != "RECON_UNAVAILABLE" {
		t.Fatal(e)
	}
	if w := one(path); !strings.Contains(w.Body.String(), `"estimate_fen":"5000"`) {
		t.Fatal(w.Body.String())
	}
	// A newer calculation is a new version: an old page position is refused.
	var page portal.Customers
	if w := one(path); json.Unmarshal(w.Body.Bytes(), &page) != nil {
		t.Fatal(w.Body.String())
	}
	f.recon.down, f.recon.at = false, time.Now().Unix()+5
	f.recon.open[f.month] = strings.ReplaceAll(autoRows, "300.000000", "500.000000")
	update()
	if w := one(path + "&view=" + page.View); w.Code != 404 {
		t.Fatal("two calculations mixed", w.Code)
	}
	if w := one(path); !strings.Contains(w.Body.String(), `"estimate_fen":"10000"`) {
		t.Fatal(w.Body.String())
	}
	// A pair that never agrees is refused and the previous amounts stay.
	f.recon.torn = 4
	if e := f.updateEarnings(t.Context(), time.Now()); earningsProblem(e) != "RECON_INVALID" {
		t.Fatal(e)
	}
	f.recon.torn = 0
	// The close takes over; the other month is still open.
	f.recon.add(f.month, autoRows)
	update()
	w := one(path)
	if !strings.Contains(w.Body.String(), `"fixed-close"`) || strings.Contains(w.Body.String(), "current-calculation") || !strings.Contains(w.Body.String(), `"estimate_fen":"5000"`) {
		t.Fatal(w.Body.String())
	}
	if w = one("/me/earnings?limit=100&month=" + current); !strings.Contains(w.Body.String(), "current-calculation") {
		t.Fatal(w.Body.String())
	}
	// Removing the association ends access to the open month at once.
	if _, e = f.SaveManagementAssociation(t.Context(), f.token, f.monitor, f.csrf, store.ManagementAssociationSave{Key: "off", AgencyID: "", GroupID: 11, ExpectedRevision: 1}); e != nil {
		t.Fatal(e)
	}
	if w = one("/me/earnings?limit=100&month=" + current); strings.Contains(w.Body.String(), "300000000") {
		t.Fatal("ended association still shown", w.Body.String())
	}
}

// Every month of a partner is added up from what each month itself shows.
func TestAllMonthsAddUpForBothSides(t *testing.T) {
	f := autoFixtureFor(t)
	current := time.Now().In(time.FixedZone("CST", 8*3600)).Format("2006-01")
	last, _ := time.Parse("2006-01", f.month)
	older := last.AddDate(0, -2, 0).Format("2006-01")
	gap := last.AddDate(0, -1, 0).Format("2006-01")
	f.dir.set(11, "甲公司", 1)
	f.dir.set(12, "乙公司", 2)
	f.dir.set(13, "丙公司", 3)
	first := f.agency(t, "代理一", "profit", 2500, 11, 12)
	second := f.agency(t, "代理二", "profit", 2500, 13)
	one, two := f.partner(t, first, "partner-one"), f.partner(t, second, "partner-two")
	known := "11,A,1,g,secret-supplier,1,300.000000,100.000000,agreed_allocation,usage,\n"
	f.recon.add(older, known)
	f.recon.add(f.month, autoRows)
	f.recon.open[current] = known
	if e := f.updateEarnings(t.Context(), time.Now()); e != nil {
		t.Fatal(e)
	}
	// A month closed before the agency existed waits for the manager.
	if _, e := f.RecalculateEarnings(t.Context(), f.token, f.monitor, f.csrf, "older", first, older, 0); e != nil {
		t.Fatal(e)
	}
	months, all, e := f.ManagementMonths(t.Context(), f.token, f.monitor)
	if e != nil || !slices.Equal(months, []string{current, f.month, gap, older}) || len(all) != 2 {
		t.Fatal(months, all, e)
	}
	for i, state := range []string{"provisional", "shown", "not_closed", "shown"} {
		v := all[first][i]
		if v.Month != months[i] || v.State != state || v.Items != nil {
			t.Fatal(i, v)
		}
		single, _, e := f.EarningsDetail(t.Context(), f.token, f.monitor, first, v.Month)
		if e != nil || single.EstimateFen != v.EstimateFen || single.PendingCustomers != v.PendingCustomers {
			t.Fatal(single, v, e)
		}
	}
	read := func(get func(string) *httptest.ResponseRecorder) (portal.Totals, string) {
		t.Helper()
		var out portal.Totals
		w := get("/me/totals")
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil {
			t.Fatal(w.Code, w.Body.String())
		}
		return out, w.Body.String()
	}
	out, body := read(one)
	if len(out.Months) != 3 || out.Months[0].Month != current || out.Months[0].Basis != "current-calculation" || out.Months[0].AsOf == "" || out.Months[0].EstimateFen != "5000" || *out.Months[0].ProfitMicro != "200000000" {
		t.Fatal(body)
	}
	if v := out.Months[1]; v.Month != f.month || v.Basis != "fixed-close" || *v.RevenueMicro != "500000000" || v.CostMicro != nil || v.ProfitMicro != nil || v.Customers != 2 || v.Pending != 1 {
		t.Fatal("unknown cost must stay unconfirmed", body)
	}
	if out.Months[2].Month != older || *out.Months[2].CostMicro != "100000000" {
		t.Fatal(body)
	}
	for _, private := range []string{"rate", "2500", "method", "secret-supplier", "group", "version", "甲公司"} {
		if strings.Contains(body, private) {
			t.Fatal("totals leak", private)
		}
	}
	if out, body = read(two); strings.Contains(body, "300000000") {
		t.Fatal("agencies are not isolated", out)
	}
	if w := one("/me/totals?month=" + current); w.Code != 400 {
		t.Fatal(w.Code)
	}
	// A paused month leaves the partner's totals, not the manager's.
	if _, e = f.PauseEarnings(t.Context(), f.token, f.monitor, f.csrf, "hide", first, older, true); e != nil {
		t.Fatal(e)
	}
	if out, body = read(one); len(out.Months) != 2 || strings.Contains(body, older) {
		t.Fatal(body)
	}
	if _, all, e = f.ManagementMonths(t.Context(), f.token, f.monitor); e != nil || all[first][3].State != "paused" {
		t.Fatal(all, e)
	}
	if _, _, e = f.ManagementMonths(t.Context(), f.token, "other-session"); e == nil {
		t.Fatal("another Monitor session read all months")
	}
}
func TestDeletedGroupCanBeUnlinkedButNotLinked(t *testing.T) {
	f := autoFixtureFor(t)
	f.dir.set(11, "甲公司", 1)
	agency := f.agency(t, "代理一", "profit", 2500, 11)
	one := f.partner(t, agency, "partner-one")
	f.recon.open[f.month] = autoRows
	if e := f.updateEarnings(t.Context(), time.Now()); e != nil {
		t.Fatal(e)
	}
	path := "/me/earnings?limit=100&month=" + f.month
	delete(f.dir.groups, 11)
	delete(f.dir.groups, 12)
	save := func(key, agency string, group, revision int64) error {
		_, e := f.SaveManagementAssociation(t.Context(), f.token, f.monitor, f.csrf, store.ManagementAssociationSave{Key: key, AgencyID: agency, GroupID: group, ExpectedRevision: revision})
		return e
	}
	if e := save("link-deleted", agency, 12, 0); !errors.Is(e, store.ErrNotFound) {
		t.Fatal("deleted group linked", e)
	}
	if w := one(path); !strings.Contains(w.Body.String(), "300000000") {
		t.Fatal(w.Body.String())
	}
	if e := save("unlink-deleted", "", 11, 1); e != nil {
		t.Fatal("deleted group stays linked forever", e)
	}
	if w := one(path); strings.Contains(w.Body.String(), "300000000") {
		t.Fatal(w.Body.String())
	}
}

func TestTransferredCustomerIsNotCountedTwice(t *testing.T) {
	f := autoFixtureFor(t)
	f.dir.set(11, "甲公司", 1)
	f.dir.set(12, "乙公司", 2)
	first := f.agency(t, "代理一", "profit", 2500, 11)
	second := f.agency(t, "代理二", "profit", 2500, 12)
	f.recon.add(f.month, autoRows)
	if e := f.updateEarnings(t.Context(), time.Now()); e != nil {
		t.Fatal(e)
	}
	third := f.agency(t, "代理三", "profit", 2500)
	if _, e := f.SaveManagementAssociation(t.Context(), f.token, f.monitor, f.csrf, store.ManagementAssociationSave{Key: "move", AgencyID: third, GroupID: 11, ExpectedRevision: 1}); e != nil {
		t.Fatal(e)
	}
	report, e := f.ManagementReport(t.Context(), f.token, f.monitor, f.month)
	if e != nil || len(report.Customers) != 2 {
		t.Fatal(report, e)
	}
	for _, c := range report.Customers {
		if c.CountedElsewhere != (c.GroupID == 11) || c.GroupID == 12 && c.AgencyID != second {
			t.Fatal("transferred customer not marked", c)
		}
	}
	if *report.Earnings[first].RevenueMicro != "300000000" || report.Earnings[third].State != "not_generated" {
		t.Fatal(report.Earnings)
	}
}

// A partner may start without a commission rule, get one, and lose it again.
// Finance then shows consumption, cost and profit and no trace of a share.
func TestCommissionRuleMayStayOpen(t *testing.T) {
	f := autoFixtureFor(t)
	current := time.Now().In(time.FixedZone("CST", 8*3600)).Format("2006-01")
	f.dir.set(11, "甲公司", 1)
	agency := f.agency(t, "代理一", "", 0, 11)
	partner := f.partner(t, agency, "partner-one")
	known := strings.SplitAfter(autoRows, "\n")[0]
	f.recon.open[current], f.recon.open[f.month] = known, known
	update := func() {
		t.Helper()
		if e := f.updateEarnings(t.Context(), time.Now()); e != nil {
			t.Fatal(e)
		}
	}
	revision := int64(1)
	save := func(method string, rate int64) {
		t.Helper()
		if _, e := f.SaveManagementAgency(t.Context(), f.token, f.monitor, f.csrf, store.ManagementAgencySave{Key: "rule-" + strconv.FormatInt(revision, 10), AgencyID: agency, Name: "代理一", Method: method, RateBPS: rate, ExpectedRevision: revision}, ""); e != nil {
			t.Fatal(e)
		}
		revision++
	}
	// expect reads both Finance pages and Monitor; fen "" means no share at all.
	expect := func(month, fen string) {
		t.Helper()
		var page portal.Customers
		w := partner("/me/earnings?limit=100&month=" + month)
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Items) != 1 {
			t.Fatal(month, w.Code, w.Body.String())
		}
		v := page.Items[0]
		if v.Monthly.RevenueMicro != "300000000" || *v.Monthly.CostMicro != "100000000" || *v.Monthly.ProfitMicro != "200000000" || v.AmountsOnly != (fen == "") || (v.EstimateFen == nil) != (fen == "") || fen != "" && *v.EstimateFen != fen {
			t.Fatal(month, fen, w.Body.String())
		}
		var totals portal.Totals
		w = partner("/me/totals")
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &totals) != nil {
			t.Fatal(w.Code, w.Body.String())
		}
		at := slices.IndexFunc(totals.Months, func(v portal.MonthTotal) bool { return v.Month == month })
		if at < 0 || totals.Months[at].AmountsOnly != (fen == "") || totals.Months[at].Pending != 0 || *totals.Months[at].ProfitMicro != "200000000" {
			t.Fatal(month, w.Body.String())
		}
		d, _, e := f.EarningsDetail(t.Context(), f.token, f.monitor, agency, month)
		if e != nil || (d.Method == "") != (fen == "") || d.PendingCustomers != 0 || d.Customers != 1 || *d.ProfitMicro != "200000000" || (d.Items[0].Estimated == nil) != (fen == "") || fen != "" && d.EstimateFen != fen {
			t.Fatal(month, d, e)
		}
	}
	update()
	expect(current, "")
	expect(f.month, "")
	save("profit", 2500) // An open month follows the rule at once.
	expect(current, "5000")
	save("", 0)
	expect(current, "")
	f.recon.add(f.month, known) // Finalized while the rule is open.
	update()
	expect(f.month, "")
	save("revenue", 1000)
	expect(current, "3000")
	expect(f.month, "") // A finished month changes only when a manager asks.
	if _, e := f.RecalculateEarnings(t.Context(), f.token, f.monitor, f.csrf, "with-rule", agency, f.month, 1); e != nil {
		t.Fatal(e)
	}
	expect(f.month, "3000")
	save("", 0)
	update()
	expect(f.month, "") // Hidden on both sides; the stored result stays.
	expect(current, "")
	f.recon.add(f.month, known) // A newer close keeps the month's own rule.
	update()
	expect(f.month, "")
	save("profit", 2500) // Setting a rule brings the finished amount back unchanged.
	expect(f.month, "3000")
	expect(current, "5000")
	save("", 0)
	report, e := f.ManagementReport(t.Context(), f.token, f.monitor, f.month)
	if e != nil || report.Catalog.Agencies[0].Method != "" || report.Catalog.Agencies[0].RateBPS != nil {
		t.Fatal(report.Catalog, e)
	}
	for _, bad := range []store.ManagementAgencySave{{Method: "", RateBPS: 100}, {Method: "paid"}, {Method: "none"}} {
		bad.Key, bad.AgencyID, bad.Name, bad.ExpectedRevision = "bad", agency, "代理一", revision
		if _, e := f.SaveManagementAgency(t.Context(), f.token, f.monitor, f.csrf, bad, ""); !errors.Is(e, store.ErrInvalid) {
			t.Fatal(bad.Method, e)
		}
	}
}
