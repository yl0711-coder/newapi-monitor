//go:build linux || darwin

package monitor

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/portal"
)

func testPublicationPortal(t *testing.T, f *referralHTTPFixture, activation string, withdraw func(), daily ...bool) {
	t.Helper()
	if runtime.GOOS != "linux" || os.Geteuid() != 0 {
		t.Skip("distinct UID full business path requires isolated Linux root")
	}
	dir, e := os.MkdirTemp("/tmp", "finance-publication-ipc-")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if e = os.Chown(dir, 0, 10001); e != nil {
		t.Fatal(e)
	}
	if e = os.Chmod(dir, 0710); e != nil {
		t.Fatal(e)
	}
	cfg := portal.SocketConfig{Path: filepath.Join(dir, "core.sock"), ServerUID: 0, PortalUID: 10001, SharedGID: 10001}
	if e = f.runtime.ConfigurePortal(t.Context(), cfg); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestReferralPublicationPortalChild$", "-test.v")
	cmd.Env = append(os.Environ(), "FINANCE_PUB_CHILD=1", "FINANCE_PUB_SOCKET="+cfg.Path, "FINANCE_PUB_ACTIVATION="+activation)
	if len(daily) > 0 && daily[0] {
		cmd.Env = append(cmd.Env, "FINANCE_PUB_DAILY=1")
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 10001, Gid: 10001}}
	stdout, e := cmd.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	stdin, e := cmd.StdinPipe()
	if e != nil {
		t.Fatal(e)
	}
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	reader := bufio.NewReader(stdout)
	ready := false
	for i := 0; i < 10; i++ {
		line, e := reader.ReadString('\n')
		if e != nil {
			t.Fatal("portal child stopped before publication read")
		}
		if line == "READY\n" {
			ready = true
			break
		}
	}
	if !ready {
		t.Fatal("portal did not read published amount")
	}
	withdraw()
	if _, e = stdin.Write([]byte("withdrawn\n")); e != nil {
		t.Fatal(e)
	}
	_ = stdin.Close()
	confirmed := false
	for {
		line, e := reader.ReadString('\n')
		if line == "REVOKED_PASS\n" {
			confirmed = true
		}
		if e != nil {
			break
		}
	}
	if e = cmd.Wait(); e != nil || !confirmed {
		t.Fatal("portal child business/withdrawal failed", e, confirmed)
	}
}
func TestReferralPublicationPortalChild(t *testing.T) {
	if os.Getenv("FINANCE_PUB_CHILD") == "" {
		t.Skip("executed only as isolated two-UID subprocess")
	}
	cfg := portal.SocketConfig{Path: os.Getenv("FINANCE_PUB_SOCKET"), ServerUID: 0, PortalUID: 10001, SharedGID: 10001}
	client, e := portal.NewClient(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer client.Close()
	web, e := portal.NewWeb(client, portal.WebConfig{Origin: "https://finance.fixture.invalid", LegacySections: true})
	if e != nil {
		t.Fatal(e)
	}
	cookies := map[string]*http.Cookie{}
	call := func(method, path string, body any) *httptest.ResponseRecorder {
		t.Helper()
		var raw []byte
		if body != nil {
			raw, e = json.Marshal(body)
			if e != nil {
				t.Fatal(e)
			}
		}
		r := httptest.NewRequest(method, "https://finance.fixture.invalid"+path, strings.NewReader(string(raw)))
		r.RemoteAddr = "192.0.2.10:1234"
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Origin", "https://finance.fixture.invalid")
		if c := cookies[portal.CSRFCookie]; c != nil {
			r.Header.Set("X-CSRF-Token", c.Value)
		}
		for _, c := range cookies {
			r.AddCookie(c)
		}
		w := httptest.NewRecorder()
		web.ServeHTTP(w, r)
		for _, c := range w.Result().Cookies() {
			if c.MaxAge < 0 {
				delete(cookies, c.Name)
			} else {
				cookies[c.Name] = c
			}
		}
		return w
	}
	if w := call("GET", "/", nil); w.Code != 200 {
		t.Fatal("portal page", w.Code)
	}
	if w := call("POST", portal.Prefix+"/auth/activate", map[string]string{"token": os.Getenv("FINANCE_PUB_ACTIVATION"), "password": "synthetic-partner-password"}); w.Code != 200 {
		t.Fatal("activation", w.Code)
	}
	if w := call("POST", portal.Prefix+"/auth/login", map[string]string{"login": "portal-business", "password": "synthetic-partner-password"}); w.Code != 200 {
		t.Fatal("login", w.Code)
	}
	w := call("GET", portal.Prefix+"/me/months", nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "2026-11") {
		t.Fatal("granted months", w.Code)
	}
	if os.Getenv("FINANCE_PUB_DAILY") == "1" {
		testDailyPortalChild(t, call, client, cookies)
		return
	}
	w = call("GET", portal.Prefix+"/me/usage?month=2026-11&limit=25", nil)
	if w.Code != 200 {
		t.Fatal("business read", w.Code)
	}
	var page portal.Customers
	if e = json.Unmarshal(w.Body.Bytes(), &page); e != nil || len(page.Items) != 1 || page.Items[0].UsageMicro == nil || *page.Items[0].UsageMicro != "1001000000" || page.Items[0].Alias != "获准短名称" {
		t.Fatal("public amount not exact", e)
	}
	for _, word := range []string{"cost_micro", "profit", "private-upstream", "principal_id", "agency_id", "rate_bps"} {
		if strings.Contains(w.Body.String(), word) {
			t.Fatal("internal field leaked")
		}
	}
	earningsResponse := call("GET", portal.Prefix+"/me/earnings?month=2026-11&limit=25", nil)
	var earnings portal.Customers
	if earningsResponse.Code != 200 || json.Unmarshal(earningsResponse.Body.Bytes(), &earnings) != nil || len(earnings.Items) != 1 || earnings.Items[0].EstimateFen == nil || *earnings.Items[0].EstimateFen != "12513" || earnings.Items[0].UsageMicro != nil || earnings.Items[0].EstimateStatus != "estimate_not_payable" {
		t.Fatal("typed two-UID estimate not exact", earningsResponse.Code)
	}
	for _, word := range []string{"cost_micro", "profit", "rate_bps", "trial_id", "inference_consent_ref", "policy_acceptance_ref"} {
		if strings.Contains(earningsResponse.Body.String(), word) {
			t.Fatal("estimate leaked internal basis", word)
		}
	}
	if foreign := call("GET", portal.Prefix+"/me/earnings?month=2026-11&limit=25&view="+page.View, nil); foreign.Code != 404 {
		t.Fatal("usage view granted earnings", foreign.Code)
	}
	for _, q := range []portal.CustomerQuery{
		{Month: "2026-11", View: page.View, Limit: 1},
		{Month: "2026-12", View: page.View, Limit: 25},
		{Month: "2026-11", View: page.View, Cursor: strings.Repeat("e", 64), Limit: 25},
	} {
		if _, e = client.Customers(t.Context(), cookies[portal.SessionCookie].Value, "usage", q); e == nil {
			t.Fatal("view binding bypassed")
		}
	}
	if w = call("GET", portal.Prefix+"/me/usage?month=2026-11&agency_id=other", nil); w.Code != 400 {
		t.Fatal("tenant selector forwarded")
	}
	fmt.Println("READY")
	if _, e = bufio.NewReader(os.Stdin).ReadString('\n'); e != nil {
		t.Fatal("parent withdrawal signal missing")
	}
	w = call("GET", portal.Prefix+"/me/usage?month=2026-11&limit=25&view="+page.View, nil)
	if w.Code != 404 {
		t.Fatal("old view not revoked", w.Code)
	}
	w = call("GET", portal.Prefix+"/me/usage?month=2026-11&limit=25", nil)
	if w.Code != 200 {
		t.Fatal("fresh empty view", w.Code)
	}
	var empty portal.Customers
	if e = json.Unmarshal(w.Body.Bytes(), &empty); e != nil || len(empty.Items) != 0 {
		t.Fatal("withdrawn number returned")
	}
	if w = call("POST", portal.Prefix+"/auth/logout", map[string]string{}); w.Code != 200 {
		t.Fatal("logout", w.Code)
	}
	if w = call("GET", portal.Prefix+"/me/months", nil); w.Code != 401 {
		t.Fatal("logged out business visible", w.Code)
	}
	fmt.Println("REVOKED_PASS")
}

func testDailyPortalChild(t *testing.T, call func(string, string, any) *httptest.ResponseRecorder, client *portal.Client, cookies map[string]*http.Cookie) {
	t.Helper()
	path := portal.Prefix + "/me/daily?month=2026-11&limit=5"
	w := call("GET", path, nil)
	var page portal.Customers
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Items) != 1 {
		t.Fatal("daily portal read failed", w.Code, w.Body.String())
	}
	item := page.Items[0]
	if item.Alias != "示例客户" || len(item.Days) != 2 || *item.Days[0].RevenueMicro != "1100000" || item.Days[0].CostMicro != nil || *item.Days[1].CostMicro != "750002" {
		t.Fatal("organization daily amounts changed", item)
	}
	for _, word := range []string{"user_id", "upstream", "principal_id", "agency_id", "organization_id", "rate_bps", "SourceUsers", "cost_consent_ref", "own_pool"} {
		if strings.Contains(w.Body.String(), word) {
			t.Fatal("internal daily field leaked", word)
		}
	}
	for _, purpose := range []string{"usage", "roster", "estimate"} {
		out, e := client.Customers(t.Context(), cookies[portal.SessionCookie].Value, purpose, portal.CustomerQuery{Month: "2026-11", Limit: 25})
		if e != nil || len(out.Items) != 0 {
			t.Fatal("daily expanded other disclosure", purpose, e)
		}
		if _, e = client.Customers(t.Context(), cookies[portal.SessionCookie].Value, purpose, portal.CustomerQuery{Month: "2026-11", View: page.View, Limit: 25}); e == nil {
			t.Fatal("daily view accepted for other purpose")
		}
	}
	for _, selector := range []string{"agency_id", "user_id", "site_id", "organization_id"} {
		if denied := call("GET", path+"&"+selector+"=other", nil); denied.Code != 400 {
			t.Fatal("daily tenant selector accepted", denied.Code)
		}
	}
	fmt.Println("READY")
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	if old := call("GET", path+"&view="+page.View, nil); old.Code != 404 {
		t.Fatal("withdrawn daily view survived", old.Code)
	}
	fresh := call("GET", path, nil)
	var empty portal.Customers
	if fresh.Code != 200 || json.Unmarshal(fresh.Body.Bytes(), &empty) != nil || len(empty.Items) != 0 {
		t.Fatal("withdrawn daily returned amounts")
	}
	if logout := call("POST", portal.Prefix+"/auth/logout", map[string]string{}); logout.Code != 200 {
		t.Fatal(logout.Code)
	}
	if denied := call("GET", path, nil); denied.Code != 401 {
		t.Fatal("logged out daily remained visible")
	}
	fmt.Println("REVOKED_PASS")
}
