//go:build linux || darwin

package referral

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/portal"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func agentRuntimeFixture(t *testing.T) (*Runtime, *agentAuth, string) {
	t.Helper()
	ctx := t.Context()
	o := store.Options{Directory: filepath.Join(t.TempDir(), "synthetic"), Environment: "synthetic"}
	id, e := store.Initialize(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	o.DatabaseID = id.DatabaseID
	r, e := Open(ctx, Config{Enabled: true, Store: o})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = r.Close() })
	recovery, e := r.store.Recovery(ctx)
	if e != nil {
		t.Fatal(e)
	}
	activation := strings.Repeat("a", 64)
	_, e = r.store.Execute(ctx, store.Command{Actor: "synthetic-fixture", Action: "fixture.agent", Key: "one", RequestDigest: ident.Digest("fixture-v1"), Reason: "local integration only"}, func(c *sql.Conn) (string, error) {
		if _, e := c.ExecContext(ctx, "INSERT INTO ref_agency VALUES(?, 'synthetic agency',1,1)", strings.Repeat("b", 32)); e != nil {
			return "", e
		}
		if _, e := c.ExecContext(ctx, "INSERT INTO ref_principal VALUES(?,?,'agent-one','',1,1,1)", strings.Repeat("c", 32), strings.Repeat("b", 32)); e != nil {
			return "", e
		}
		_, e := c.ExecContext(ctx, `INSERT INTO ref_activation(token_digest,principal_id,credential_revision,recovery_id,issued_at,expires_at,consumed,issued_agency_revision,recipient_proof,issuer_ref) VALUES(?,?,1,?,?,?,0,1,'synthetic verified recipient',?)`, ident.Digest(activation), strings.Repeat("c", 32), recovery.Incarnation, time.Now().Unix(), time.Now().Add(15*time.Minute).Unix(), strings.Repeat("d", 32))
		return "fixture", e
	})
	if e != nil {
		t.Fatal(e)
	}
	accounts, e := store.NewAgentAccounts(ctx, r.store, ident.NewPasswords())
	if e != nil {
		t.Fatal(e)
	}
	authorization, e := ident.New(r.store, nil)
	if e != nil {
		t.Fatal(e)
	}
	return r, &agentAuth{accounts: accounts, authorization: authorization}, activation
}
func callAgentHTTP(h http.Handler, path, body, session, csrf string) *httptest.ResponseRecorder {
	method := "POST"
	if path == "/me" {
		method = "GET"
	}
	r := httptest.NewRequest(method, "http://referral.core"+portal.Prefix+path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if session != "" {
		r.Header.Set("Authorization", "Bearer "+session)
	}
	if csrf != "" {
		r.Header.Set("X-Partner-CSRF", csrf)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}
func TestPersistentAgentAdapterLifecycleAndHTTPRevalidation(t *testing.T) {
	r, a, activation := agentRuntimeFixture(t)
	h := portal.CoreHandler(a)
	old, newPassword := "synthetic-password-original", "synthetic-password-next"
	w := callAgentHTTP(h, "/auth/activate", fmt.Sprintf(`{"token":%q,"password":%q}`, activation, old), "", "")
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	if e := a.Activate(t.Context(), portal.Activation{Token: activation, Password: old}); !errors.Is(e, portal.ErrUnauthenticated) {
		t.Fatal("reused activation", e)
	}
	s, e := a.Login(t.Context(), portal.Login{Login: "agent-one", Password: old})
	if e != nil {
		t.Fatal(e)
	}
	w = callAgentHTTP(h, "/me", "", s.Token, "")
	if w.Code != 200 || w.Body.String() != `{"authenticated":true}`+"\n" {
		t.Fatal(w.Code, w.Body.String())
	}
	var before int
	if e = r.store.Read(t.Context(), func(tx *sql.Tx) error { return tx.QueryRow("SELECT count(*) FROM ref_audit").Scan(&before) }); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 3; i++ {
		if w = callAgentHTTP(h, "/me", "", s.Token, ""); w.Code != 200 {
			t.Fatal(w.Code)
		}
	}
	var after int
	if e = r.store.Read(t.Context(), func(tx *sql.Tx) error { return tx.QueryRow("SELECT count(*) FROM ref_audit").Scan(&after) }); e != nil || after != before {
		t.Fatal("GET wrote to business store", e)
	}
	w = callAgentHTTP(h, "/auth/password", fmt.Sprintf(`{"old_password":%q,"new_password":%q}`, old, newPassword), s.Token, strings.Repeat("e", 64))
	if w.Code != 403 {
		t.Fatal("wrong CSRF", w.Code)
	}
	w = callAgentHTTP(h, "/auth/password", fmt.Sprintf(`{"old_password":%q,"new_password":%q}`, "synthetic-mistyped", newPassword), s.Token, s.CSRF)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "PASSWORD_WRONG") {
		t.Fatal(w.Code, w.Body.String())
	}
	w = callAgentHTTP(h, "/auth/password", fmt.Sprintf(`{"old_password":%q,"new_password":%q}`, old, newPassword), s.Token, s.CSRF)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w = callAgentHTTP(h, "/me", "", s.Token, ""); w.Code != 403 {
		t.Fatal("old session survived password change", w.Code)
	}
	s2, e := a.Login(t.Context(), portal.Login{Login: "agent-one", Password: newPassword})
	if e != nil {
		t.Fatal(e)
	}
	if e = a.Logout(t.Context(), s2.Token, s2.CSRF); e != nil {
		t.Fatal(e)
	}
	if _, e = a.Me(t.Context(), s2.Token); !errors.Is(e, portal.ErrUnauthenticated) {
		t.Fatal(e)
	}
	if e = r.Close(); e != nil {
		t.Fatal(e)
	}
	if _, e = a.Me(context.Background(), s.Token); !errors.Is(e, portal.ErrUnavailable) {
		t.Fatal("closed store fallback", e)
	}
}
func TestSocketConfigExplicitAndDefaultOff(t *testing.T) {
	for _, m := range []map[string]string{
		{"MONITOR_REFERRAL_PORTAL_SOCKET": "/tmp/unused.sock"},
		{"MONITOR_REFERRAL_PORTAL_UID": "1", "MONITOR_REFERRAL_SOCKET_GID": "2"},
		{"MONITOR_REFERRAL_PORTAL_SOCKET": "/tmp/unused.sock", "MONITOR_REFERRAL_PORTAL_UID": "01", "MONITOR_REFERRAL_SOCKET_GID": "2"},
		{"MONITOR_REFERRAL_PORTAL_SOCKET": "/tmp/unused.sock", "MONITOR_REFERRAL_PORTAL_UID": "1", "MONITOR_REFERRAL_SOCKET_GID": "-1"},
	} {
		t.Run(fmt.Sprint(m), func(t *testing.T) {
			m["MONITOR_REFERRAL_ENABLED"] = "true"
			if _, e := ConfigFromEnv(func(k string) string { return m[k] }); e == nil {
				t.Fatal("accepted partial socket configuration")
			}
		})
	}
	c, e := socketConfig(func(k string) string {
		return map[string]string{"MONITOR_REFERRAL_PORTAL_SOCKET": "/tmp/unused.sock", "MONITOR_REFERRAL_PORTAL_UID": "10001", "MONITOR_REFERRAL_SOCKET_GID": "10001"}[k]
	})
	if e != nil || c == nil || c.PortalUID != 10001 {
		t.Fatal(e)
	}
	if _, e = ConfigFromEnv(func(k string) string {
		if k != "MONITOR_REFERRAL_ENABLED" {
			t.Fatal("disabled socket setting read")
		}
		return ""
	}); e != nil {
		t.Fatal(e)
	}
}
func TestRuntimeSocketOptInLifecycle(t *testing.T) {
	r, _, _ := agentRuntimeFixture(t)
	temp, e := os.MkdirTemp("/tmp", "referral-runtime-")
	if e != nil {
		t.Fatal(e)
	}
	defer os.RemoveAll(temp)
	dir, e := filepath.EvalSymlinks(temp)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.Chmod(dir, 0710); e != nil {
		t.Fatal(e)
	}
	if e = os.Chown(dir, -1, os.Getegid()); e != nil {
		t.Fatal(e)
	}
	c := portal.SocketConfig{Path: filepath.Join(dir, "core.sock"), ServerUID: uint32(os.Geteuid()), PortalUID: uint32(os.Geteuid() + 1), SharedGID: uint32(os.Getegid())}
	if e = r.startPortal(t.Context(), c); e != nil {
		t.Fatal(e)
	}
	if _, e = os.Lstat(c.Path); e != nil {
		t.Fatal(e)
	}
	if e = r.Close(); e != nil {
		t.Fatal(e)
	}
	if _, e = os.Lstat(c.Path); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("socket left after shutdown", e)
	}
}
