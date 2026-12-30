//go:build linux || darwin

package referral

import (
	"context"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/portal"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"
)

type agentAuth struct {
	accounts      *store.AgentAccounts
	authorization *ident.Service
	business      *agentBusiness
}

func portalError(e error) error {
	switch {
	case e == nil:
		return nil
	case errors.Is(e, store.ErrWrongPassword):
		return portal.ErrWrongPassword
	case errors.Is(e, ident.ErrUnauthenticated):
		return portal.ErrUnauthenticated
	case errors.Is(e, ident.ErrForbidden):
		return portal.ErrForbidden
	case errors.Is(e, ident.ErrInvalid) || errors.Is(e, store.ErrInvalid):
		return portal.ErrInvalid
	case errors.Is(e, store.ErrNotFound) || errors.Is(e, store.ErrConflict):
		return portal.ErrNotFound
	case errors.Is(e, ident.ErrBusy) || errors.Is(e, store.ErrBusy):
		return portal.ErrBusy
	case errors.Is(e, store.ErrCommitUnknown):
		return portal.ErrUncertain
	default:
		// Partners only see a neutral message, so the reason has to be kept here.
		if !errors.Is(e, context.Canceled) {
			slog.Error("Finance 请求未完成，代理商只看到“暂时无法连接”", "err", e)
		}
		return portal.ErrUnavailable
	}
}
func (a *agentAuth) Activate(ctx context.Context, in portal.Activation) error {
	return portalError(a.accounts.Activate(ctx, in.Token, in.Password))
}
func (a *agentAuth) Login(ctx context.Context, in portal.Login) (portal.Session, error) {
	out, e := a.accounts.Login(ctx, in.Login, in.Password)
	if e != nil {
		return portal.Session{}, portalError(e)
	}
	return portal.Session{Token: out.Token, CSRF: out.CSRF, ExpiresAt: out.ExpiresAt.Unix()}, nil
}
func (a *agentAuth) Logout(ctx context.Context, session, csrf string) error {
	return portalError(a.accounts.Logout(ctx, session, csrf))
}
func (a *agentAuth) Password(ctx context.Context, session, csrf string, in portal.Password) error {
	return portalError(a.accounts.ChangePassword(ctx, session, csrf, in.Old, in.New))
}
func (a *agentAuth) Me(ctx context.Context, session string) (portal.Me, error) {
	_, e := a.authorization.AuthorizeAgent(ctx, session)
	if e != nil {
		return portal.Me{}, portalError(e)
	}
	return portal.Me{Authenticated: true}, nil
}

func socketConfig(get func(string) string) (*portal.SocketConfig, error) {
	path := get("MONITOR_REFERRAL_PORTAL_SOCKET")
	uid, gid := get("MONITOR_REFERRAL_PORTAL_UID"), get("MONITOR_REFERRAL_SOCKET_GID")
	if path == "" && uid == "" && gid == "" {
		return nil, nil
	}
	if path == "" {
		return nil, portal.ErrInvalid
	}
	p, e := strconv.ParseUint(uid, 10, 32)
	if e != nil || strconv.FormatUint(p, 10) != uid {
		return nil, portal.ErrInvalid
	}
	g, e := strconv.ParseUint(gid, 10, 32)
	if e != nil || strconv.FormatUint(g, 10) != gid {
		return nil, portal.ErrInvalid
	}
	return &portal.SocketConfig{Path: path, PortalUID: uint32(p), SharedGID: uint32(g)}, nil
}

func (r *Runtime) startPortal(ctx context.Context, c portal.SocketConfig) error {
	if r == nil || r.store == nil || r.portalServer != nil {
		return portal.ErrInvalid
	}
	l, e := portal.Listen(c)
	if e != nil {
		return e
	}
	if ctx.Err() != nil || r.accounts == nil {
		_ = l.Close()
		return portal.ErrUnavailable
	}
	auth, e := ident.New(r.store, nil)
	if e != nil {
		_ = l.Close()
		return e
	}
	agent := &agentAuth{accounts: r.accounts, authorization: auth}
	if r.contracts != nil {
		agent.business = &agentBusiness{contracts: r.contracts, store: r.store, auth: auth}
	}
	r.portalServer = &http.Server{Handler: portal.CoreHandler(agent), ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 6 * time.Second, IdleTimeout: 10 * time.Second, MaxHeaderBytes: 8192}
	r.portalDone = make(chan struct{})
	go func() {
		defer close(r.portalDone)
		if e := r.portalServer.Serve(l); e != nil && !errors.Is(e, http.ErrServerClosed) {
			slog.Error("Finance 私有通信已停止；门户不可用，旧站不受影响")
		}
	}()
	return nil
}

// ConfigurePortal is a startup-only same-host composition port, like
// ConfigureStaff. It starts only the peer-verified private Unix socket.
func (r *Runtime) ConfigurePortal(ctx context.Context, c portal.SocketConfig) error {
	if r == nil || r.contracts == nil {
		return portal.ErrUnavailable
	}
	c.ServerUID = uint32(os.Geteuid())
	return r.startPortal(ctx, c)
}
