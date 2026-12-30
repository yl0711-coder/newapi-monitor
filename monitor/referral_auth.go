package monitor

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

const referralStaffCookie = "__Host-monitor_referral_session"
const referralCSRFCookie = "__Host-monitor_referral_csrf"

type referralAuth struct {
	runtime *referral.Runtime
	origin  string
	host    string
	proxies []*net.IPNet
	renewMu sync.Mutex
}

// ConfigureReferralAuth is a startup-only, internal composition port. It does
// not install a roster or infer staff rights from Monitor's role/name.
func (m *Monitor) ConfigureReferralAuth(r *referral.Runtime, origin string) error {
	u, e := url.Parse(origin)
	if e != nil || r == nil || m.referralAuth != nil || m.cfg.LocalAuthBypass || u.Scheme != "https" || u.Host == "" ||
		u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
		return ident.ErrInvalid
	}
	a := &referralAuth{runtime: r, origin: origin, host: strings.ToLower(u.Host)}
	for _, cidr := range m.cfg.TrustedProxies {
		if !strings.Contains(cidr, "/") {
			ip := net.ParseIP(cidr)
			if ip == nil {
				return ident.ErrInvalid
			}
			if ip.To4() != nil {
				cidr += "/32"
			} else {
				cidr += "/128"
			}
		}
		_, network, e := net.ParseCIDR(cidr)
		if e != nil {
			return ident.ErrInvalid
		}
		if ones, _ := network.Mask.Size(); ones == 0 {
			return ident.ErrInvalid
		}
		a.proxies = append(a.proxies, network)
	}
	if epoch := r.DirectoryEpoch(); epoch != "" {
		if m.storeDB == nil {
			return ident.ErrInvalid
		}
		db, e := m.storeDB.DB()
		if e != nil {
			return e
		}
		subject := r.StaffSubject(1)
		if e = r.ConfigureDirectory(&source.MonitorDirectory{DB: db, DirectoryEpoch: epoch, SiteID: subject.SiteID, SourceEpoch: subject.SourceEpoch}); e != nil {
			return e
		}
	}
	m.referralAuth = a
	return nil
}

func (a *referralAuth) transport(c *gin.Context) bool {
	if strings.ToLower(c.Request.Host) != a.host {
		return false
	}
	if c.Request.TLS != nil {
		return true
	}
	if c.GetHeader("X-Forwarded-Proto") != "https" {
		return false
	}
	host, _, e := net.SplitHostPort(c.Request.RemoteAddr)
	if e != nil {
		return false
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	for _, network := range a.proxies {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}
func (a *referralAuth) sameOrigin(c *gin.Context) bool {
	return a.transport(c) && c.GetHeader("Origin") == a.origin
}

// foreignOrigin reports a browser request sent by another site.
func foreignOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return false
	}
	u, e := url.Parse(origin)
	return e != nil || !strings.EqualFold(u.Host, r.Host)
}

func referralCookie(c *gin.Context, name string) string {
	if v := renewedReferralCookie(c, name); v != "" {
		return v
	}
	v, _ := c.Cookie(name)
	return v
}

func validReferralSecret(v string) bool {
	b, e := hex.DecodeString(v)
	return e == nil && len(b) == 32 && strings.ToLower(v) == v
}
func setReferralCookies(c *gin.Context, d store.SessionDelivery) {
	for _, cookie := range []*http.Cookie{
		{Name: referralStaffCookie, Value: d.Token, Path: "/", Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode, Expires: d.ExpiresAt},
		{Name: referralCSRFCookie, Value: d.CSRF, Path: "/", Secure: true, HttpOnly: false, SameSite: http.SameSiteStrictMode, Expires: d.ExpiresAt},
	} {
		if d.Token == "" {
			cookie.MaxAge = -1
		} else {
			cookie.MaxAge = int(time.Until(d.ExpiresAt).Seconds())
			if cookie.MaxAge < 1 {
				cookie.MaxAge = -1
			}
		}
		http.SetCookie(c.Writer, cookie)
	}
}

func (a *referralAuth) bindLogin(c *gin.Context, m *Monitor, name string, role int, issued int64, observed trustedLoginIdentity) (string, bool, bool) {
	if oldMonitor := referralCookie(c, sessionCookie); oldMonitor != "" {
		if e := a.runtime.RevokeStaffLogin(c.Request.Context(), oldMonitor); e != nil {
			// The old session stays tied to the Monitor cookie replaced below. An
			// unavailable agency database must not lock staff out of Monitor.
			slog.Warn("旧代理商管理会话未能注销，继续 Monitor 登录")
		}
	}
	nonce, e := ident.NewToken()
	if e != nil {
		c.JSON(503, gin.H{"error": "登录暂不可用"})
		return "", false, false
	}
	payload := fmt.Sprintf("%s|%d|%d|%s", strings.ReplaceAll(name, "|", "/"), role, issued, nonce)
	encoded := base64.RawURLEncoding.EncodeToString([]byte(payload))
	mac := hmac.New(sha256.New, []byte(m.cfg.SessionSecret))
	_, _ = mac.Write([]byte(encoded))
	monitorToken := encoded + "." + hex.EncodeToString(mac.Sum(nil))
	d, e := a.runtime.IssueStaff(c.Request.Context(), store.StaffLogin{Subject: a.runtime.StaffSubject(observed.ID), SourceVersion: observed.Version,
		Role: role, MonitorToken: monitorToken, MonitorExpiresAt: time.Unix(issued, 0).Add(sessionTTL)})
	if e != nil {
		// Administrators outside the manager roster are refused here on every
		// login; anything else needs an operator's attention.
		if !errors.Is(e, ident.ErrForbidden) {
			slog.Warn("代理商管理会话签发失败，仅登录 Monitor", "error", e)
		}
		setReferralCookies(c, store.SessionDelivery{})
		return monitorToken, false, true
	}
	setReferralCookies(c, d)
	return monitorToken, true, true
}

func (m *Monitor) registerReferralAuth(r *gin.Engine) {
	if m.referralAuth == nil {
		return
	}
	m.registerReferralAdmin(r)
	r.GET("/api/referral/v1/session", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) {
		a := m.referralAuth
		if !a.transport(c) {
			c.JSON(403, gin.H{"error": "请求来源不被允许"})
			return
		}
		a.renewSession(c)
		_, e := a.runtime.CheckStaff(c.Request.Context(), referralCookie(c, referralStaffCookie), referralCookie(c, sessionCookie), ident.Read)
		if e != nil {
			status := http.StatusForbidden
			if errors.Is(e, ident.ErrAuthorityUnavailable) || errors.Is(e, ident.ErrBackendUnavailable) {
				status = http.StatusServiceUnavailable
			}
			c.JSON(status, gin.H{"error": "财务访问未授权或当前身份不可核验"})
			return
		}
		c.JSON(200, gin.H{"authenticated": true})
	})
}

func (m *Monitor) referralLogout(c *gin.Context) {
	a := m.referralAuth
	if a == nil {
		logout(c)
		return
	}
	c.Header("Cache-Control", "no-store")
	token, monitorToken := referralCookie(c, referralStaffCookie), referralCookie(c, sessionCookie)
	if token == "" {
		// The agency cookie may simply have ended first. Its record must not
		// allow this Monitor login to open agency management again.
		if e := a.runtime.RevokeStaffLogin(c.Request.Context(), monitorToken); e != nil {
			slog.Warn("代理商管理会话未能注销，继续退出 Monitor")
		}
		setReferralCookies(c, store.SessionDelivery{})
		logout(c)
		return
	}
	if !a.transport(c) {
		c.JSON(403, gin.H{"error": "请求来源不被允许"})
		return
	}
	csrf := c.GetHeader("X-Referral-CSRF")
	if c.Request.Method == http.MethodGet {
		csrf = referralCookie(c, referralCSRFCookie)
	} else {
		if !a.sameOrigin(c) {
			c.JSON(403, gin.H{"error": "请求来源不被允许"})
			return
		}
		if csrf == "" {
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
			if e := c.Request.ParseForm(); e != nil {
				c.JSON(400, gin.H{"error": "退出请求无效"})
				return
			}
			csrf = c.Request.PostForm.Get("csrf")
		}
	}
	if !validReferralSecret(token) || !validReferralSecret(csrf) || subtle.ConstantTimeCompare([]byte(csrf), []byte(referralCookie(c, referralCSRFCookie))) != 1 {
		c.JSON(403, gin.H{"error": "退出验证失败，请重新打开页面"})
		return
	}
	if e := a.runtime.CheckStaffCSRF(c.Request.Context(), monitorToken, token, csrf); e != nil && !errors.Is(e, ident.ErrUnauthenticated) {
		c.JSON(403, gin.H{"error": "退出验证失败，请重新打开页面"})
		return
	}
	if c.Request.Method == http.MethodGet {
		c.Header("Content-Security-Policy", "default-src 'none'; style-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		c.Data(200, "text/html; charset=utf-8", []byte(`<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>退出登录</title><link rel="stylesheet" href="/referral/admin.css"></head><body class="referral-admin-page"><section><h1>退出登录</h1><p>将同时退出 Monitor 和代理商管理。</p><form method="post" action="/logout"><input type="hidden" name="csrf" value="`+html.EscapeString(csrf)+`"><button type="submit">确认退出</button> <a href="/">返回</a></form></section></body></html>`))
		return
	}
	if e := a.runtime.RevokeStaffLogin(c.Request.Context(), monitorToken); e != nil {
		c.JSON(503, gin.H{"error": "退出尚未完成，请重试"})
		return
	}
	setReferralCookies(c, store.SessionDelivery{})
	logout(c)
}
