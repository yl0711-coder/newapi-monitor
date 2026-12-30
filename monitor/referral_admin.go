package monitor

import (
	"bytes"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"github.com/gin-gonic/gin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"io"
	"net/url"
	"strconv"
	"strings"
)

//go:embed referral_admin.js
var referralAdminJS string

//go:embed referral_admin.css
var referralAdminCSS string

func referralFailure(c *gin.Context, e error) {
	e = referralRenewError(c, e)
	status, code, message := 503, "UNAVAILABLE", "代理商管理暂不可用，请稍后重试"
	switch {
	case errors.Is(e, store.ErrInvalid) || errors.Is(e, ident.ErrInvalid):
		status, code, message = 400, "INVALID", "请求内容无效"
	case errors.Is(e, ident.ErrUnauthenticated):
		// Not 401: see loginRequiredStatus.
		status, code, message = 403, "AUTH_REQUIRED", "当前登录没有代理商管理权限"
	case errors.Is(e, ident.ErrForbidden):
		status, code, message = 403, "DENIED", "当前财务授权不允许此操作"
	case errors.Is(e, store.ErrNotFound):
		status, code, message = 404, "NOT_FOUND", "对象不存在或当前不可访问"
	case errors.Is(e, store.ErrEarningsOverlap):
		status, code, message = 409, "OVERLAP", "有客户本月已计入另一个代理商，请先在原代理商里重新计算本月"
	case errors.Is(e, store.ErrEarningsUnready):
		status, code, message = 409, "NOT_READY", "本月对账尚未定稿，或该代理商还没有保存分账方式和比例"
	case errors.Is(e, store.ErrLoginTaken):
		status, code, message = 409, "LOGIN_TAKEN", "这个登录账号已被使用（含已停用的），请换一个"
	case errors.Is(e, store.ErrNameTaken):
		status, code, message = 409, "NAME_TAKEN", "这个代理商名字已被使用（含已停用的），请换一个"
	case errors.Is(e, store.ErrConflict):
		status, code, message = 409, "STALE", "版本或幂等请求冲突，请重新核对"
	case errors.Is(e, store.ErrBusy) || errors.Is(e, ident.ErrBusy):
		status, code, message = 429, "RETRY_LATER", "操作繁忙，请稍后重试"
	case errors.Is(e, store.ErrCommitUnknown):
		code, message = "RECONCILE", "操作结果待核查，请勿更换幂等键重复提交"
	}
	c.JSON(status, gin.H{"code": code, "error": message})
}
func strictReferralCookie(c *gin.Context, name string) string {
	if v := renewedReferralCookie(c, name); v != "" {
		return v
	}
	value := ""
	count := 0
	for _, v := range c.Request.Cookies() {
		if v.Name == name {
			count++
			value = v.Value
		}
	}
	if count != 1 {
		return ""
	}
	return value
}
func referralCommandKey(c *gin.Context) (string, error) {
	v := c.Request.Header.Values("Idempotency-Key")
	if len(v) != 1 || len(v[0]) < 1 || len(v[0]) > 96 {
		return "", store.ErrInvalid
	}
	for _, r := range v[0] {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._:-", r)) {
			return "", store.ErrInvalid
		}
	}
	return v[0], nil
}
func referralRevision(v string) (int64, error) {
	n, e := strconv.ParseInt(v, 10, 64)
	if e != nil || n < 1 || strconv.FormatInt(n, 10) != v {
		return 0, store.ErrInvalid
	}
	return n, nil
}
func referralObject(c *gin.Context, fields ...string) (map[string]string, error) {
	return referralObjectLimit(c, 4096, fields...)
}
func referralObjectLimit(c *gin.Context, limit int64, fields ...string) (map[string]string, error) {
	if c.ContentType() != "application/json" {
		return nil, store.ErrInvalid
	}
	b, e := io.ReadAll(io.LimitReader(c.Request.Body, limit+1))
	if e != nil || int64(len(b)) > limit {
		return nil, store.ErrInvalid
	}
	return referralStringJSON(b, fields...)
}
func referralStringJSON(b []byte, fields ...string) (map[string]string, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	t, e := d.Token()
	if e != nil || t != json.Delim('{') {
		return nil, store.ErrInvalid
	}
	out := map[string]string{}
	for d.More() {
		k, e := d.Token()
		if e != nil {
			return nil, store.ErrInvalid
		}
		key, ok := k.(string)
		if !ok {
			return nil, store.ErrInvalid
		}
		if _, ok = out[key]; ok {
			return nil, store.ErrInvalid
		}
		allowed := false
		for _, f := range fields {
			if key == f {
				allowed = true
				break
			}
		}
		if !allowed {
			return nil, store.ErrInvalid
		}
		var raw json.RawMessage
		if e = d.Decode(&raw); e != nil || len(raw) == 0 || raw[0] != '"' {
			return nil, store.ErrInvalid
		}
		var value string
		if e = json.Unmarshal(raw, &value); e != nil {
			return nil, store.ErrInvalid
		}
		out[key] = value
	}
	if _, e = d.Token(); e != nil {
		return nil, store.ErrInvalid
	}
	if _, e = d.Token(); !errors.Is(e, io.EOF) || len(out) != len(fields) {
		return nil, store.ErrInvalid
	}
	return out, nil
}
func (a *referralAuth) adminTransport(c *gin.Context, write bool) bool {
	if !a.transport(c) || c.Request.URL.EscapedPath() != c.Request.URL.Path {
		referralFailure(c, ident.ErrForbidden)
		return false
	}
	if !write {
		a.renewSession(c)
		return true
	}
	csrf := c.GetHeader("X-Referral-CSRF")
	cookie := strictReferralCookie(c, referralCSRFCookie)
	if c.Request.URL.RawQuery != "" || c.Request.URL.ForceQuery || len(c.Request.Header.Values("Origin")) != 1 || c.GetHeader("Origin") != a.origin || len(c.Request.Header.Values("X-Referral-CSRF")) != 1 || !validReferralSecret(csrf) || !validReferralSecret(cookie) || subtle.ConstantTimeCompare([]byte(csrf), []byte(cookie)) != 1 {
		referralFailure(c, ident.ErrForbidden)
		return false
	}
	return true
}
func referralPageQuery(c *gin.Context) (string, int, error) {
	q, e := url.ParseQuery(c.Request.URL.RawQuery)
	if e != nil {
		return "", 0, store.ErrInvalid
	}
	for k, v := range q {
		if k != "after" && k != "limit" || len(v) != 1 {
			return "", 0, store.ErrInvalid
		}
	}
	after := q.Get("after")
	if after != "" && (len(after) != 32 || !validReferralSecret(after+after)) {
		return "", 0, store.ErrInvalid
	}
	limit := 25
	if values, ok := q["limit"]; ok {
		v := values[0]
		n, e := strconv.Atoi(v)
		if e != nil || n < 1 || n > 100 || strconv.Itoa(n) != v {
			return "", 0, store.ErrInvalid
		}
		limit = n
	}
	return after, limit, nil
}

// reviewOnly keeps the earlier step-by-step screens for synthetic review. Real
// data uses the one agency page; monthly results need no manual publication.
func (a *referralAuth) reviewOnly(c *gin.Context) {
	if !a.runtime.SyntheticBusiness() {
		c.Redirect(302, "/#tab=referral")
		c.Abort()
	}
}
func accountDelivery(c *gin.Context, out store.AccountDelivery) {
	v := gin.H{"principal_id": out.PrincipalID, "replayed": out.Replayed}
	if !out.Replayed {
		v["activation_token"] = out.ActivationToken
		v["expires_at"] = strconv.FormatInt(out.ExpiresAt.Unix(), 10)
	}
	status := 201
	if out.Replayed {
		status = 200
	}
	c.JSON(status, v)
}
func (m *Monitor) registerReferralAdmin(r *gin.Engine) {
	a := m.referralAuth
	if a == nil {
		return
	}
	m.registerReferralStaff(r)
	m.registerReferralSetup(r)
	m.registerReferralTerms(r)
	m.registerReferralOrganizations(r)
	m.registerReferralImports(r)
	m.registerReferralConsumption(r)
	m.registerReferralTrials(r)
	m.registerReferralPublication(r)
	m.registerReferralOverview(r)
	m.registerReferralManagement(r)
	r.GET("/referral", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		if _, e := a.runtime.CheckStaff(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), ident.Read); e != nil {
			referralFailure(c, e)
			return
		}
		c.Header("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		c.Header("Referrer-Policy", "no-referrer")
		c.Redirect(302, "/#tab=referral")
	})
	r.GET("/referral/admin.js", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) { c.Data(200, "text/javascript; charset=utf-8", []byte(referralAdminJS)) })
	r.GET("/referral/admin.css", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) { c.Data(200, "text/css; charset=utf-8", []byte(referralAdminCSS)) })
	g := r.Group("/api/referral/v1", noStoreSensitive)
	g.GET("/agencies", m.requireRole(roleAdmin), func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		after, limit, e := referralPageQuery(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		page, e := a.runtime.Agencies(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), after, limit)
		if e != nil {
			referralFailure(c, e)
			return
		}
		items := make([]gin.H, 0, len(page.Items))
		for _, v := range page.Items {
			items = append(items, gin.H{"id": v.ID, "name": v.Name, "enabled": v.Enabled, "revision": strconv.FormatInt(v.Revision, 10)})
		}
		c.JSON(200, gin.H{"items": items, "next": page.Next})
	})
	g.GET("/agencies/:id/accounts", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		after, limit, e := referralPageQuery(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		page, e := a.runtime.Accounts(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"), after, limit)
		if e != nil {
			referralFailure(c, e)
			return
		}
		items := make([]gin.H, 0, len(page.Items))
		for _, v := range page.Items {
			items = append(items, gin.H{"id": v.ID, "login": v.Login, "enabled": v.Enabled, "activated": v.Activated, "own_password": v.OwnPassword, "original_password": v.OriginalPassword, "last_login_at": strconv.FormatInt(v.LastLoginAt, 10), "last_login_original": v.LastLoginOriginal, "credential_revision": strconv.FormatInt(v.CredentialRevision, 10)})
		}
		c.JSON(200, gin.H{"items": items, "next": page.Next})
	})
	m.registerReferralAccountActions(g)
}

func (m *Monitor) registerReferralAccountActions(g *gin.RouterGroup) {
	a := m.referralAuth
	g.POST("/agencies/:id/accounts", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		v, e := referralObject(c, "login", "recipient_proof", "reason", "expected_agency_revision")
		if e != nil {
			referralFailure(c, e)
			return
		}
		revision, e := referralRevision(v["expected_agency_revision"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.CreateAccount(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), store.AccountCreate{Key: key, Reason: v["reason"], AgencyID: c.Param("id"), Login: v["login"], RecipientProof: v["recipient_proof"], ExpectedAgencyRevision: revision})
		if e != nil {
			referralFailure(c, e)
			return
		}
		accountDelivery(c, out)
	})
	g.POST("/accounts/:id/reset", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		v, e := referralObject(c, "recipient_proof", "reason", "expected_agency_revision", "expected_credential_revision")
		if e != nil {
			referralFailure(c, e)
			return
		}
		agency, e := referralRevision(v["expected_agency_revision"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		credential, e := referralRevision(v["expected_credential_revision"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.ResetAccount(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), store.AccountReset{Key: key, Reason: v["reason"], PrincipalID: c.Param("id"), RecipientProof: v["recipient_proof"], ExpectedCredentialRevision: credential, ExpectedAgencyRevision: agency})
		if e != nil {
			referralFailure(c, e)
			return
		}
		accountDelivery(c, out)
	})
	g.POST("/accounts/:id/:action", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		action := c.Param("action")
		if action != "enable" && action != "disable" {
			c.JSON(404, gin.H{"error": "操作不存在"})
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		v, e := referralObject(c, "reason", "expected_credential_revision")
		if e != nil {
			referralFailure(c, e)
			return
		}
		credential, e := referralRevision(v["expected_credential_revision"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.EnableAccount(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), store.AccountEnable{Key: key, Reason: v["reason"], PrincipalID: c.Param("id"), ExpectedCredentialRevision: credential, Enabled: action == "enable"})
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(200, gin.H{"principal_id": out.Resource, "replayed": out.Replayed})
	})
}
