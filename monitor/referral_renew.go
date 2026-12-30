package monitor

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

const (
	referralRenewedKey    = "referral.renewed"
	referralRenewErrorKey = "referral.renew_error"
)

// renewSession makes the Monitor login the only one staff deal with: while it
// is valid, agency access that it opened is continued without a new sign-in.
// Callers have already verified the Monitor cookie, role and transport. Only
// reads renew; a write must still present the CSRF value it was given before.
func (a *referralAuth) renewSession(c *gin.Context) {
	if c.Request.Method != http.MethodGet {
		return
	}
	monitorToken := strictReferralCookie(c, sessionCookie)
	issued, ok := sessionIssuedAt(monitorToken)
	if !ok {
		return
	}
	a.renewMu.Lock()
	defer a.renewMu.Unlock()
	d, e := a.runtime.RenewStaff(c.Request.Context(), store.StaffRenewal{MonitorToken: monitorToken, MonitorExpiresAt: issued.Add(sessionTTL),
		Role: c.GetInt("urole"), Token: strictReferralCookie(c, referralStaffCookie)})
	if e != nil {
		// The request goes on with the cookie it has and is judged by the
		// normal check, so a failed renewal never widens or removes access.
		if !errors.Is(e, ident.ErrForbidden) {
			slog.Warn("代理商管理会话续期失败", "error", e)
		}
		c.Set(referralRenewErrorKey, e)
		return
	}
	if d.Token == "" {
		return
	}
	setReferralCookies(c, d)
	c.Set(referralRenewedKey, d)
}

// referralRenewError replaces "no session" by the reason why none was issued:
// an unavailable source must not look like a missing permission.
func referralRenewError(c *gin.Context, e error) error {
	if errors.Is(e, ident.ErrUnauthenticated) {
		if v, ok := c.Get(referralRenewErrorKey); ok {
			if cause, ok := v.(error); ok && !errors.Is(cause, ident.ErrForbidden) {
				return cause
			}
		}
	}
	return e
}

func renewedReferralCookie(c *gin.Context, name string) string {
	v, ok := c.Get(referralRenewedKey)
	if !ok {
		return ""
	}
	d, ok := v.(store.SessionDelivery)
	if !ok {
		return ""
	}
	switch name {
	case referralStaffCookie:
		return d.Token
	case referralCSRFCookie:
		return d.CSRF
	}
	return ""
}
