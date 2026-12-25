package monitor

import (
	_ "embed"
	"github.com/gin-gonic/gin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"strconv"
)

//go:embed referral_consumption.html
var referralConsumptionHTML string

//go:embed referral_consumption.js
var referralConsumptionJS string

func consumptionMicro(v *int64) any {
	if v == nil {
		return nil
	}
	return strconv.FormatInt(*v, 10)
}
func (m *Monitor) registerReferralConsumption(r *gin.Engine) {
	a := m.referralAuth
	if a == nil {
		return
	}
	g := r.Group("/api/referral/v1", noStoreSensitive, m.requireRole(roleAdmin))
	r.GET("/referral/consumption", noStoreSensitive, m.requireRole(roleAdmin), a.reviewOnly, func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		if _, e := a.runtime.CheckStaff(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), ident.Read); e != nil {
			referralFailure(c, e)
			return
		}
		c.Header("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		c.Data(200, "text/html; charset=utf-8", []byte(referralConsumptionHTML))
	})
	r.GET("/referral/consumption.js", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) { c.Data(200, "text/javascript; charset=utf-8", []byte(referralConsumptionJS)) })
	g.GET("/import-sources/:source/agencies/:id/organizations/:org/consumption", func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		out, e := a.runtime.OrganizationConsumption(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("source"), c.Param("id"), c.Param("org"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		result := gin.H{"month": out.Month, "basis": out.Basis, "sequence": strconv.FormatInt(out.Sequence, 10), "computed_at": strconv.FormatInt(out.ComputedAt, 10), "status": out.Status, "reason": out.Reason, "currency": "CNY", "units_per_yuan": "1000000", "usage_micro": consumptionMicro(out.UsageMicro), "subscription_micro": consumptionMicro(out.SubscriptionMicro), "commission_status": "not_calculated", "internal_only": true}
		if out.UsageMicro != nil {
			result["accounts"] = out.Accounts
		}
		c.JSON(200, result)
	})
}
