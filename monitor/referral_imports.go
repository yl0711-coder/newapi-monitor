package monitor

import (
	_ "embed"
	"github.com/gin-gonic/gin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"strconv"
)

//go:embed referral_imports.html
var referralImportsHTML string

//go:embed referral_imports.js
var referralImportsJS string

func (m *Monitor) registerReferralImports(r *gin.Engine) {
	a := m.referralAuth
	if a == nil {
		return
	}
	g := r.Group("/api/referral/v1", noStoreSensitive, m.requireRole(roleAdmin))
	r.GET("/referral/imports", noStoreSensitive, m.requireRole(roleAdmin), a.reviewOnly, func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		if _, e := a.runtime.CheckStaff(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), ident.Read); e != nil {
			referralFailure(c, e)
			return
		}
		c.Header("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		c.Data(200, "text/html; charset=utf-8", []byte(referralImportsHTML))
	})
	r.GET("/referral/imports.js", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) { c.Data(200, "text/javascript; charset=utf-8", []byte(referralImportsJS)) })
	g.GET("/import-sources", func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		out, e := a.runtime.ReconImportSources(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie))
		if e != nil {
			referralFailure(c, e)
			return
		}
		items := make([]gin.H, 0, len(out))
		for _, s := range out {
			items = append(items, gin.H{"source_ref": s.Ref, "month": s.Month, "basis": s.Basis, "agency_id": s.AgencyID, "agency_name": s.AgencyName, "version": s.Version, "can_import": s.CanImport && c.GetInt("urole") >= roleRoot, "daily": s.Daily})
		}
		c.JSON(200, gin.H{"items": items})
	})
	g.POST("/imports", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) || !noSetupQuery(c) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		in, e := referralObject(c, "source_ref", "reason")
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.SubmitReconImport(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), key, in["reason"], in["source_ref"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(202, gin.H{"job_id": out.Resource, "replayed": out.Replayed})
	})
	g.GET("/import-sources/:source/jobs/:id", func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		out, e := a.runtime.ReconImportJob(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("source"), c.Param("id"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(200, gin.H{"job_id": out.ID, "state": out.State, "attempts": strconv.FormatInt(out.Attempts, 10)})
	})
}
