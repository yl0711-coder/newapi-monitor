package monitor

import (
	"github.com/gin-gonic/gin"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

func (m *Monitor) registerReferralTrials(r *gin.Engine) {
	a := m.referralAuth
	if a == nil {
		return
	}
	g := r.Group("/api/referral/v1", noStoreSensitive, m.requireRole(roleAdmin))
	g.POST("/daily-calculations", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) || !noSetupQuery(c) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		in, e := referralObject(c, "source_ref", "organization_id", "cost_basis", "reason")
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.SubmitDailyOrganization(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), in["source_ref"], store.DailyOrganizationRequest{Key: key, Reason: in["reason"], OrganizationID: in["organization_id"], CostBasis: in["cost_basis"]})
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(202, gin.H{"job_id": out.Resource, "replayed": out.Replayed})
	})
	g.GET("/import-sources/:source/agencies/:id/organizations/:org/daily-calculations/:job", func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		job, view, e := a.runtime.ReadDailyOrganizationJob(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("source"), c.Param("id"), c.Param("org"), c.Param("job"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		out := gin.H{"job_id": job.ID, "state": job.State, "internal_only": true, "not_payable": true}
		if view != nil {
			rows := make([]gin.H, 0, len(view.Rows))
			for _, day := range view.Rows {
				rows = append(rows, gin.H{"day": day.Day, "revenue_micro": consumptionMicro(day.RevenueMicro), "cost_micro": consumptionMicro(day.CostMicro), "revenue_status": day.RevenueStatus, "cost_status": day.CostStatus})
			}
			out["snapshot_id"], out["status"], out["reason"], out["cost_basis"], out["organization_name"], out["month"], out["rows"] = view.ID, view.Status, view.Reason, view.CostBasis, view.Name, view.Month, rows
		}
		c.JSON(200, out)
	})
	g.POST("/calculations", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) || !noSetupQuery(c) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		in, e := referralObject(c, "source_ref", "organization_id", "cost_basis", "reason")
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.SubmitTrial(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), in["source_ref"], store.TrialRequest{Key: key, Reason: in["reason"], OrganizationID: in["organization_id"], CostBasis: in["cost_basis"]})
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(202, gin.H{"job_id": out.Resource, "replayed": out.Replayed})
	})
	g.GET("/import-sources/:source/agencies/:id/organizations/:org/calculations/:job", func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		job, view, e := a.runtime.ReadTrial(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("source"), c.Param("id"), c.Param("org"), c.Param("job"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		out := gin.H{"job_id": job.ID, "state": job.State, "internal_only": true, "not_payable": true}
		if view != nil {
			out["trial_id"], out["status"], out["reason"] = view.ID, view.Status, view.Reason
			out["cost_basis"], out["cost_quality"], out["method"] = view.CostBasis, view.CostQuality, view.Method
			out["rate_bps"], out["cost_micro"], out["profit_micro"] = consumptionMicro(view.RateBPS), consumptionMicro(view.CostMicro), consumptionMicro(view.ProfitMicro)
			out["commission_fen"], out["retained_micro"] = consumptionMicro(view.CommissionFen), consumptionMicro(view.RetainedMicro)
			out["currency"], out["units_per_yuan"] = "CNY", "1000000"
		}
		c.JSON(200, out)
	})
}
