package monitor

import (
	_ "embed"
	"strconv"

	"github.com/gin-gonic/gin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

//go:embed referral_setup.html
var referralSetupHTML string

//go:embed referral_setup.js
var referralSetupJS string

func setupCaseDTO(p store.SetupCase) gin.H {
	return gin.H{"id": p.ID, "mandate_id": p.MandateID, "business_ref": p.BusinessRef, "name": p.Name, "evidence_ref": p.EvidenceRef, "creator_id": p.CreatorID, "creator_person": p.CreatorPerson, "revision": strconv.FormatInt(p.Revision, 10), "state": p.State, "agency_id": p.AgencyID}
}
func setupApprovalDTO(p store.SetupApproval) gin.H {
	return gin.H{"id": p.ID, "case_id": p.CaseID, "kind": p.Kind, "target_id": p.TargetID, "target_grant": strconv.FormatInt(p.TargetGrant, 10), "target_credential": strconv.FormatInt(p.TargetCredential, 10), "case_revision": strconv.FormatInt(p.CaseRevision, 10), "approver_person": p.ApproverPerson, "evidence_ref": p.EvidenceRef, "state": p.State}
}
func setupOutcome(c *gin.Context, out store.Outcome) {
	status := 201
	if out.Replayed {
		status = 200
	}
	c.JSON(status, gin.H{"resource_id": out.Resource, "replayed": out.Replayed})
}
func noSetupQuery(c *gin.Context) bool {
	if c.Request.URL.RawQuery != "" || c.Request.URL.ForceQuery {
		referralFailure(c, store.ErrInvalid)
		return false
	}
	return true
}

func (m *Monitor) registerReferralSetup(r *gin.Engine) {
	a := m.referralAuth
	if a == nil {
		return
	}
	r.GET("/referral/setup", noStoreSensitive, m.requireRole(roleRoot), a.reviewOnly, func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		if _, e := a.runtime.CheckStaff(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), ident.Read); e != nil {
			referralFailure(c, e)
			return
		}
		c.Header("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		c.Header("Referrer-Policy", "no-referrer")
		c.Data(200, "text/html; charset=utf-8", []byte(referralSetupHTML))
	})
	r.GET("/referral/setup.js", noStoreSensitive, m.requireRole(roleRoot), func(c *gin.Context) { c.Data(200, "text/javascript; charset=utf-8", []byte(referralSetupJS)) })
	g := r.Group("/api/referral/v1", noStoreSensitive, m.requireRole(roleRoot))
	g.GET("/setup-mandates", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		after, limit, e := referralPageQuery(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.SetupMandates(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), after, limit)
		if e != nil {
			referralFailure(c, e)
			return
		}
		items := make([]gin.H, 0, len(out.Items))
		for _, p := range out.Items {
			items = append(items, gin.H{"id": p.ID, "site_id": p.SiteID, "source_epoch": p.SourceEpoch, "valid_from": strconv.FormatInt(p.ValidFrom, 10), "valid_until": strconv.FormatInt(p.ValidUntil, 10), "max_cases": strconv.Itoa(p.MaxCases), "actions": strconv.FormatUint(uint64(p.Actions), 10)})
		}
		c.JSON(200, gin.H{"items": items, "next": out.Next})
	})
	g.GET("/setup-mandates/:id/cases", func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		items, e := a.runtime.SetupCases(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		rows := make([]gin.H, 0, len(items))
		for _, p := range items {
			rows = append(rows, setupCaseDTO(p))
		}
		c.JSON(200, gin.H{"items": rows})
	})
	g.GET("/setup-cases/:id", func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		out, e := a.runtime.SetupCaseView(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		apps := make([]gin.H, 0, len(out.Approvals))
		for _, p := range out.Approvals {
			apps = append(apps, setupApprovalDTO(p))
		}
		members := make([]gin.H, 0, len(out.Members))
		for _, p := range out.Members {
			members = append(members, staffSummaryDTO(p))
		}
		c.JSON(200, gin.H{"case": setupCaseDTO(out.Case), "approvals": apps, "members": members, "actions": strconv.FormatUint(uint64(out.Actions), 10)})
	})
	g.POST("/setup-mandates/:id/cases", func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		v, e := referralObject(c, "business_ref", "name", "evidence_ref", "reason", "expected_revision")
		if e != nil {
			referralFailure(c, e)
			return
		}
		if v["expected_revision"] != "0" {
			referralFailure(c, store.ErrInvalid)
			return
		}
		out, e := a.runtime.ProposeAgency(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), store.SetupProposal{Key: key, Reason: v["reason"], MandateID: c.Param("id"), BusinessRef: v["business_ref"], Name: v["name"], EvidenceRef: v["evidence_ref"]})
		if e != nil {
			referralFailure(c, e)
			return
		}
		setupOutcome(c, out)
	})
	m.registerReferralSetupActions(g)
}

func (m *Monitor) registerReferralSetupActions(g *gin.RouterGroup) {
	a := m.referralAuth
	g.POST("/setup-cases/:id/approve", func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		v, e := referralObject(c, "kind", "target_id", "expected_case_revision", "expected_grant", "expected_credential", "evidence_ref", "reason")
		if e != nil {
			referralFailure(c, e)
			return
		}
		rev, e := referralRevision(v["expected_case_revision"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		var grant, credential int64
		switch v["kind"] {
		case "agency":
			if v["target_id"] != "" || v["expected_grant"] != "0" || v["expected_credential"] != "0" {
				referralFailure(c, store.ErrInvalid)
				return
			}
		case "scope":
			if grant, e = referralRevision(v["expected_grant"]); e != nil {
				referralFailure(c, e)
				return
			}
			if credential, e = referralRevision(v["expected_credential"]); e != nil {
				referralFailure(c, e)
				return
			}
			if v["target_id"] == "" {
				referralFailure(c, store.ErrInvalid)
				return
			}
		default:
			referralFailure(c, store.ErrInvalid)
			return
		}
		out, e := a.runtime.ApproveAgencySetup(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), store.SetupApprovalRequest{Key: key, Reason: v["reason"], CaseID: c.Param("id"), TargetID: v["target_id"], EvidenceRef: v["evidence_ref"], ExpectedCase: rev, ExpectedGrant: grant, ExpectedCredential: credential})
		if e != nil {
			referralFailure(c, e)
			return
		}
		setupOutcome(c, out)
	})
	g.POST("/setup-approvals/:id/:operation", func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		v, e := referralObject(c, "reason")
		if e != nil {
			referralFailure(c, e)
			return
		}
		var out store.Outcome
		switch c.Param("operation") {
		case "execute":
			out, e = a.runtime.ExecuteAgencySetup(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), key, v["reason"], c.Param("id"))
		case "revoke":
			out, e = a.runtime.RevokeAgencySetup(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), key, v["reason"], c.Param("id"), false)
		default:
			c.Status(404)
			return
		}
		if e != nil {
			referralFailure(c, e)
			return
		}
		setupOutcome(c, out)
	})
	g.POST("/setup-mandates/:id/revoke", func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		v, e := referralObject(c, "reason")
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.RevokeAgencySetup(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), key, v["reason"], c.Param("id"), true)
		if e != nil {
			referralFailure(c, e)
			return
		}
		setupOutcome(c, out)
	})
}
