package monitor

import (
	_ "embed"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

//go:embed referral_staff.html
var referralStaffHTML string

//go:embed referral_staff.js
var referralStaffJS string

func referralStaffNeed(mode string) (ident.Capability, error) {
	switch mode {
	case "approve":
		return ident.Approve, nil
	case "grant":
		return ident.Grant, nil
	}
	return 0, store.ErrInvalid
}
func staffSummaryDTO(p store.StaffSummary) gin.H {
	return gin.H{"id": p.ID, "person_id": p.PersonID, "site_id": p.SiteID, "source_epoch": p.SourceEpoch, "user_id": strconv.FormatInt(p.UserID, 10), "enabled": p.Enabled,
		"grant_revision": strconv.FormatInt(p.GrantRevision, 10), "credential_revision": strconv.FormatInt(p.CredentialRevision, 10), "capabilities": strconv.FormatUint(uint64(p.Capabilities), 10),
		"valid_from": strconv.FormatInt(p.ValidFrom, 10), "valid_until": strconv.FormatInt(p.ValidUntil, 10), "agencies": p.Agencies}
}
func grantDetailsDTO(p store.GrantDetails) gin.H {
	return gin.H{"id": p.ID, "target_id": p.TargetID, "approver_id": p.ApproverID, "approver_person": p.ApproverPerson, "state": p.State, "evidence_ref": p.Evidence,
		"expected_grant": strconv.FormatInt(p.ExpectedGrant, 10), "expected_credential": strconv.FormatInt(p.ExpectedCredential, 10), "enabled": p.Enabled, "capabilities": strconv.FormatUint(uint64(p.Capabilities), 10),
		"valid_from": strconv.FormatInt(p.From, 10), "valid_until": strconv.FormatInt(p.Until, 10), "agencies": p.Agencies}
}
func referralStaffGrantRequest(c *gin.Context) (store.StaffGrantRequest, error) {
	var out store.StaffGrantRequest
	key, e := referralCommandKey(c)
	if e != nil {
		return out, e
	}
	v, e := referralObject(c, "reason", "evidence_ref", "expected_grant", "expected_credential", "enabled", "capabilities", "agency_ids", "valid_from", "valid_until")
	if e != nil {
		return out, e
	}
	if v["enabled"] != "true" && v["enabled"] != "false" {
		return out, store.ErrInvalid
	}
	values := make([]int64, 0, 5)
	for _, field := range []string{"expected_grant", "expected_credential", "capabilities", "valid_from", "valid_until"} {
		n, err := referralRevision(v[field])
		if err != nil {
			return out, err
		}
		values = append(values, n)
	}
	agencies := []string{}
	if v["agency_ids"] != "" {
		agencies = strings.Split(v["agency_ids"], ",")
	}
	return store.StaffGrantRequest{Key: key, Reason: v["reason"], StaffID: c.Param("id"), EvidenceRef: v["evidence_ref"], ExpectedGrant: values[0], ExpectedCredential: values[1], Enabled: v["enabled"] == "true",
		Capabilities: ident.Capability(values[2]), Agencies: agencies, ValidFrom: values[3], ValidUntil: values[4]}, nil
}

func (m *Monitor) registerReferralStaff(r *gin.Engine) {
	a := m.referralAuth
	if a == nil {
		return
	}
	// Stays available with real data: it is the only way to add or renew managers
	// after the first offline roster.
	r.GET("/referral/staff", noStoreSensitive, m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		// Rendering carries no directory data. Each typed read/write below
		// separately checks its capability and exact old/new scopes.
		if _, e := a.runtime.CheckStaff(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), ident.Read); e != nil {
			referralFailure(c, e)
			return
		}
		c.Header("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		c.Header("Referrer-Policy", "no-referrer")
		c.Data(200, "text/html; charset=utf-8", []byte(referralStaffHTML))
	})
	r.GET("/referral/staff.js", noStoreSensitive, m.requireRole(roleRoot), func(c *gin.Context) { c.Data(200, "text/javascript; charset=utf-8", []byte(referralStaffJS)) })
	g := r.Group("/api/referral/v1", noStoreSensitive, m.requireRole(roleRoot))
	g.GET("/staff-directory/:mode", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		need, e := referralStaffNeed(c.Param("mode"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		after, limit, e := referralPageQuery(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.StaffDirectory(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), need, after, limit)
		if e != nil {
			referralFailure(c, e)
			return
		}
		items := make([]gin.H, 0, len(out.Items))
		for _, p := range out.Items {
			items = append(items, staffSummaryDTO(p))
		}
		c.JSON(200, gin.H{"items": items, "next": out.Next})
	})
	g.GET("/staff-grants/:id/:mode", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		if c.Request.URL.RawQuery != "" || c.Request.URL.ForceQuery {
			referralFailure(c, store.ErrInvalid)
			return
		}
		need, e := referralStaffNeed(c.Param("mode"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.GrantDetails(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), need, c.Param("id"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(200, grantDetailsDTO(out))
	})
	g.POST("/staff/:id/grants", func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		in, e := referralStaffGrantRequest(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.ApproveStaffGrant(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), in)
		if e != nil {
			referralFailure(c, e)
			return
		}
		status := 201
		if out.Replayed {
			status = 200
		}
		c.JSON(status, gin.H{"approval_id": out.Resource, "replayed": out.Replayed})
	})
	g.POST("/staff-grants/:id/:operation", func(c *gin.Context) {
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
		case "apply":
			out, e = a.runtime.ApplyStaffGrant(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), key, v["reason"], c.Param("id"))
		case "revoke":
			out, e = a.runtime.RevokeStaffGrant(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), key, v["reason"], c.Param("id"))
		default:
			c.Status(404)
			return
		}
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(200, gin.H{"resource_id": out.Resource, "replayed": out.Replayed})
	})
}
