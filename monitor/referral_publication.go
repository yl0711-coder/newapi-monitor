package monitor

import (
	_ "embed"
	"encoding/json"
	"io"
	"net/url"
	"strconv"

	"github.com/gin-gonic/gin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

//go:embed referral_publication.html
var referralPublicationHTML string

//go:embed referral_publication.js
var referralPublicationJS string

func publicationInput(c *gin.Context) (store.PublicationRequest, string, string, error) {
	fields := []string{"source_ref", "organization_id", "principal_id", "purpose", "alias", "consent_ref", "valid_from", "valid_until", "expected_revision", "reason", "preview_ref"}
	if c.ContentType() != "application/json" {
		return store.PublicationRequest{}, "", "", store.ErrInvalid
	}
	raw, e := io.ReadAll(io.LimitReader(c.Request.Body, 8193))
	if e != nil || len(raw) > 8192 {
		return store.PublicationRequest{}, "", "", store.ErrInvalid
	}
	var purpose map[string]json.RawMessage
	if json.Unmarshal(raw, &purpose) != nil {
		return store.PublicationRequest{}, "", "", store.ErrInvalid
	}
	var label string
	if json.Unmarshal(purpose["purpose"], &label) == nil && label == "estimate" {
		fields = append(fields, "trial_id", "cost_evidence_ref", "policy_acceptance_ref", "inference_consent_ref")
		if _, exists := purpose["monthly_consent_ref"]; exists {
			fields = append(fields, "monthly_consent_ref")
		}
	}
	if label == "daily" {
		fields = append(fields, "daily_snapshot_id", "daily_cost_consent_ref", "daily_basis_consent_ref")
	}
	// The preliminary read chooses a schema only. The existing strict decoder
	// still rejects duplicates/case aliases/unknowns/non-strings and omissions.
	v, e := referralStringJSON(raw, fields...)
	if e != nil {
		return store.PublicationRequest{}, "", "", e
	}
	parse := func(s string, zero bool) (int64, error) {
		if s == "0" && zero {
			return 0, nil
		}
		return referralRevision(s)
	}
	from, e := parse(v["valid_from"], false)
	if e != nil {
		return store.PublicationRequest{}, "", "", e
	}
	until, e := parse(v["valid_until"], false)
	if e != nil {
		return store.PublicationRequest{}, "", "", e
	}
	base, e := parse(v["expected_revision"], true)
	if e != nil {
		return store.PublicationRequest{}, "", "", e
	}
	return store.PublicationRequest{Reason: v["reason"], OrganizationID: v["organization_id"], PrincipalID: v["principal_id"], Purpose: v["purpose"], Alias: v["alias"], ConsentRef: v["consent_ref"], ValidFrom: from, ValidUntil: until, ExpectedRevision: base, TrialID: v["trial_id"], CostEvidenceRef: v["cost_evidence_ref"], PolicyAcceptanceRef: v["policy_acceptance_ref"], InferenceConsentRef: v["inference_consent_ref"], MonthlyConsentRef: v["monthly_consent_ref"], DailySnapshotID: v["daily_snapshot_id"], DailyCostConsentRef: v["daily_cost_consent_ref"], DailyBasisConsentRef: v["daily_basis_consent_ref"]}, v["source_ref"], v["preview_ref"], nil
}
func (m *Monitor) registerReferralPublication(r *gin.Engine) {
	a := m.referralAuth
	if a == nil {
		return
	}
	r.GET("/referral/publication", noStoreSensitive, m.requireRole(roleAdmin), a.reviewOnly, func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		if _, e := a.runtime.CheckStaff(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), ident.Read); e != nil {
			referralFailure(c, e)
			return
		}
		c.Header("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		c.Data(200, "text/html; charset=utf-8", []byte(referralPublicationHTML))
	})
	r.GET("/referral/publication.js", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) { c.Data(200, "text/javascript; charset=utf-8", []byte(referralPublicationJS)) })
	g := r.Group("/api/referral/v1", noStoreSensitive, m.requireRole(roleAdmin))
	for _, route := range []string{"/editions/preview", "/reviews"} {
		create := route == "/reviews"
		g.POST(route, m.requireRole(roleRoot), func(c *gin.Context) {
			if !a.adminTransport(c, true) || !noSetupQuery(c) {
				return
			}
			in, source, hash, e := publicationInput(c)
			if e != nil {
				referralFailure(c, e)
				return
			}
			if create {
				in.Key, e = referralCommandKey(c)
				if e != nil {
					referralFailure(c, e)
					return
				}
			} else if hash != "" {
				referralFailure(c, store.ErrInvalid)
				return
			}
			item, ref, out, e := a.runtime.PreviewPublication(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), source, in, hash, create)
			if e != nil {
				referralFailure(c, e)
				return
			}
			if !create {
				c.JSON(200, gin.H{"preview_ref": ref, "item": item, "synthetic": a.runtime.SyntheticBusiness(), "published": false})
				return
			}
			status := 201
			if out.Replayed {
				status = 200
			}
			c.JSON(status, gin.H{"review_id": out.Resource, "replayed": out.Replayed})
		})
	}
	g.GET("/reviews/:id", func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		out, states, e := a.runtime.PublicationReview(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		actions := out.Actions
		if c.GetInt("urole") < roleRoot {
			actions = 0
		}
		response := gin.H{"review_id": out.ID, "agency_id": out.AgencyID, "organization_id": out.OrganizationID, "principal_id": out.PrincipalID, "month": out.Month, "purpose": out.Purpose, "author_person": out.PersonID, "viewer_person": out.ViewerPerson, "expected_revision": strconv.FormatInt(out.BaseRevision, 10), "current_revision": strconv.FormatInt(out.CurrentRevision, 10), "actions": strconv.FormatUint(uint64(actions), 10), "decisions": states, "item": out.Plan.Public, "consent_ref": out.EvidenceRef, "synthetic": a.runtime.SyntheticBusiness()}
		response["review_context"] = gin.H{"agency_name": out.AgencyName, "recipient_login": out.RecipientLogin, "valid_from": strconv.FormatInt(out.Plan.From, 10), "valid_until": strconv.FormatInt(out.Plan.Until, 10), "valid": out.ContextValid}
		if binding := out.Plan.Estimate; binding != nil {
			response["estimate_evidence"] = gin.H{"trial_id": binding.TrialID, "cost_evidence_ref": binding.CostEvidenceRef, "policy_acceptance_ref": binding.PolicyAcceptanceRef, "inference_consent_ref": binding.InferenceConsentRef}
			if binding.MonthlyConsentRef != "" {
				response["monthly_consent_ref"] = binding.MonthlyConsentRef
			}
		}
		if binding := out.Plan.Daily; binding != nil {
			response["daily_evidence"] = gin.H{"snapshot_id": binding.SnapshotID, "cost_consent_ref": binding.CostConsentRef, "basis_consent_ref": binding.BasisConsentRef}
		}
		c.JSON(200, response)
	})
	m.registerReferralPublicationActions(g)
}

func (m *Monitor) registerReferralPublicationActions(g *gin.RouterGroup) {
	a := m.referralAuth
	g.POST("/reviews/:id/:action", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) || !noSetupQuery(c) {
			return
		}
		action := c.Param("action")
		if action != "verify" && action != "approve" && action != "reject" {
			c.Status(404)
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		in, e := referralObject(c, "reason", "evidence_ref")
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.DecidePublication(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), key, in["reason"], c.Param("id"), action, in["evidence_ref"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(200, gin.H{"review_id": out.Resource, "replayed": out.Replayed})
	})
	g.POST("/editions/publish", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) || !noSetupQuery(c) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		in, e := referralObject(c, "review_id", "reason")
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.DecidePublication(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), key, in["reason"], in["review_id"], "publish", "")
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(201, gin.H{"edition_id": out.Resource, "replayed": out.Replayed})
	})
	g.POST("/editions/withdraw", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) || !noSetupQuery(c) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		in, e := referralObject(c, "agency_id", "organization_id", "month", "purpose", "expected_revision", "reason")
		if e != nil {
			referralFailure(c, e)
			return
		}
		rev, e := referralRevision(in["expected_revision"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.WithdrawPublication(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), key, in["reason"], in["agency_id"], in["organization_id"], in["month"], in["purpose"], rev)
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(200, gin.H{"edition_id": out.Resource, "replayed": out.Replayed})
	})
	g.GET("/import-sources/:source/agencies/:id/organizations/:org/publications", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		q, e := url.ParseQuery(c.Request.URL.RawQuery)
		if e != nil || c.Request.URL.ForceQuery || len(q) != 1 || len(q["purpose"]) != 1 {
			referralFailure(c, store.ErrInvalid)
			return
		}
		out, e := a.runtime.PublicationStatus(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("source"), c.Param("id"), c.Param("org"), q.Get("purpose"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		actions := out.Actions
		if c.GetInt("urole") < roleRoot {
			actions = 0
		}
		c.JSON(200, gin.H{"edition_id": out.EditionID, "review_id": out.ReviewID, "revision": strconv.FormatInt(out.Revision, 10), "actions": strconv.FormatUint(uint64(actions), 10), "synthetic": a.runtime.SyntheticBusiness()})
	})
}
