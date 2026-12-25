package monitor

import (
	_ "embed"
	"encoding/json"
	"github.com/gin-gonic/gin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
	"net/url"
	"strconv"
	"time"
)

//go:embed referral_terms.html
var referralTermsHTML string

//go:embed referral_terms.js
var referralTermsJS string

func termPeriodDTO(i terms.Interval) gin.H {
	l, _ := time.LoadLocation("Asia/Shanghai")
	until := ""
	if i.Until != terms.EndOfTime {
		until = time.Unix(i.Until, 0).In(l).Format("2006-01-02")
	}
	return gin.H{"from": time.Unix(i.From, 0).In(l).Format("2006-01-02"), "until": until, "method": string(i.Method), "rate_bps": strconv.FormatInt(i.RateBPS, 10), "policy_ref": i.PolicyRef, "agreement_ref": i.AgreementRef}
}
func termRevisionDTO(r store.TermRevision) gin.H {
	out := gin.H{"id": r.ID, "agency_id": r.AgencyID, "revision": strconv.FormatInt(r.Revision, 10), "base_revision": strconv.FormatInt(r.BaseRevision, 10), "previous_id": r.PreviousID, "person_id": r.PersonID, "evidence_ref": r.EvidenceRef, "reason": r.Reason, "digest": r.Digest, "recorded_at": strconv.FormatInt(r.RecordedAt, 10)}
	out["kind"] = string(r.Kind)
	out["organization_id"] = r.OrganizationID
	out["user_id"] = strconv.FormatInt(r.UserID, 10)
	if r.DirectoryVersions != nil {
		out["directory_versions"] = r.DirectoryVersions
	}
	if r.Intervals != nil {
		periods := make([]gin.H, 0, len(r.Intervals))
		for _, i := range r.Intervals {
			v := termPeriodDTO(i)
			if r.Kind == terms.Assignment {
				v["agency_id"] = i.AgencyID
				v["renumber_ref"] = i.RenumberRef
				v["renewal_ref"] = i.RenewalRef
			}
			if r.Kind == terms.Membership {
				v["organization_id"] = i.OrganizationID
			}
			periods = append(periods, v)
		}
		out["intervals"] = periods
	}
	if r.Approval != nil {
		out["approval"] = gin.H{"person_id": r.Approval.PersonID, "evidence_ref": r.Approval.EvidenceRef, "state": r.Approval.State}
	}
	return out
}
func termBefore(c *gin.Context) (int64, error) {
	q, e := url.ParseQuery(c.Request.URL.RawQuery)
	if e != nil || c.Request.URL.ForceQuery || len(q) > 1 {
		return 0, store.ErrInvalid
	}
	if len(q) == 0 {
		return 0, nil
	}
	v, ok := q["before"]
	if !ok || len(v) != 1 {
		return 0, store.ErrInvalid
	}
	return referralRevision(v[0])
}
func termProposal(c *gin.Context) (store.DefaultProposal, error) {
	key, e := referralCommandKey(c)
	if e != nil {
		return store.DefaultProposal{}, e
	}
	v, e := referralObjectLimit(c, 65536, "expected_revision", "evidence_ref", "reason", "intervals")
	if e != nil {
		return store.DefaultProposal{}, e
	}
	base := int64(0)
	if v["expected_revision"] != "0" {
		base, e = referralRevision(v["expected_revision"])
		if e != nil {
			return store.DefaultProposal{}, e
		}
	}
	raw := v["intervals"]
	if len(raw) == 0 || raw[0] != '[' {
		return store.DefaultProposal{}, store.ErrInvalid
	}
	var items []json.RawMessage
	if e = json.Unmarshal([]byte(raw), &items); e != nil || len(items) > terms.MaxIntervals {
		return store.DefaultProposal{}, store.ErrInvalid
	}
	in := store.DefaultProposal{Key: key, Reason: v["reason"], AgencyID: c.Param("id"), EvidenceRef: v["evidence_ref"], ExpectedRevision: base, Intervals: []terms.Interval{}}
	for _, b := range items {
		i, e := referralStringJSON(b, "from", "until", "method", "rate_bps", "policy_ref", "agreement_ref")
		if e != nil {
			return store.DefaultProposal{}, e
		}
		from, e := terms.ParseDay(i["from"], false)
		if e != nil {
			return store.DefaultProposal{}, store.ErrInvalid
		}
		until, e := terms.ParseDay(i["until"], true)
		if e != nil {
			return store.DefaultProposal{}, store.ErrInvalid
		}
		rate, e := strconv.ParseInt(i["rate_bps"], 10, 64)
		if e != nil || strconv.FormatInt(rate, 10) != i["rate_bps"] {
			return store.DefaultProposal{}, store.ErrInvalid
		}
		in.Intervals = append(in.Intervals, terms.Interval{From: from, Until: until, Method: terms.Method(i["method"]), RateBPS: rate, PolicyRef: i["policy_ref"], AgreementRef: i["agreement_ref"]})
	}
	return in, nil
}
func (m *Monitor) registerReferralTerms(r *gin.Engine) {
	a := m.referralAuth
	if a == nil {
		return
	}
	r.GET("/referral/terms", noStoreSensitive, m.requireRole(roleAdmin), a.reviewOnly, func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		if _, e := a.runtime.CheckStaff(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), ident.Read); e != nil {
			referralFailure(c, e)
			return
		}
		c.Header("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		c.Header("Referrer-Policy", "no-referrer")
		c.Data(200, "text/html; charset=utf-8", []byte(referralTermsHTML))
	})
	r.GET("/referral/terms.js", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) { c.Data(200, "text/javascript; charset=utf-8", []byte(referralTermsJS)) })
	g := r.Group("/api/referral/v1", noStoreSensitive, m.requireRole(roleAdmin))
	g.GET("/agencies/:id/default-terms", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		before, e := termBefore(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.DefaultTerms(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"), before)
		if e != nil {
			referralFailure(c, e)
			return
		}
		items := make([]gin.H, 0, len(out.Items))
		if c.GetInt("urole") < roleRoot {
			out.Actions = 0
		}
		for _, i := range out.Items {
			items = append(items, termRevisionDTO(i))
		}
		c.JSON(200, gin.H{"agency_id": out.AgencyID, "head_id": out.HeadID, "head_revision": strconv.FormatInt(out.HeadRevision, 10), "items": items, "next": strconv.FormatInt(out.Next, 10), "synthetic": out.Synthetic, "business_enabled": out.BusinessEnabled, "actions": strconv.FormatUint(uint64(out.Actions), 10), "person_id": out.PersonID})
	})
	g.GET("/term-revisions/:id", func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		out, e := a.runtime.TermRevision(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(200, termRevisionDTO(out))
	})
	g.POST("/agencies/:id/default-terms", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		in, e := termProposal(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.ProposeDefaultTerms(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), in)
		if e != nil {
			referralFailure(c, e)
			return
		}
		setupOutcome(c, out)
	})
	g.POST("/term-revisions/:id/approve", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		v, e := referralObject(c, "reason", "evidence_ref")
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.ApproveTerms(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), store.TermDecision{Key: key, Reason: v["reason"], EvidenceRef: v["evidence_ref"], RevisionID: c.Param("id")})
		if e != nil {
			referralFailure(c, e)
			return
		}
		setupOutcome(c, out)
	})
	for _, operation := range []string{"activate", "revoke"} {
		g.POST("/term-revisions/:id/"+operation, m.requireRole(roleRoot), func(c *gin.Context) {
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
			out, e := a.runtime.DecideTerms(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), key, v["reason"], c.Param("id"), operation == "revoke")
			if e != nil {
				referralFailure(c, e)
				return
			}
			setupOutcome(c, out)
		})
	}
}
