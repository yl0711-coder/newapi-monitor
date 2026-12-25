package monitor

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"github.com/gin-gonic/gin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
	"io"
	"net/url"
	"strconv"
)

//go:embed referral_organizations.html
var referralOrganizationsHTML string

//go:embed referral_organizations.js
var referralOrganizationsJS string

func zeroRevision(v string) (int64, error) {
	if v == "0" {
		return 0, nil
	}
	return referralRevision(v)
}
func organizationDTO(v store.OrganizationVersion) gin.H {
	out := gin.H{"id": v.ID, "organization_id": v.OrganizationID, "directory_epoch": v.DirectoryEpoch, "source_group_id": strconv.FormatInt(v.SourceGroupID, 10), "name": v.Name, "deleted": v.Deleted, "revision": strconv.FormatInt(v.Revision, 10), "previous_id": v.PreviousID, "digest": v.Digest, "evidence_ref": v.EvidenceRef, "observed_at": strconv.FormatInt(v.ObservedAt, 10)}
	if v.Members != nil {
		members := []string{}
		for _, uid := range v.Members {
			members = append(members, strconv.FormatInt(uid, 10))
		}
		out["members"] = members
	}
	return out
}
func directoryRefs(raw string) (map[string]string, error) {
	if len(raw) > 16384 {
		return nil, store.ErrInvalid
	}
	d := json.NewDecoder(bytes.NewBufferString(raw))
	t, e := d.Token()
	if e != nil || t != json.Delim('{') {
		return nil, store.ErrInvalid
	}
	out := map[string]string{}
	for d.More() {
		key, e := d.Token()
		if e != nil {
			return nil, store.ErrInvalid
		}
		k, ok := key.(string)
		if !ok || !terms.ID(k) {
			return nil, store.ErrInvalid
		}
		if _, ok = out[k]; ok {
			return nil, store.ErrInvalid
		}
		var v string
		if e = d.Decode(&v); e != nil || !terms.ID(v) {
			return nil, store.ErrInvalid
		}
		out[k] = v
		if len(out) > 100 {
			return nil, store.ErrInvalid
		}
	}
	if _, e = d.Token(); e != nil {
		return nil, store.ErrInvalid
	}
	if _, e = d.Token(); !errors.Is(e, io.EOF) {
		return nil, store.ErrInvalid
	}
	return out, nil
}
func timelineTarget(v map[string]string) (store.TimelineTarget, error) {
	uid, e := zeroRevision(v["user_id"])
	if e != nil {
		return store.TimelineTarget{}, e
	}
	return store.TimelineTarget{Kind: terms.Kind(v["kind"]), OrganizationID: v["organization_id"], AgencyID: v["agency_id"], UserID: uid}, nil
}
func timelineQuery(c *gin.Context) (store.TimelineTarget, int64, error) {
	q, e := url.ParseQuery(c.Request.URL.RawQuery)
	if e != nil || c.Request.URL.ForceQuery {
		return store.TimelineTarget{}, 0, store.ErrInvalid
	}
	v := map[string]string{}
	for k, values := range q {
		if len(values) != 1 {
			return store.TimelineTarget{}, 0, store.ErrInvalid
		}
		if k != "kind" && k != "organization_id" && k != "agency_id" && k != "user_id" && k != "before" {
			return store.TimelineTarget{}, 0, store.ErrInvalid
		}
		v[k] = values[0]
	}
	for _, k := range []string{"kind", "organization_id", "agency_id", "user_id"} {
		if _, ok := v[k]; !ok {
			return store.TimelineTarget{}, 0, store.ErrInvalid
		}
	}
	before := int64(0)
	if value, ok := v["before"]; ok {
		before, e = referralRevision(value)
		if e != nil {
			return store.TimelineTarget{}, 0, e
		}
	}
	target, e := timelineTarget(v)
	return target, before, e
}
func timelineProposal(c *gin.Context) (store.TimelineProposal, error) {
	key, e := referralCommandKey(c)
	if e != nil {
		return store.TimelineProposal{}, e
	}
	v, e := referralObjectLimit(c, 65536, "kind", "organization_id", "agency_id", "user_id", "expected_revision", "directory_versions", "intervals", "evidence_ref", "reason")
	if e != nil {
		return store.TimelineProposal{}, e
	}
	target, e := timelineTarget(v)
	if e != nil {
		return store.TimelineProposal{}, e
	}
	base, e := zeroRevision(v["expected_revision"])
	if e != nil {
		return store.TimelineProposal{}, e
	}
	refs, e := directoryRefs(v["directory_versions"])
	if e != nil {
		return store.TimelineProposal{}, e
	}
	var raw []json.RawMessage
	s := v["intervals"]
	if len(s) == 0 || s[0] != '[' || json.Unmarshal([]byte(s), &raw) != nil || len(raw) > 100 {
		return store.TimelineProposal{}, store.ErrInvalid
	}
	fields := []string{"from", "until"}
	switch target.Kind {
	case terms.Assignment:
		fields = append(fields, "agency_id", "agreement_ref", "renumber_ref", "renewal_ref")
	case terms.Membership:
		fields = append(fields, "organization_id")
	case terms.Override:
		fields = append(fields, "method", "rate_bps", "policy_ref", "agreement_ref")
	default:
		return store.TimelineProposal{}, store.ErrInvalid
	}
	intervals := []terms.Interval{}
	for _, r := range raw {
		p, e := referralStringJSON(r, fields...)
		if e != nil {
			return store.TimelineProposal{}, e
		}
		from, e := terms.ParseDay(p["from"], false)
		if e != nil {
			return store.TimelineProposal{}, store.ErrInvalid
		}
		until, e := terms.ParseDay(p["until"], true)
		if e != nil {
			return store.TimelineProposal{}, store.ErrInvalid
		}
		i := terms.Interval{From: from, Until: until, AgencyID: p["agency_id"], OrganizationID: p["organization_id"], AgreementRef: p["agreement_ref"], RenumberRef: p["renumber_ref"], RenewalRef: p["renewal_ref"], Method: terms.Method(p["method"]), PolicyRef: p["policy_ref"]}
		if target.Kind == terms.Override {
			rate, e := zeroRevision(p["rate_bps"])
			if e != nil {
				return store.TimelineProposal{}, e
			}
			i.RateBPS = rate
		}
		intervals = append(intervals, i)
	}
	return store.TimelineProposal{Key: key, Reason: v["reason"], EvidenceRef: v["evidence_ref"], Target: target, ExpectedRevision: base, DirectoryVersions: refs, Intervals: intervals}, nil
}
func (m *Monitor) registerReferralOrganizations(r *gin.Engine) {
	a := m.referralAuth
	if a == nil {
		return
	}
	r.GET("/referral/organizations", noStoreSensitive, m.requireRole(roleAdmin), a.reviewOnly, func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		q, err := url.ParseQuery(c.Request.URL.RawQuery)
		if err != nil || c.Request.URL.ForceQuery || len(q) > 2 {
			referralFailure(c, store.ErrInvalid)
			return
		}
		for key, values := range q {
			if (key != "group_id" && key != "agency_id") || len(values) != 1 {
				referralFailure(c, store.ErrInvalid)
				return
			}
			if key == "agency_id" {
				if !terms.ID(values[0]) {
					referralFailure(c, store.ErrInvalid)
					return
				}
				continue
			}
			if _, err := referralRevision(values[0]); err != nil {
				referralFailure(c, store.ErrInvalid)
				return
			}
		}
		if _, e := a.runtime.CheckStaff(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), ident.Read); e != nil {
			referralFailure(c, e)
			return
		}
		c.Header("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		c.Header("Referrer-Policy", "no-referrer")
		c.Data(200, "text/html; charset=utf-8", []byte(referralOrganizationsHTML))
	})
	r.GET("/referral/organizations.js", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) { c.Data(200, "text/javascript; charset=utf-8", []byte(referralOrganizationsJS)) })
	g := r.Group("/api/referral/v1", noStoreSensitive, m.requireRole(roleAdmin))
	m.registerReferralOrganizationObjects(g)
	m.registerReferralTimelines(g)
}

func (m *Monitor) registerReferralOrganizationObjects(g *gin.RouterGroup) {
	a := m.referralAuth
	g.GET("/agencies/:id/organizations", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		after, limit, e := referralPageQuery(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.Organizations(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"), after, limit)
		if e != nil {
			referralFailure(c, e)
			return
		}
		items := []gin.H{}
		for _, v := range out.Items {
			items = append(items, organizationDTO(v))
		}
		c.JSON(200, gin.H{"items": items, "next": out.Next})
	})
	g.GET("/agencies/:id/organization-source/:group", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		id, e := referralRevision(c.Param("group"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		s, d, e := a.runtime.CurrentOrganization(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"), id)
		if e != nil {
			referralFailure(c, e)
			return
		}
		members := []string{}
		for _, uid := range s.Members {
			members = append(members, strconv.FormatInt(uid, 10))
		}
		c.JSON(200, gin.H{"directory_epoch": s.DirectoryEpoch, "site_id": s.SiteID, "source_epoch": s.SourceEpoch, "source_group_id": strconv.FormatInt(s.GroupID, 10), "name": s.Name, "deleted": s.Deleted, "members": members, "digest": d, "observed_at": strconv.FormatInt(s.ObservedAt, 10), "historical_membership_proven": false})
	})
	g.POST("/agencies/:id/organization-source/:group", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		group, e := referralRevision(c.Param("group"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		v, e := referralObject(c, "expected_revision", "expected_digest", "evidence_ref", "reason")
		if e != nil {
			referralFailure(c, e)
			return
		}
		rev, e := zeroRevision(v["expected_revision"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.ObserveOrganization(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), group, store.OrganizationObservation{Key: key, Reason: v["reason"], AgencyID: c.Param("id"), EvidenceRef: v["evidence_ref"], ExpectedDigest: v["expected_digest"], ExpectedRevision: rev})
		if e != nil {
			referralFailure(c, e)
			return
		}
		setupOutcome(c, out)
	})
	g.GET("/organization-versions/:id", func(c *gin.Context) {
		if !a.adminTransport(c, false) || !noSetupQuery(c) {
			return
		}
		out, e := a.runtime.OrganizationVersion(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"))
		if e != nil {
			referralFailure(c, e)
			return
		}
		c.JSON(200, organizationDTO(out))
	})
}

func (m *Monitor) registerReferralTimelines(g *gin.RouterGroup) {
	a := m.referralAuth
	g.GET("/timelines", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		target, before, e := timelineQuery(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.Timelines(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), target, before)
		if e != nil {
			referralFailure(c, e)
			return
		}
		if c.GetInt("urole") < roleRoot {
			out.Actions = 0
		}
		items := []gin.H{}
		for _, v := range out.Items {
			items = append(items, termRevisionDTO(v))
		}
		c.JSON(200, gin.H{"head_id": out.HeadID, "head_revision": strconv.FormatInt(out.HeadRevision, 10), "items": items, "next": strconv.FormatInt(out.Next, 10), "synthetic": out.Synthetic, "business_enabled": out.BusinessEnabled, "person_id": out.PersonID, "actions": strconv.FormatUint(uint64(out.Actions), 10)})
	})
	g.POST("/timelines", m.requireRole(roleRoot), func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		in, e := timelineProposal(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.ProposeTimeline(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), in)
		if e != nil {
			referralFailure(c, e)
			return
		}
		setupOutcome(c, out)
	})
}
