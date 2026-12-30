package monitor

import (
	_ "embed"
	"net/url"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

//go:embed referral_overview.js
var referralOverviewJS string

func overviewQuery(c *gin.Context, recipient bool) (string, string, error) {
	q, e := url.ParseQuery(c.Request.URL.RawQuery)
	want := 1
	if recipient {
		want = 2
	}
	if e != nil || c.Request.URL.ForceQuery || len(q) != want {
		return "", "", store.ErrInvalid
	}
	for k, v := range q {
		if len(v) != 1 || k != "month" && (k != "principal_id" || !recipient) {
			return "", "", store.ErrInvalid
		}
	}
	month := q.Get("month")
	if t, e := time.Parse("2006-01", month); e != nil || t.Format("2006-01") != month {
		return "", "", store.ErrInvalid
	}
	id := q.Get("principal_id")
	if recipient && !terms.ID(id) {
		return "", "", store.ErrInvalid
	}
	return month, id, nil
}

func (m *Monitor) registerReferralOverview(r *gin.Engine) {
	a := m.referralAuth
	r.GET("/referral/overview.js", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) { c.Data(200, "text/javascript; charset=utf-8", []byte(referralOverviewJS)) })
	g := r.Group("/api/referral/v1", noStoreSensitive, m.requireRole(roleAdmin))
	g.GET("/agencies/:id/overview", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		month, _, e := overviewQuery(c, false)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.AgencyOverview(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"), month)
		if e != nil {
			referralFailure(c, e)
			return
		}
		groups := []gin.H{}
		recipients := []gin.H{}
		l, _ := time.LoadLocation("Asia/Shanghai")
		for _, v := range out.Organizations {
			until := ""
			if v.Until != terms.EndOfTime {
				until = time.Unix(v.Until, 0).In(l).Format("2006-01-02")
			}
			groups = append(groups, gin.H{"organization_id": v.ID, "name": v.Name, "group_id": strconv.FormatInt(v.GroupID, 10), "from": time.Unix(v.From, 0).In(l).Format("2006-01-02"), "until": until, "deleted": v.Deleted})
		}
		for _, v := range out.Recipients {
			recipients = append(recipients, gin.H{"id": v.ID, "login": v.Login, "enabled": v.Enabled, "activated": v.Activated})
		}
		c.JSON(200, gin.H{"agency_id": c.Param("id"), "month": month, "organizations": groups, "recipients": recipients})
	})
	g.GET("/agencies/:id/portal-preview", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		month, principal, e := overviewQuery(c, true)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.PreviewPublishedCustomers(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"), principal, month)
		if e != nil {
			referralFailure(c, e)
			return
		}
		// Only the exact public DTO is serialized; selection/dependency state is not.
		c.JSON(200, gin.H{"agency_id": c.Param("id"), "principal_id": principal, "month": month, "items": out.Items})
	})
}
