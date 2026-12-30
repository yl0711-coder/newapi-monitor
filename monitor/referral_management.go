package monitor

import (
	_ "embed"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

//go:embed referral_management.html
var referralManagementHTML string

//go:embed referral_management.js
var referralManagementJS string

//go:embed referral_management.css
var referralManagementCSS string

func earningsSummary(v store.EarningsMonth) gin.H {
	return gin.H{"state": v.State, "version": strconv.FormatInt(v.Version, 10), "close_sequence": strconv.FormatInt(v.Sequence, 10), "latest_sequence": strconv.FormatInt(v.LatestSequence, 10), "kind": v.Kind, "method": v.Method, "rate_bps": strconv.FormatInt(v.RateBPS, 10),
		"recorded_at": strconv.FormatInt(v.RecordedAt, 10), "estimate_fen": v.EstimateFen, "revenue_micro": v.RevenueMicro, "cost_micro": v.CostMicro, "profit_micro": v.ProfitMicro, "customers": v.Customers, "pending": v.PendingCustomers}
}

func (m *Monitor) registerReferralManagement(r *gin.Engine) {
	a := m.referralAuth
	r.GET("/referral/management.js", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) { c.Data(200, "text/javascript; charset=utf-8", []byte(referralManagementJS)) })
	r.GET("/referral/management.css", noStoreSensitive, m.requireRole(roleAdmin), func(c *gin.Context) { c.Data(200, "text/css; charset=utf-8", []byte(referralManagementCSS)) })
	g := r.Group("/api/referral/v1/management", noStoreSensitive, m.requireRole(roleRoot))
	g.GET("/agencies", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		month, _, e := overviewQuery(c, false)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.ManagementReport(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), month)
		if e != nil {
			referralFailure(c, e)
			return
		}
		agencies := []gin.H{}
		groups := []gin.H{}
		customers := []gin.H{}
		for _, v := range out.Catalog.Agencies {
			var rate any
			if v.RateBPS != nil {
				rate = strconv.FormatInt(*v.RateBPS, 10)
			}
			agencies = append(agencies, gin.H{"id": v.ID, "name": v.Name, "enabled": v.Enabled, "logins": v.Logins, "login_state": v.LoginState, "newapi_account": v.Account, "method": v.Method, "rate_bps": rate, "revision": strconv.FormatInt(v.Revision, 10), "agency_revision": strconv.FormatInt(v.AgencyRevision, 10), "earnings": earningsSummary(out.Earnings[v.ID])})
		}
		for _, v := range out.Catalog.Groups {
			groups = append(groups, gin.H{"group_id": strconv.FormatInt(v.GroupID, 10), "directory_epoch": v.DirectoryEpoch, "agency_id": v.AgencyID, "revision": strconv.FormatInt(v.Revision, 10)})
		}
		for _, v := range out.Customers {
			customers = append(customers, gin.H{"group_id": strconv.FormatInt(v.GroupID, 10), "directory_epoch": v.DirectoryEpoch, "agency_id": v.AgencyID, "name": v.Name, "revenue_micro": consumptionMicro(v.RevenueMicro), "cost_micro": consumptionMicro(v.CostMicro), "profit_micro": consumptionMicro(v.ProfitMicro), "counted_elsewhere": v.CountedElsewhere})
		}
		c.JSON(200, gin.H{"month": month, "currency": "CNY", "agencies": agencies, "groups": groups, "customers": customers, "directory_epoch": out.DirectoryEpoch, "can_manage": out.Catalog.CanManage, "can_grant": out.Catalog.CanGrant,
			"automatic": gin.H{"enabled": out.Status.Enabled, "checked_at": strconv.FormatInt(out.Status.CheckedAt, 10), "problem": out.Status.Problem}})
	})
	m.registerReferralEarnings(g)
	m.registerReferralManagementAccounts(g)
	g.POST("/agencies", func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		v, e := referralObject(c, "id", "name", "newapi_account", "method", "rate_bps", "expected_revision", "login", "expected_login_state", "password")
		if e != nil {
			referralFailure(c, e)
			return
		}
		rate, e := zeroRevision(v["rate_bps"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		revision, e := zeroRevision(v["expected_revision"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.SaveManagementAgency(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), store.ManagementAgencySave{Key: key, AgencyID: v["id"], Name: v["name"], Account: v["newapi_account"], Method: v["method"], RateBPS: rate, ExpectedRevision: revision, Login: v["login"], ExpectedLoginState: v["expected_login_state"]}, v["password"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		setupOutcome(c, out)
	})
	g.POST("/associations", func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		v, e := referralObject(c, "group_id", "agency_id", "expected_revision")
		if e != nil {
			referralFailure(c, e)
			return
		}
		group, e := referralRevision(v["group_id"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		revision, e := zeroRevision(v["expected_revision"])
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, e := a.runtime.SaveManagementAssociation(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), store.ManagementAssociationSave{Key: key, AgencyID: v["agency_id"], GroupID: group, ExpectedRevision: revision})
		if e != nil {
			referralFailure(c, e)
			return
		}
		setupOutcome(c, out)
	})
}

// Finance logins use a password set by the manager; there is no activation code.
func (m *Monitor) registerReferralManagementAccounts(g *gin.RouterGroup) {
	a := m.referralAuth
	post := func(path, revisionField string, fields []string, run func(c *gin.Context, key string, revision int64, v map[string]string) (store.Outcome, error)) {
		g.POST(path, func(c *gin.Context) {
			if !a.adminTransport(c, true) {
				return
			}
			key, e := referralCommandKey(c)
			if e != nil {
				referralFailure(c, e)
				return
			}
			v, e := referralObject(c, append([]string{revisionField}, fields...)...)
			if e != nil {
				referralFailure(c, e)
				return
			}
			revision, e := referralRevision(v[revisionField])
			if e != nil {
				referralFailure(c, e)
				return
			}
			out, e := run(c, key, revision, v)
			if e != nil {
				referralFailure(c, e)
				return
			}
			setupOutcome(c, out)
		})
	}
	flag := func(v string) (bool, error) {
		if v != "true" && v != "false" {
			return false, store.ErrInvalid
		}
		return v == "true", nil
	}
	post("/agencies/:id/enabled", "expected_agency_revision", []string{"enabled"}, func(c *gin.Context, key string, revision int64, v map[string]string) (store.Outcome, error) {
		enabled, e := flag(v["enabled"])
		if e != nil {
			return store.Outcome{}, e
		}
		return a.runtime.SetManagementAgencyEnabled(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), store.ManagementAgencyEnable{Key: key, AgencyID: c.Param("id"), Enabled: enabled, ExpectedAgency: revision})
	})
	post("/agencies/:id/accounts", "expected_agency_revision", []string{"login", "password"}, func(c *gin.Context, key string, revision int64, v map[string]string) (store.Outcome, error) {
		return a.runtime.OpenAccount(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), store.AccountCreate{Key: key, Reason: "开通 Finance 账号", AgencyID: c.Param("id"), Login: v["login"], ExpectedAgencyRevision: revision}, v["password"])
	})
	post("/accounts/:id/password", "expected_credential_revision", []string{"password", "clear_own"}, func(c *gin.Context, key string, revision int64, v map[string]string) (store.Outcome, error) {
		clearOwn, e := flag(v["clear_own"])
		if e != nil {
			return store.Outcome{}, e
		}
		return a.runtime.SetAccountPassword(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF"), store.AccountPassword{Key: key, Reason: "修改 Finance 登录密码", PrincipalID: c.Param("id"), ExpectedCredentialRevision: revision, ClearOwn: clearOwn}, v["password"])
	})
}

func (m *Monitor) registerReferralEarnings(g *gin.RouterGroup) {
	a := m.referralAuth
	g.GET("/months", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		if c.Request.URL.RawQuery != "" || c.Request.URL.ForceQuery {
			referralFailure(c, store.ErrInvalid)
			return
		}
		months, out, e := a.runtime.ManagementMonths(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie))
		if e != nil {
			referralFailure(c, e)
			return
		}
		agencies := gin.H{}
		for id, list := range out {
			rows := []gin.H{}
			for _, v := range list {
				row := earningsSummary(v)
				row["month"] = v.Month
				rows = append(rows, row)
			}
			agencies[id] = rows
		}
		c.JSON(200, gin.H{"currency": "CNY", "months": months, "agencies": agencies})
	})
	g.GET("/agencies/:id/earnings", func(c *gin.Context) {
		if !a.adminTransport(c, false) {
			return
		}
		month, _, e := overviewQuery(c, false)
		if e != nil {
			referralFailure(c, e)
			return
		}
		out, problem, e := a.runtime.EarningsDetail(c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.Param("id"), month)
		if e != nil {
			referralFailure(c, e)
			return
		}
		v := earningsSummary(out)
		items, events := []gin.H{}, []gin.H{}
		for _, item := range out.Items {
			items = append(items, gin.H{"group_id": strconv.FormatInt(item.GroupID, 10), "name": item.Name, "revenue_micro": strconv.FormatInt(item.RevenueMicro, 10), "cost_micro": consumptionMicro(item.CostMicro), "profit_micro": consumptionMicro(item.ProfitMicro), "estimate_fen": consumptionMicro(item.Estimated), "cost_status": item.CostStatus})
		}
		for _, event := range out.Events {
			events = append(events, gin.H{"action": event.Action, "reason": event.Reason, "at": strconv.FormatInt(event.OccurredAt, 10)})
		}
		v["month"], v["items"], v["events"], v["problem"] = out.Month, items, events, problem
		c.JSON(200, v)
	})
	g.POST("/agencies/:id/earnings/:action", func(c *gin.Context) {
		if !a.adminTransport(c, true) {
			return
		}
		key, e := referralCommandKey(c)
		if e != nil {
			referralFailure(c, e)
			return
		}
		ctx, token, session, csrf := c.Request.Context(), strictReferralCookie(c, referralStaffCookie), strictReferralCookie(c, sessionCookie), c.GetHeader("X-Referral-CSRF")
		var out store.Outcome
		switch action := c.Param("action"); action {
		case "recalculate":
			var v map[string]string
			var version int64
			if v, e = referralObject(c, "month", "expected_version"); e == nil {
				if version, e = zeroRevision(v["expected_version"]); e == nil {
					out, e = a.runtime.RecalculateEarnings(ctx, token, session, csrf, key, c.Param("id"), v["month"], version)
				}
			}
		case "pause", "resume":
			var v map[string]string
			if v, e = referralObject(c, "month"); e == nil {
				out, e = a.runtime.PauseEarnings(ctx, token, session, csrf, key, c.Param("id"), v["month"], action == "pause")
			}
		default:
			e = store.ErrNotFound
		}
		if e != nil {
			referralFailure(c, e)
			return
		}
		setupOutcome(c, out)
	})
}
