package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// Customers know the two sites only by their domains. Nothing sent to the
// portal may call one of them the main or the Hong Kong site.
const (
	portalMainDomain = "nexusapi.link"
	portalHKDomain   = "apibridge.link"
)

var (
	errPortalHKBusy = errors.New("too many portal reads")
	portalHKSlots   = make(chan struct{}, 4)
)

// portalDomain describes one domain to the page. Types lists the log types
// available there; empty means all.
type portalDomain struct {
	Name  string `json:"name"`
	Types []int  `json:"types,omitempty"`
}

// portalByDomain keeps every request without a domain on the main site.
func (m *Monitor) portalByDomain(main, hk gin.HandlerFunc, all ...gin.HandlerFunc) gin.HandlerFunc {
	return func(c *gin.Context) {
		switch domain := c.Query("domain"); {
		case domain == "" || domain == portalMainDomain:
			main(c)
		case domain == portalHKDomain && m.hkUsageDB != "":
			hk(c)
		case domain == portalAllDomains && m.hkUsageDB != "" && len(all) > 0:
			all[0](c)
		default:
			c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
		}
	}
}

// portalHKMembers is the only source of the user IDs a customer may read:
// IDs repeat across sites and belong to different people.
func (m *Monitor) portalHKMembers(ctx context.Context, gid int64) ([]HKTrackedUser, error) {
	if gid <= 0 {
		return nil, errPortalAuthorizationInvalid
	}
	var out []HKTrackedUser
	err := m.storeDB.WithContext(ctx).Where("group_id = ? AND active = ?", gid, true).Order("user_id").Find(&out).Error
	return out, err
}

func portalHKIDs(members []HKTrackedUser) []int64 {
	ids := make([]int64, len(members))
	for i, u := range members {
		ids[i] = u.UserID
	}
	return ids
}

// portalHKFingerprint never equals a main-site one, so a download ticket is
// only good for the domain it was issued for.
func portalHKFingerprint(ids []int64) string { return "hk:" + portalMemberFingerprintFromIDs(ids) }

func (m *Monitor) loadPortalHKAuthorization(ctx context.Context, gid int64) (portalUsageAuthorizationSnapshot, error) {
	var out portalUsageAuthorizationSnapshot
	var g CustomerGroup
	if err := m.storeDB.WithContext(ctx).First(&g, gid).Error; err != nil {
		return out, fmt.Errorf("%w: %w", errPortalAuthorizationInvalid, err)
	}
	if strings.TrimSpace(g.PortalEmail) == "" {
		return out, errPortalAuthorizationInvalid
	}
	members, err := m.portalHKMembers(ctx, gid)
	if err != nil {
		return out, err
	}
	fp := portalHKFingerprint(portalHKIDs(members))
	return portalUsageAuthorizationSnapshot{GroupID: gid, AuthVersion: g.PortalAuthVer, MemberManifest: fp, ServingFingerprint: fp}, nil
}

func (m *Monitor) portalHKGuard(next gin.HandlerFunc) gin.HandlerFunc {
	return portalAuthorizationGuard(m.loadPortalHKAuthorization, next)
}

func (m *Monitor) withPortalHKStore(ctx context.Context, read func(context.Context, *siteusage.SQLiteStore) error) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	select {
	case portalHKSlots <- struct{}{}:
		defer func() { <-portalHKSlots }()
	case <-ctx.Done():
		return errPortalHKBusy
	}
	db, store, err := openHKUsageReader(ctx, m.hkUsageDB)
	if err != nil {
		return err
	}
	defer db.Close()
	return read(ctx, store)
}

// portalDomainsOf returns the domains this company has used. When it cannot
// tell, it keeps the domain: usage must not vanish from the page over a fault.
func (m *Monitor) portalDomainsOf(ctx context.Context, gid int64) []portalDomain {
	main := []portalDomain{{Name: portalMainDomain}}
	if m.hkUsageDB == "" {
		return main
	}
	members, err := m.portalHKMembers(ctx, gid)
	if err != nil {
		slog.Warn("客户域名名单读取失败", "gid", gid, "err", err)
		return main
	}
	if len(members) == 0 {
		return main
	}
	used := true
	if err := m.withPortalHKStore(ctx, func(ctx context.Context, s *siteusage.SQLiteStore) (err error) {
		used, err = s.HasUsage(ctx, siteusage.HongKongSite, portalHKIDs(members))
		return err
	}); err != nil {
		slog.Warn("客户香港站用量读取失败", "gid", gid, "err", err)
		used = true
	}
	if !used {
		return main
	}
	hk := portalDomain{Name: portalHKDomain, Types: []int{1, 2, 4, 5, 6}}
	if !m.portalUsedMainSite(ctx, gid) {
		return []portalDomain{hk}
	}
	return append(main, hk)
}

func (m *Monitor) portalUsedMainSite(ctx context.Context, gid int64) bool {
	tracked, err := m.portalTrackedMembersForUsageRead(ctx, gid)
	if err != nil {
		return true
	}
	if len(tracked) == 0 {
		return false
	}
	tracked, balances, used := m.refreshTrackedLabelsForRead(ctx, tracked)
	for _, u := range tracked {
		total, known := used[u.UserID]
		if !known || total != 0 || balances[u.UserID] != 0 {
			return true
		}
	}
	return false
}

// portalDomainPage leaves the page of a customer without Hong Kong usage
// exactly as it was. Bills cover the main site only.
func (m *Monitor) portalDomainPage(c *gin.Context, render func(bills bool) string) string {
	domains := m.portalDomainsOf(c.Request.Context(), c.GetInt64("portalGID"))
	page := render(domains[0].Name == portalMainDomain)
	if len(domains) == 1 && domains[0].Name == portalMainDomain {
		return page
	}
	list, _ := json.Marshal(domains)
	return strings.Replace(page, "/*PORTAL_DOMAINS*/[]", string(list), 1)
}

func portalHKFail(c *gin.Context, err error) {
	if abortCanceledUsageRequest(c, err) {
		return
	}
	slog.Warn("客户香港站用量读取失败", "gid", c.GetInt64("portalGID"), "err", err)
	c.JSON(http.StatusInternalServerError, gin.H{"error": "查询失败,请稍后重试"})
}

func portalHKBilling(t siteusage.Totals) UsageBilling {
	b := UsageBilling{Requests: t.Requests, RefundRecords: t.Refunds, ConsumeQuota: t.Quota, RefundQuota: t.RefundQuota}
	b.finalize()
	return b
}

func portalHKDims(in []siteusage.Dimension) ([]UsageDim, bool) {
	out := make([]UsageDim, 0, len(in))
	for _, d := range in {
		out = append(out, UsageDim{Key: strings.TrimSpace(d.Key), UsageBilling: portalHKBilling(d.Totals), Tokens: d.PromptTokens + d.CompletionTokens})
	}
	if len(out) > maxUsageDimRows {
		return out[:maxUsageDimRows], true
	}
	return out, false
}

// portalHKStats has the shape of the main site's statistics. The daily trend
// names that many models and puts the rest together.
func portalHKStats(r siteusage.MemberReport, from, to int64, named int) *UsageStats {
	st := newUsageStatsRange(from, to)
	st.Summary = UsageDim{UsageBilling: portalHKBilling(r.Summary), Tokens: r.Summary.PromptTokens + r.Summary.CompletionTokens}
	st.ByGroup, st.ByGroupTruncated = portalHKDims(r.Groups)
	st.ByModel, st.ByModelTruncated = portalHKDims(r.Models)
	for _, d := range r.Days {
		if n := len(st.Daily); n == 0 || st.Daily[n-1].Date != hkDay(d.Day) {
			st.Daily = append(st.Daily, UsageDaily{Date: hkDay(d.Day)})
		}
		x := &st.Daily[len(st.Daily)-1]
		x.add(portalHKBilling(d.Totals))
		x.PromptTokens += d.PromptTokens
		x.CompletionTokens += d.CompletionTokens
		x.Tokens += d.PromptTokens + d.CompletionTokens
	}
	top := map[string]bool{}
	for _, d := range r.Models[:min(named, len(r.Models))] {
		top[d.Key] = true
	}
	at := map[string]int{}
	for _, d := range r.DayModels {
		row := UsageDailyModel{Date: hkDay(d.Day), Model: strings.TrimSpace(d.Model)}
		if !top[d.Model] {
			row.Model, row.Other = "其他", true
		}
		key := fmt.Sprintf("%s|%t|%s", row.Date, row.Other, row.Model)
		i, ok := at[key]
		if !ok {
			i = len(st.DailyByModel)
			at[key], st.DailyByModel = i, append(st.DailyByModel, row)
		}
		st.DailyByModel[i].add(portalHKBilling(d.Totals))
		st.DailyByModel[i].Tokens += d.PromptTokens + d.CompletionTokens
	}
	return st
}

// portalHKNamedModels: the page needs every model to add two domains exactly.
func portalHKNamedModels(c *gin.Context) int {
	if c.Query("all_models") == "1" {
		return maxUsageDimRows
	}
	return 6
}

type portalHKData struct {
	report        siteusage.MemberReport
	users, tokens map[int64]string
	stale         string // when data stopped arriving; empty while it is current
	accountsAt    int64  // zero until balances were first received
	accounts      map[int64]siteusage.SiteAccount
	tokenAccounts map[int64]siteusage.SiteToken
}

func (m *Monitor) readPortalHK(ctx context.Context, q siteusage.MemberQuery) (portalHKData, error) {
	var d portalHKData
	err := m.withPortalHKStore(ctx, func(ctx context.Context, s *siteusage.SQLiteStore) (err error) {
		if d.report, err = s.ReadMembers(ctx, siteusage.HongKongSite, q, usageTZOffsetSec); err != nil {
			return err
		}
		if d.users, err = s.ReadNames(ctx, siteusage.HongKongSite, siteusage.NameUser); err != nil {
			return err
		}
		if d.tokens, err = s.ReadNames(ctx, siteusage.HongKongSite, siteusage.NameToken); err != nil {
			return err
		}
		if d.accountsAt, err = s.AccountsAt(ctx, siteusage.HongKongSite); err != nil {
			return err
		}
		if d.accounts, d.tokenAccounts, err = s.ReadAccounts(ctx, siteusage.HongKongSite, q.UserIDs); err != nil {
			return err
		}
		now, late := time.Now(), int64(0)
		sync, err := readHKSync(ctx, s, now)
		if err == nil && sync.Level == "bad" {
			late = sync.LastSuccessAt
			if sync.ChannelsAt > 0 {
				late = min(late, sync.ChannelsAt)
			}
		}
		if d.accountsAt > 0 && now.Sub(time.Unix(d.accountsAt, 0)) > hkSourceLate && (late == 0 || d.accountsAt < late) {
			late = d.accountsAt
		}
		if late > 0 {
			d.stale = "数据更新至 " + time.Unix(late, 0).In(usageCST).Format("01-02 15:04")
		}
		return err
	})
	return d, err
}

// account leaves unknown values nil: they are shown as unknown, never as zero.
func (d portalHKData) account(uid int64) (balance, used *int64) {
	if a, ok := d.accounts[uid]; ok {
		return &a.Quota, &a.UsedQuota
	}
	return nil, nil
}

func portalHKUserName(names map[int64]string, u HKTrackedUser) string {
	if name := names[u.UserID]; name != "" {
		return name
	}
	return u.Username
}

// portalHKRequest answers the request itself when it returns false.
func (m *Monitor) portalHKRequest(c *gin.Context) (members []HKTrackedUser, from, to int64, ok bool) {
	from, to, err := parseUsageRange(c.Query("from"), c.Query("to"), time.Now())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return nil, 0, 0, false
	}
	if members, err = m.portalHKMembers(c.Request.Context(), c.GetInt64("portalGID")); err != nil {
		portalHKFail(c, err)
		return nil, 0, 0, false
	}
	return members, from, to, true
}

func (m *Monitor) portalHKOverview(c *gin.Context) {
	members, from, to, ok := m.portalHKRequest(c)
	if !ok {
		return
	}
	days := newUsageMatrixRange(from, to)
	p := &portalOverviewPayload{GroupName: c.GetString("portalGroupName"), From: days.From, To: days.To, RequestedFrom: days.From,
		RequestedTo: days.To, Days: days.Days, Users: []UsageMatrixUser{}, Cells: []UsageMatrixCell{}, TrendAvailable: true, MatrixAvailable: true}
	if len(members) == 0 {
		c.JSON(http.StatusOK, gin.H{"ok": true, "data": p})
		return
	}
	d, err := m.readPortalHK(c.Request.Context(), siteusage.MemberQuery{Start: from, End: to, UserIDs: portalHKIDs(members)})
	if err != nil {
		portalHKFail(c, err)
		return
	}
	totals := map[int64]UsageBilling{}
	for _, x := range d.report.Days {
		cell := UsageMatrixCell{UserID: x.UserID, Date: hkDay(x.Day), UsageBilling: portalHKBilling(x.Totals)}
		p.Cells = append(p.Cells, cell)
		t := totals[x.UserID]
		t.add(cell.UsageBilling)
		totals[x.UserID] = t
	}
	for _, u := range members {
		t := totals[u.UserID]
		balance, used := d.account(u.UserID)
		p.Users = append(p.Users, UsageMatrixUser{UserID: u.UserID, Username: portalHKUserName(d.users, u), ConsumeQuota: t.ConsumeQuota,
			RefundQuota: t.RefundQuota, NetQuota: t.NetQuota, TotalUSD: t.CostUSD, RefundUSD: t.RefundUSD, NetUSD: t.NetUSD,
			BalanceQuota: balance, BalanceUSD: quotaUSDPtr(balance), TotalUsedQuota: used, TotalUsedUSD: quotaUSDPtr(used)})
	}
	sort.SliceStable(p.Users, func(i, j int) bool { // the main site's order
		a, b := p.Users[i], p.Users[j]
		if x, y := portalHKQuota(a.TotalUsedQuota), portalHKQuota(b.TotalUsedQuota); x != y {
			return x > y
		}
		return a.ConsumeQuota > b.ConsumeQuota
	})
	if usageMatrixExceedsCellBudget(len(members), from, to) {
		p.MatrixAvailable, p.Cells = false, []UsageMatrixCell{}
		p.MatrixMessage = usageMatrixCellBudgetMessage(len(members), from, to)
	} else if d.stale != "" {
		p.MatrixStale, p.MatrixMessage = true, d.stale
	}
	p.TrendStale, p.TrendMessage = d.stale != "", d.stale
	st := portalHKStats(d.report, from, to, portalHKNamedModels(c))
	p.DailyByModel, p.ByModel, p.ByModelTruncated = st.DailyByModel, st.ByModel, st.ByModelTruncated
	c.JSON(http.StatusOK, gin.H{"ok": true, "data": p})
}

func (m *Monitor) portalHKBreakdown(c *gin.Context) {
	members, from, to, ok := m.portalHKRequest(c)
	if !ok {
		return
	}
	out := portalBreakdownPayload{Available: true, ByGroup: []UsageDim{}, ByModel: []UsageDim{}}
	if len(members) > 0 {
		d, err := m.readPortalHK(c.Request.Context(), siteusage.MemberQuery{Start: from, End: to, UserIDs: portalHKIDs(members)})
		if err != nil {
			portalHKFail(c, err)
			return
		}
		out.ByGroup, out.ByGroupTruncated = portalHKDims(d.report.Groups)
		out.ByModel, out.ByModelTruncated = portalHKDims(d.report.Models)
		out.Stale, out.Message = d.stale != "", d.stale
	}
	c.JSON(http.StatusOK, gin.H{"ok": true, "data": out})
}

func portalHKQuota(v *int64) int64 {
	if v == nil {
		return 0
	}
	return *v
}

// portalHKToken has no key: it is not even collected in masked form. Group is
// null while unknown.
type portalHKToken struct {
	UsageBilling
	TokenID        int64    `json:"token_id"`
	Owner          string   `json:"owner"`
	Name           string   `json:"name"`
	Group          *string  `json:"group"`
	Tokens         int64    `json:"tokens"`
	TotalCostQuota *int64   `json:"total_cost_quota"`
	TotalCostUSD   *float64 `json:"total_cost_usd"`
	Deleted        bool     `json:"deleted"`
}

func (d portalHKData) token(id int64) portalHKToken {
	t := portalHKToken{TokenID: id, Name: portalHKTokenName(d.tokens, id)}
	if a, ok := d.tokenAccounts[id]; ok {
		t.Group, t.TotalCostQuota, t.TotalCostUSD, t.Deleted = &a.Group, &a.UsedQuota, quotaUSDPtr(&a.UsedQuota), a.Deleted
	} // The list includes deleted tokens, so one it lacks is newer than the list.
	return t
}

// tokenList follows the main site: every live token even without usage, and
// deleted ones at the end if they were used in the range.
func (d portalHKData) tokenList(owner string) []portalHKToken {
	out := make([]portalHKToken, 0, len(d.report.Tokens))
	listed := map[int64]bool{}
	for _, x := range d.report.Tokens {
		t := d.token(x.TokenID)
		t.UsageBilling, t.Tokens = portalHKBilling(x.Totals), x.PromptTokens+x.CompletionTokens
		out, listed[x.TokenID] = append(out, t), true
	}
	for id, a := range d.tokenAccounts {
		if !listed[id] && !a.Deleted {
			out = append(out, d.token(id))
		}
	}
	for i := range out {
		out[i].Owner = owner
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Deleted != b.Deleted {
			return b.Deleted
		}
		if a.ConsumeQuota != b.ConsumeQuota {
			return a.ConsumeQuota > b.ConsumeQuota
		}
		if x, y := portalHKQuota(a.TotalCostQuota), portalHKQuota(b.TotalCostQuota); x != y {
			return x > y
		}
		return a.TokenID < b.TokenID
	})
	return out
}

func portalHKTokenName(names map[int64]string, id int64) string {
	if name := names[id]; name != "" || id == 0 {
		return name
	}
	return fmt.Sprintf("令牌 #%d", id)
}

func (m *Monitor) portalHKUserDetail(c *gin.Context) {
	members, from, to, ok := m.portalHKRequest(c)
	if !ok {
		return
	}
	uid, _ := strconv.ParseInt(c.Query("uid"), 10, 64)
	member, ok := portalHKMember(members, uid)
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
		return
	}
	q := siteusage.MemberQuery{Start: from, End: to, UserIDs: []int64{uid}}
	if raw := strings.TrimSpace(c.Query("token_id")); raw != "" {
		if q.TokenID, _ = strconv.ParseInt(raw, 10, 64); q.TokenID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "token_id 不合法"})
			return
		}
	}
	d, err := m.readPortalHK(c.Request.Context(), q)
	if err != nil {
		portalHKFail(c, err)
		return
	}
	st := portalHKStats(d.report, from, to, portalHKNamedModels(c))
	data := gin.H{"stats": st, "stats_available": true, "requested_from": st.From, "requested_to": st.To}
	if d.stale != "" {
		data["data_stale"], data["data_message"] = true, d.stale
	}
	if q.TokenID > 0 {
		// Only for this member's own token, so that guessing IDs cannot reveal
		// how another customer named one.
		if _, own := d.tokenAccounts[q.TokenID]; own || len(d.report.Tokens) > 0 {
			data["token"] = d.token(q.TokenID)
		}
	} else {
		balance, used := d.account(uid)
		data["balance_quota"], data["balance_usd"] = balance, quotaUSDPtr(balance)
		data["total_used_quota"], data["total_used_usd"] = used, quotaUSDPtr(used)
		data["by_token"], data["token_data_available"] = d.tokenList(portalHKUserName(d.users, member)), true
	}
	c.JSON(http.StatusOK, gin.H{"ok": true, "data": data})
}

func portalHKMember(members []HKTrackedUser, uid int64) (HKTrackedUser, bool) {
	for _, u := range members {
		if u.UserID == uid {
			return u, true
		}
	}
	return HKTrackedUser{}, false
}
