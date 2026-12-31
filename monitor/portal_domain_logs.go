package monitor

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// portalHKLogRow replaces what is not recorded with null, so the page does not
// show a duration of zero seconds or "not streamed".
type portalHKLogRow struct {
	LogRow
	UseTime  *int64 `json:"use_time"`
	IsStream *bool  `json:"is_stream"`
}

// portalHKClaim reads and checks the filters of a log view or export.
func portalHKClaim(c *gin.Context, memberKey string, ids []int64, from, to int64) (portalExportClaim, error) {
	q := func(name string) string { return strings.TrimSpace(c.Query(name)) }
	claim := portalExportClaim{GID: c.GetInt64("portalGID"), MemberFP: portalHKFingerprint(ids), FromTs: from, ToTs: to,
		Model: q("model"), Group: q("group"), TokenName: q("token"), RequestID: q("request_id")}
	if len(claim.TokenName) > 64 || len(claim.RequestID) > 64 {
		return claim, errors.New("令牌名和 Request ID 最长 64 字符")
	}
	if q("detail_kw") != "" {
		return claim, errors.New("该域名暂不支持按详情关键字搜索")
	}
	if t, err := strconv.Atoi(q("type")); err == nil && t >= 1 && t <= 7 {
		claim.LogType = t
	}
	if uid, _ := strconv.ParseInt(q(memberKey), 10, 64); uid > 0 {
		claim.MemberUID = uid
	}
	return claim, nil
}

// portalHKFilter reports false when nothing can match.
func portalHKFilter(claim portalExportClaim, ids []int64) (siteusage.LogFilter, bool) {
	f := siteusage.LogFilter{Start: claim.FromTs, End: claim.ToTs - 1, UserIDs: ids, Model: claim.Model, Group: claim.Group,
		RequestID: claim.RequestID, TokenName: claim.TokenName}
	if claim.MemberUID > 0 {
		f.UserIDs = []int64{claim.MemberUID}
	}
	if m := hkLogID.FindStringSubmatch(claim.TokenName); m != nil && strings.HasPrefix(claim.TokenName, "令牌 #") {
		id, _ := strconv.ParseInt(m[1], 10, 64)
		f.TokenName, f.TokenIDs = "", []int64{id}
	}
	return f, len(f.UserIDs) > 0
}

func portalHKCache(v sql.NullInt64) portalCacheDisplay {
	if !v.Valid {
		return portalCacheDisplay{State: portalEvidenceMissing}
	}
	return portalCacheDisplay{State: portalEvidenceValid, Value: strconv.FormatInt(v.Int64, 10), Source: "recorded"}
}

func portalHKLog(r siteusage.MemberLog, users, tokens map[int64]string) portalHKLogRow {
	out := portalHKLogRow{LogRow: LogRow{ID: r.ID, CreatedAt: r.CreatedAt, Member: users[r.UserID], Type: r.Type, TokenName: portalHKTokenName(tokens, r.TokenID),
		ModelName: r.Model, Group: r.Group, PromptTokens: r.PromptTokens, CompletionTokens: r.CompletionTokens, RequestID: r.RequestID,
		streamFlagUnknown: !r.IsStream.Valid}}
	if r.UseTime.Valid {
		out.UseTime, out.LogRow.UseTime = &r.UseTime.Int64, r.UseTime.Int64
	}
	if r.IsStream.Valid {
		out.IsStream, out.LogRow.IsStream = &r.IsStream.Bool, r.IsStream.Bool
	}
	if r.Known && (r.Type != 2 || r.Other != "") {
		out.billingQuota, out.billingFactsValid = r.Quota, true
		fillLogRow(&out.LogRow, r.Quota, portalHKText(r), r.Other)
		// Explain a charge only with a formula that adds up. Notes on why there
		// is none would make customers doubt a correct charge.
		if d := out.UsageDetails; d != nil {
			d.Notice = ""
			if d.Billing != nil && d.Billing.State != "matched" {
				d.Billing = nil
			}
		}
		return out
	}
	out.CostUSD = float64(r.Quota) / quotaPerUSD
	if r.Type != 2 {
		return out
	}
	out.CacheReadTokens, out.CacheWriteTokens = r.CacheReadTokens.Int64, r.CacheWriteTokens.Int64
	d := &portalLogDetails{CacheRead: portalHKCache(r.CacheReadTokens), CacheWrite: portalHKCache(r.CacheWriteTokens), Items: []portalLogDetailItem{}}
	for _, x := range []struct {
		label string
		v     portalCacheDisplay
	}{{"缓存读取 Tokens", d.CacheRead}, {"缓存创建 Tokens", d.CacheWrite}} {
		if x.v.State == portalEvidenceValid && x.v.Value != "0" {
			d.Items = append(d.Items, portalLogDetailItem{Label: x.label, Value: x.v.Value, State: portalEvidenceValid})
		}
	}
	out.UsageDetails = d
	return out
}

// portalHKLogNames keeps to this customer's members, preferring current names.
func portalHKLogNames(ctx context.Context, s *siteusage.SQLiteStore, members []HKTrackedUser) (users, tokens map[int64]string, err error) {
	names, err := s.ReadNames(ctx, siteusage.HongKongSite, siteusage.NameUser)
	if err != nil {
		return nil, nil, err
	}
	users = make(map[int64]string, len(members))
	for _, u := range members {
		users[u.UserID] = portalHKUserName(names, u)
	}
	tokens, err = s.ReadNames(ctx, siteusage.HongKongSite, siteusage.NameToken)
	return users, tokens, err
}

// portalHKLogRequest answers the request itself when it returns false.
func (m *Monitor) portalHKLogRequest(c *gin.Context, memberKey string) ([]HKTrackedUser, portalExportClaim, bool) {
	members, from, to, ok := m.portalHKRequest(c)
	if !ok {
		return nil, portalExportClaim{}, false
	}
	claim, err := portalHKClaim(c, memberKey, portalHKIDs(members), from, to)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return nil, claim, false
	}
	if _, in := portalHKMember(members, claim.MemberUID); claim.MemberUID > 0 && !in {
		c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
		return nil, claim, false
	}
	return members, claim, true
}

func (m *Monitor) portalHKLogs(c *gin.Context) {
	members, claim, ok := m.portalHKLogRequest(c, "member")
	if !ok {
		return
	}
	cursor, err := parseLogPageCursor(c.Query("cursor"))
	if err != nil || cursor.legacyID > 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "日志游标无效"})
		return
	}
	var after *siteusage.LogCursor
	if cursor.HasBefore {
		after = &siteusage.LogCursor{CreatedAt: cursor.BeforeCreatedAt, ID: cursor.BeforeID}
	}
	rows, more, next := []portalHKLogRow{}, false, "0"
	var cursors []string
	if f, any := portalHKFilter(claim, portalHKIDs(members)); any {
		if err := m.withPortalHKStore(c.Request.Context(), func(ctx context.Context, s *siteusage.SQLiteStore) error {
			users, tokens, err := portalHKLogNames(ctx, s, members)
			if err != nil {
				return err
			}
			list, hasMore, err := s.ReadMemberLogs(ctx, siteusage.HongKongSite, f, claim.LogType, after, portalLogPageSize)
			for _, r := range list {
				row := portalHKLog(r, users, tokens)
				row.LogRow = portalCustomerLogRow(row.LogRow)
				rows = append(rows, row)
				if c.Query("row_cursors") == "1" {
					cursors = append(cursors, encodeLogPageCursor(logCursorAfterRow(row.LogRow, cursor)))
				}
			}
			more = hasMore
			return err
		}); err != nil {
			portalHKFail(c, err)
			return
		}
	}
	if n := len(rows); n > 0 {
		next = encodeLogPageCursor(logCursorAfterRow(rows[n-1].LogRow, cursor))
	}
	out := gin.H{"ok": true, "log_contract": portalLogContractVersion, "rows": rows, "has_more": more, "next_cursor": next}
	if cursors != nil {
		out["row_cursors"] = cursors
	}
	c.JSON(http.StatusOK, out)
}

// countPortalHK fixes the records an export will cover.
func (m *Monitor) countPortalHK(ctx context.Context, ids []int64, claim *portalExportClaim) error {
	return m.countPortalHKUpTo(ctx, ids, claim, 0)
}

// countPortalHKUpTo leaves out records newer than maxID, unless it is zero.
func (m *Monitor) countPortalHKUpTo(ctx context.Context, ids []int64, claim *portalExportClaim, maxID int64) error {
	f, any := portalHKFilter(*claim, ids)
	if !any {
		return nil
	}
	f.MaxID = maxID
	return m.withPortalHKStore(ctx, func(ctx context.Context, s *siteusage.SQLiteStore) (err error) {
		claim.Total, claim.StartCursor, err = s.CountMemberLogs(ctx, siteusage.HongKongSite, f, claim.LogType)
		return err
	})
}

func (m *Monitor) portalHKExportPrepare(c *gin.Context) {
	if c.Query("format") != "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "该域名暂不支持导出账单"})
		return
	}
	members, claim, ok := m.portalHKLogRequest(c, "member")
	if !ok {
		return
	}
	now := time.Now().Unix()
	// Each domain has its own export allowance; group IDs are positive.
	if !m.exportLim.allowPrepare(-claim.GID, now, int64(portalExportWindow.Seconds()), int64(portalExportPrepWindow.Seconds())) {
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "导出准备过于频繁,请稍后再试"})
		return
	}
	if err := m.countPortalHK(c.Request.Context(), portalHKIDs(members), &claim); err != nil {
		portalHKFail(c, err)
		return
	}
	claim.ExpiresAt = now + int64(portalExportTicketTTL.Seconds())
	ticket, err := m.signPortalExportClaim(claim)
	if err != nil {
		portalHKFail(c, err)
		return
	}
	over := claim.Total > portalExportCap
	c.JSON(http.StatusOK, gin.H{"ok": true, "log_contract": portalLogContractVersion, "ticket": ticket, "format": "",
		"total": claim.Total, "total_exact": !over, "need_confirm": over, "cap": portalExportCap})
}

// portalHKClaimMembers checks a claim against the members the customer has now.
func (m *Monitor) portalHKClaimMembers(ctx context.Context, c *gin.Context, claim portalExportClaim) ([]HKTrackedUser, portalUsageAuthorizationSnapshot, bool) {
	before, err := m.loadPortalHKAuthorization(ctx, claim.GID)
	if err != nil {
		portalHKFail(c, err)
		return nil, before, false
	}
	members, err := m.portalHKMembers(ctx, claim.GID)
	if err != nil {
		portalHKFail(c, err)
		return nil, before, false
	}
	if fp := portalHKFingerprint(portalHKIDs(members)); fp != claim.MemberFP || fp != before.ServingFingerprint || before.AuthVersion != c.GetInt64("portalAuthVer") {
		c.JSON(http.StatusConflict, gin.H{"error": "成员范围已变化,请重新导出"})
		return nil, before, false
	}
	return members, before, true
}

func (m *Monitor) portalHKExport(c *gin.Context) {
	deadline := time.Now().Add(portalExportTotalTTL)
	ctx, cancel := context.WithTimeout(c.Request.Context(), portalExportGenerateTTL)
	defer cancel()
	claim, ok := m.portalDomainTicket(c, "")
	if !ok {
		return
	}
	members, before, ok := m.portalHKClaimMembers(ctx, c, claim)
	if !ok {
		return
	}
	m.portalDeliverDomainExport(ctx, cancel, c, deadline, portalDomainExport{
		claim: claim, limitKey: -claim.GID, name: "usage-logs-" + portalHKDomain,
		sources: func() []*portalLogSource {
			return []*portalLogSource{m.portalHKSource(claim, members, logPageCursor{})}
		},
		unchanged: func(ctx context.Context) (bool, error) {
			after, err := m.loadPortalHKAuthorization(ctx, claim.GID)
			return before.equal(after), err
		},
	})
}

// portalHKSource reads a claim's records, newest first, after the given one.
func (m *Monitor) portalHKSource(claim portalExportClaim, members []HKTrackedUser, pos logPageCursor) *portalLogSource {
	f, any := portalHKFilter(claim, portalHKIDs(members))
	f.MaxID = claim.StartCursor
	src := &portalLogSource{domain: portalHKDomain, done: !any || claim.Total == 0}
	var (
		db            *sql.DB
		s             *siteusage.SQLiteStore
		users, tokens map[int64]string
		after         *siteusage.LogCursor
	)
	if pos.HasBefore {
		after = &siteusage.LogCursor{CreatedAt: pos.BeforeCreatedAt, ID: pos.BeforeID}
	}
	src.close = func() {
		if db != nil {
			_ = db.Close()
		}
	}
	src.read = func(ctx context.Context, limit int) (out []portalLogRecord, more bool, err error) {
		if db == nil {
			if db, s, err = openHKUsageReader(ctx, m.hkUsageDB); err != nil {
				return nil, false, err
			}
			if users, tokens, err = portalHKLogNames(ctx, s, members); err != nil {
				return nil, false, err
			}
		}
		rows, more, err := s.ReadMemberLogs(ctx, siteusage.HongKongSite, f, claim.LogType, after, min(limit, siteusage.MaxLogPage))
		if err != nil {
			return nil, false, err
		}
		for _, r := range rows {
			row := portalHKLog(r, users, tokens)
			record := portalCSVRecord(row.LogRow)
			if row.UseTime == nil {
				record[6] = ""
			}
			out = append(out, portalLogRecord{at: r.CreatedAt, pos: logCursorAfterRow(row.LogRow, pos), fields: record})
			after = &siteusage.LogCursor{CreatedAt: r.CreatedAt, ID: r.ID}
		}
		return out, more, nil
	}
	return src
}
