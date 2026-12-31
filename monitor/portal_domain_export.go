package monitor

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// portalAllDomains marks requests and tickets that cover both domains, so such
// a ticket is refused wherever a single domain is expected.
const portalAllDomains = "all"

type portalLogRecord struct {
	at     int64
	pos    logPageCursor // continue after this record
	quota  int64
	fields []string
	bill   *portalBillLine // only in a bill
}

// portalLogSource pages through the records of one domain, newest first.
type portalLogSource struct {
	domain string
	read   func(ctx context.Context, limit int) (rows []portalLogRecord, more bool, err error)
	close  func()
	buf    []portalLogRecord
	done   bool
}

func (s *portalLogSource) fill(ctx context.Context, limit int) error {
	for len(s.buf) == 0 && !s.done {
		rows, more, err := s.read(ctx, limit)
		if err != nil {
			return err
		}
		s.buf, s.done = rows, !more || len(rows) == 0
	}
	return nil
}

// writePortalDomainCSV merges the sources by time and names each record's
// domain when there are several. It reports whether an error came from writing.
func writePortalDomainCSV(ctx context.Context, dst *portalExportLimitedWriter, sources []*portalLogSource) (storage bool, err error) {
	defer func() {
		for _, s := range sources {
			if s.close != nil {
				s.close()
			}
		}
	}()
	if _, err := dst.Write([]byte("\xEF\xBB\xBF")); err != nil {
		return true, err
	}
	w := csv.NewWriter(dst)
	write := func(fields []string, domain string) error {
		if len(sources) > 1 {
			fields = slices.Insert(slices.Clone(fields), 2, domain)
		}
		return w.Write(fields)
	}
	if err := write(portalCSVHeader(), "域名"); err != nil {
		return true, err
	}
	for left := portalExportCap; left > 0; left-- {
		var next *portalLogSource
		for _, s := range sources {
			if err := s.fill(ctx, min(left, portalExportPageSize)); err != nil {
				return false, err
			}
			if len(s.buf) > 0 && (next == nil || s.buf[0].at > next.buf[0].at) {
				next = s
			}
		}
		if next == nil {
			break
		}
		if err := write(next.buf[0].fields, next.domain); err != nil {
			return true, err
		}
		next.buf = next.buf[1:]
	}
	w.Flush()
	return true, w.Error()
}

type portalDomainExport struct {
	claim     portalExportClaim
	limitKey  int64
	name      string
	sources   func() []*portalLogSource
	unchanged func(context.Context) (bool, error)
}

func (m *Monitor) portalDomainTicket(c *gin.Context, format string) (portalExportClaim, bool) {
	claim, ok := m.verifyPortalExportClaim(strings.TrimSpace(c.Query("ticket")), time.Now().Unix())
	if !ok || claim.GID != c.GetInt64("portalGID") || claim.Format != format {
		c.JSON(http.StatusBadRequest, gin.H{"error": "下载凭证无效或已过期,请重新导出"})
		return claim, false
	}
	return claim, true
}

// portalDeliverDomainExport follows the main site's export: build the whole
// file, check the permissions again, and only then send the first byte.
func (m *Monitor) portalDeliverDomainExport(ctx context.Context, cancel context.CancelFunc, c *gin.Context, deadline time.Time, e portalDomainExport) {
	if e.claim.Total > portalExportCap && c.Query("confirm") != "1" {
		c.JSON(http.StatusOK, gin.H{"need_confirm": true, "cap": portalExportCap})
		return
	}
	now := time.Now().Unix()
	prev, ok := m.exportLim.reserve(e.limitKey, now, int64(portalExportWindow.Seconds()))
	if !ok {
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "导出过于频繁,请 5 分钟后再试"})
		return
	}
	sent := false
	defer func() {
		if !sent {
			m.exportLim.rollback(e.limitKey, prev, now)
		}
	}()
	tmp, lease, err := m.createPortalExportTempFile(portalExportMaxBytes)
	if err != nil {
		portalExportStorageError(c, err)
		return
	}
	defer lease.release()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
	}()
	storage, err := writePortalDomainCSV(ctx, &portalExportLimitedWriter{dst: tmp, max: portalExportMaxBytes}, e.sources())
	if portalExportGenerationStopped(ctx, c) {
		return
	}
	if err != nil {
		if storage {
			portalExportStorageError(c, err)
		} else {
			portalHKFail(c, err)
		}
		return
	}
	same, err := e.unchanged(ctx)
	if err != nil {
		portalHKFail(c, err)
		return
	}
	if !same {
		c.JSON(http.StatusConflict, gin.H{"error": "成员范围已变化，请重新导出"})
		return
	}
	size, err := portalRewindExportFile(tmp)
	if err != nil {
		portalHKFail(c, err)
		return
	}
	cancel()
	lease.release()
	name := fmt.Sprintf("%s-%s_%s.csv", e.name, time.Unix(e.claim.FromTs, 0).In(usageCST).Format("20060102"),
		time.Unix(e.claim.ToTs-1, 0).In(usageCST).Format("20060102"))
	if err := portalSendExport(c, tmp, size, name, time.Until(deadline)); err != nil {
		slog.Warn("客户端 CSV 发送失败", "gid", e.claim.GID, "err", err)
		return
	}
	sent = true
}

// portalAllExportPrepare counts both domains. A member is given by "member" on
// the main site and "member_hk" on the other; IDs mean different people there,
// so naming one leaves the other domain out.
func (m *Monitor) portalAllExportPrepare(c *gin.Context) {
	if c.Query("format") != "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请选择一个域名后再导出账单"})
		return
	}
	members, hk, ok := m.portalHKLogRequest(c, "member_hk")
	if !ok {
		return
	}
	gid, ids, memberUID, fromTs, toTs, logType, model, group, tokenName, _, requestID, err := m.portalLogParams(c)
	if err != nil {
		portalLogParamsError(c, err)
		return
	}
	now := time.Now().Unix()
	if !m.exportLim.allowPrepare(gid, now, int64(portalExportWindow.Seconds()), int64(portalExportPrepWindow.Seconds())) {
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "导出准备过于频繁,请稍后再试"})
		return
	}
	claim := portalExportClaim{Format: portalAllDomains, GID: gid, MemberFP: portalMemberFingerprintFromIDs(ids), MemberUID: memberUID, FromTs: fromTs, ToTs: toTs,
		LogType: logType, Model: model, Group: group, TokenName: tokenName, RequestID: requestID, ExpiresAt: now + int64(portalExportTicketTTL.Seconds())}
	ctx := c.Request.Context()
	if len(ids) > 0 && (memberUID > 0 || hk.MemberUID == 0) {
		if claim.Total, claim.StartCursor, err = m.countGroupLogsSnapshot(ctx, ids, fromTs, toTs, memberUID, logType, model, group, tokenName, "", requestID); err != nil {
			portalHKFail(c, err)
			return
		}
	}
	if hk.MemberUID > 0 || memberUID == 0 {
		if err := m.countPortalHK(ctx, portalHKIDs(members), &hk); err != nil {
			portalHKFail(c, err)
			return
		}
	}
	claim.MainTotal, claim.HK = claim.Total, &hk
	claim.Total += hk.Total
	ticket, err := m.signPortalExportClaim(claim)
	if err != nil {
		portalHKFail(c, err)
		return
	}
	over := claim.Total > portalExportCap
	c.JSON(http.StatusOK, gin.H{"ok": true, "log_contract": portalLogContractVersion, "ticket": ticket, "format": "",
		"total": claim.Total, "total_exact": !over, "need_confirm": over, "cap": portalExportCap})
}

func (m *Monitor) portalAllExport(c *gin.Context) {
	deadline := time.Now().Add(portalExportTotalTTL)
	ctx, cancel := context.WithTimeout(c.Request.Context(), portalExportGenerateTTL)
	defer cancel()
	claim, ok := m.portalDomainTicket(c, portalAllDomains)
	if !ok {
		return
	}
	if claim.HK == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "下载凭证无效或已过期,请重新导出"})
		return
	}
	members, hkBefore, ok := m.portalHKClaimMembers(ctx, c, *claim.HK)
	if !ok {
		return
	}
	tracked, err := m.portalTrackedMembersForUsageRead(ctx, claim.GID)
	if err != nil {
		portalLogParamsError(c, err)
		return
	}
	ids := idsOf(tracked)
	before, err := m.loadPortalUsageAuthorizationSnapshot(ctx, claim.GID)
	if err != nil {
		portalHKFail(c, err)
		return
	}
	if fp := portalMemberFingerprintFromIDs(ids); fp != claim.MemberFP || fp != before.ServingFingerprint || before.AuthVersion != c.GetInt64("portalAuthVer") {
		c.JSON(http.StatusConflict, gin.H{"error": "成员范围已变化,请重新导出"})
		return
	}
	m.portalDeliverDomainExport(ctx, cancel, c, deadline, portalDomainExport{
		claim: claim, limitKey: claim.GID, name: "usage-logs",
		sources: func() []*portalLogSource {
			return []*portalLogSource{m.portalMainSource(claim, ids), m.portalHKSource(*claim.HK, members, logPageCursor{})}
		},
		unchanged: func(ctx context.Context) (bool, error) {
			after, err := m.loadPortalUsageAuthorizationSnapshot(ctx, claim.GID)
			hkAfter, hkErr := m.loadPortalHKAuthorization(ctx, claim.GID)
			return before.equal(after) && hkBefore.equal(hkAfter), errors.Join(err, hkErr)
		},
	})
}

func (m *Monitor) portalMainSource(claim portalExportClaim, ids []int64) *portalLogSource {
	cursor := logPageCursor{HasUpper: true, UpperID: claim.StartCursor - 1}
	return &portalLogSource{domain: portalMainDomain, done: len(ids) == 0 || claim.MainTotal == 0,
		read: func(ctx context.Context, limit int) ([]portalLogRecord, bool, error) {
			rows, err := m.queryGroupLogsForExportCursor(ctx, ids, claim.FromTs, claim.ToTs, claim.MemberUID, claim.LogType, claim.Model, claim.Group,
				claim.TokenName, "", claim.RequestID, cursor, limit)
			out := make([]portalLogRecord, len(rows))
			for i, r := range rows {
				cursor = logCursorAfterRow(r, cursor)
				out[i] = portalLogRecord{at: r.CreatedAt, pos: cursor, quota: r.billingQuota, fields: portalCSVRecord(r)}
			}
			return out, len(rows) == limit, err
		}}
}
