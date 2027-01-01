package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"github.com/yl0711-coder/newapi-monitor/internal/exportcenter"
)

// The Excel files of the bill page. A bill is issued before it is exported;
// the export only writes the issued version to a file.

const portalStatementChanged = "账单已更新，请重新导出"

var errPortalStatementMissing = errors.New("bill is not issued")

type portalStatementFile struct {
	title, content, period, account, publication string
	workbook                                     func() ([]byte, error)
}

func (m *Monitor) useExportStatements(g *SimpleMonthlyGeneration) {
	m.exports.mu.Lock()
	defer m.exports.mu.Unlock()
	m.exports.statements = g
}

// portalStatement reads the issued bill of one customer as it is now.
func (m *Monitor) portalStatement(ctx context.Context, gid int64, key string) (portalStatementFile, error) {
	var f portalStatementFile
	m.exports.mu.RLock()
	g := m.exports.statements
	m.exports.mu.RUnlock()
	now := time.Now
	if g != nil {
		now = g.now
	}
	p, err := parseBillPeriod(key, now())
	if err != nil || !m.cfg.PortalMonthlyStatementEnabled {
		return f, errPortalStatementMissing
	}
	auth, err := loadMonthlyBillAuthorization(ctx, m.storeDB, gid)
	if errors.Is(err, errPortalAuthorizationInvalid) || err == nil && strings.TrimSpace(auth.Group.PortalEmail) == "" {
		return f, exportcenter.ErrRevoked
	}
	if err != nil {
		return f, err
	}
	f.title, f.content, f.period = p.kind.name+" "+p.label(), p.kind.name, portalExportPeriod(p)
	if p.month() {
		bill, err := m.issuedMonthlyBill(ctx, gid, p.value)
		if err != nil {
			return f, err
		}
		f.account, f.publication, f.workbook = bill.statement.Account, bill.statement.Publication, bill.workbook
		return f, nil
	}
	if g == nil {
		return f, errors.New("bill service is not ready")
	}
	scope, err := LoadMonthlyGenerationScope(ctx, m.storeDB, gid, auth.Group.PortalAuthVer)
	if err != nil {
		return f, err
	}
	bill, _, err := g.readPeriod(ctx, scope, p)
	if err != nil {
		return f, err
	}
	if bill == nil {
		return f, errPortalStatementMissing
	}
	f.account, f.publication = bill.statement.Account, bill.statement.Publication
	f.workbook = func() ([]byte, error) { return simpleStatementXLSX(bill.statement, bill.sub) }
	return f, nil
}

func (m *Monitor) issuedMonthlyBill(ctx context.Context, gid int64, month string) (monthlyCustomerBill, error) {
	var record PortalMonthlyBill
	err := m.storeDB.WithContext(ctx).Select("group_id, month, payload, payload_hash, member_fingerprint, member_manifest, published_at, publication_id").
		Where("group_id = ? AND month = ? AND member_fingerprint <> '' AND member_manifest <> ''", gid, month).First(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return monthlyCustomerBill{}, errPortalStatementMissing
	}
	if err != nil {
		return monthlyCustomerBill{}, err
	}
	bill, err := monthlyReadCustomerBill(record)
	if err == nil {
		err = m.loadSimpleBillExtras(ctx, record, &bill)
	}
	return bill, err
}

// portalStatementOf returns the bill an export was made for, and refuses once
// it was withdrawn or issued again.
func (m *Monitor) portalStatementOf(ctx context.Context, gid int64, spec portalExportSpec) (portalStatementFile, error) {
	f, err := m.portalStatement(ctx, gid, spec.Period)
	if errors.Is(err, errPortalStatementMissing) || err == nil && f.publication != spec.Publication {
		return f, exportcenter.Refuse(portalStatementChanged)
	}
	return f, err
}

func (s portalExportSource) File(ctx context.Context, t exportcenter.Task) ([]byte, error) {
	var spec portalExportSpec
	if err := json.Unmarshal(t.Spec, &spec); err != nil {
		return nil, err
	}
	f, err := s.m.portalStatementOf(ctx, t.GroupID, spec)
	if err != nil {
		return nil, err
	}
	return f.workbook()
}

func (m *Monitor) exportStatementRequest(c *gin.Context) (exportcenter.Request, bool) {
	gid, period := c.GetInt64("portalGID"), c.Query("period")
	f, err := m.portalStatement(c.Request.Context(), gid, period)
	if errors.Is(err, errPortalStatementMissing) {
		c.JSON(http.StatusNotFound, gin.H{"error": "该账单尚未生成，请先到“账单”页生成"})
		return exportcenter.Request{}, false
	}
	// The page names the version it shows.
	if shown := c.Query("publication"); err == nil && shown != "" && shown != f.publication {
		c.JSON(http.StatusConflict, gin.H{"error": "账单已更新，请刷新页面后重新导出"})
		return exportcenter.Request{}, false
	}
	var spec []byte
	if err == nil {
		spec, err = json.Marshal(portalExportSpec{Period: period, Publication: f.publication})
	}
	if err != nil {
		exportFail(c, err)
		return exportcenter.Request{}, false
	}
	domain := m.portalExportDomain(c.Request.Context(), gid, portalMainDomain) // the only one billed here
	return exportcenter.Request{GroupID: gid, Kind: portalExportStatements, Folder: portalExportFolder[portalExportStatements], Key: portalExportKey(spec), Title: f.title, Detail: portalExportDetail(domain, ""), Name: portalExportFilename(f.account, f.content, f.period, domain, false, ".xlsx"),
		Query: url.Values{"period": {period}}.Encode(), Spec: spec, Keep: portalExportKeep[portalExportStatements]}, true
}
