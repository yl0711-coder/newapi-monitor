package monitor

import (
	"archive/zip"
	"bytes"
	"crypto/rand"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

const tokenMeterExportBytes = 4 << 20

type tokenMeterGrant struct {
	ID                   string  `json:"id"`
	SourceEpoch          string  `json:"source_epoch"`
	ChannelIDs           []int64 `json:"channel_ids"`
	From                 int64   `json:"from"`
	To                   int64   `json:"to"`
	AllowCustomerPricing bool    `json:"allow_customer_pricing"`
}

func (m *Monitor) tokenMeterGrants() []tokenMeterGrant {
	var grants []tokenMeterGrant
	if len(m.cfg.TokenMeterExportScopesJSON) > 64<<10 || json.Unmarshal([]byte(m.cfg.TokenMeterExportScopesJSON), &grants) != nil || len(grants) > 64 {
		return nil
	}
	seen := map[string]bool{}
	var available []tokenMeterGrant
	for _, g := range grants {
		label, ok := cwBusinessLabel(g.ID, 96)
		if !ok || label == "" || label != g.ID || seen[g.ID] || g.SourceEpoch == "" || len(g.SourceEpoch) > 96 || g.From <= 0 || g.To <= g.From || len(g.ChannelIDs) == 0 || len(g.ChannelIDs) > 128 {
			return nil
		}
		seen[g.ID] = true
		for _, ch := range g.ChannelIDs {
			if ch <= 0 {
				return nil
			}
		}
		// Finance channel periods certify the active source's history.
		// The same channel number from a different source is not proof.
		if g.SourceEpoch == m.cfg.UsageFactsHistorySourceEpoch {
			available = append(available, g)
		}
	}
	return available
}
func (g tokenMeterGrant) allows(f TokenMeterFinding) bool {
	if f.Supplier == "" || f.Supplier != g.ID || f.SourceEpoch != g.SourceEpoch || f.OccurredAt < g.From || f.OccurredAt >= g.To {
		return false
	}
	for _, id := range g.ChannelIDs {
		if f.ChannelID == id {
			return true
		}
	}
	return false
}
func (m *Monitor) tokenMeterAccess(c *gin.Context) {
	root := c.GetInt("urole") >= roleRoot
	g := []tokenMeterGrant{}
	proof := ""
	if root {
		g = m.tokenMeterGrants()
		proof = tokenMeterCSRF(m, c)
	}
	c.JSON(200, gin.H{"source_epoch": m.cfg.UsageFactsHistorySourceEpoch, "is_root": root, "csrf_token": proof, "export_enabled": len(g) > 0 && proof != "", "export_configured": len(g) > 0, "export_targets": g, "max_requests": 100, "max_bytes": tokenMeterExportBytes, "ttl_seconds": 3600})
}

type tokenMeterSelection struct {
	LogID        json.Number `json:"log_id"`
	Revision     int64       `json:"revision"`
	DecisionHash string      `json:"decision_hash"`
}
type tokenMeterExportRequest struct {
	SourceEpoch   string                `json:"source_epoch"`
	TargetID      string                `json:"target_id"`
	From          int64                 `json:"from"`
	To            int64                 `json:"to"`
	IncludePrices bool                  `json:"include_customer_pricing"`
	RequestID     string                `json:"request_id"`
	Selection     []tokenMeterSelection `json:"selection"`
}

var tokenMeterOpaque = regexp.MustCompile(`^[a-zA-Z0-9_-]{12,96}$`)

func tokenExportReceipt(e TokenMeterExport, count int) gin.H {
	return gin.H{"id": e.ID, "count": count, "bytes": len(e.Archive), "sha256": e.SHA256, "expires_at": e.ExpiresAt}
}

var errTokenGrant = errors.New("supplier scope denied")
var errTokenSize = errors.New("export exceeds budget")
var errTokenStale = errors.New("selection or authorization changed")
var errTokenExpired = errors.New("export expired")
var errTokenRate = errors.New("export capacity reached")

func tokenMeterExportError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, errTokenGrant):
		c.JSON(403, gin.H{"error": "修订或请求不属于已授权供应商及时间范围"})
	case errors.Is(err, errTokenSize):
		c.JSON(413, gin.H{"error": "冻结证据超过单包容量"})
	case errors.Is(err, errTokenStale):
		c.JSON(409, gin.H{"error": "选择的修订或导出范围已发生变化，请重新选择"})
	case errors.Is(err, errTokenExpired):
		c.JSON(410, gin.H{"error": "导出已到期"})
	case errors.Is(err, errTokenRate):
		c.JSON(429, gin.H{"error": "已达到本地导出预算"})
	case errors.Is(err, gorm.ErrRecordNotFound):
		c.JSON(404, gin.H{"error": "本地冻结证据不存在"})
	default:
		tokenMeterLocalError(c)
	}
}
func (m *Monitor) tokenMeterGrant(id string) (tokenMeterGrant, bool) {
	for _, g := range m.tokenMeterGrants() {
		if g.ID == id {
			return g, true
		}
	}
	return tokenMeterGrant{}, false
}
func (m *Monitor) tokenMeterCreateExport(c *gin.Context) {
	var q tokenMeterExportRequest
	if !tokenMeterWritePermit(m, c) || !tokenMeterDecode(c, &q) {
		return
	}
	g, ok := m.tokenMeterGrant(q.TargetID)
	if !ok || q.SourceEpoch != g.SourceEpoch || q.From < g.From || q.To > g.To || q.IncludePrices && !g.AllowCustomerPricing {
		tokenMeterExportError(c, errTokenGrant)
		return
	}
	if !tokenMeterOpaque.MatchString(q.RequestID) || q.From <= 0 || q.To <= q.From || q.To-q.From > tokenMeterWindow || len(q.Selection) == 0 || len(q.Selection) > 100 {
		c.JSON(400, gin.H{"error": "无效的导出窗口、标识或数量"})
		return
	}
	scope, _ := json.Marshal(g)
	selection, ok := q.packageScope(scope)
	if !ok {
		c.JSON(400, gin.H{"error": "修订选择无效或重复"})
		return
	}
	db, cancel, ok := m.tokenMeterReadDB(c)
	if !ok {
		return
	}
	defer cancel()
	actor := tokenMeterActor(m, c)
	body, _ := json.Marshal(q)
	stamp := tokenMeterHash(body)
	now := time.Now().Unix()
	var receipt gin.H
	err := db.Transaction(func(tx *gorm.DB) error {
		var old TokenMeterExport
		err := tx.Where("actor_digest=? AND request_key=?", actor, q.RequestID).Take(&old).Error
		if err == nil {
			if old.BodyHash != stamp || !tokenMeterStoredExportScopeMatches(old.ScopeJSON, scope) {
				return errTokenStale
			}
			if old.ExpiresAt <= now {
				return errTokenExpired
			}
			if err := selection.authorize(tx, m.tokenMeterMainTx(tx), g); err != nil {
				return err
			}
			receipt = tokenExportReceipt(old, len(q.Selection))
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if err := selection.authorize(tx, m.tokenMeterMainTx(tx), g); err != nil {
			return err
		}
		var count int64
		if err := tx.Model(&TokenMeterExport{}).Where("expires_at>?", now).Count(&count).Error; err != nil {
			return err
		}
		if count >= 64 {
			return errTokenRate
		}
		if err := tx.Model(&TokenMeterAudit{}).Where("action='export_create' AND actor_digest=? AND created_at>=?", actor, now-300).Count(&count).Error; err != nil {
			return err
		}
		if count >= 10 {
			return errTokenRate
		}
		rows := make([]TokenMeterFinding, 0, len(q.Selection))
		var size int64
		for _, s := range q.Selection {
			id, _ := s.LogID.Int64()
			var f TokenMeterFinding
			query := tx.Where("source_epoch=? AND log_id=? AND revision=?", q.SourceEpoch, id, s.Revision)
			var n int64
			if err := query.Session(&gorm.Session{}).Model(&TokenMeterFinding{}).Select("COALESCE(MAX(length(evidence_json)),0)").Scan(&n).Error; err != nil {
				return err
			}
			size += n
			if n > 256<<10 || size > 8<<20 {
				return errTokenSize
			}
			if err := query.Take(&f).Error; err != nil {
				return err
			}
			if !g.allows(f) || f.OccurredAt < q.From || f.OccurredAt >= q.To {
				return errTokenGrant
			}
			if !f.Risk || f.ResultHash != s.DecisionHash {
				return errTokenStale
			}
			rows = append(rows, f)
		}
		id := rand.Text()
		states, err := tokenMeterStates(tx, q.SourceEpoch)
		if err != nil {
			return err
		}
		archive, err := m.tokenMeterArchive(tx, rows, q, g, id, states["ingest"].Through)
		if err != nil {
			return err
		}
		privateScope, _ := json.Marshal(selection)
		e := TokenMeterExport{ID: id, ActorDigest: actor, RequestKey: q.RequestID, BodyHash: stamp, Supplier: g.ID, ScopeJSON: string(privateScope), CreatedAt: now, ExpiresAt: now + 3600, Archive: archive, SHA256: tokenMeterHash(archive)}
		if err := tx.Create(&e).Error; err != nil {
			return err
		}
		if err := tokenMeterAudit(tx, "export_create", actor, g.ID, id, "ok"); err != nil {
			return err
		}
		receipt = tokenExportReceipt(e, len(rows))
		return nil
	})
	if err != nil {
		_ = tokenMeterAudit(db, "export_rejected", actor, g.ID, "", "rejected")
		tokenMeterExportError(c, err)
		return
	}
	c.JSON(200, receipt)
}

func (m *Monitor) tokenMeterDownloadExport(c *gin.Context) {
	var empty struct{}
	if !tokenMeterWritePermit(m, c) || !tokenMeterDecode(c, &empty) {
		return
	}
	id := c.Param("id")
	if !tokenMeterOpaque.MatchString(id) {
		c.Status(404)
		return
	}
	db, cancel, ok := m.tokenMeterReadDB(c)
	if !ok {
		return
	}
	defer cancel()
	actor := tokenMeterActor(m, c)
	var e TokenMeterExport
	err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("id=? AND actor_digest=?", id, actor).Take(&e).Error; err != nil {
			return err
		}
		g, ok := m.tokenMeterGrant(e.Supplier)
		if !ok {
			return errTokenGrant
		}
		scope, _ := json.Marshal(g)
		if e.ExpiresAt <= time.Now().Unix() {
			return errTokenExpired
		}
		if len(e.Archive) > tokenMeterExportBytes || tokenMeterHash(e.Archive) != e.SHA256 {
			return errTokenStale
		}
		if err := m.authorizeTokenMeterDownload(tx, e, g, scope); err != nil {
			return err
		}
		var used int64
		if err := tx.Model(&TokenMeterAudit{}).Where("actor_digest=? AND action='export_download' AND created_at>=?", actor, time.Now().Unix()-60).Count(&used).Error; err != nil {
			return err
		}
		if used >= 20 {
			return errTokenRate
		}
		return tokenMeterAudit(tx, "export_download", actor, e.Supplier, e.ID, "ok")
	})
	if err != nil {
		tokenMeterExportError(c, err)
		return
	}
	c.Header("Content-Disposition", "attachment; filename=token-evidence-"+id+".zip")
	c.Header("X-Content-Type-Options", "nosniff")
	c.Data(http.StatusOK, "application/zip", e.Archive)
}

func csvSafeTokenText(v string) string {
	if v == "" {
		return v
	}
	if strings.ContainsAny(v[:1], "=+@-\t\r\n") {
		return "'" + v
	}
	return v
}
func tokenCsv(records [][]string) ([]byte, error) {
	var b bytes.Buffer
	w := csv.NewWriter(&b)
	w.UseCRLF = true
	// WriteAll flushes and records any failure; w.Error() below reports it.
	_ = w.WriteAll(records)
	return b.Bytes(), w.Error()
}
func tokenNum(v any) string {
	var s string
	switch n := v.(type) {
	case json.Number:
		s = n.String()
	case string:
		s = n
	default:
		return ""
	}
	if len(s) > 80 {
		return ""
	}
	_, ok := new(big.Rat).SetString(s)
	if !ok {
		return ""
	}
	return s
}
func tokenIntString(v *int64) string {
	if v == nil {
		return ""
	}
	return strconv.FormatInt(*v, 10)
}
func tokenExportLabel(value string) string {
	s, ok := cwBusinessLabel(value, 128)
	if !ok {
		return ""
	}
	return s
}
func tokenObj(v any) map[string]any { m, _ := v.(map[string]any); return m }
func tokenMeterNumericSubset(src map[string]any, names ...string) map[string]string {
	v := map[string]string{}
	for _, k := range names {
		if n := tokenNum(src[k]); n != "" {
			v[k] = n
		}
	}
	return v
}

// Each recipient sees only receipt aliases scoped to this package. The
// underlying request identifiers, document hashes and join proofs stay local.
func tokenMeterExportReceiptEvidence(src map[string]any, field string, alias func(string, string) string) gin.H {
	result := gin.H{"state": "missing", "reason": "exact_request_receipt_missing", field: nil}
	state, _ := src["state"].(string)
	switch state {
	case "verified":
		n := tokenNum(src[field])
		if n == "" {
			return result
		}
		if field == "amount" {
			unit, _ := src["unit"].(string)
			if !tokenMeterDebitUnit.MatchString(unit) {
				return result
			}
			result["unit"] = unit
		}
		result[field], result["state"] = n, state
		delete(result, "reason")
	case "conflict":
		result["state"] = state
		result["reason"] = "bound_receipts_disagree"
	case "ambiguous":
		result["state"] = state
		result["reason"] = "request_identity_shared"
	default:
		return result
	}
	var refs []string
	if items, ok := src["references"].([]any); ok {
		for _, raw := range items {
			ref, _ := raw.(string)
			if tokenMeterVendorHash.MatchString(ref) {
				refs = append(refs, "V-"+alias("receipt", ref))
			}
		}
	}
	result["references"] = refs
	return result
}
func (m *Monitor) tokenMeterArchive(tx *gorm.DB, rows []TokenMeterFinding, q tokenMeterExportRequest, g tokenMeterGrant, packID string, through int64) ([]byte, error) {
	requests := [][]string{{"event_ref", "utc", "beijing", "customer_alias", "channel_id", "model", "revision", "evidence_grade", "whole_http_bytes", "total_input", "output", "cache_read", "cache_write", "reference_count", "reference_high", "actual_quota", "direct_difference_quota", "estimated_low_quota", "estimated_high_quota", "subject", "unit", "quota_per_unit", "loss_method", "upstream_wallet", "supplier_debit_unit", "supplier_debit_state", "official_input_tokens", "official_count_state"}}
	evidence := make([]gin.H, 0, len(rows))
	totals := []tokenMeterResultRow{}
	key := m.cfg.SessionSecret
	alias := func(kind, value string) string {
		return tokenMeterDigest(key, "token-package-"+packID+"-"+kind, value)[:20]
	}
	evals := map[[2]string][]tokenMeterEvalEvidence{}
	for _, r := range rows {
		var frozen map[string]any
		if err := tokenMeterUnmarshal(r.EvidenceJSON, &frozen); err != nil {
			return nil, err
		}
		usage, assess, entry := tokenObj(frozen["usage"]), tokenObj(frozen["assessment"]), tokenObj(frozen["entry"])
		ref := tokenObj(assess["reference"])
		user := "unknown"
		if r.UserID > 0 {
			user = "C-" + alias("customer", strconv.FormatInt(r.UserID, 10))
		}
		event := "E-" + alias("event", fmt.Sprint(r.SourceEpoch, ":", r.LogID))
		ut := time.Unix(r.OccurredAt, 0).UTC()
		values := tokenMeterNumericSubset(usage, "fresh", "read", "write", "write_5m", "write_1h", "output", "total")
		comp := tokenMeterNumericSubset(ref, "count", "channels", "providers", "high", "median", "tolerance_bytes", "original_tolerance_bytes")
		samples := tokenMeterExportReferenceSamples(ref, r.SourceEpoch, alias)
		ruleCodes := []gin.H{}
		for _, v := range tokenMeterRuleViews(r.RulesJSON) {
			level, _ := v["evidence_level"].(string)
			reason, _ := v["reason"].(string)
			ruleCodes = append(ruleCodes, gin.H{"name": v["name"], "eligible": v["eligible"], "hit": v["hit"], "level": tokenExportLabel(level), "reason": tokenExportLabel(reason)})
		}
		decl := tokenMeterNumericSubset(entry, "request_length", "content_length", "http_status", "event_ms")
		item := gin.H{"event_ref": event, "rules": ruleCodes, "rule_version": tokenExportLabel(r.RuleVersion), "reference_version": "R-" + alias("reference-version", r.ReferenceVersion), "usage": values, "entry": decl, "reference": comp, "reference_samples": samples, "loss_reason": tokenExportLabel(r.LossReason), "upstream_wallet": nil}
		model, protocol := tokenMeterEvalIdentity(r, frozen)
		caseKey := [2]string{model, protocol}
		if _, loaded := evals[caseKey]; !loaded {
			cases, err := tokenMeterEvalCases(tx, model, protocol, g.ID)
			if err != nil {
				return nil, err
			}
			evals[caseKey] = cases
		}
		item["fixed_evals"] = evals[caseKey]
		vendor := tokenObj(frozen["vendor"])
		debit := tokenMeterExportReceiptEvidence(tokenObj(vendor["supplier_debit"]), "amount", alias)
		count := tokenMeterExportReceiptEvidence(tokenObj(vendor["official_count"]), "input_tokens", alias)
		item["supplier_debit"], item["official_count"] = debit, count
		item["upstream_wallet"] = debit["amount"]
		if original, ok := ref["original_record_version"].(string); ok && original != "" {
			item["original_reference_version"] = "R-" + alias("reference-version", original)
		}
		policy := tokenObj(frozen["rule_config"])
		if thresholds := tokenMeterNumericSubset(policy, "min_input", "input_multiple", "min_historical"); len(thresholds) > 0 {
			item["rule_thresholds"] = thresholds
		}
		item["source_usage_fields"] = tokenMeterExportUsageFields(usage)
		if cache := tokenObj(assess["cache_comparison"]); cache != nil {
			item["cache_comparison"] = tokenMeterExportCacheComparison(cache, r.SourceEpoch, q.IncludePrices, alias)
		}
		for _, k := range []string{"semantic", "layout_version", "protocol"} {
			if v, ok := usage[k].(string); ok {
				item[k] = tokenExportLabel(v)
			}
		}
		actual, diff, low, high, subject, unit, scale := "", "", "", "", "", "", ""
		if q.IncludePrices {
			actual, diff, low, high = tokenIntString(r.ActualQuota), tokenIntString(r.FormulaDelta), tokenIntString(r.EstimateLow), tokenIntString(r.EstimateHigh)
			subject, unit, scale = tokenExportLabel(r.Subject), tokenExportLabel(r.Unit), tokenIntString(r.QuotaPerUnit)
			if err := addTokenMeterExportPricing(item, usage, assess, policy); err != nil {
				return nil, err
			}
		} else {
			item["customer_pricing"] = "withheld_by_scope"
		}
		b := tokenNum(entry["request_length"])
		if b == "" {
			b = tokenNum(entry["request_bytes"])
		}
		method, _ := assess["loss_method"].(string)
		unitText, _ := debit["unit"].(string)
		requests = append(requests, []string{event, ut.Format(time.RFC3339), ut.In(time.FixedZone("CST", 8*3600)).Format(time.RFC3339), user, strconv.FormatInt(r.ChannelID, 10), csvSafeTokenText(tokenExportLabel(r.Model)), strconv.FormatInt(r.Revision, 10), tokenExportLabel(r.EvidenceGrade), b, values["total"], values["output"], values["read"], values["write"], comp["count"], comp["high"], actual, diff, low, high, subject, unit, scale, tokenExportLabel(method), tokenNum(debit["amount"]), unitText, debit["state"].(string), tokenNum(count["input_tokens"]), count["state"].(string)})
		evidence = append(evidence, item)
		totals = append(totals, tokenMeterResultRow{Risk: true, LossMethod: method, ActualQuota: r.ActualQuota, FormulaDelta: r.FormulaDelta, EstimateLow: r.EstimateLow, EstimateHigh: r.EstimateHigh, Subject: r.Subject, Unit: r.Unit, QuotaPerUnit: r.QuotaPerUnit, LossReason: r.LossReason})
	}
	summary := tokenMeterExportSummary(totals, len(rows), q.IncludePrices)
	files := map[string][]byte{"README.txt": []byte("供应商计量核查。逐请求金额按对应历史单位区分，确切差额与统计估计分别列示。整包字节与相关性样本不能证明正文相同。缺少原始上游请求标识或逐请求账单时记录为空。客户侧价格仅在单独授权时披露。\n")}
	var err error
	if files["requests.csv"], err = tokenCsv(requests); err != nil {
		return nil, err
	}
	if files["summary.csv"], err = tokenCsv(summary); err != nil {
		return nil, err
	}
	files["evidence.json"], err = json.Marshal(evidence)
	if err != nil {
		return nil, err
	}
	digests := map[string]string{}
	rawBytes := 0
	for name, b := range files {
		digests[name] = tokenMeterHash(b)
		rawBytes += len(b)
	}
	if rawBytes > tokenMeterExportBytes {
		return nil, errTokenSize
	}
	manifest := gin.H{"version": "token-meter-export-v1", "supplier": g.ID, "from": q.From, "to": q.To, "source_through": through, "unique_requests": len(rows), "customer_pricing_included": q.IncludePrices, "redaction": "package_scoped_aliases; numeric allowlist", "sha256": digests}
	files["manifest.json"], err = json.Marshal(manifest)
	if err != nil {
		return nil, err
	}
	return tokenMeterExportZip(files)
}

// tokenMeterExportZip packs the export files in a fixed order and enforces
// the package size limit.
func tokenMeterExportZip(files map[string][]byte) ([]byte, error) {
	var buf bytes.Buffer
	z := zip.NewWriter(&buf)
	for _, name := range []string{"README.txt", "requests.csv", "summary.csv", "evidence.json", "manifest.json"} {
		w, err := z.Create(name)
		if err != nil {
			return nil, err
		}
		if _, err := w.Write(files[name]); err != nil {
			return nil, err
		}
	}
	if err := z.Close(); err != nil {
		return nil, err
	}
	if buf.Len() > tokenMeterExportBytes {
		return nil, errTokenSize
	}
	return buf.Bytes(), nil
}

// tokenMeterExportSummary groups exported amounts by concrete method. Without
// price scope only counts are listed. The estimate family reports coverage
// only; money is always grouped by the algorithm used for that revision.
func tokenMeterExportSummary(totals []tokenMeterResultRow, rowCount int, includePrices bool) [][]string {
	summary := [][]string{{"selected_unique_requests", "method", "subject", "unit", "quota_per_unit", "calculable", "unavailable", "sum_quota_low", "sum_quota_high"}}
	am, analysis := tokenMeterAmounts(totals)
	amounts := am["amounts"].(gin.H)
	keys := make([]string, 0, len(amounts))
	for k := range amounts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	countText := strconv.Itoa(rowCount)
	exportCounts := map[string]int{}
	for _, k := range keys {
		group := amounts[k].(gin.H)
		method := group["method"].(string)
		count := group["count"].(int)
		exportCounts[method] += count
		if includePrices {
			summary = append(summary, []string{countText, method, fmt.Sprint(group["subject"]), fmt.Sprint(group["unit"]), fmt.Sprint(group["quota_per_unit"]), strconv.Itoa(count), "", fmt.Sprint(group["quota"]), fmt.Sprint(group["quota_high"])})
		}
	}
	if !includePrices {
		for _, method := range []string{tokenActual, tokenDirect, tokenEstimate, tokenContemporaryEstimate, tokenHistoricalEstimate} {
			if n := exportCounts[method]; n > 0 {
				summary = append(summary, []string{countText, method, "customer_pricing_withheld", "", "", strconv.Itoa(n), "", "", ""})
			}
		}
	}
	covered := analysis["calculable_candidates"].(map[string]int)
	for _, method := range []string{tokenActual, tokenDirect, tokenEstimate} {
		name := method
		if method == tokenEstimate {
			name = "reference_estimate_coverage"
		}
		summary = append(summary, []string{countText, name, "", "", "", "", strconv.Itoa(rowCount - covered[method]), "", ""})
	}
	return summary
}

// tokenMeterExportReferenceSamples lists the numeric operands of each frozen
// reference sample under package-scoped aliases.
func tokenMeterExportReferenceSamples(ref map[string]any, epoch string, alias func(kind, value string) string) []gin.H {
	samples := []gin.H{}
	items, ok := ref["samples"].([]any)
	if !ok {
		return samples
	}
	for _, part := range items {
		obj := tokenObj(part)
		s := gin.H{"usage": tokenMeterNumericSubset(obj, "total", "request_bytes", "created_at")}
		if cache := tokenObj(obj["cache_inputs"]); cache != nil {
			s["cache_inputs"] = tokenMeterNumericSubset(cache, "fresh", "read", "write", "write_5m", "write_1h")
		}
		if id := tokenNum(obj["log_id"]); id != "" {
			s["sample_alias"] = "S-" + alias("reference-sample", epoch+":"+id)
		}
		if id := tokenNum(obj["channel_id"]); id != "" {
			s["source_alias"] = "R-" + alias("reference-source", id)
		}
		if provider, ok := obj["verified_provider_group"].(string); ok && provider != "" {
			s["provider_alias"] = "P-" + alias("verified-provider", provider)
		}
		samples = append(samples, s)
	}
	return samples
}

// tokenMeterExportUsageFields preserves per-field availability without
// disclosing any free-form value, internal join key, customer identity or
// another supplier.
func tokenMeterExportUsageFields(usage map[string]any) map[string]gin.H {
	tokens := map[string]gin.H{}
	for _, k := range strings.Fields("prompt_tokens completion_tokens cache_tokens cache_creation_tokens cache_creation_tokens_5m cache_creation_tokens_1h") {
		f := tokenObj(tokenObj(usage["fields"])[k])
		state, _ := f["state"].(string)
		if state == "" {
			continue
		}
		tokens[k] = gin.H{"state": tokenExportLabel(state), "numeric": tokenNum(f["raw"])}
	}
	return tokens
}

// tokenMeterExportCacheComparison exports cache fractions; the weighted price
// operand only with price scope.
func tokenMeterExportCacheComparison(cache map[string]any, epoch string, includePrices bool, alias func(kind, value string) string) gin.H {
	operands := []string{"fresh_fraction", "read_fraction"}
	if includePrices {
		operands = append(operands, "weighted_input_per_token")
	}
	comparisons := []gin.H{}
	if peers, ok := cache["samples"].([]any); ok {
		for _, p := range peers {
			peer := tokenObj(p)
			id := tokenNum(peer["log_id"])
			if id == "" {
				continue
			}
			comparisons = append(comparisons, gin.H{"sample_alias": "S-" + alias("reference-sample", epoch+":"+id), "fractions": tokenMeterNumericSubset(peer, operands...)})
		}
	}
	return gin.H{"request": tokenMeterNumericSubset(cache, operands...), "counts": tokenMeterNumericSubset(cache, "changed", "compared"), "samples": comparisons}
}

// addTokenMeterExportPricing adds historical price operands, tiers and the
// recomputed amounts. It is called only with customer price scope.
func addTokenMeterExportPricing(item gin.H, usage, assess, policy map[string]any) error {
	price := map[string]string{}
	fields := tokenObj(usage["fields"])
	for _, k := range []string{"model_ratio", "group_ratio", "user_group_ratio", "completion_ratio", "cache_ratio", "cache_creation_ratio", "cache_creation_ratio_5m", "cache_creation_ratio_1h", "quota_per_unit", "model_price"} {
		v := tokenObj(fields[k])
		if v["state"] == "valid" {
			if n := tokenNum(v["value"]); n != "" {
				price[k] = n
			} else if n = tokenNum(v["raw"]); n != "" {
				price[k] = n
			}
		}
	}
	item["historical_price_operands"] = price
	if version, ok := policy["pricing_version"].(string); ok {
		item["pricing_version"] = tokenExportLabel(version)
	}
	for _, k := range []string{"mode", "billing_source", "price_block"} {
		if value, ok := usage[k].(string); ok {
			item[k] = tokenExportLabel(value)
		}
	}
	if method, ok := assess["loss_method"].(string); ok {
		item["loss_method"] = tokenExportLabel(method)
	}
	if raw, ok := usage["tiers"].([]any); ok {
		tiers := make([]gin.H, 0, len(raw))
		for _, x := range raw {
			tier := tokenObj(x)
			op, _ := tier["op"].(string)
			switch op {
			case "", ">", ">=", "<", "<=":
			default:
				return errTokenStale
			}
			tiers = append(tiers, gin.H{"op": op, "threshold": tokenNum(tier["threshold"]), "rates": tokenMeterNumericSubset(tokenObj(tier["rates"]), "p", "c", "cc", "cr", "cc1h")})
		}
		item["historical_tiers"] = tiers
		item["matched_tier"] = tokenNum(usage["matched_tier"])
	}
	item["computed"] = tokenMeterNumericSubset(assess, "recomputed_quota", "direct_difference_quota", "loss_low_quota", "loss_high_quota")
	return nil
}
