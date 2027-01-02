package monitor

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

const tokenMeterWindow = int64(7 * 86400)

func (m *Monitor) registerTokenMeterRoutes(r *gin.Engine) {
	t := r.Group("/anomalies/token", noStoreSensitive, m.requireRole(roleAdmin), requestBodyLimit(64<<10))
	t.GET("/access", m.tokenMeterAccess)
	t.GET("/health", m.tokenMeterHealth)
	t.GET("/detection/health", m.tokenMeterHealth)
	t.GET("/notifications/health", m.tokenMeterHealth)
	t.POST("/detection/query", m.tokenMeterQuery)
	t.POST("/risk-markers", m.tokenMeterMarkers)
	internal := t.Group("", m.requireRole(roleRoot))
	internal.POST("/detection/detail", m.tokenMeterDetail)
	internal.POST("/evidence/vendor", m.tokenMeterImportVendor)
	internal.POST("/search", m.tokenMeterSearch)
	internal.POST("/exports", m.tokenMeterCreateExport)
	internal.POST("/exports/:id/download", m.tokenMeterDownloadExport)
}

func tokenMeterDecode(c *gin.Context, out any) bool {
	if c.ContentType() != "application/json" {
		c.JSON(http.StatusUnsupportedMediaType, gin.H{"error": "请提交 JSON"})
		return false
	}
	dec := json.NewDecoder(c.Request.Body)
	dec.DisallowUnknownFields()
	dec.UseNumber()
	if dec.Decode(out) != nil || dec.Decode(new(any)) != io.EOF {
		c.JSON(400, gin.H{"error": "请求格式或字段不正确"})
		return false
	}
	return true
}

func (m *Monitor) tokenMeterReadDB(c *gin.Context) (*gorm.DB, context.CancelFunc, bool) {
	if m.tokenMeterStore() == nil {
		c.JSON(503, gin.H{"available": false, "error": "主库暂不可用"})
		return nil, nil, false
	}
	if m.tokenMeterMigrating.Load() {
		done, total := m.tokenMeterMigrationDone.Load(), m.tokenMeterMigrationTotal.Load()
		message := fmt.Sprintf("Token 计量记录正在迁入独立库，已核对 %d/%d 张表，完成后自动恢复", done, total)
		if m.tokenMeterUpgrading.Load() {
			message = "Token 计量库正在后台升级，期间暂停采集，完成后自动补齐并恢复"
		}
		if m.tokenMeterMigrationRetry.Load() {
			message += "；上次迁移未完成，正在等待重试，请检查磁盘空间和服务日志"
		}
		c.JSON(503, gin.H{"available": false, "error": message, "tables_verified": done, "tables_total": total, "retry": m.tokenMeterMigrationRetry.Load()})
		return nil, nil, false
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 4*time.Second)
	return m.tokenMeterStore().WithContext(ctx), cancel, true
}
func tokenMeterLocalError(c *gin.Context) {
	c.JSON(503, gin.H{"available": false, "error": "本地计量记录读取失败，覆盖未知"})
}

func tokenMeterStates(db *gorm.DB, epoch string) (map[string]TokenMeterState, error) {
	var rows []TokenMeterState
	err := db.Where("source_epoch = ? AND (task IN ? OR task GLOB 'rules/*')", epoch, []string{"live", "ingest", "assess", "repair", "notify", "recent"}).Find(&rows).Error
	out := make(map[string]TokenMeterState, len(rows))
	for _, s := range rows {
		if strings.HasPrefix(s.Task, "rules/") {
			out["rules"] = s
			continue
		}
		out[s.Task] = s
	}
	return out, err
}

func (m *Monitor) tokenMeterSourceHealth(h gin.H, states map[string]TokenMeterState) {
	tasks := make([]gin.H, 0, 3)
	var failed int
	var latestFailure int64
	var lastError string
	names := []string{"live", "ingest", "repair"}
	if t := m.tokenMeterLastTiming("recent"); states["recent"].Task != "" || t != nil && t.Failure != "" {
		names = append(names, "recent")
	}
	for _, task := range names {
		s := states[task]
		sample := m.tokenMeterLastTiming(task)
		// A failed local claim or commit can also prevent the worker from
		// persisting its failure. Keep the durable cursor in that case.
		if sample != nil && sample.Failure != "" && sample.ObservedAt >= max(s.LastFailure, s.LastSuccess) {
			s.Error, s.LastFailure = sample.Failure, sample.ObservedAt
		}
		status := "not_started"
		lastReason := s.LastFailureReason
		switch {
		case s.Error != "":
			status = "failed"
			lastReason = s.Error
			failed++
			if s.LastFailure >= latestFailure {
				latestFailure, lastError = s.LastFailure, s.Error
			}
		case s.LastSuccess != 0:
			status = "success"
		}
		detail := gin.H{"task": task, "status": status, "through": s.Through,
			"cursor_at": s.CursorAt, "coverage_from": s.CoverageFrom, "window_from": s.WindowFrom, "window_to": s.WindowTo,
			"last_success_at": s.LastSuccess, "last_failure_at": s.LastFailure, "last_failure_reason": lastReason,
			"timing": sample}
		if task == "repair" && s.RepairSweepTo > 0 {
			complete := s.CursorAt
			if s.WindowFrom < s.WindowTo {
				// A page can end between two IDs in the same second.
				// Only finished windows certify a contiguous time range.
				complete = s.WindowFrom
			}
			detail["sweep_complete_through"] = complete
			detail["sweep_to"] = s.RepairSweepTo
		}
		tasks = append(tasks, detail)
	}
	h["tasks"] = tasks
	h["source_configured"] = m.prodDB != nil
	h["source_available"] = m.prodDB != nil && failed == 0
	h["failed_windows"], h["last_error"] = failed, lastError
}

type tokenHealthReadError struct {
	stage string
	cause error
}

func (e *tokenHealthReadError) Error() string { return "token health: " + e.stage }
func (e *tokenHealthReadError) Unwrap() error { return e.cause }

// tokenMeterIngestHealth fills h for /anomalies/token/health.
func (m *Monitor) tokenMeterIngestHealth(db *gorm.DB, h gin.H, states map[string]TokenMeterState, epoch string, now int64) error {
	s := states["ingest"]
	type n struct {
		LinkStatus          string
		N, Active, FirstDue int64
	}
	var byLink []n
	if err := db.Raw(tokenHealthLinksSQL, epoch).Scan(&byLink).Error; err != nil {
		return &tokenHealthReadError{"links", err}
	}
	var nobs, waiting, active int64
	counts := map[string]int64{}
	for _, v := range byLink {
		counts[v.LinkStatus] = v.N
		if v.LinkStatus == "pending" {
			counts["pending_no_check"] = v.FirstDue
			counts["pending_checked"] = v.N - v.FirstDue
		}
		nobs += v.N
		active += v.Active
		if v.LinkStatus != "linked" {
			waiting += v.N
		}
	}
	counts["unique"] = counts["linked"]
	counts["waiting"] = counts["pending"]
	m.tokenMeterSourceHealth(h, states)
	h["pending_repair_gaps"] = int64(0)
	var gap tokenMeterRepairGap
	if err := db.Raw(tokenMeterGapSelect+" ORDER BY task DESC LIMIT 1", epoch, tokenMeterRepairGapKey(0), tokenMeterRepairGapKey(math.MaxInt64)).Scan(&gap).Error; err != nil {
		return &tokenHealthReadError{"repair_gaps", err}
	}
	if gap.To > gap.From {
		h["last_repair_gap"] = gap
		var pending int64
		if err := db.Raw("SELECT count(*) FROM ("+tokenMeterGapSelect+")", epoch, tokenMeterRepairGapKey(0), tokenMeterRepairGapKey(math.MaxInt64)).Scan(&pending).Error; err != nil {
			return &tokenHealthReadError{"repair_gaps", err}
		}
		h["pending_repair_gaps"] = pending
	}
	if m.cfg.TokenMeterRepairGap != "" {
		if err := m.tokenGapHealth(db, h, time.Unix(now, 0)); err != nil {
			return &tokenHealthReadError{"repair_checkpoint", err}
		}
	}
	mode := nginxEvidenceMode(m.cfg.NginxEvidenceMode)
	h["entry_source"] = gin.H{"mode": mode, "nginx_enabled": m.cfg.NginxEnabled, "reason": m.tokenMeterEntrySourceReason(mode)}
	h["state"] = gin.H{"scan_through": states["live"].Through, "complete_through": s.Through, "coverage_from": s.CoverageFrom, "last_success_at": s.LastSuccess, "last_failure_at": s.LastFailure}
	h["facts"] = nobs
	h["entry_outcomes"] = gin.H{"pilot": counts["pilot"], "linked": counts["linked"], "identity_unavailable": counts["identity_unavailable"], "pending_including_unassessed": counts["pending"], "pending_no_check": counts["pending_no_check"], "pending_checked": counts["pending_checked"], "conflict": counts["conflict"], "source_unavailable": counts["source_off"] + counts["entry_store_unavailable"] + counts["source_failed"]}
	capacity := m.cfg.TokenMeterMaxObservations
	if capacity <= 0 {
		capacity = tokenMeterDefaultObservationLimit
	}
	h["capacity_limit"], h["retention_seconds"] = capacity, tokenMeterObservationRetention
	h["link_states"] = counts
	h["unresolved_links"] = waiting
	h["pending_links"] = active
	h["closed_link_reviews"] = nobs - active
	if s.WindowTo > s.Through {
		h["pending_windows"] = 1
	} else {
		h["pending_windows"] = 0
	}
	if s.Through > 0 {
		h["scan_lag_seconds"] = max(int64(0), now-s.Through)
	}
	return nil
}

// tokenMeterDetectionHealth fills h for /anomalies/token/detection/health.
func (m *Monitor) tokenMeterDetectionHealth(db *gorm.DB, h gin.H, states map[string]TokenMeterState, epoch string, now int64) error {
	var queue struct{ Unassessed, Recheck int64 }
	var refs, propagation int64
	if err := db.Raw(tokenHealthQueueSQL, now, epoch, epoch).Scan(&queue).Error; err != nil {
		return &tokenHealthReadError{"queue", err}
	}
	if err := db.Model(&TokenMeterReference{}).Where("expires_at > ?", now).Count(&refs).Error; err != nil {
		return &tokenHealthReadError{"references", err}
	}
	if err := db.Model(&TokenMeterState{}).Where("source_epoch=? AND task GLOB 'peer/*'", epoch).Count(&propagation).Error; err != nil {
		return &tokenHealthReadError{"propagation", err}
	}
	a := states["assess"]
	policy := m.tokenMeterRulePolicy(epoch)
	coverage, err := tokenMeterRuleReadCoverage(db, epoch, 0, math.MaxInt64, policy, states["rules"], 128)
	if err != nil {
		return &tokenHealthReadError{"policy", err}
	}
	h["policy_fingerprint"] = policy.Fingerprint
	h["rule_policy_recheck_pending"] = coverage.Pending > 0
	h["frozen_prior_policy_without_retained_observation"] = coverage.Frozen > 0
	h["frozen_policy_unverified_without_retained_observation"] = coverage.Unverified > 0
	h["historical_policy_check_truncated"] = coverage.HistoryTruncated
	if coverage.HistoryTruncated {
		if coverage.Frozen == 0 {
			h["frozen_prior_policy_without_retained_observation"] = nil
		}
		if coverage.Unverified == 0 {
			h["frozen_policy_unverified_without_retained_observation"] = nil
		}
	}
	a.Through = tokenMeterRuleThrough(a.Through, coverage.Pending)
	a.Through, err = tokenReviewThrough(db, epoch, a.CoverageFrom, a.Through)
	if err != nil {
		return &tokenHealthReadError{"pending", err}
	}
	h["policy_configured"] = true
	h["policy_version"] = tokenMeterRuleVersion
	h["state"] = gin.H{"last_success_at": a.LastSuccess, "complete_through": a.Through, "coverage_from": a.CoverageFrom, "last_reason": a.Error}
	h["pending_sample_count"] = queue.Unassessed + queue.Recheck
	h["awaiting_first_assessment"] = queue.Unassessed
	h["awaiting_reassessment"] = queue.Recheck
	h["timing"] = m.tokenMeterLastTiming("assess")
	// One locked snapshot: expiry_processed = expired + expiry_deferred.
	h["committed_since_start"] = m.tokenFlow()
	h["pending_reference_changes"] = propagation
	h["active_references"] = refs
	return nil
}

func (m *Monitor) tokenMeterHealth(c *gin.Context) {
	started := time.Now()
	stage := "open"
	// The gateway cannot set this application marker. Keep diagnostic output
	// independent of query arguments, source IDs, credentials and SQL text.
	c.Header("X-Monitor-Health", "token")
	var failure error
	defer func() {
		if c.Writer.Status() >= 500 || time.Since(started) > time.Second {
			var query *tokenHealthReadError
			if errors.As(failure, &query) {
				stage = query.stage
			}
			slog.Warn("token health read", "stage", stage, "http", c.Writer.Status(), "elapsed_ms", time.Since(started).Milliseconds(), "failure", localWriteFailureType(failure))
		}
	}()
	db, cancel, ok := m.tokenMeterReadDB(c)
	if !ok {
		failure = errors.New("main store unavailable")
		return
	}
	defer cancel()
	epoch := m.cfg.UsageFactsHistorySourceEpoch
	stage = "states"
	states, err := tokenMeterStates(db, epoch)
	if err != nil {
		failure = err
		tokenMeterLocalError(c)
		return
	}
	now := time.Now().Unix()
	h := gin.H{"available": true, "enabled": m.cfg.TokenMeterEnabled, "generated_at": now, "source_epoch": epoch}
	switch c.FullPath() {
	case "/anomalies/token/health":
		stage = "ingest_counts"
		if failure = m.tokenMeterIngestHealth(db, h, states, epoch, now); failure != nil {
			tokenMeterLocalError(c)
			return
		}
	case "/anomalies/token/detection/health":
		stage = "detection_counts"
		if failure = m.tokenMeterDetectionHealth(db, h, states, epoch, now); failure != nil {
			tokenMeterLocalError(c)
			return
		}
	default:
		type count struct {
			State string `json:"state"`
			Count int64  `json:"count"`
		}
		var counts []count
		var recent []TokenMeterNotice
		if db.Model(&TokenMeterNotice{}).Select("status AS state, count(*) AS count").Group("status").Scan(&counts).Error != nil || db.Order("created_at DESC, id").Limit(20).Find(&recent).Error != nil {
			tokenMeterLocalError(c)
			return
		}
		items := make([]gin.H, 0, len(recent))
		for _, n := range recent {
			items = append(items, gin.H{"created_at": n.CreatedAt, "severity": n.Severity, "state": n.Status, "attempts": n.Attempts, "next_at": n.NextRetryAt, "reason": n.LastError})
		}
		h["evaluation_enabled"] = m.cfg.TokenMeterEnabled
		h["delivery_enabled"] = m.cfg.TokenMeterEmailEnabled
		h["counts"] = counts
		h["recent"] = items
		var spent int64
		if err := m.tokenMeterMainTx(db).Model(&AlertLog{}).Where("kind=? AND ts>?", "token_meter_attempt", now-86400).Count(&spent).Error; err != nil {
			tokenMeterLocalError(c)
			return
		}
		h["state"] = gin.H{"budget_used": spent}
	}
	c.JSON(200, h)
}

func tokenMeterDigest(key, purpose, value string) string {
	h := hmac.New(sha256.New, []byte(key))
	fmt.Fprint(h, purpose, "\x00", value)
	return hex.EncodeToString(h.Sum(nil))
}
func tokenMeterHash(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func tokenMeterActor(m *Monitor, c *gin.Context) string {
	return tokenMeterDigest(m.cfg.SessionSecret, "token-audit", c.GetString("uname"))
}
func tokenMeterCSRF(m *Monitor, c *gin.Context) string {
	ck, err := c.Cookie(sessionCookie)
	if err != nil || ck == "" || m.cfg.SessionSecret == "" {
		return ""
	}
	return tokenMeterDigest(m.cfg.SessionSecret, "token-csrf", ck)
}
func tokenMeterWritePermit(m *Monitor, c *gin.Context) bool {
	proof := tokenMeterCSRF(m, c)
	if proof == "" || !hmac.Equal([]byte(proof), []byte(c.GetHeader("X-Monitor-Token-CSRF"))) {
		c.JSON(403, gin.H{"error": "需要当前已登录会话的操作授权"})
		return false
	}
	return true
}
func tokenMeterAudit(db *gorm.DB, action, actor, supplier, ref, result string) error {
	return db.Create(&TokenMeterAudit{Action: action, ActorDigest: actor, Supplier: supplier, RequestRef: ref, Result: result, CreatedAt: time.Now().Unix()}).Error
}
func tokenMeterPositiveID(id json.Number) (int64, bool) {
	n, err := id.Int64()
	return n, err == nil && n > 0
}
func tokenMeterID(n int64) any {
	if n > 9007199254740991 {
		return strconv.FormatInt(n, 10)
	}
	return n
}
func tokenMeterValue(n *int64) any {
	if n == nil {
		return nil
	}
	return strconv.FormatInt(*n, 10)
}

func (m *Monitor) tokenMeterSearch(c *gin.Context) {
	var q struct {
		SourceEpoch string      `json:"source_epoch"`
		From        int64       `json:"from"`
		To          int64       `json:"to"`
		RequestID   string      `json:"request_id"`
		UserID      json.Number `json:"user_id"`
	}
	if !tokenMeterDecode(c, &q) || !tokenMeterWritePermit(m, c) {
		return
	}
	user, uid := tokenMeterPositiveID(q.UserID)
	if q.SourceEpoch != m.cfg.UsageFactsHistorySourceEpoch || q.From <= 0 || q.To <= q.From || q.To-q.From > tokenMeterWindow || uid == (q.RequestID != "") || len(q.RequestID) > 160 {
		c.JSON(400, gin.H{"error": "请选择单一精确身份和有效窗口"})
		return
	}
	db, cancel, ok := m.tokenMeterReadDB(c)
	if !ok {
		return
	}
	defer cancel()
	actor := tokenMeterActor(m, c)
	var used int64
	if err := db.Model(&TokenMeterAudit{}).Where("actor_digest=? AND action='exact_search' AND created_at>=?", actor, time.Now().Unix()-60).Count(&used).Error; err != nil {
		tokenMeterLocalError(c)
		return
	}
	if used >= 20 {
		c.JSON(429, gin.H{"error": "本分钟精确查询已达上限"})
		return
	}
	// Prefer the frozen revision's identity after short-lived observations expire.
	where := "source_epoch=? AND created_at>=? AND created_at<?"
	args := []any{q.SourceEpoch, q.From, q.To}
	fwhere := "f.source_epoch=? AND f.current=1 AND f.occurred_at>=? AND f.occurred_at<?"
	fargs := append([]any{}, args...)
	if uid {
		where += " AND user_id=?"
		args = append(args, user)
		fwhere += " AND f.user_id=?"
		fargs = append(fargs, user)
	} else {
		keys := [][]string{{m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey}, {m.cfg.NginxEvidencePreviousHMACKeyID, m.cfg.NginxEvidencePreviousHMACKey}}
		var terms, frozenTerms []string
		for _, k := range keys {
			if k[0] == "" || k[1] == "" {
				continue
			}
			v := nginxEvidenceIDHMAC(k[1], "oneapi-request-id", q.RequestID)
			terms = append(terms, "(key_id=? AND request_hmac=?)", "(previous_key_id=? AND previous_hmac=?)")
			args = append(args, k[0], v, k[0], v)
			frozenTerms = append(frozenTerms, "(json_extract(f.evidence_json,'$.identity.key_id')=? AND json_extract(f.evidence_json,'$.identity.request_hmac')=?)")
			fargs = append(fargs, k[0], v)
		}
		if len(terms) == 0 {
			c.JSON(409, gin.H{"error": "请求关联密钥未配置"})
			return
		}
		where += " AND (" + strings.Join(terms, " OR ") + ")"
		fwhere += " AND (" + strings.Join(frozenTerms, " OR ") + ")"
	}
	var obs []struct {
		SourceEpoch                                   string
		LogID, CreatedAt, Revision, ChannelID, UserID int64
		Model                                         string
	}
	query := "WITH matches AS (SELECT o.source_epoch,o.log_id,o.created_at,o.user_id,o.channel_id,o.model,COALESCE((SELECT f.revision FROM token_meter_findings f WHERE f.source_epoch=o.source_epoch AND f.log_id=o.log_id AND f.current=1),0) AS revision FROM token_meter_observations o WHERE " + where + " UNION SELECT f.source_epoch,f.log_id,f.occurred_at,f.user_id,f.channel_id,f.model,f.revision FROM token_meter_findings f WHERE " + fwhere + ") SELECT * FROM matches ORDER BY created_at DESC,log_id DESC LIMIT 101"
	if err := db.Raw(query, append(args, fargs...)...).Scan(&obs).Error; err != nil {
		tokenMeterLocalError(c)
		return
	}
	if tokenMeterAudit(db, "exact_search", actor, "", "", "ok") != nil {
		tokenMeterLocalError(c)
		return
	}
	more := len(obs) > 100
	if more {
		obs = obs[:100]
	}
	ids := make([]gin.H, 0, len(obs))
	for _, o := range obs {
		ids = append(ids, gin.H{"source_epoch": o.SourceEpoch, "log_id": tokenMeterID(o.LogID), "created_at": o.CreatedAt, "revision": o.Revision, "user_id": tokenMeterID(o.UserID), "channel_id": tokenMeterID(o.ChannelID), "model": o.Model})
	}
	c.JSON(200, gin.H{"items": ids, "has_more": more})
}

func (m *Monitor) tokenMeterDetail(c *gin.Context) {
	var req struct {
		SourceEpoch string      `json:"source_epoch"`
		LogID       json.Number `json:"log_id"`
		Revision    int64       `json:"revision"`
	}
	if !tokenMeterDecode(c, &req) {
		return
	}
	id, ok := tokenMeterPositiveID(req.LogID)
	if !ok || req.SourceEpoch == "" || len(req.SourceEpoch) > 96 || req.Revision < 0 {
		c.JSON(400, gin.H{"error": "修订身份无效"})
		return
	}
	db, cancel, ok := m.tokenMeterReadDB(c)
	if !ok {
		return
	}
	defer cancel()
	if req.Revision == 0 {
		var saved struct {
			TokenMeterObservation
			ReportStatus string
		}
		err := db.Table("token_meter_observations AS o").
			Select(tokenMeterDetailProjection("NOT "+tokenMeterUnassessedObservationSQL+" AS checked, 0 AS risk, 0 AS revision, o.assessment_json AS raw_rules")).
			Where("o.source_epoch=? AND o.log_id=?", req.SourceEpoch, id).Take(&saved).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(404, gin.H{"error": "该近期事实已到期或不存在"})
			return
		}
		if err != nil {
			tokenMeterLocalError(c)
			return
		}
		o := saved.TokenMeterObservation
		o.UsageJSON, err = tokenUsage(o.UsageJSON)
		if err != nil {
			tokenMeterLocalError(c)
			return
		}
		model := o.MappedModel
		if model == "" {
			model = o.Model
		}
		cases, err := tokenMeterEvalCases(db, model, o.Protocol, "")
		if err != nil {
			tokenMeterLocalError(c)
			return
		}
		c.JSON(200, gin.H{"local_evidence": true, "revision": 0, "status": saved.ReportStatus, "pending": saved.ReportStatus == "pending", "recorded_at": o.CheckedAt, "usage": tokenMeterJSON(o.UsageJSON), "assessment": tokenMeterJSON(o.AssessmentJSON), "entry": tokenMeterJSON(o.EdgeJSON), "rules_version": nil, "reference_version": nil, "source_epoch": o.SourceEpoch, "log_id": tokenMeterID(id), "created_at": o.CreatedAt, "actual_quota": tokenMeterValue(o.Quota), "quota_per_unit": tokenMeterValue(o.QuotaPerUnit), "subject": o.Subject, "unit": o.Unit, "vendor": tokenMeterBoundVendor(o), "fixed_evals": cases})
		return
	}
	var saved struct {
		TokenMeterFinding
		ReportStatus string
	}
	err := db.Table("token_meter_findings AS f").
		Select(tokenMeterDetailProjection("1 AS checked, f.risk AS risk, f.revision AS revision, f.rules_json AS raw_rules")).
		Where("f.source_epoch=? AND f.log_id=? AND f.revision=?", req.SourceEpoch, id, req.Revision).Take(&saved).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		c.JSON(404, gin.H{"error": "该冻结修订不存在"})
		return
	}
	if err != nil {
		tokenMeterLocalError(c)
		return
	}
	f := saved.TokenMeterFinding
	var snap map[string]any
	if err := tokenMeterUnmarshal(f.EvidenceJSON, &snap); err != nil {
		tokenMeterLocalError(c)
		return
	}
	model, protocol := tokenMeterEvalIdentity(f, snap)
	cases, err := tokenMeterEvalCases(db, model, protocol, "")
	if err != nil {
		tokenMeterLocalError(c)
		return
	}
	var upstreamCost any
	debit := tokenObj(tokenObj(snap["vendor"])["supplier_debit"])
	if debit["state"] == "verified" {
		upstreamCost = gin.H{"amount": debit["amount"], "unit": debit["unit"]}
	}
	c.JSON(200, gin.H{"local_evidence": true, "frozen": tokenMeterWireValue(snap), "fixed_evals": cases, "rules": tokenMeterJSON(f.RulesJSON), "rules_version": f.RuleVersion, "reference_version": f.ReferenceVersion, "decision_hash": f.ResultHash, "source_epoch": f.SourceEpoch, "log_id": tokenMeterID(f.LogID), "created_at": f.OccurredAt, "recorded_at": f.PublishedAt, "revision": f.Revision, "status": saved.ReportStatus, "candidate": f.Risk, "actual_quota": tokenMeterValue(f.ActualQuota), "quota_per_unit": tokenMeterValue(f.QuotaPerUnit), "formula_difference_quota": tokenMeterValue(f.FormulaDelta), "estimate_low_quota": tokenMeterValue(f.EstimateLow), "estimate_high_quota": tokenMeterValue(f.EstimateHigh), "subject": f.Subject, "unit": f.Unit, "reason": f.LossReason, "upstream_cost": upstreamCost})
}

// Fixed-input tests are model/protocol context, independent of the customer's
// request. Read the model pinned to the selected revision, even after a remap.
func tokenMeterEvalIdentity(f TokenMeterFinding, frozen map[string]any) (string, string) {
	identity := tokenObj(frozen["identity"])
	model, _ := identity["mapped_model"].(string)
	if model == "" {
		model = f.Model
	}
	protocol, _ := identity["protocol"].(string)
	return model, protocol
}
func tokenMeterUnmarshal(s string, out any) error {
	d := json.NewDecoder(strings.NewReader(s))
	d.UseNumber()
	return d.Decode(out)
}

// JavaScript cannot represent every SQLite INTEGER. Keep exact numeric
// lexemes for display and replay, including nested frozen price operands.
func tokenMeterWireValue(v any) any {
	switch n := v.(type) {
	case json.Number:
		return n.String()
	case map[string]any:
		for k, item := range n {
			n[k] = tokenMeterWireValue(item)
		}
	case []any:
		for i, item := range n {
			n[i] = tokenMeterWireValue(item)
		}
	}
	return v
}
func tokenMeterJSON(s string) any {
	var v any
	if tokenMeterUnmarshal(s, &v) != nil {
		return nil
	}
	return tokenMeterWireValue(v)
}
