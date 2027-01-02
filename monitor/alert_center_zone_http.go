package monitor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type acZoneStatus struct {
	Zone         string   `json:"zone"`
	Config       acZone   `json:"config"`
	Reason       string   `json:"reason"`
	Legacy       []acRule `json:"legacy,omitempty"`
	LastTest     string   `json:"lastTest,omitempty"`
	LastDelivery string   `json:"lastDelivery,omitempty"`
}

func (m *Monitor) acTestNotifyAllowed() bool {
	cfg := m.cfg
	return cfg.AlertCenter.TestNotify &&
		cfg.AlertCenter.Environment == "acceptance-8204" &&
		cfg.AlertsDisabled &&
		cfg.AlertCenter.Enabled && cfg.AlertCenter.Evaluate &&
		!cfg.LocalSnapshotOnly && !cfg.LogChainOnDemandOnly && !cfg.LocalAuthBypass
}

func (m *Monitor) acTestRecipientAllowed(zone string, recipients []string) bool {
	if acZoneTitles[zone] == "" || len(recipients) == 0 {
		return false
	}
	allowed := map[string]struct{}{}
	allowList := recipientList(m.cfg.AlertCenter.TestRecipients)
	if len(allowList) == 0 || !acRecipients(strings.Join(allowList, ",")) {
		return false
	}
	for _, value := range allowList {
		allowed[strings.ToLower(strings.TrimSpace(value))] = struct{}{}
	}
	if len(allowed) == 0 || len(recipients) != len(allowed) {
		return false
	}
	for _, value := range recipients {
		if _, ok := allowed[strings.ToLower(strings.TrimSpace(value))]; !ok {
			return false
		}
	}
	return true
}

func (m *Monitor) acMailGate(db *gorm.DB, zone string, z acZone) (AlertConfig, string) {
	return m.acMailGateMode(db, zone, z, false)
}

// acMailGateMode keeps the normal alert circuit breaker intact while allowing
// a separately authorized acceptance-only test message. The test path still
// requires a saved zone, a valid recipient, SMTP configuration and a running
// evaluator. It does not turn on normal alert delivery or bypass zone guards.
func (m *Monitor) acMailGateMode(db *gorm.DB, zone string, z acZone, testOnly bool) (AlertConfig, string) {
	var cfg AlertConfig
	if testOnly && !m.acTestNotifyAllowed() {
		return cfg, "环境测试邮件未授权"
	}
	switch {
	case !z.Enabled:
		return cfg, "本区未启用"
	case !z.Mail.Enabled:
		return cfg, "仅站内记录"
	case len(z.Mail.Recipients) == 0:
		return cfg, "未配置本区收件人"
	case !m.acEvaluating():
		return cfg, "评估未启用或环境受限"
	case !testOnly && !m.cfg.AlertCenter.Notify:
		return cfg, "环境通知未启用"
	case !testOnly && !m.cfg.AlertCenter.SingleOwner:
		return cfg, "未确认唯一投递实例"
	case !testOnly && m.cfg.AlertsDisabled:
		return cfg, "环境禁止外发"
	case zone == "token" && m.cfg.TokenMeterEmailEnabled:
		return cfg, "原 Token 邮件通道负责，本区仅站内记录"
	case zone == "token" && m.tokenMeterMigrating.Load():
		return cfg, "Token 计量库迁移中"
	}
	if zone == "token" && !m.acWatchReady(db) {
		return cfg, "发布基线待同步"
	}
	// Test-only delivery is separately authorized by the acceptance gate. It
	// must not depend on the normal common-alert switch, which remains off in
	// acceptance. SMTP presence and credentials are still required below.
	if db.First(&cfg, 1).Error != nil || !testOnly && !cfg.Enabled || cfg.SMTPHost == "" || cfg.SMTPPort <= 0 {
		return cfg, "共用报警或 SMTP 未就绪"
	}
	cfg.Recipients = strings.Join(z.Mail.Recipients, ",")
	if !acRecipients(cfg.Recipients) {
		return cfg, "本区名单无效"
	}
	if testOnly && !m.acTestRecipientAllowed(zone, z.Mail.Recipients) {
		return cfg, "环境测试邮件收件人未授权"
	}
	return cfg, ""
}

func (m *Monitor) acZoneOverview(db *gorm.DB, rules []acRule, root bool) ([]acZoneStatus, error) {
	env := m.cfg.AlertCenter.Environment
	var out []acZoneStatus
	for _, zone := range acZoneNames {
		z, err := acLoadZone(db, env, zone, true)
		if err != nil {
			return nil, err
		}
		_, legacy, key := acPrevious(zone, rules)
		cfg, reason := m.acMailGate(db, zone, z)
		if zone == "token" && z.Enabled && !m.tokenMeterMigrating.Load() && !m.acWatchReady(db) {
			reason = "发布基线待同步"
		}
		item := acZoneStatus{Zone: zone, Config: z, Reason: reason}
		if root {
			if z.Version == 0 && len(legacy) > 0 {
				item.Config = acLegacyDraft(db, env, z, legacy)
			}
			item.Legacy = legacy
			item.Config.Legacy = key
			if err = db.Raw("SELECT t.state FROM ac_zone_test t JOIN ac_test_binding b USING(env,zone,version) WHERE t.env=? AND t.zone=? AND t.version=? AND b.binding=?", env, zone, z.Version, acTestBinding(cfg)).Scan(&item.LastTest).Error; err != nil {
				return nil, err
			}
			if z.Version != 0 {
				if err = db.Raw("SELECT delivery FROM ac_event WHERE env=? AND rule IN (SELECT id FROM ac_rule WHERE env=? AND json_extract(body,'$.Zone')=?) ORDER BY latest DESC,rowid DESC LIMIT 1", env, env, zone).Scan(&item.LastDelivery).Error; err != nil {
					return nil, err
				}
			}
		} else {
			item.Config.Mail.Recipients = nil
		}
		out = append(out, item)
	}
	return out, nil
}

// Numeric zero is meaningful for cooldown. Reject missing, null or ambiguous
// values rather than decoding them as user choices.
func acZoneInput(c *gin.Context, zone string) (acZone, bool) {
	var z acZone
	var raw json.RawMessage
	if !wbDecode(c, &raw) {
		return z, false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var obj map[string]json.RawMessage
	if dec.Decode(&z) != nil || json.Unmarshal(raw, &obj) != nil || !acFields(obj, "version", "enabled", "mail") || z.validate(zone) != nil {
		wbError(c, errWBInvalid)
		return z, false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(obj["mail"], &fields) != nil || !acFields(fields, "enabled", "cooldownMinutes") || zone != "troubleshoot" && obj["triggers"] != nil {
		wbError(c, errWBInvalid)
		return z, false
	}
	if zone == "troubleshoot" {
		var tr map[string]map[string]json.RawMessage
		if json.Unmarshal(obj["triggers"], &tr) != nil || !acFields(tr["byChannel"], "enabled", "minutes", "count") || !acFields(tr["byCustomer"], "enabled", "minutes", "count") || !acFields(tr["firstPage"], "enabled", "topK") {
			wbError(c, errWBInvalid)
			return z, false
		}
	}
	return z, true
}
func acFields(values map[string]json.RawMessage, keys ...string) bool {
	for _, v := range values {
		if string(v) == "null" {
			return false
		}
	}
	for _, k := range keys {
		if values[k] == nil {
			return false
		}
	}
	return true
}

func (m *Monitor) acZoneSave(c *gin.Context) {
	zone := c.Param("zone")
	z, ok := acZoneInput(c, zone)
	if !ok {
		return
	}
	ctx := c.Request.Context()
	err := m.wbWrite(ctx, func(tx *gorm.DB) error { return m.acStoreZone(tx, zone, c.GetString("uname"), z, time.Now().Unix()) })
	if zone == "token" && m.tokenMeterDB != nil && m.tokenMeterDB != m.storeDB && !m.tokenMeterMigrating.Load() {
		if e := m.acReconcileWatch(ctx); e != nil {
			m.acWriteFailed(time.Now().Unix())
		}
	}
	z.Version++
	z.Legacy = ""
	wbResult(c, z, err)
}
func (m *Monitor) acZonePreview(c *gin.Context) {
	zone := c.Param("zone")
	z, ok := acZoneInput(c, zone)
	if !ok {
		return
	}
	// The page gives up after 15 seconds.
	ctx, stop := context.WithTimeout(c.Request.Context(), 13*time.Second)
	defer stop()
	now := time.Now()
	in := &acInputs{}
	if t := z.Triggers; t != nil {
		minutes := 0
		if t.Channel.Enabled {
			minutes = t.Channel.Minutes
		}
		if t.Customer.Enabled {
			minutes = max(minutes, t.Customer.Minutes)
		}
		if minutes > 0 {
			end := acMinute(now.Unix())
			in.PreviewProblems = &acProblemScan{From: end - 60*int64(minutes), To: end}
		}
	}
	var results []gin.H
	for _, r := range z.rules(zone) {
		if zone == "troubleshoot" && !acTriggerOn(*z.Triggers, r.Group) {
			continue
		}
		work, cancel := context.WithTimeout(ctx, acRuleBudget(r, true))
		b := m.evaluateRule(work, r, acCursor{}, now, in, true)
		cancel()
		var hits, unknown int
		var sample []acFact
		for _, f := range b.Facts {
			if f.Unknown {
				unknown++
			} else if f.Hit {
				hits++
				if len(sample) < 50 {
					f.Evidence = acViewEvidence(f.Evidence)
					sample = append(sample, f)
				}
			}
		}
		results = append(results, gin.H{"name": r.Name, "status": b.Status, "through": b.Through, "hits": hits, "unknown": unknown, "sample": sample})
	}
	_, reason := m.acMailGate(m.storeDB.WithContext(ctx), zone, z)
	if reason == "" && now.Unix() >= z.Mail.From && now.Unix() < z.Mail.To {
		reason = "静默中"
	}
	c.JSON(200, gin.H{"conditions": results, "reason": reason})
}
func acTriggerOn(t acTriggers, group string) bool {
	return map[string]bool{"channel": t.Channel.Enabled, "customer": t.Customer.Enabled, "rank": t.Page.Enabled}[group]
}

func (m *Monitor) acZoneTest(c *gin.Context) {
	zone := c.Param("zone")
	var in struct {
		Version int64 `json:"version"`
	}
	if !wbDecode(c, &in) {
		return
	}
	if in.Version < 1 || acZoneTitles[zone] == "" {
		wbError(c, errWBInvalid)
		return
	}
	ctx := c.Request.Context()
	now := time.Now().Unix()
	env := m.cfg.AlertCenter.Environment
	var cfg AlertConfig
	var reason string
	err := m.wbWrite(ctx, func(tx *gorm.DB) error {
		z, err := acLoadZone(tx, env, zone, true)
		if err != nil {
			return err
		}
		if z.Version != in.Version {
			return errWBConflict
		}
		cfg, reason = m.acMailGateMode(tx, zone, z, true)
		if now >= z.Mail.From && now < z.Mail.To {
			reason = "静默中"
		}
		if reason != "" {
			return acAudit(tx, env, c.GetString("uname"), "test_restricted", zone, z.Version, now)
		}
		if zone == "token" {
			var recent bool
			if e := tx.Raw("SELECT EXISTS(SELECT 1 FROM ac_zone_test WHERE env=? AND zone=? AND at>?)", env, zone, now-60).Scan(&recent).Error; e != nil {
				return e
			}
			if recent {
				return errWBLimit
			}
			code, _, e := reserveTokenAttempt(tx, now, "alert_center_test", zone)
			if e != nil {
				return e
			}
			if code != "" {
				reason = "Token 发送间隔未满 30 秒"
				if code == "token_daily" {
					reason = "Token 24 小时发送预算已用完"
				}
				return acAudit(tx, env, c.GetString("uname"), "test_restricted", zone, z.Version, now)
			}
		}
		q := tx.Exec("INSERT INTO ac_zone_test VALUES(?,?,?,?,'unknown') ON CONFLICT(env,zone) DO UPDATE SET version=excluded.version,at=excluded.at,state='unknown' WHERE at<=?", env, zone, z.Version, now, now-60)
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return errWBLimit
		}
		if err := tx.Exec("INSERT OR REPLACE INTO ac_test_binding VALUES(?,?,?,?)", env, zone, z.Version, acTestBinding(cfg)).Error; err != nil {
			return err
		}
		return acAudit(tx, env, c.GetString("uname"), "test_started", zone, z.Version, now)
	})
	if err != nil {
		wbError(c, err)
		return
	}
	if reason != "" {
		c.JSON(200, gin.H{"state": "restricted", "reason": reason})
		return
	}
	send := m.acSender
	if send == nil {
		send = sendMailWithContext
	}
	work, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	title := fmt.Sprintf("Monitor · %s · %s · 测试", acSafeName(env), acZoneTitles[zone])
	result := send(work, cfg, title, title+"\n这是本区投递测试，不代表发生真实业务事件。", wbID()+"@monitor.local")
	state := "accepted"
	switch {
	case errors.Is(result, errACBeforeSend) || errors.Is(result, errACRejected) || errors.Is(result, errACRetryRejected):
		state = "failed"
	case result != nil:
		state = "unknown"
	}
	err = m.wbWrite(context.WithoutCancel(ctx), func(tx *gorm.DB) error {
		if err := wbChanged(tx.Exec("UPDATE ac_zone_test SET state=? WHERE env=? AND zone=? AND version=? AND at=?", state, env, zone, in.Version, now)); err != nil {
			return err
		}
		return acAudit(tx, env, c.GetString("uname"), "test_"+state, zone, in.Version, now)
	})
	if err != nil {
		state = "unknown"
	}
	c.JSON(200, gin.H{"state": state})
}

func acTestBinding(c AlertConfig) string {
	return wbDigest("ac-test", fmt.Sprint(c.UpdatedAt), c.SMTPHost, fmt.Sprint(c.SMTPPort), c.SMTPUser, c.SMTPFrom, fmt.Sprint(c.SMTPSSL), c.Recipients)
}
