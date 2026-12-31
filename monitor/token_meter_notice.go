package monitor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/wneessen/go-mail"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	tokenMeterWindowSeconds = 15 * 60
	tokenMeterNoticeTTL     = 60 * 60
	tokenMeterDailyAttempts = 48
	tokenMeterPendingLimit  = 1024
	tokenMeterNoticeTarget  = "admins"
)

var errTokenMeterOutboxFull = errors.New("token notification queue full")

func tokenMeterNoticeID(parts ...string) string {
	data, _ := json.Marshal(parts)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func tokenMeterEventKey(o TokenMeterObservation) string {
	return tokenMeterNoticeID("billing_anomaly", o.SourceEpoch, strconv.FormatInt(o.ChannelID, 10), o.Model, o.MappedModel, o.GroupName, o.Protocol, o.Route)
}

func tokenMeterNoticeWindow(f TokenMeterFinding) TokenMeterEvent {
	ev := TokenMeterEvent{SourceEpoch: f.SourceEpoch, ChannelID: f.ChannelID, Model: f.Model}
	if f.ChannelID <= 0 || f.Model == "" {
		ev.SingleLogID = f.LogID
		ev.EventKey = tokenMeterNoticeID("billing_anomaly_incomplete", f.SourceEpoch, strconv.FormatInt(f.LogID, 10))
	} else {
		ev.EventKey = tokenMeterNoticeID("billing_anomaly_channel_model", f.SourceEpoch, strconv.FormatInt(f.ChannelID, 10), f.Model)
	}
	return ev
}

// Called in the same main-store transaction that replaces a finding. Repeated
// reads and sending retries never increase an event revision.
func markTokenMeterEvent(tx *gorm.DB, f TokenMeterFinding) error {
	if f.EventKey == "" {
		return errors.New("missing token event identity")
	}
	cluster := tokenMeterNoticeWindow(f)
	for _, ev := range []TokenMeterEvent{{EventKey: f.EventKey}, cluster} {
		ev.Revision, ev.Status, ev.FirstSeenAt, ev.LastSeenAt = 1, "dirty", f.PublishedAt, f.PublishedAt
		ev.WindowFrom, ev.WindowTo = f.OccurredAt-tokenMeterWindowSeconds+1, f.OccurredAt+1
		if err := upsertTokenMeterEvent(tx, ev); err != nil {
			return err
		}
	}
	return nil
}

func upsertTokenMeterEvent(tx *gorm.DB, ev TokenMeterEvent) error {
	return tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "event_key"}}, DoUpdates: clause.Assignments(map[string]any{
		"revision": gorm.Expr("revision+1"), "status": "dirty",
		"last_seen_at": gorm.Expr("MAX(last_seen_at,excluded.last_seen_at)"),
		"window_from":  gorm.Expr("MAX(window_from,excluded.window_from)"),
		"window_to":    gorm.Expr("MAX(window_to,excluded.window_to)"),
	})}).Create(&ev).Error
}

// Only recent legacy receipts can constrain this window. One indexed finding
// identifies the immutable dimensions of each detailed event even if its own
// group has not been reassessed yet. Keep sent receipts and in-flight leases;
// replace unsent payloads with the current cross-group facts.
func adoptTokenMeterLegacyNotices(tx *gorm.DB, ev TokenMeterEvent, now int64) error {
	legacy := tx.Model(&TokenMeterNotice{}).Where("event_key<>? AND target=? AND expires_at>?", ev.EventKey, tokenMeterNoticeTarget, now-tokenMeterNoticeTTL)
	if ev.SingleLogID > 0 {
		legacy = legacy.Where("event_key IN (SELECT event_key FROM token_meter_findings WHERE source_epoch=? AND log_id=? AND current=1)", ev.SourceEpoch, ev.SingleLogID)
	} else {
		legacy = legacy.Where("(?,?,?)=(SELECT source_epoch,channel_id,model FROM token_meter_findings f WHERE f.event_key=token_meter_notices.event_key LIMIT 1)", ev.SourceEpoch, ev.ChannelID, ev.Model)
	}
	if err := legacy.Session(&gorm.Session{}).Where("status IN ? AND expires_at>?", []string{"paused", "pending", "retry"}, now).
		Updates(map[string]any{"status": "superseded", "last_error": "notification_scope_revised"}).Error; err != nil {
		return err
	}
	return legacy.Session(&gorm.Session{}).Where("(status='sent' AND sent_at>?) OR (status IN ? AND expires_at>?)", now-tokenMeterNoticeTTL, []string{"uncertain", "sending"}, now).Update("event_key", ev.EventKey).Error
}

type tokenMeterNoticeSummary struct {
	Epoch                  string                     `json:"source_epoch,omitempty"`
	ChannelID              int64                      `json:"channel_id,omitempty"`
	Model                  string                     `json:"model,omitempty"`
	Requests               int                        `json:"requests"`
	Customers              int                        `json:"known_customers"`
	Truncated              bool                       `json:"truncated,omitempty"`
	WalletUSD              string                     `json:"wallet_usd"`
	UnknownMoney           int                        `json:"unknown_money"`
	Correlated             int                        `json:"correlated"`
	Weak                   int                        `json:"weak"`
	Cache                  int                        `json:"cache"`
	Gap                    bool                       `json:"telemetry_gap,omitempty"`
	Reason                 string                     `json:"reason,omitempty"`
	SingleStrong           bool                       `json:"strong_attention"`
	Direct                 bool                       `json:"direct_attention"`
	MaximumMultiple        string                     `json:"observed_input_multiple,omitempty"`
	DirectRows             int                        `json:"known_formula_rows"`
	DirectUSD              string                     `json:"signed_formula_delta_usd,omitempty"`
	EstimatedRows          int                        `json:"known_estimate_rows"`
	Estimates              []tokenMeterNoticeEstimate `json:"estimates_by_method,omitempty"`
	UnknownEstimateMethods int                        `json:"unknown_estimate_methods,omitempty"`
}

type tokenMeterNoticeEstimate struct {
	Method  string `json:"method"`
	Subject string `json:"subject"`
	Unit    string `json:"unit"`
	Scale   int64  `json:"quota_per_unit"`
	Count   int    `json:"count"`
	Low     string `json:"low_quota"`
	High    string `json:"high_quota"`
}

func tokenMeterAttentionUSD(v float64, fallback int64) *big.Rat {
	if v > 0 && v <= 1000000000 {
		if r, ok := new(big.Rat).SetString(strconv.FormatFloat(v, 'f', -1, 64)); ok {
			return r
		}
	}
	return big.NewRat(fallback, 1)
}

func tokenMeterWallet(f TokenMeterFinding, quota *int64) *big.Rat {
	if f.Subject != "wallet" || f.Unit != "quota" || f.QuotaPerUnit == nil || *f.QuotaPerUnit <= 0 || quota == nil {
		return nil
	}
	return big.NewRat(*quota, *f.QuotaPerUnit)
}

type tokenMeterNoticeRule struct{ Code, Status, Level string }
type tokenMeterNoticeTrigger struct{ kind, severity string }

// Within a severity, compare against the last delivered summary. Doubling a
// qualifying cluster or newly meeting the single strong evidence threshold
// permits another notice. Duplicated input and pending SMTP retries do not.
func tokenMeterNoticeEscalated(ev TokenMeterEvent, last TokenMeterNotice, tr tokenMeterNoticeTrigger) bool {
	if last.Severity != tr.severity || last.Revision >= ev.Revision {
		return false
	}
	var frozen struct{ SummaryJSON string }
	var before, after tokenMeterNoticeSummary
	if json.Unmarshal([]byte(last.PayloadJSON), &frozen) != nil || json.Unmarshal([]byte(frozen.SummaryJSON), &before) != nil || json.Unmarshal([]byte(ev.SummaryJSON), &after) != nil {
		return false
	}
	n1, n2 := 0, 0
	switch tr.kind {
	case "input":
		if !before.SingleStrong && after.SingleStrong {
			return true
		}
		n1, n2 = before.Correlated+before.Weak, after.Correlated+after.Weak
	case "formula":
		n1, n2 = before.DirectRows, after.DirectRows
	case "cache":
		n1, n2 = before.Cache, after.Cache
	}
	return n1 > 0 && n2 >= max(5, 2*n1)
}

// Read the current contribution for each source identity, including separate
// equal quota amounts. Cap the local evidence scan; a bounded prefix can
// trigger a positive threshold but cannot certify a complete total.
func (m *Monitor) tokenMeterEventSummary(tx *gorm.DB, ev TokenMeterEvent) (tokenMeterNoticeSummary, []tokenMeterNoticeTrigger, error) {
	const maxSamples = 512
	var rows []struct {
		TokenMeterFinding
		InputMultiple string
		LossMethod    string
	}
	query := tx.Model(&TokenMeterFinding{}).Where("current=1 AND risk=1 AND occurred_at>=? AND occurred_at<?", ev.WindowFrom, ev.WindowTo)
	switch {
	case ev.SourceEpoch == "":
		query = query.Where("event_key=?", ev.EventKey)
	case ev.SingleLogID > 0:
		query = query.Where("source_epoch=? AND log_id=?", ev.SourceEpoch, ev.SingleLogID)
	default:
		query = query.Where("source_epoch=? AND channel_id=? AND model=?", ev.SourceEpoch, ev.ChannelID, ev.Model)
	}
	err := query.Select("source_epoch,channel_id,model,user_id,rules_json,actual_quota,quota_per_unit,unit,subject,formula_delta,estimate_low,estimate_high,CASE WHEN json_valid(evidence_json) THEN json_extract(evidence_json,'$.assessment.input_multiple') END AS input_multiple,CASE WHEN json_valid(evidence_json) THEN json_extract(evidence_json,'$.assessment.loss_method') END AS loss_method").
		Order("occurred_at DESC,log_id DESC").Limit(maxSamples + 1).Find(&rows).Error
	var s tokenMeterNoticeSummary
	if err != nil {
		return s, nil, err
	}
	if len(rows) > maxSamples {
		rows = rows[:maxSamples]
		s.Truncated = true
	}
	// Use a decimal ratio for the independently configurable money threshold.
	single := tokenMeterAttentionUSD(m.cfg.TokenMeterSingleUSD, 1)
	total, weakSum, cacheSum, maxRatio := new(big.Rat), new(big.Rat), new(big.Rat), new(big.Rat)
	direct := new(big.Rat)
	var estimates []tokenMeterResultRow
	users := map[int64]bool{}
	for _, f := range rows {
		s.Requests++
		s.ChannelID = f.ChannelID
		s.Epoch = f.SourceEpoch
		s.Model, _ = cwBusinessLabel(f.Model, 128)
		if f.UserID > 0 {
			users[f.UserID] = true
		}
		money := tokenMeterWallet(f.TokenMeterFinding, f.ActualQuota)
		if money != nil {
			total.Add(total, money)
		} else {
			s.UnknownMoney++
		}
		if delta := tokenMeterWallet(f.TokenMeterFinding, f.FormulaDelta); delta != nil && delta.Sign() != 0 {
			direct.Add(direct, delta)
			s.DirectRows++
		}
		if f.EstimateLow != nil || f.EstimateHigh != nil {
			estimates = append(estimates, tokenMeterResultRow{Risk: true, EstimateLow: f.EstimateLow, EstimateHigh: f.EstimateHigh, Subject: f.Subject, Unit: f.Unit, QuotaPerUnit: f.QuotaPerUnit, LossMethod: f.LossMethod})
		}
		var rules []tokenMeterNoticeRule
		if err := json.Unmarshal([]byte(f.RulesJSON), &rules); err != nil {
			return s, nil, errors.New("invalid frozen token rule projection")
		}
		var correlated, weak, cache bool
		for _, r := range rules {
			if r.Status != "hit" {
				continue
			}
			switch r.Code {
			case "input_amplification":
				correlated = r.Level == "correlated" || r.Level == "exact"
				weak = r.Level == "inferred"
				if correlated && money != nil && money.Cmp(single) >= 0 {
					s.SingleStrong = true
				}
			case "cache_structure":
				cache = true
			case "price_difference":
				if delta := tokenMeterWallet(f.TokenMeterFinding, f.FormulaDelta); r.Level == "exact" && delta != nil && new(big.Rat).Abs(delta).Cmp(single) >= 0 {
					s.Direct = true
				}
			}
		}
		if correlated {
			s.Correlated++
		}
		if weak {
			s.Weak++
			if money != nil {
				weakSum.Add(weakSum, money)
			}
		}
		if cache {
			s.Cache++
			if money != nil {
				cacheSum.Add(cacheSum, money)
			}
		}
		if len(f.InputMultiple) <= 128 && !strings.ContainsAny(f.InputMultiple, "eEpP") {
			if ratio, ok := new(big.Rat).SetString(f.InputMultiple); ok && ratio.Cmp(maxRatio) > 0 {
				maxRatio = ratio
			}
		}
	}
	s.Customers = len(users)
	s.WalletUSD = total.FloatString(6)
	if s.DirectRows > 0 {
		s.DirectUSD = direct.FloatString(6)
	}
	s.addNoticeEstimates(estimates)
	if maxRatio.Sign() > 0 {
		s.MaximumMultiple = maxRatio.FloatString(2)
	}
	return s, m.tokenMeterNoticeTriggers(s, weakSum, cacheSum), nil
}

// addNoticeEstimates totals the per-row loss estimates in a stable order.
func (s *tokenMeterNoticeSummary) addNoticeEstimates(estimates []tokenMeterResultRow) {
	sums, missing, calc := collectTokenMeterAmounts(estimates)
	s.UnknownEstimateMethods = missing[tokenEstimate+":loss_method_unrecorded_or_unsupported"]
	s.EstimatedRows = calc[tokenEstimate]
	for _, key := range slices.Sorted(maps.Keys(sums)) {
		sum := sums[key]
		s.Estimates = append(s.Estimates, tokenMeterNoticeEstimate{Method: sum.Method, Subject: sum.Subject, Unit: sum.Unit, Scale: sum.Scale, Count: sum.Count, Low: sum.Low.String(), High: sum.High.String()})
	}
}

// tokenMeterNoticeTriggers maps a summary to its notice severities.
func (m *Monitor) tokenMeterNoticeTriggers(s tokenMeterNoticeSummary, weakSum, cacheSum *big.Rat) []tokenMeterNoticeTrigger {
	var triggers []tokenMeterNoticeTrigger
	if s.Direct {
		triggers = append(triggers, tokenMeterNoticeTrigger{"formula", "SEV2"})
	}
	if s.SingleStrong || s.Correlated >= 3 {
		triggers = append(triggers, tokenMeterNoticeTrigger{"input", "SEV2"})
	} else if s.Weak >= 5 && weakSum.Cmp(tokenMeterAttentionUSD(m.cfg.TokenMeterClusterUSD, 5)) >= 0 {
		triggers = append(triggers, tokenMeterNoticeTrigger{"input", "SEV3"})
	}
	if s.Cache >= 3 && cacheSum.Cmp(tokenMeterAttentionUSD(m.cfg.TokenMeterCacheUSD, 5)) >= 0 {
		triggers = append(triggers, tokenMeterNoticeTrigger{"cache", "SEV3"})
	}
	return triggers
}

func stageTokenMeterNotice(tx *gorm.DB, ev TokenMeterEvent, tr tokenMeterNoticeTrigger, now int64, enabled bool) error {
	if ev.WindowTo+tokenMeterNoticeTTL <= now {
		return nil
	}
	scope := tx.Model(&TokenMeterNotice{}).Where("event_key=? AND target=? AND kind=?", ev.EventKey, tokenMeterNoticeTarget, tr.kind)
	compatible := []string{tr.severity}
	if tr.severity == "SEV3" {
		compatible = append(compatible, "SEV2")
	}
	var n int64
	if err := scope.Session(&gorm.Session{}).Where("severity IN ? AND status IN ? AND expires_at>?", compatible, []string{"pending", "paused", "retry", "uncertain", "sending"}, now).Count(&n).Error; err != nil || n > 0 {
		return err
	}
	var sent []TokenMeterNotice
	if err := scope.Session(&gorm.Session{}).Where("severity IN ? AND status='sent' AND sent_at>?", compatible, now-3600).Order("sent_at DESC,revision DESC").Limit(1).Find(&sent).Error; err != nil {
		return err
	}
	if len(sent) > 0 && !tokenMeterNoticeEscalated(ev, sent[0], tr) {
		return nil
	}
	if err := tx.Model(&TokenMeterNotice{}).Where("status IN ?", []string{"pending", "paused", "retry", "uncertain", "sending"}).Count(&n).Error; err != nil {
		return err
	}
	if n >= tokenMeterPendingLimit {
		return errTokenMeterOutboxFull
	}
	status := "pending"
	if !enabled {
		status = "paused"
	}
	payload, err := json.Marshal(struct {
		WindowFrom, WindowTo int64
		SummaryJSON          string
	}{ev.WindowFrom, ev.WindowTo, ev.SummaryJSON})
	if err != nil {
		return err
	}
	row := TokenMeterNotice{ID: tokenMeterNoticeID(ev.EventKey, strconv.FormatInt(ev.Revision, 10), tokenMeterNoticeTarget, tr.kind, tr.severity), EventKey: ev.EventKey,
		Revision: ev.Revision, Target: tokenMeterNoticeTarget, Kind: tr.kind, Severity: tr.severity, Status: status, CreatedAt: now, NextRetryAt: now, ExpiresAt: min(ev.WindowTo+tokenMeterNoticeTTL, now+tokenMeterNoticeTTL), PayloadJSON: string(payload)}
	return tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row).Error
}

func (m *Monitor) stageTokenMeterEvents(ctx context.Context, now int64, enabled bool) error {
	db := m.tokenMeterStore().WithContext(ctx)
	var events []TokenMeterEvent
	if err := db.Where("status='dirty'").Order("last_seen_at,event_key").Limit(12).Find(&events).Error; err != nil {
		return err
	}
	for _, ev := range events {
		if err := m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
			s, triggers, err := m.tokenMeterEventSummary(tx, ev)
			if err != nil {
				return err
			}
			status, severity := "watch", "watch"
			if s.Requests == 0 {
				status = "clear"
			}
			for _, tr := range triggers {
				status = "active"
				if severity != "SEV2" {
					severity = tr.severity
				}
			}
			data, err := json.Marshal(s)
			if err != nil {
				return err
			}
			q := tx.Model(&TokenMeterEvent{}).Where("event_key=? AND revision=? AND status='dirty'", ev.EventKey, ev.Revision).
				Updates(map[string]any{"status": status, "severity": severity, "summary_json": string(data)})
			if q.Error != nil || q.RowsAffected != 1 {
				return q.Error
			}
			ev.SummaryJSON = string(data)
			if ev.SourceEpoch == "" {
				return nil
			}
			if err := adoptTokenMeterLegacyNotices(tx, ev, now); err != nil {
				return err
			}
			// A correction can retract the only fact that justified a pending mail.
			obsolete := tx.Model(&TokenMeterNotice{}).Where("event_key=? AND status IN ?", ev.EventKey, []string{"pending", "paused", "retry", "uncertain"})
			for _, tr := range triggers {
				obsolete = obsolete.Where("NOT (kind=? AND severity=?)", tr.kind, tr.severity)
			}
			if err := obsolete.Updates(map[string]any{"status": "superseded", "last_error": "evidence_revised"}).Error; err != nil {
				return err
			}
			for _, tr := range triggers {
				if err := stageTokenMeterNotice(tx, ev, tr, now, enabled); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func tokenMeterNoticeBody(consoleURL string, ev TokenMeterEvent, n TokenMeterNotice) (string, error) {
	if err := json.Unmarshal([]byte(n.PayloadJSON), &ev); err != nil {
		return "", err
	}
	var s tokenMeterNoticeSummary
	if err := json.Unmarshal([]byte(ev.SummaryJSON), &s); err != nil {
		return "", err
	}
	params := url.Values{"tab": {"anomalies"}, "view": {"token"}, "token_event": {ev.EventKey}, "token_epoch": {s.Epoch}, "token_from": {strconv.FormatInt(ev.WindowFrom, 10)}, "token_to": {strconv.FormatInt(ev.WindowTo, 10)}}
	base := "/"
	if u, err := url.Parse(strings.TrimSpace(consoleURL)); err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.RawQuery == "" && !u.ForceQuery && u.Fragment == "" {
		base = strings.TrimSuffix(u.String(), "/") + "/"
	}
	link := base + "#" + params.Encode()
	if s.Gap {
		return fmt.Sprintf("Token 计量来源覆盖有缺口：%s。采集水位和积压见 Monitor。\n%s", s.Reason, link), nil
	}
	multiple := s.MaximumMultiple
	if multiple == "" {
		multiple = "缺少可比参考"
	}
	accounting := "当前样本无可列示的钱包公式差额或对照估算。"
	if s.DirectRows+len(s.Estimates) > 0 {
		accounting = ""
		if s.DirectRows > 0 {
			accounting += fmt.Sprintf("历史公式的有符号差额 %s USD（%d 条）。", s.DirectUSD, s.DirectRows)
		}
		for _, e := range s.Estimates {
			accounting += fmt.Sprintf("对照估算 %s（%s/%s，每单位 %d），%s 至 %s %s（%d 条）。", e.Method, e.Subject, e.Unit, e.Scale, e.Low, e.High, e.Unit, e.Count)
		}
	}
	missing := s.UnknownEstimateMethods
	if len(s.Estimates) == 0 {
		missing += s.EstimatedRows
	} // Old frozen messages lack a method breakdown.
	if missing > 0 {
		accounting += fmt.Sprintf("有 %d 条区间缺少已支持的冻结算法，无法合计。", missing)
	}
	return fmt.Sprintf("疑似计量或计费结构异常，需核查。\n北京时间 %s 至 %s，左闭右开。\n渠道 %d，模型 %s，规则 %s，严重度 %s。样本 %d，已知客户 %d，相关对照 %d，推断线索 %d，缓存变化 %d。已知站内钱包涉及消费 %s USD，单位或价格缺失 %d 条，观测最大输入倍数 %s。%s范围截断 %t。供应商实际扣账须另行核对。\n%s",
		time.Unix(ev.WindowFrom, 0).In(cstLocation).Format(time.DateTime), time.Unix(ev.WindowTo, 0).In(cstLocation).Format(time.DateTime), s.ChannelID, s.Model, n.Kind, n.Severity, s.Requests, s.Customers, s.Correlated, s.Weak, s.Cache, s.WalletUSD, s.UnknownMoney, multiple, accounting, s.Truncated, link), nil
}

func tokenMeterMailAttemptStatus(err error) (string, string) {
	if err == nil {
		return "sent", ""
	}
	var smtpErr *mail.SendError
	if errors.As(err, &smtpErr) {
		switch smtpErr.Reason {
		case mail.ErrSMTPDataClose, mail.ErrSMTPReset, mail.ErrWriteContent, mail.ErrAmbiguous:
			if smtpErr.ErrorCode() == 0 {
				return "uncertain", "smtp_outcome_unknown"
			}
		}
		return "retry", "smtp_rejected"
	}
	// Dial/TLS/auth failures happen before DATA. A connection close error can
	// follow acceptance and cannot prove that the relay did not deliver.
	if strings.Contains(err.Error(), "failed to close connection:") || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return "uncertain", "smtp_outcome_unknown"
	}
	return "retry", "smtp_failed"
}

// A source that fails repeatedly or stops advancing has a distinct event.
// Reference cold start alone never enters this lane.
func (m *Monitor) stageTokenMeterGaps(ctx context.Context, now int64, enabled bool) error {
	var states []TokenMeterState
	db := m.tokenMeterStore().WithContext(ctx)
	epoch := strings.TrimSpace(m.cfg.UsageFactsHistorySourceEpoch)
	if err := db.Where("source_epoch=? AND task IN ?", epoch, []string{"live", "ingest", "assess", "repair"}).Find(&states).Error; err != nil {
		return err
	}
	// Startup must be observable even when no source worker was able to
	// create a cursor. Carry the established gap through the same grace and
	// successful recovery path as ordinary source tasks.
	config := TokenMeterState{Task: "source_configuration"}
	if epoch == "" {
		config.Error, config.LastFailure = "source_epoch_missing", now
	} else {
		startup := TokenMeterState{Task: "source_startup", SourceEpoch: epoch}
		started := false
		for _, s := range states {
			if (s.Task == "live" || s.Task == "ingest") && (s.LastSuccess > 0 || s.LastFailure > 0) {
				started = true
			}
		}
		if !started {
			startup.Error, startup.LastFailure = "source_not_started", now
		}
		states = append(states, startup)
	}
	states = append(states, config)
	for _, s := range states {
		key := tokenMeterNoticeID("telemetry_gap", s.SourceEpoch, s.Task)
		failed := s.Error != "" && s.Error != "source_wait" && s.LastFailure >= s.LastSuccess
		lagged := s.Task != "repair" && s.Through > 0 && now-s.Through > 1800
		if !failed && !lagged {
			if err := m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
				q := tx.Model(&TokenMeterEvent{}).Where("event_key=? AND status <> 'clear'", key).Updates(map[string]any{"status": "clear", "severity": "watch"})
				if q.Error != nil || q.RowsAffected == 0 {
					return q.Error
				}
				return tx.Model(&TokenMeterNotice{}).Where("event_key=? AND status IN ?", key, []string{"pending", "paused", "retry", "uncertain"}).
					Updates(map[string]any{"status": "superseded", "last_error": "source_recovered"}).Error
			}); err != nil {
				return err
			}
			continue
		}
		if err := m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
			var ev TokenMeterEvent
			err := tx.Where("event_key=?", key).Take(&ev).Error
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			if ev.EventKey == "" || ev.Status == "clear" || (ev.Status == "watch" && now-ev.LastSeenAt > 120) {
				ev = TokenMeterEvent{EventKey: key, FirstSeenAt: now, Revision: ev.Revision, WindowFrom: now}
			}
			ev.LastSeenAt, ev.WindowTo = now, now+1
			reason := "source_lag"
			if failed {
				reason = "source_failed"
				if s.Task == "source_configuration" || s.Task == "source_startup" {
					reason = s.Error
				}
			}
			summary, _ := json.Marshal(tokenMeterNoticeSummary{Epoch: s.SourceEpoch, Gap: true, Reason: reason})
			ev.Status, ev.Severity, ev.SummaryJSON = "watch", "watch", string(summary)
			if now-ev.FirstSeenAt >= 300 {
				ev.Status, ev.Severity = "active", "SEV3"
			}
			// A fixed ten-minute evaluation bucket permits sustained incidents
			// to become eligible again after the successful-notice cooldown.
			ev.Revision = max(ev.Revision, now/600+1)
			if err := tx.Save(&ev).Error; err != nil {
				return err
			}
			if ev.Status == "active" {
				return stageTokenMeterNotice(tx, ev, tokenMeterNoticeTrigger{"telemetry_gap", "SEV3"}, now, enabled)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func boundedTokenMeterNotices(tx *gorm.DB, condition string, args ...any) *gorm.DB {
	ids := tx.Model(&TokenMeterNotice{}).Select("id").Where(condition, args...).Order("next_retry_at,id").Limit(32)
	return tx.Model(&TokenMeterNotice{}).Where("id IN (?)", ids)
}

func tokenMeterNoticeClaim(tx *gorm.DB, now int64, enabled bool) (TokenMeterNotice, error) {
	return tokenMeterNoticeClaimWith(tx, tx, now, enabled)
}

// tokenMeterNoticeClaimWith claims one notice in tx and keeps the attempt
// budget in the main store's alert log. With separate stores the attempt is
// recorded before tx commits: a failed commit can only overcount the budget.
func tokenMeterNoticeClaimWith(tx, main *gorm.DB, now int64, enabled bool) (TokenMeterNotice, error) {
	var n TokenMeterNotice
	// If a process died in SMTP, acceptance is unknown. A later owner must
	// preserve that distinction and reuse the exact same Message-ID.
	q := boundedTokenMeterNotices(tx, "status='sending' AND lease_until<=?", now).
		Updates(map[string]any{"status": "uncertain", "last_error": "delivery_interrupted", "lease_owner": "", "lease_until": 0, "next_retry_at": now + 60})
	if q.Error != nil {
		return n, q.Error
	}
	active := []string{"pending", "retry", "paused", "uncertain"}
	q = boundedTokenMeterNotices(tx, "status IN ? AND (expires_at<=? OR attempts>=5)", active, now).
		Updates(map[string]any{"status": "failed", "last_error": gorm.Expr("CASE WHEN attempts>=5 THEN 'attempt_budget_exhausted' ELSE 'delivery_window_expired' END")})
	if q.Error != nil {
		return n, q.Error
	}
	if !enabled {
		// Keep retry/uncertain provenance when SMTP is paused.
		q = boundedTokenMeterNotices(tx, "status IN ?", []string{"pending", "retry"}).Update("status", "paused")
		return n, q.Error
	}
	var attempts int64
	logs := main.Model(&AlertLog{}).Where("kind=?", "token_meter_attempt")
	if err := logs.Session(&gorm.Session{}).Where("ts>?", now-86400).Count(&attempts).Error; err != nil || attempts >= tokenMeterDailyAttempts {
		return n, err
	}
	if err := logs.Session(&gorm.Session{}).Where("ts>?", now-tokenAttemptSpacing).Count(&attempts).Error; err != nil || attempts > 0 {
		return n, err
	}
	var ready []TokenMeterNotice
	// Don't send on an obsolete summary that hasn't yet processed a revision.
	err := tx.Where("status IN ? AND next_retry_at<=? AND expires_at>? AND attempts<5 AND EXISTS (SELECT 1 FROM token_meter_events e WHERE e.event_key=token_meter_notices.event_key AND e.status='active')", active, now, now).
		Order("next_retry_at,id").Limit(1).Find(&ready).Error
	if err != nil || len(ready) == 0 {
		return n, err
	}
	n = ready[0]
	owned, err := acOwnedWindow(main, n)
	if err != nil {
		return TokenMeterNotice{}, err
	}
	if owned {
		return TokenMeterNotice{}, tx.Model(&TokenMeterNotice{}).Where("id=? AND status=? AND attempts=?", n.ID, n.Status, n.Attempts).Updates(map[string]any{"status": "superseded", "last_error": "alert_center_owner"}).Error
	}
	// With a split store the main database has a different writer. The
	// conditional INSERT serializes us with the alert center there too.
	if reason, _, err := reserveTokenAttempt(main, now, n.EventKey, n.ID); err != nil || reason != "" {
		return TokenMeterNotice{}, err
	}
	owner := randomSecret()
	q = tx.Model(&TokenMeterNotice{}).Where("id=? AND status=? AND attempts=?", n.ID, n.Status, n.Attempts).
		Updates(map[string]any{"status": "sending", "attempts": n.Attempts + 1, "lease_owner": owner, "lease_until": now + 60})
	if q.Error != nil || q.RowsAffected != 1 {
		return TokenMeterNotice{}, q.Error
	}
	n.Attempts++
	n.LeaseOwner = owner
	return n, nil
}

func finishTokenMeterNotice(tx *gorm.DB, n TokenMeterNotice, status, reason string, now int64) error {
	return finishTokenMeterNoticeWith(tx, tx, n, status, reason, now)
}

func finishTokenMeterNoticeWith(tx, main *gorm.DB, n TokenMeterNotice, status, reason string, now int64) error {
	patch := map[string]any{"status": status, "last_error": reason, "lease_owner": "", "lease_until": 0}
	if status == "sent" {
		patch["sent_at"] = now
	} else if n.Attempts >= 5 {
		patch["status"] = "failed"
		patch["last_error"] = reason + "_exhausted"
	} else {
		delay := [...]int64{60, 180, 600, 1800}
		patch["next_retry_at"] = now + delay[n.Attempts-1]
	}
	q := tx.Model(&TokenMeterNotice{}).Where("id=? AND status='sending' AND lease_owner=? AND attempts=?", n.ID, n.LeaseOwner, n.Attempts).Updates(patch)
	if q.Error != nil || q.RowsAffected != 1 {
		return q.Error
	}
	return main.Create(&AlertLog{Ts: now, Kind: "token_meter_" + status, Target: n.EventKey, Detail: n.ID}).Error
}

func (m *Monitor) runTokenMeterDelivery(ctx context.Context, now time.Time) error {
	return m.tokenMeterDeliver(ctx, now, sendMailWithContext)
}

func (m *Monitor) tokenMeterDeliver(ctx context.Context, now time.Time, send func(context.Context, AlertConfig, string, string, string) error) error {
	cfg := m.loadAlertConfig()
	enabled := m.cfg.TokenMeterEnabled && m.cfg.TokenMeterEmailEnabled && !m.cfg.AlertsDisabled && cfg.Enabled && cfg.SMTPHost != "" && len(recipientList(cfg.Recipients)) > 0
	ts := now.Unix()
	var stageErr error
	if m.cfg.TokenMeterEnabled {
		stageErr = retryUpstreamLocalStore(ctx, func() error { return m.stageTokenMeterEvents(ctx, ts, enabled) })
		if stageErr != nil && !errors.Is(stageErr, errTokenMeterOutboxFull) {
			return stageErr
		}
		if err := retryUpstreamLocalStore(ctx, func() error { return m.stageTokenMeterGaps(ctx, ts, enabled) }); err != nil {
			if !errors.Is(err, errTokenMeterOutboxFull) {
				return err
			}
			stageErr = err
		}
	}
	var n TokenMeterNotice
	var ev TokenMeterEvent
	db := m.tokenMeterStore().WithContext(ctx)
	err := retryUpstreamLocalStore(ctx, func() error {
		return db.Transaction(func(tx *gorm.DB) error {
			var err error
			n, err = tokenMeterNoticeClaimWith(tx, m.tokenMeterMainTx(tx), ts, enabled)
			if err != nil || n.ID == "" {
				return err
			}
			return tx.Where("event_key=?", n.EventKey).Take(&ev).Error
		})
	})
	if err != nil || n.ID == "" {
		return errors.Join(stageErr, err)
	}
	body, err := tokenMeterNoticeBody(m.cfg.TokenMeterConsoleURL, ev, n)
	if err == nil {
		sendCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err = send(sendCtx, cfg, "[Monitor] Token 计量风险 "+n.Severity, body, "token-meter-"+n.ID+"@monitor.invalid")
		cancel()
	}
	status, reason := tokenMeterMailAttemptStatus(err)
	// After external acceptance commit the result even if the worker has
	// just been cancelled. Failure to commit leaves the lease recoverable.
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return errors.Join(stageErr, retryUpstreamLocalStore(finishCtx, func() error {
		return m.tokenMeterStore().WithContext(finishCtx).Transaction(func(tx *gorm.DB) error {
			return finishTokenMeterNoticeWith(tx, m.tokenMeterMainTx(tx), n, status, reason, ts)
		})
	}))
}

const tokenAttemptSpacing = 30

// A single SQLite statement checks both rolling windows under the main
// store's write lock. Attempts are never refunded on SMTP errors or loss of
// acknowledgement. An aggregate has one reservation, independent of its size.
func reserveTokenAttempt(main *gorm.DB, now int64, target, detail string) (string, int64, error) {
	q := main.Exec(`INSERT INTO alert_logs(ts,kind,target,detail)
	SELECT ?,'token_meter_attempt',?,?
	WHERE NOT EXISTS(SELECT 1 FROM alert_logs WHERE kind='token_meter_attempt' AND ts>?)
	AND (SELECT count(*) FROM (SELECT 1 FROM alert_logs WHERE kind='token_meter_attempt' AND ts>? LIMIT ?))<?`,
		now, target, detail, now-tokenAttemptSpacing, now-86400, tokenMeterDailyAttempts, tokenMeterDailyAttempts)
	if q.Error != nil || q.RowsAffected == 1 {
		return "", 0, q.Error
	}
	var a []int64
	if err := main.Model(&AlertLog{}).Where("kind='token_meter_attempt' AND ts>?", now-86400).Order("ts DESC").Limit(tokenMeterDailyAttempts).Pluck("ts", &a).Error; err != nil {
		return "", 0, err
	}
	if len(a) == tokenMeterDailyAttempts {
		return "token_daily", max(a[0]+tokenAttemptSpacing, a[len(a)-1]+86400), nil
	}
	next := now + tokenAttemptSpacing
	if len(a) > 0 {
		next = max(now+1, a[0]+tokenAttemptSpacing)
	}
	return "token_spacing", next, nil
}
