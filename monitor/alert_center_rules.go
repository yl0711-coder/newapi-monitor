package monitor

import (
	"encoding/json"
	"gorm.io/gorm"
	"slices"
	"strconv"
	"strings"
	"time"
)

type acCondition struct {
	Kind, Scope, Group, Model, Category, Channel, Severity string
	Window, Threshold, Confirm                             int
	Inclusive                                              bool
}
type acRule struct {
	Zone string `json:"Zone,omitempty"`
	acCondition
	Baseline                               int64
	BaselineEpoch                          string
	ID, Name, Receiver, Reason             string
	Version, Condition, Effective, Updated int64
	Enabled, Notify, Recovery              bool
	Cooldown, Reminder, Aggregate          int
	SilentFrom, SilentTo                   int64
}
type acReceiver struct {
	ID, Name, Recipients string
	Version              int64
	Active               bool
}

func acKinds() []string { return []string{"errors", "spend", "balance", "pause", "token"} }
func acAllowed(scope, item string) bool {
	return scope == "*" || slices.Contains(strings.Split(scope, ","), item)
}
func validateRule(r acRule) error {
	if !acValidBinding(r) {
		return errWBInvalid
	}
	if (r.Kind != "stability" && !slices.Contains(acKinds(), r.Kind)) || !sdSafeLabel(r.Name) || r.Reason != "" && !sdSafeLabel(r.Reason) || r.Scope == "" || len(r.Scope) > 1000 || r.Confirm < 1 || r.Confirm > 20 || r.Cooldown < 0 || r.Cooldown > 10080 || r.Reminder < 0 || r.Reminder > 43200 || r.Aggregate < 0 || r.Aggregate > 3600 {
		return errWBInvalid
	}
	if r.SilentFrom < 0 || r.SilentTo < 0 || r.SilentTo != 0 && r.SilentTo <= r.SilentFrom || r.SilentTo == 0 && r.SilentFrom != 0 {
		return errWBInvalid
	}
	if r.Notify && r.Receiver == "" || r.Reminder != 0 && r.Reminder < r.Cooldown {
		return errWBInvalid
	}
	if r.Kind == "errors" && (r.Window < 1 || r.Window > 60 || r.Threshold < 1 || r.Threshold > 1000000 || !slices.Contains([]string{"customer", "model", "channel", "category", "rank"}, r.Group)) {
		return errWBInvalid
	}
	if r.Kind == "token" && r.Confirm != 1 {
		return errWBInvalid
	}
	for _, s := range []string{r.Model, r.Category, r.Channel, r.Severity} {
		if len(s) > 100 || strings.ContainsAny(s, "\r\n<>") {
			return errWBInvalid
		}
	}
	if r.Channel != "" {
		if n, e := strconv.ParseInt(r.Channel, 10, 64); e != nil || n <= 0 {
			return errWBInvalid
		}
	}
	if r.Scope != "*" {
		for _, s := range strings.Split(r.Scope, ",") {
			if r.Kind == "pause" {
				if !sdLabel.MatchString(s) {
					return errWBInvalid
				}
				continue
			}
			if n, e := strconv.ParseInt(s, 10, 64); e != nil || n <= 0 || strconv.FormatInt(n, 10) != s {
				return errWBInvalid
			}
		}
	}
	return nil
}
func acReadRule(db *gorm.DB, env, id string) (acRule, error) {
	var row struct{ Body string }
	if err := db.Table("ac_rule").Where("env=? AND id=?", env, id).Take(&row).Error; err != nil {
		return acRule{}, err
	}
	var r acRule
	err := json.Unmarshal([]byte(row.Body), &r)
	return r, err
}
func acReceiverFor(db *gorm.DB, env, id string) (acReceiver, error) {
	if id == "global" {
		// A change to the legacy list must invalidate queued mail, even
		// though AlertConfig does not have a revision counter.
		var cfg struct{ Recipients string }
		if err := db.Model(&AlertConfig{}).Select("recipients").Where("id=1").Scan(&cfg).Error; err != nil {
			return acReceiver{}, err
		}
		v, err := strconv.ParseInt(wbDigest("ac-recipients-v1", env, cfg.Recipients)[:15], 16, 64)
		return acReceiver{ID: id, Name: "原有全局收件组", Version: v, Active: true}, err
	}
	var rec acReceiver
	err := db.Table("ac_receiver_group").Where("env=? AND id=? AND active=1", env, id).Take(&rec).Error
	return rec, err
}
func acAudit(tx *gorm.DB, env, actor, action, id string, v, now int64) error {
	return tx.Exec("INSERT INTO ac_audit VALUES(?,?,?,?,?,?,?)", wbID(), env, actor, action, id, v, now).Error
}
func acSaveRule(tx *gorm.DB, env, actor string, r acRule, now int64, source ...string) (acRule, error) {
	return acSaveRuleOn(tx, tx, env, actor, r, now, source...)
}

func (m *Monitor) acSaveRule(tx *gorm.DB, env, actor string, r acRule, now int64, source string) (acRule, error) {
	meter := tx
	if r.Kind == "token" && m.tokenMeterDB != nil && m.tokenMeterDB != m.storeDB {
		if m.tokenMeterMigrating.Load() {
			return r, errWBConflict
		}
		meter = m.tokenMeterDB.WithContext(tx.Statement.Context)
	}
	return acSaveRuleOn(tx, meter, env, actor, r, now, source)
}

func acSaveRuleOn(tx, meter *gorm.DB, env, actor string, r acRule, now int64, source ...string) (acRule, error) {
	if err := validateRule(r); err != nil {
		return r, err
	}
	if r.Notify {
		if _, err := acReceiverFor(tx, env, r.Receiver); err != nil {
			return r, errWBInvalid
		}
	}
	reset := r.ID == ""
	r.Updated = now
	if r.ID == "" {
		if r.Version != 0 {
			return r, errWBConflict
		}
		var count int64
		if err := tx.Table("ac_rule").Where("env=? AND coalesce(json_extract(body,'$.Zone'),'')=''", env).Count(&count).Error; err != nil {
			return r, err
		}
		if r.Zone == "" && count >= 50 {
			return r, errWBLimit
		}
		r.ID = wbID()
		r.Condition = 1
		r.Effective = now
	} else {
		current, err := acReadRule(tx, env, r.ID)
		if err != nil {
			return r, err
		}
		if current.Version != r.Version || current.Kind != r.Kind || current.Zone != r.Zone {
			return r, errWBConflict
		}
		r.Baseline, r.BaselineEpoch = current.Baseline, current.BaselineEpoch
		r.Condition = current.Condition
		r.Effective = current.Effective
		if current.acCondition != r.acCondition || r.Enabled != current.Enabled || r.Zone == "token" && r.Enabled && len(source) > 0 && source[0] != current.BaselineEpoch {
			reset = true
			r.Condition++
			r.Effective = now
			if err = acRetire(tx, current, now); err != nil {
				return r, err
			}
		}
		if current.Receiver != r.Receiver || !r.Notify || !r.Enabled || current.Notify != r.Notify {
			if err = acSuppressQueue(tx, r.ID); err != nil {
				return r, err
			}
		} else if current.Reminder > 0 && r.Reminder == 0 {
			// Preserve the accepted opening, including its cooldown. A sending
			// lease may already have reached SMTP and must not be rewritten.
			if err = tx.Exec("UPDATE ac_event SET delivery='suppressed' WHERE status='active' AND delivery='pending' AND id IN (SELECT event FROM ac_delivery WHERE rule=? AND state IN ('pending','leased') AND kind='remind')", r.ID).Error; err != nil {
				return r, err
			}
			if err = tx.Exec("UPDATE ac_delivery SET state='suppressed',result='reminder_off' WHERE rule=? AND state IN ('pending','leased') AND kind='remind'", r.ID).Error; err != nil {
				return r, err
			}
		} else if r.Reminder > 0 && (current.Reminder != r.Reminder || current.Cooldown != r.Cooldown) {
			if r.Zone == "token" {
				if err = tx.Exec("UPDATE ac_token_due SET checked=ack WHERE rule=? AND checked<>ack", r.ID).Error; err != nil {
					return r, err
				}
			}
			if err = acRescheduleReminders(tx, r); err != nil {
				return r, err
			}
		}
	}
	if reset {
		r.Baseline, r.BaselineEpoch = 0, ""
		if r.Kind == "token" && r.Enabled {
			if len(source) > 0 {
				r.BaselineEpoch = source[0]
			}
			// Arm before taking the baseline. An aborted rule write can only
			// leave extra journal entries, never a gap or a notification.
			if meter != tx {
				if err := meter.Exec("INSERT OR IGNORE INTO ac_token_watch VALUES(1)").Error; err != nil {
					return r, err
				}
			}
			q := meter.Raw("SELECT seq FROM ac_token_clock WHERE id=1").Scan(&r.Baseline)
			if q.Error != nil {
				return r, q.Error
			}
			if q.RowsAffected != 1 {
				return r, errWBConflict
			}
		}
	}
	r.Version++
	body := wbJSON(r)
	if err := tx.Exec("INSERT INTO ac_rule_revision VALUES(?,?,?,?,?)", r.ID, r.Version, body, actor, now).Error; err != nil {
		return r, err
	}
	err := tx.Exec("INSERT OR REPLACE INTO ac_rule VALUES(?,?,?,?,?,?,?,?,?)", r.ID, env, r.Kind, r.Version, r.Condition, r.Enabled, body, now, r.Effective).Error
	if err != nil {
		return r, err
	}
	return r, acAudit(tx, env, actor, "rule", r.ID, r.Version, now)
}
func acReminderDue(r acRule, lastSent, floor int64) int64 {
	return max(floor, lastSent+int64(max(r.Reminder, r.Cooldown))*60)
}

// Invalidate only unsent leases. An SMTP attempt already in progress is
// resolved exclusively by its owner, and its retry floor is never shortened.
func acRescheduleReminders(tx *gorm.DB, r acRule) error {
	return tx.Exec("UPDATE ac_delivery AS d SET state='pending',lease='',result='rescheduled',next_at=max(not_before,?+(SELECT s.last_sent FROM ac_event e JOIN ac_subject_state s ON s.rule=e.rule AND s.condition=e.condition AND s.subject=e.subject WHERE e.id=d.event AND s.active=e.id)) WHERE d.rule=? AND d.kind='remind' AND d.state IN ('pending','leased') AND EXISTS (SELECT 1 FROM ac_event e JOIN ac_subject_state s ON s.rule=e.rule AND s.condition=e.condition AND s.subject=e.subject WHERE e.id=d.event AND e.rule=? AND e.condition=? AND s.active=e.id)", acReminderDue(r, 0, 0), r.ID, r.ID, r.Condition).Error
}
func acSuppressQueue(tx *gorm.DB, id string) error {
	if err := tx.Exec("UPDATE ac_event SET delivery='changed' WHERE id IN (SELECT event FROM ac_delivery WHERE rule=? AND state IN ('pending','leased'))", id).Error; err != nil {
		return err
	}
	return tx.Exec("UPDATE ac_delivery SET state='suppressed',lease='',result='changed' WHERE rule=? AND state IN ('pending','leased')", id).Error
}
func acRetire(tx *gorm.DB, r acRule, now int64) error {
	if r.Zone == "token" {
		for _, table := range []string{"ac_token_scan", "ac_token_wait", "ac_token_due"} {
			if err := tx.Exec("DELETE FROM "+table+" WHERE rule=?", r.ID).Error; err != nil {
				return err
			}
		}
	}
	if err := tx.Exec("INSERT INTO ac_event_change SELECT lower(hex(randomblob(16))),id,?,through,'changed',evidence FROM ac_event WHERE rule=? AND status='active'", now, r.ID).Error; err != nil {
		return err
	}
	if err := tx.Exec("UPDATE ac_event SET status='changed',latest=? WHERE rule=? AND status='active'", now, r.ID).Error; err != nil {
		return err
	}
	if err := tx.Exec("DELETE FROM ac_source_cursor WHERE rule=?", r.ID).Error; err != nil {
		return err
	}
	return acSuppressQueue(tx, r.ID)
}
func acSilent(r acRule, now int64) bool { return now >= r.SilentFrom && now < r.SilentTo }
func acMinute(t int64) int64            { return t / int64(time.Minute/time.Second) * 60 }
