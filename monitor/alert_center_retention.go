package monitor

import (
	"context"
	"gorm.io/gorm"
	"time"
)

// Retention is an explicit operator policy. Never expire audit, uncertain
// outcomes, or any part of a live notification cycle.
func (m *Monitor) acMaintain(ctx context.Context, now int64) {
	days := m.cfg.AlertCenter.RetentionDays
	last := m.acCleanAt.Load()
	if days < 1 || days > 3650 || now-last < 60 || !m.acCleanAt.CompareAndSwap(last, now) {
		return
	}
	env := m.cfg.AlertCenter.Environment
	cutoff := now - days*86400
	// Removing coverage first makes a partially pruned minute unavailable.
	err := m.acShortWrite(ctx, "retention", now, 500*time.Millisecond, func(tx *gorm.DB) error {
		for _, table := range []string{"ac_coverage", "ac_error_minute", "ac_problem_minute"} {
			if err := tx.Exec("DELETE FROM "+table+" WHERE rowid IN (SELECT rowid FROM "+table+" WHERE env=? AND bucket<? ORDER BY bucket LIMIT 500)", env, cutoff).Error; err != nil {
				return err
			}
		}
		const retired = "e.env=? AND e.latest<? AND e.status<>'active' AND NOT EXISTS(SELECT 1 FROM ac_delivery d WHERE d.event=e.id AND d.state IN ('unknown','sending','leased','pending'))"
		for _, q := range []string{
			"DELETE FROM ac_delivery WHERE rowid IN (SELECT x.rowid FROM ac_delivery x JOIN ac_event e ON e.id=x.event WHERE " + retired + " AND x.state IN ('accepted','failed','suppressed') AND x.next_at<? LIMIT 100)",
			"DELETE FROM ac_event_change WHERE rowid IN (SELECT x.rowid FROM ac_event_change x JOIN ac_event e ON e.id=x.event WHERE " + retired + " AND x.at<? LIMIT 100)",
		} {
			if err := tx.Exec(q, env, cutoff, cutoff).Error; err != nil {
				return err
			}
		}
		if err := tx.Exec("DELETE FROM ac_event WHERE id IN (SELECT e.id FROM ac_event e WHERE e.env=? AND e.latest<? AND e.status<>'active' AND NOT EXISTS (SELECT 1 FROM ac_delivery WHERE event=e.id) AND NOT EXISTS(SELECT 1 FROM ac_event_change WHERE event=e.id) LIMIT 100)", env, cutoff).Error; err != nil {
			return err
		}
		var rows []acState
		if err := tx.Raw("SELECT x.rule,x.condition,x.subject FROM ac_subject_sample x JOIN ac_rule r ON r.id=x.rule LEFT JOIN ac_subject_state s ON s.rule=x.rule AND s.condition=x.condition AND s.subject=x.subject WHERE r.env=? AND x.at<? AND (r.condition<>x.condition OR (s.active='' AND s.last_sent<?)) AND NOT EXISTS(SELECT 1 FROM ac_event e WHERE e.rule=x.rule AND e.condition=x.condition AND e.subject=x.subject) ORDER BY x.at LIMIT 100", env, cutoff, now-7*86400).Scan(&rows).Error; err != nil {
			return err
		}
		for _, s := range rows {
			for _, table := range []string{"ac_subject_state", "ac_subject_sample"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE rule=? AND condition=? AND subject=?", s.Rule, s.Condition, s.Subject).Error; err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		m.acCleanAt.CompareAndSwap(now, last)
	}
}
