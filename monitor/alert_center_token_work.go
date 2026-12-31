package monitor

import (
	"context"
	"gorm.io/gorm"
	"time"
)

// The scan high-water mark may be ahead of the contiguous, verified
// cursor. Each intervening unresolved identity is durable in the same
// transaction. Probe at most one page of the oldest checks per tick.
type acScanWork struct {
	start int64
	ids   []int64
	retry []acTokenRevision
}

func acReadWait(main, meter *gorm.DB, r acRule, epoch string, pos int64) (*acScanWork, error) {
	w := &acScanWork{}
	if err := main.Raw("SELECT position FROM ac_token_scan WHERE rule=? AND condition=? AND epoch=?", r.ID, r.Condition, epoch).Scan(&w.start).Error; err != nil {
		return nil, err
	}
	w.start = max(pos, w.start)
	var pending []struct{ LogID, Seq, Revision int64 }
	if err := main.Table("ac_token_wait").Where("rule=? AND condition=? AND epoch=?", r.ID, r.Condition, epoch).Order("checked,seq").Limit(100).Find(&pending).Error; err != nil {
		return nil, err
	}
	if len(pending) == 0 {
		return w, nil
	}
	for _, v := range pending {
		w.ids = append(w.ids, v.LogID)
	}
	var found []acTokenRevision
	if err := meter.Raw("SELECT *,"+tokenMeterClassifySQL+" AS report_status FROM (SELECT "+acFindingFields+" FROM token_meter_findings f WHERE source_epoch=? AND current=1 AND log_id IN ?)", epoch, w.ids).Scan(&found).Error; err != nil {
		return nil, err
	}
	index := map[int64]acTokenRevision{}
	for _, row := range found {
		index[row.LogID] = row
	}
	for _, v := range pending {
		// A newer revision has its own ordered publication and is resolved
		// there. Missing evidence is never a withdrawal.
		row, ok := index[v.LogID]
		if ok && row.Revision == v.Revision {
			row.Seq = v.Seq
			w.retry = append(w.retry, row)
		}
	}
	return w, nil
}
func (w *acScanWork) claim(tx *gorm.DB, r acRule, epoch string) error {
	var high int64
	if err := tx.Raw("SELECT position FROM ac_token_scan WHERE rule=? AND condition=? AND epoch=?", r.ID, r.Condition, epoch).Scan(&high).Error; err != nil {
		return err
	}
	if high > 0 && high != w.start {
		return errWBConflict
	}
	if len(w.ids) == 0 {
		return nil
	}
	return tx.Exec(`UPDATE ac_token_wait SET checked=(SELECT coalesce(max(checked),0)+1 FROM ac_token_wait WHERE rule=? AND condition=? AND epoch=?)
	WHERE rule=? AND condition=? AND epoch=? AND log_id IN ?`, r.ID, r.Condition, epoch, r.ID, r.Condition, epoch, w.ids).Error
}
func (m *Monitor) acResolveCandidate(tx *gorm.DB, r acRule, f acFact, now int64) error {
	if err := m.applyTransition(tx, r, f, now); err != nil {
		return err
	}
	if c := f.candidate; c != nil {
		return tx.Exec("DELETE FROM ac_token_wait WHERE rule=? AND condition=? AND epoch=? AND log_id=? AND revision<=?", r.ID, r.Condition, c.Epoch, c.LogID, c.Revision).Error
	}
	return nil
}

// Demand-driven schedule. Acknowledgements create one row per active event.
// Check oldest work first, without rescanning the findings journal. A fresh
// revision or a gap must pass the same check again immediately before SMTP.
func (m *Monitor) acDueCandidates(ctx context.Context, r acRule, now int64) {
	if !r.Notify || r.Reminder <= 0 || !m.acNotifyAllowed() || m.cfg.TokenMeterEmailEnabled || acSilent(r, now) || !m.cfg.TokenMeterEnabled || m.tokenMeterMigrating.Load() || r.BaselineEpoch != m.cfg.UsageFactsHistorySourceEpoch {
		return
	}
	// checked stores a virtual acknowledgement. An ineligible row
	// rotates to the end of the due set until the next minute. Both the
	// initial lookup and empty poll are bounded by the same range index.
	cut := now - acReminderDue(r, 0, 0)
	var due []string
	if err := m.storeDB.WithContext(ctx).Table("ac_token_due").Where("rule=? AND checked<=? AND ack<=?", r.ID, cut, cut).Order("checked,ack,event").Limit(25).Pluck("event", &due).Error; err != nil || len(due) == 0 {
		return
	}
	_ = m.acShortWrite(ctx, "token_reminders", now, 750*time.Millisecond, func(tx *gorm.DB) error {
		curr, err := acReadRule(tx, m.cfg.AlertCenter.Environment, r.ID)
		if err != nil || curr.Version != r.Version || !curr.Enabled {
			return err
		}
		cursor, err := acCursorFor(tx, r)
		if err != nil || cursor.Attempt != now || cursor.Status != "ok" && cursor.Status != "partial" {
			return err
		}
		for _, id := range due {
			if err := m.acDueCandidate(tx, r, id, now); err != nil {
				return err
			}
		}
		return nil
	})
}
func (m *Monitor) acDueCandidate(tx *gorm.DB, r acRule, id string, now int64) error {
	var e acEvent
	if err := tx.Table("ac_event").Where("id=? AND rule=? AND condition=? AND status='active'", id, r.ID, r.Condition).Limit(1).Find(&e).Error; err != nil {
		return err
	}
	if e.ID == "" {
		return tx.Exec("DELETE FROM ac_token_due WHERE event=?", id).Error
	}
	if err := tx.Exec("UPDATE ac_token_due SET checked=? WHERE event=? AND checked<=?", now-acReminderDue(r, 0, 0)+60, id, now-acReminderDue(r, 0, 0)).Error; err != nil {
		return err
	}
	var s acState
	if err := tx.Table("ac_subject_state").Where("rule=? AND condition=? AND subject=? AND active=?", r.ID, r.Condition, e.Subject, e.ID).Limit(1).Find(&s).Error; err != nil || s.LastSent <= 0 || s.Hits <= 0 || now < acReminderDue(r, s.LastSent, 0) {
		return err
	}
	kind, err := acNextNotification(m.cfg.AlertCenter.Environment, tx, r, s, "accepted", now)
	if err != nil || kind != "remind" {
		return err
	}
	reason, err := m.acClaimCandidate(tx, e, r, now)
	if err != nil || reason != "" {
		return err
	}
	return m.acQueue(tx, r, s, acFact{Through: e.Through, Hit: true}, kind, now)
}
