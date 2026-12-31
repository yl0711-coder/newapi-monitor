package monitor

import (
	"context"
	"gorm.io/gorm"
	"time"
)

type acFact struct {
	// Internal journal position, distinct from the per-consumption revision.
	publication                       int64
	deferred                          bool
	candidate                         *acCandidate
	BalanceRevision                   int64
	Monthly                           bool
	Subject, Evidence, Membership     string
	Removed                           bool
	Stamp, Through                    int64
	Hit, Unknown, Revised, Historical bool
}
type acBatch struct {
	scan              *acScanWork
	Epoch, Status     string
	Through, Position int64
	Facts             []acFact
}
type acCursor struct {
	Rule, Epoch, Status                   string
	Condition, Position, Through, Attempt int64
}
type acState struct {
	Rule, Subject, Active                           string
	Condition, Stamp, Hits, Misses, LastSent, Cycle int64
}
type acEvent struct {
	Trigger                                                 string `gorm:"-" json:"-"`
	TriggerThrough                                          int64  `gorm:"-" json:"-"`
	Misses                                                  int64  `gorm:"-" json:"-"`
	ID, Rule, Kind, Subject, Status, Evidence, Delivery     string
	Condition, Cycle, Version, First, Latest, Through, Hits int64
}

func acCursorFor(db *gorm.DB, r acRule) (acCursor, error) {
	var v acCursor
	err := db.Table("ac_source_cursor").Where("rule=? AND condition=?", r.ID, r.Condition).Limit(1).Find(&v).Error
	return v, err
}
func acWriteState(tx *gorm.DB, s acState) error {
	return tx.Exec("INSERT OR REPLACE INTO ac_subject_state VALUES(?,?,?,?,?,?,?,?,?)", s.Rule, s.Condition, s.Subject, s.Stamp, s.Hits, s.Misses, s.Active, s.LastSent, s.Cycle).Error
}

// Only distinct, complete samples count. Gaps interrupt a confirmation streak
// without withdrawing an existing alert.
func (m *Monitor) applyTransition(tx *gorm.DB, r acRule, f acFact, now int64) error {
	if r.Kind == "balance" && !f.Removed {
		policy, err := acBalancePolicy(tx, f.Subject)
		if err != nil || policy.MonthlyCard || policy.BalanceRevision != f.BalanceRevision {
			return err
		}
	}
	var s acState
	if err := tx.Table("ac_subject_state").Where("rule=? AND condition=? AND subject=?", r.ID, r.Condition, f.Subject).Limit(1).Find(&s).Error; err != nil {
		return err
	}
	if acCompanyKind(r.Kind) {
		if err := acAdoptCompany(tx, r, f, &s); err != nil {
			return err
		}
		if err := acRebaseCompany(tx, &s, f, now); err != nil || f.Removed {
			return err
		}
	}
	same := s.Rule != "" && s.Stamp == f.Stamp
	previousHit := s.Hits > 0
	skip, err := acSample(tx, r, &s, &f, now)
	if err != nil {
		return err
	}
	if skip {
		return m.acRetryOpening(tx, r, s, f, now)
	}
	if f.Unknown {
		s.Hits = 0
		s.Misses = 0
		if s.Rule == "" {
			return nil
		}
		return acWriteState(tx, s)
	}
	s.Rule = r.ID
	s.Subject = f.Subject
	s.Stamp = f.Stamp
	s.Condition = r.Condition
	kind := ""
	if r.Kind == "spend" {
		if err := m.acRestoreSpendCycle(tx, r, &s, same && f.Hit); err != nil {
			return err
		}
	}
	opening := s.Active == ""
	if f.Hit {
		s.Misses = 0
		s.Hits++
		if s.Active == "" && s.Hits >= int64(r.Confirm) {
			s.Active = wbID()
			s.Cycle++
			kind = "open"
		} else if s.Active != "" && !acSilent(r, now) && !f.Historical && (s.LastSent == 0 || now-s.LastSent >= int64(r.Cooldown)*60) {
			var previous string
			if err := tx.Raw("SELECT delivery FROM ac_event WHERE id=?", s.Active).Scan(&previous).Error; err != nil {
				return err
			}
			// A revision may have opened the cycle without authorizing mail.
			// Only a later complete observation can establish eligibility.
			if acCheckNotice(r, s, previous, same) {
				kind, err = acNextNotification(m.cfg.AlertCenter.Environment, tx, r, s, previous, now)
				if err != nil {
					return err
				}
			}
		}
	} else {
		s.Hits = 0
		s.Misses++
		if s.Active != "" && (f.Revised || s.Misses >= int64(r.Confirm)) {
			kind = "recovery"
		}
	}
	if s.Active == "" {
		return acWriteState(tx, s)
	}
	status, err := acCycleStatus(tx, r, s, f, kind)
	if err != nil {
		return err
	}
	env := m.cfg.AlertCenter.Environment
	if opening && kind == "open" {
		if err := tx.Exec("INSERT INTO ac_event VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", s.Active, env, r.ID, r.Condition, r.Kind, s.Subject, s.Cycle, r.Version, status, now, now, f.Through, 1, f.Evidence, "recorded").Error; err != nil {
			return err
		}
	} else {
		delta := 0
		if f.Hit && !same {
			delta = 1
		}
		if same && r.Kind == "spend" && f.Hit != previousHit {
			if f.Hit {
				delta = 1
			} else {
				delta = -1
			}
		}
		if err := tx.Exec("UPDATE ac_event SET status=?,latest=?,through=?,hits=MAX(0,hits+?),evidence=? WHERE id=?", status, now, f.Through, delta, f.Evidence, s.Active).Error; err != nil {
			return err
		}
	}
	if err := tx.Exec("INSERT INTO ac_event_change VALUES(?,?,?,?,?,?)", wbID(), s.Active, now, f.Through, status, f.Evidence).Error; err != nil {
		return err
	}
	if kind != "" {
		if err := m.acQueue(tx, r, s, f, kind, now); err != nil {
			return err
		}
	}
	if status != "active" {
		s.Active = ""
		s.Misses = 0
	}
	return acWriteState(tx, s)
}

func acCycleStatus(tx *gorm.DB, r acRule, s acState, f acFact, kind string) (string, error) {
	if kind != "recovery" {
		return "active", nil
	}
	if !f.Revised {
		return "recovered", nil
	}
	if r.Zone == "token" {
		if err := tx.Exec("DELETE FROM ac_token_due WHERE event=?", s.Active).Error; err != nil {
			return "", err
		}
		return "revised", tx.Exec("UPDATE ac_delivery SET state='suppressed',result='revised',lease='' WHERE event=? AND state IN ('pending','leased')", s.Active).Error
	}
	if r.Kind != "spend" {
		return "revised", nil
	}
	// Invalidate an unsent opening even if a worker has not yet
	// observed the intermediate normal state. Never revoke a send.
	return "revised", tx.Exec("UPDATE ac_delivery SET state='suppressed',result='changed',lease='' WHERE event=? AND kind='open' AND attempts=0 AND state IN ('pending','leased')", s.Active).Error
}

// Reversing the opening or closing observation twice restores its cycle. Do
// not emit another opening or alter an acknowledgement already in flight.
func acUndoSpendRecovery(tx *gorm.DB, s *acState) error {
	var e acEvent
	if err := tx.Table("ac_event").Select("id").Where("rule=? AND condition=? AND subject=? AND cycle=? AND status IN ('recovered','revised') AND through=?", s.Rule, s.Condition, s.Subject, s.Cycle, s.Stamp).Limit(1).Find(&e).Error; err != nil || e.ID == "" {
		return err
	}
	s.Active = e.ID
	if err := tx.Exec("UPDATE ac_delivery SET state='suppressed',result='revised',lease='' WHERE event=? AND kind='recovery' AND state IN ('pending','leased')", e.ID).Error; err != nil {
		return err
	}
	return tx.Exec("UPDATE ac_event SET delivery=COALESCE((SELECT CASE WHEN kind='open' AND state='suppressed' AND attempts=0 THEN result ELSE state END FROM ac_delivery WHERE event=? AND kind IN ('open','remind') ORDER BY sequence DESC LIMIT 1),'recorded') WHERE id=?", e.ID, e.ID).Error
}

// Keep the streak immediately before this window. A revision replaces the
// observation for that window, it cannot serve as another confirmation.
func acSample(tx *gorm.DB, r acRule, s *acState, f *acFact, now int64) (bool, error) {
	// Pre-upgrade spend stamps were minute watermarks. They must not
	// contribute a second confirmation to their own comparison window.
	if r.Kind == "spend" && s.Stamp%customerMoneyStep != 0 && !f.Unknown {
		s.Hits, s.Misses = 0, 0
		s.Stamp -= s.Stamp % customerMoneyStep
		if f.Stamp == s.Stamp {
			s.Stamp = 0
			f.Historical = true
		}
	}
	if !f.Unknown && f.Stamp < s.Stamp {
		return true, nil
	}
	var prev struct {
		Stamp, Hits, Misses int64
		Digest              string
		Complete            bool
	}
	args := []any{r.ID, r.Condition, f.Subject}
	digest := wbDigest("ac-sample", f.Evidence, wbJSON(f.Hit), wbJSON(f.Unknown))
	if f.Membership != "" {
		digest = f.Membership + "/" + digest
	}
	if f.Stamp == s.Stamp && s.Rule != "" && !f.Unknown {
		if err := tx.Table("ac_subject_sample").Where("rule=? AND condition=? AND subject=?", args...).Limit(1).Find(&prev).Error; err != nil {
			return false, err
		}
		if prev.Complete && prev.Digest == digest {
			if acCompanyKind(r.Kind) || r.Zone != "" {
				return true, tx.Exec("UPDATE ac_subject_sample SET at=? WHERE rule=? AND condition=? AND subject=? AND at<>?", now, r.ID, r.Condition, f.Subject, now).Error
			}
			return true, nil
		}
		if r.Kind != "errors" && !acCompanyKind(r.Kind) && r.Zone == "" {
			return true, nil
		}
		s.Hits, s.Misses = prev.Hits, prev.Misses
		f.Historical = true
		if !f.Hit && s.Active != "" && prev.Hits < int64(r.Confirm) {
			f.Revised = true
			if r.Kind == "spend" {
				// Only a revision of the opening window can revoke that opening.
				// A correction to a later miss replaces one recovery observation.
				var first int64
				if err := tx.Raw("SELECT through FROM ac_event_change WHERE event=? ORDER BY at,rowid LIMIT 1", s.Active).Scan(&first).Error; err != nil {
					return false, err
				}
				f.Revised = first == f.Stamp
			}
		}
	}
	if f.Unknown || r.Kind == "errors" && f.Stamp > s.Stamp+60 || r.Kind == "spend" && f.Stamp > s.Stamp+customerMoneyStep {
		s.Hits, s.Misses = 0, 0
	}
	if f.Unknown && f.Membership == "" && acCompanyKind(r.Kind) {
		// Missing roster evidence is inconclusive. Keep the last fingerprint.
		return false, tx.Exec("UPDATE ac_subject_sample SET complete=0,at=? WHERE rule=? AND condition=? AND subject=?", now, r.ID, r.Condition, f.Subject).Error
	}
	if f.Unknown && s.Rule == "" {
		return true, nil
	}
	return false, tx.Exec("INSERT OR REPLACE INTO ac_subject_sample VALUES(?,?,?,?,?,?,?,?,?)", r.ID, r.Condition, f.Subject, f.Stamp, digest, s.Hits, s.Misses, !f.Unknown, now).Error
}

func (m *Monitor) acPublish(ctx context.Context, r acRule, prior acCursor, b acBatch, now int64) error {
	if b.Status == "ok" || b.Status == "partial" {
		if b.Through < prior.Through && !acCompanyKind(r.Kind) || b.Epoch != prior.Epoch && prior.Epoch != "" {
			return errWBConflict
		}
		if r.Kind != "token" && b.Through <= r.Effective {
			return nil
		}
		if r.Zone == "" && b.Through == prior.Through && b.Position == prior.Position && b.Status == prior.Status && !acCompanyKind(r.Kind) {
			return nil
		}
	} else {
		if len(b.Facts) == 0 && prior.Status == b.Status && now-prior.Attempt < 300 {
			return nil
		}
		b.Through, b.Position, b.Epoch = prior.Through, prior.Position, prior.Epoch
		if !acCompanyKind(r.Kind) {
			b.Facts = nil
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	// Cursor commits only after the last page. Replaying a partial publication
	// after cancellation is safe because each sample and event commit together.
	for {
		n := min(100, len(b.Facts))
		if err := m.acCommitPage(ctx, r, prior, b, n, now); err != nil {
			return err
		}
		if n == len(b.Facts) {
			return nil
		}
		b.Facts = b.Facts[n:]
	}
}
func (m *Monitor) acCommitPage(ctx context.Context, r acRule, prior acCursor, b acBatch, n int, now int64) error {
	env := m.cfg.AlertCenter.Environment
	return m.acWrite(ctx, "evaluate."+r.Kind, now, func(tx *gorm.DB) error {
		current, err := acReadRule(tx, env, r.ID)
		if err != nil {
			return err
		}
		seen, err := acCursorFor(tx, r)
		if err != nil {
			return err
		}
		if current.Version != r.Version || seen != prior || !current.Enabled {
			return errWBConflict
		}
		if r.Zone == "" && b.Status != "ok" && b.Status != "partial" {
			if err := tx.Exec("UPDATE ac_subject_state SET hits=0,misses=0 WHERE rule=? AND condition=? AND (hits<>0 OR misses<>0)", r.ID, r.Condition).Error; err != nil {
				return err
			}
		}
		if r.Zone == "token" {
			return m.acCommitCandidates(tx, r, prior, b, now)
		}
		for _, f := range b.Facts[:n] {
			if r.Kind == "errors" && r.Zone == "" && (b.Through == prior.Through || now-b.Through > 120) {
				f.Historical = true
			}
			if r.Zone != "" && r.Kind != "token" && f.Through > 0 && f.Through <= r.Effective && !f.Unknown {
				continue
			}
			if err := m.applyTransition(tx, r, f, now); err != nil {
				return err
			}
		}
		if n < len(b.Facts) {
			return nil
		}
		return tx.Exec("INSERT OR REPLACE INTO ac_source_cursor VALUES(?,?,?,?,?,?,?)", r.ID, r.Condition, b.Epoch, b.Position, b.Through, now, b.Status).Error
	})
}

func (m *Monitor) acRestoreSpendCycle(tx *gorm.DB, r acRule, s *acState, undo bool) error {
	if undo && s.Active == "" && s.Cycle > 0 {
		if err := acUndoSpendRecovery(tx, s); err != nil {
			return err
		}
	}
	// The SMTP reply may have arrived while this same spend cycle
	// was temporarily withdrawn. Recover only its own acknowledgement.
	if s.Active != "" && r.Receiver != "" {
		if err := acRestoreSpendAck(tx, m.cfg.AlertCenter.Environment, r, s); err != nil {
			return err
		}
	}
	return nil
}

// A duplicate sample can recover a slot, never another confirmation.
// The evaluator has already read current evidence; the sender checks it again.
func (m *Monitor) acRetryOpening(tx *gorm.DB, r acRule, s acState, f acFact, now int64) error {
	if r.Zone == "" || s.Hits < int64(r.Confirm) || !f.Hit || f.Unknown || f.Historical || s.Stamp != f.Stamp || s.Active == "" || !r.Notify || !m.acNotifyAllowed() || acSilent(r, now) || s.LastSent > 0 && now < s.LastSent+int64(r.Cooldown)*60 {
		return nil
	}
	var blocked bool
	if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM ac_event WHERE id=? AND status='active' AND delivery='queue_full')", s.Active).Scan(&blocked).Error; err != nil || !blocked {
		return err
	}
	kind, err := acReopenSlot(tx, r, s)
	if err != nil || kind == "" {
		return err
	}
	return m.acQueue(tx, r, s, f, kind, now)
}
