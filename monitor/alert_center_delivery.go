package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"gorm.io/gorm"
	"net/mail"
	"regexp"
	"strings"
	"time"
)

type acDelivery struct {
	ID, Event, Rule, Kind, Receiver, State, Result, Lease string
	Sequence, Revision, Attempts, NextAt, NotBefore       int64
}

func (m *Monitor) acNotifyAllowed() bool {
	return m.acEvaluating() && m.cfg.AlertCenter.Notify && m.cfg.AlertCenter.SingleOwner && !m.cfg.AlertsDisabled
}
func acRecipients(s string) bool {
	list := recipientList(s)
	if len(list) == 0 || len(list) > 20 || strings.ContainsAny(s, "\r\n") {
		return false
	}
	for _, a := range list {
		if x, e := mail.ParseAddress(a); e != nil || a != x.Address {
			return false
		}
	}
	return true
}

func acCheckNotice(r acRule, s acState, reason string, same bool) bool {
	switch reason {
	case "silent", "cooldown", "smtp_disabled", "queue_full", "accepted", "suppressed":
		return true
	case "history":
		return (r.Kind == "spend" || r.Zone != "" && r.Zone != "token") && !same && s.Hits >= int64(r.Confirm)
	case "disabled", "record_only", "receiver_disabled", "changed":
		return r.Kind == "spend" && !same && s.Hits >= int64(r.Confirm)
	}
	return false
}

// last_sent can belong to the preceding cycle. Require an actual SMTP
// acknowledgement for this event and receiver revision, even after a restart.
func acNextNotification(env string, tx *gorm.DB, r acRule, s acState, previous string, now int64) (string, error) {
	if !r.Notify || r.Kind == "token" && r.Zone == "" {
		return "", nil
	}
	if previous == "queue_full" && r.Zone != "" {
		return acReopenSlot(tx, r, s)
	}
	if (r.Kind == "spend" || r.Zone != "" && previous == "history") && previous != "accepted" && previous != "suppressed" {
		// The display reason can change when rules are edited. The ledger
		// owns retries and is authoritative across process restarts.
		var blocked bool
		err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM ac_delivery WHERE event=? AND
 (state IN ('unknown','sending','pending','leased','accepted','failed') OR attempts>0))`, s.Active).Scan(&blocked).Error
		if err != nil || blocked {
			return "", err
		}
		// A cancelled opening owns the authorization. A history entry
		// alone cannot grant delivery to a new receiver or revision.
		rec, err := acReceiverFor(tx, env, r.Receiver)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		var last acDelivery
		err = tx.Table("ac_delivery").Where("env=? AND event=? AND rule=? AND kind='open'", env, s.Active, r.ID).
			Order("sequence DESC,rowid DESC").Limit(1).Find(&last).Error
		if err != nil {
			return "", err
		}
		if last.ID == "" || last.State != "suppressed" || last.Attempts != 0 || last.Sequence >= s.Stamp ||
			last.Receiver != "" && last.Receiver != rec.ID || last.Revision != 0 && last.Revision != rec.Version ||
			previous == "changed" && (last.Result != "changed" || last.Revision != rec.Version || last.Receiver != rec.ID) {
			return "", nil
		}
		return "open", nil
	}
	if s.LastSent == 0 {
		if previous == "suppressed" || previous == "accepted" {
			return "", nil
		}
		return "open", nil
	}
	var ack, blocked int64
	err := tx.Raw("SELECT EXISTS(SELECT 1 FROM ac_delivery WHERE event=? AND kind IN ('open','remind') AND state='accepted')", s.Active).Scan(&ack).Error
	if err != nil {
		return "", err
	}
	if ack == 0 {
		if previous != "suppressed" && previous != "accepted" {
			return "open", nil
		}
		return "", nil
	}
	if r.Reminder <= 0 || now < acReminderDue(r, s.LastSent, 0) {
		return "", nil
	}
	rec, err := acReceiverFor(tx, env, r.Receiver)
	if err != nil {
		return "", nil
	}
	err = tx.Raw("SELECT NOT EXISTS(SELECT 1 FROM ac_delivery WHERE env=? AND rule=? AND event=? AND receiver=? AND revision=? AND state='accepted' AND kind IN ('open','remind')) OR EXISTS(SELECT 1 FROM ac_delivery WHERE event=? AND kind='remind' AND (state IN ('unknown','sending','pending','leased','failed') OR not_before>=? AND state='suppressed' AND not_before>?))", env, r.ID, s.Active, rec.ID, rec.Version, s.Active, s.LastSent, now).Scan(&blocked).Error
	if err != nil || blocked != 0 {
		return "", err
	}
	return "remind", nil
}

// On acceptance next_at is the immutable acknowledgement time. A later
// correction can restore an event, but cannot transfer a receipt between
// environments, receiver revisions, or event cycles.
func acRestoreSpendAck(tx *gorm.DB, env string, r acRule, s *acState) error {
	rec, err := acReceiverFor(tx, env, r.Receiver)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var ack int64
	err = tx.Raw(`SELECT COALESCE(MAX(next_at),0) FROM ac_delivery
 WHERE env=? AND rule=? AND event=? AND receiver=? AND revision=?
 AND state='accepted' AND kind IN ('open','remind')`, env, r.ID, s.Active, rec.ID, rec.Version).Scan(&ack).Error
	if err == nil {
		s.LastSent = max(s.LastSent, ack)
	}
	return err
}

// Pending with a result is a durable wait (budget, recheck, reschedule or
// SMTP backoff). It keeps its original identity and deadline, but must
// reacquire a live slot on claim. Leases always count, even on a retry.
const (
	acQueueLimit  = 500
	acBatchLimit  = 25
	acDeferredSQL = "(state='pending' AND result<>'')"
)

// All zones share the normal limit. Only when a wait would monopolize it,
// lend up to one dispatch batch per other zone. The waiting ledger is
// bounded too: no zone can use its own waits to admit more work.
func acQueueRoom(tx *gorm.DB, env, receiver string) (bool, error) {
	n, err := acQueueSeats(tx, env, receiver)
	return n > 0, err
}
func acQueueSeats(tx *gorm.DB, env, receiver string) (int, error) {
	var n int
	if err := tx.Raw("SELECT count(*) FROM (SELECT 1 FROM ac_delivery WHERE env=? AND state IN ('pending','sending','leased') LIMIT ?)", env, acQueueLimit).Scan(&n).Error; err != nil {
		return 0, err
	}
	if n < acQueueLimit {
		return acQueueLimit - n, nil
	}
	if !acPrivate(receiver) {
		return 0, nil
	}
	var seats struct{ Total, Own, OtherWait int }
	err := tx.Raw(`SELECT count(*) AS total,count(*) FILTER(WHERE receiver=?) AS own,
 count(*) FILTER(WHERE receiver<>? AND `+acDeferredSQL+`) AS other_wait
 FROM ac_delivery WHERE env=? AND state IN ('pending','leased','sending')`, receiver, receiver, env).Scan(&seats).Error
	return min(acBatchLimit-seats.Own, acQueueLimit-seats.Total+seats.OtherWait, acQueueLimit+(len(acZoneNames)-1)*acBatchLimit-seats.Total), err
}

func acClaimRoom(tx *gorm.DB, env string) (int, error) {
	var live int
	err := tx.Raw("SELECT count(*) FROM ac_delivery WHERE env=? AND state IN ('pending','leased','sending') AND NOT "+acDeferredSQL, env).Scan(&live).Error
	return acQueueLimit - live, err
}

func (m *Monitor) acQueue(tx *gorm.DB, r acRule, s acState, f acFact, kind string, now int64) error {
	env := m.cfg.AlertCenter.Environment
	reason := ""
	var rec acReceiver
	var err error
	if (r.Kind != "token" || r.Zone == "token") && (r.Notify || r.Kind == "spend" && r.Receiver != "") {
		rec, err = acReceiverFor(tx, env, r.Receiver)
	}
	switch {
	case r.Kind == "token" && r.Zone == "":
		reason = "token_record_only"
	case r.Zone == "token" && m.cfg.TokenMeterEmailEnabled:
		reason = "legacy_owner"
	case !r.Notify:
		reason = "record_only"
	case !m.acNotifyAllowed():
		reason = "disabled"
	case err != nil:
		reason = "receiver_disabled"
	case f.Historical || f.Through <= r.Effective && r.Zone != "token":
		reason = "history"
	case kind == "recovery" && (!r.Recovery || s.LastSent == 0 || f.Revised):
		reason = "no_recovery"
	case acSilent(r, now):
		reason = "silent"
	case kind != "recovery" && s.LastSent > 0 && now-s.LastSent < int64(r.Cooldown)*60:
		reason = "cooldown"
	}
	if reason == "" {
		var cfg AlertConfig
		if e := tx.First(&cfg, 1).Error; e != nil || !cfg.Enabled || cfg.SMTPHost == "" || cfg.SMTPPort <= 0 {
			reason = "smtp_disabled"
		} else {
			if rec.ID != "global" {
				cfg.Recipients = rec.Recipients
			}
			if !acRecipients(cfg.Recipients) {
				reason = "receiver_disabled"
			}
		}
	}
	if reason == "" && kind == "recovery" {
		var n int64
		err = tx.Table("ac_delivery").Where("env=? AND rule=? AND event=? AND receiver=? AND revision=? AND state='accepted' AND kind IN ('open','remind')", env, r.ID, s.Active, rec.ID, rec.Version).Count(&n).Error
		if err != nil || n == 0 {
			reason = "not_notified"
		}
	}
	if reason == "" {
		ok, err := acQueueRoom(tx, env, rec.ID)
		if err != nil {
			return err
		}
		if kind == "open" && r.Zone != "" && r.Zone != "token" {
			if found, e := acExistingOpening(tx, s, rec, now, ok); e != nil || found {
				return e
			}
		}
		if !ok {
			// Keep the blocked publication unread. The candidate writer
			// commits the prefix already admitted by this transaction.
			if r.Zone == "token" && kind == "open" {
				return errACQueueFull
			}
			reason = "queue_full"
		}
	}
	if reason == "" {
		var pending int64
		if err = tx.Table("ac_delivery").Where("event=? AND kind=? AND state IN ('pending','sending','leased','unknown')", s.Active, kind).Count(&pending).Error; err != nil {
			return err
		}
		if pending != 0 {
			return nil
		}
		reason = "pending"
		seq := s.Stamp
		if r.Zone == "token" && kind == "remind" {
			seq = now
		}
		q := tx.Exec(`INSERT INTO ac_delivery VALUES(?,?,?,?,?,?,?,?,'pending',0,?,'','',?)
			ON CONFLICT(event,kind,sequence,receiver) DO UPDATE SET state='pending',next_at=excluded.next_at,not_before=excluded.not_before,result='',lease=''
			WHERE ac_delivery.state='suppressed' AND ac_delivery.result='queue_full' AND ac_delivery.attempts=0 AND ac_delivery.revision=excluded.revision`, wbID(), env, s.Active, r.ID, kind, seq, rec.ID, rec.Version, now+int64(r.Aggregate), now+int64(r.Aggregate))
		if q.Error == nil && q.RowsAffected == 0 {
			return nil
		}
		if err = q.Error; err != nil {
			return err
		}
	}
	if reason != "pending" {
		var due int64
		if reason == "queue_full" && kind == "open" && r.Zone != "" {
			due = now + int64(r.Aggregate)
		}
		if err := tx.Exec("INSERT OR IGNORE INTO ac_delivery VALUES(?,?,?,?,?,?,?,?,'suppressed',0,?,'',?,?)", wbID(), env, s.Active, r.ID, kind, s.Stamp, r.Receiver, rec.Version, due, reason, due).Error; err != nil {
			return err
		}
	}
	return tx.Exec("UPDATE ac_event SET delivery=? WHERE id=?", reason, s.Active).Error
}

func acBatchIDs(tx *gorm.DB, env string, d acDelivery, now, until int64, room int) ([]string, error) {
	ids := []string{d.ID}
	if d.State == "pending" && d.Result != "" {
		room--
	}
	var first acEvent
	if err := tx.Table("ac_event").Where("id=? AND env=?", d.Event, env).Take(&first).Error; err != nil {
		return nil, err
	}
	var candidates []struct {
		ID, Subject, Kind string
		Deferred          bool
	}
	if err := tx.Raw(`SELECT x.id,e.subject,e.kind,(x.state='pending' AND x.result<>'') AS deferred
 FROM ac_delivery x JOIN ac_event e ON e.id=x.event AND e.env=x.env
 WHERE x.env=? AND (x.rule=? OR ?) AND x.kind=? AND x.receiver=? AND x.revision=? AND x.state IN ('pending','leased')
 AND (x.next_at<=? OR (x.state='pending' AND x.attempts=0 AND x.result='' AND x.next_at<=?)) AND x.id<>?
 ORDER BY x.next_at,x.id LIMIT 100`, env, d.Rule, acPrivate(d.Receiver), d.Kind, d.Receiver, d.Revision, now, until, d.ID).Scan(&candidates).Error; err != nil {
		return nil, err
	}
	for _, e := range candidates {
		if e.Deferred && room <= 0 || !acCanCombine(d.Receiver, first, acEvent{Kind: e.Kind, Subject: e.Subject}) {
			continue
		}
		if e.Deferred {
			room--
		}
		ids = append(ids, e.ID)
		if len(ids) == acBatchLimit {
			break
		}
	}
	return ids, nil
}

// Only an unattempted opening may regain a seat. Its original event,
// sequence, receiver revision and aggregation deadline stay immutable.
// Other suppressions (including history) never enter this indexed range.
const acWaitingOpen = "state='suppressed' AND kind='open' AND result='queue_full' AND attempts=0"

func acResumeOpening(tx *gorm.DB, d acDelivery, now int64) error {
	if err := wbChanged(tx.Exec("UPDATE ac_delivery SET state='pending',result='',next_at=max(?,not_before),lease='' WHERE id=? AND "+acWaitingOpen, now, d.ID)); err != nil {
		return err
	}
	return tx.Exec("UPDATE ac_event SET delivery='pending' WHERE id=?", d.Event).Error
}

// A later observation may refresh the evidence, not create a second
// opening for the same wait. This also picks up pre-upgrade zero deadlines.
func acExistingOpening(tx *gorm.DB, s acState, rec acReceiver, now int64, room bool) (bool, error) {
	var d acDelivery
	err := tx.Table("ac_delivery").Where("event=? AND receiver=? AND revision=? AND "+acWaitingOpen, s.Active, rec.ID, rec.Version).Order("sequence").Limit(1).Find(&d).Error
	if err != nil || d.ID == "" || !room {
		return d.ID != "", err
	}
	return true, acResumeOpening(tx, d, now)
}

// Refill at claim time, including when all previously admitted work is
// asleep. Recheck authorizations and evidence here and again after leasing.
// The dispatch turn also orders admission, so a burst cannot cut the line.
func (m *Monitor) acRefillOpenings(tx *gorm.DB, env string, now int64) error {
	var groups []struct{ ID string }
	if err := tx.Raw(`SELECT g.id FROM ac_receiver_group g LEFT JOIN ac_dispatch_turn t ON t.env=g.env AND t.receiver=g.id
 WHERE g.env=? AND g.id IN ('zone:troubleshoot','zone:maintenance','zone:governance')
 AND EXISTS(SELECT 1 FROM ac_delivery WHERE env=g.env AND receiver=g.id AND `+acWaitingOpen+` AND next_at>0 AND next_at<=?)
 ORDER BY coalesce(t.turn,0),g.id`, env, now).Scan(&groups).Error; err != nil {
		return err
	}
	left := acBatchLimit
	proofs := &acDeliveryProofs{}
	for _, g := range groups {
		room, err := acQueueSeats(tx, env, g.ID)
		if err != nil {
			return err
		}
		if room <= 0 || left == 0 {
			continue
		}
		var rows []acDelivery
		if err = tx.Table("ac_delivery").Where("env=? AND receiver=? AND "+acWaitingOpen+" AND next_at>0 AND next_at<=?", env, g.ID, now).Order("next_at,id").Limit(min(left, room)).Find(&rows).Error; err != nil {
			return err
		}
		left -= len(rows)
		for _, d := range rows {
			if err = m.acRefillOpening(tx, d, now, proofs); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *Monitor) acRefillOpening(tx *gorm.DB, d acDelivery, now int64, proofs *acDeliveryProofs) error {
	_, e, why, err := m.acCheckSend(tx, d, now, proofs)
	if err != nil {
		return err
	}
	if why == "sending" && e.Delivery == "queue_full" {
		var valid bool
		err = tx.Raw(`SELECT EXISTS(SELECT 1 FROM ac_subject_state s JOIN ac_source_cursor c ON s.rule=c.rule AND s.condition=c.condition
 JOIN ac_subject_sample x ON x.rule=s.rule AND x.condition=s.condition AND x.subject=s.subject
 WHERE s.rule=? AND s.condition=? AND s.subject=? AND s.active=? AND s.hits>0 AND x.complete=1
 AND x.stamp=s.stamp AND x.at=c.attempt AND (?<>'errors' OR (c.through=? AND c.attempt>?)))
 AND NOT EXISTS(SELECT 1 FROM ac_delivery WHERE event=? AND (attempts>0 OR state IN ('accepted','pending','leased','sending','unknown','failed')))`,
			e.Rule, e.Condition, e.Subject, e.ID, e.Kind, e.Through, now-60, d.Event).Scan(&valid).Error
		if err != nil {
			return err
		}
		if valid {
			return acResumeOpening(tx, d, now)
		}
	}
	if why == "changed" || e.Status != "active" || e.Delivery != "queue_full" {
		if err := tx.Exec("UPDATE ac_delivery SET result='changed',next_at=0 WHERE id=? AND "+acWaitingOpen, d.ID).Error; err != nil {
			return err
		}
		return tx.Exec("UPDATE ac_event SET delivery='changed' WHERE id=? AND delivery='queue_full'", e.ID).Error
	}
	return tx.Exec("UPDATE ac_delivery SET next_at=? WHERE id=? AND "+acWaitingOpen, now+30, d.ID).Error
}

func (m *Monitor) claimDelivery(ctx context.Context, now int64) (acDelivery, error) {
	env := m.cfg.AlertCenter.Environment
	var d acDelivery
	err := m.wbWrite(ctx, func(tx *gorm.DB) error {
		d = acDelivery{}
		if err := tx.Exec("UPDATE ac_event SET delivery='unknown' WHERE id IN (SELECT event FROM ac_delivery WHERE env=? AND state='sending' AND next_at<=?)", env, now).Error; err != nil {
			return err
		}
		if err := tx.Exec("UPDATE ac_delivery SET state='unknown',result='lost_ack' WHERE env=? AND state='sending' AND next_at<=?", env, now).Error; err != nil {
			return err
		}
		if err := m.acRefillOpenings(tx, env, now); err != nil {
			return err
		}
		room, err := acClaimRoom(tx, env)
		if err != nil {
			return err
		}
		// At most 500 live rows. Round-robin over receiver groups, FIFO within
		// each group, so an old saturated zone cannot monopolize the sender.
		if err := tx.Raw(`SELECT d.* FROM ac_delivery d LEFT JOIN ac_dispatch_turn t ON t.env=d.env AND t.receiver=d.receiver
		 WHERE d.env=? AND d.state IN ('pending','leased') AND d.next_at<=? AND (? OR d.state='leased' OR d.result='') ORDER BY coalesce(t.turn,0),d.next_at,d.id LIMIT 1`, env, now, room > 0).Scan(&d).Error; err != nil {
			return err
		}
		if d.ID == "" {
			return nil
		}
		if err := tx.Exec("INSERT OR REPLACE INTO ac_dispatch_turn SELECT ?,?,coalesce(max(turn),0)+1 FROM ac_dispatch_turn WHERE env=?", env, d.Receiver, env).Error; err != nil {
			return err
		}
		d.Lease = wbID()
		ids := []string{d.ID}
		r, err := acReadRule(tx, env, d.Rule)
		if err != nil {
			return err
		}
		until := now
		if r.Aggregate > 0 {
			if !acPrivate(d.Receiver) && d.Attempts == 0 && d.State == "pending" && d.Result == "" {
				until = d.NextAt + int64(r.Aggregate)
			}
			ids, err = acBatchIDs(tx, env, d, now, until, room)
			if err != nil {
				return err
			}
		}
		res := tx.Exec("UPDATE ac_delivery SET state='leased',lease=?,next_at=? WHERE id IN ? AND next_at<=? AND state IN ('pending','leased')", d.Lease, now+60, ids, max(now, until))
		if res.Error == nil && res.RowsAffected != int64(len(ids)) {
			return errWBConflict
		}
		return res.Error
	})
	return d, err
}

var (
	errACQueueFull     = errors.New("alert delivery queue full")
	errACBeforeSend    = errors.New("not sent")
	errACRejected      = errors.New("smtp rejected")
	errACRetryRejected = errors.New("smtp temporarily rejected")
)

// All rows in the envelope share one local transaction. Decode a window
// once per rule, never per event, and never cache across send attempts.
type acDeliveryProofs struct {
	acSendProof
	hits       map[string]map[string]bool
	continuing map[string]map[string]bool
}

func (m *Monitor) acPreSend(tx *gorm.DB, d acDelivery, now int64) (AlertConfig, acEvent, string, error) {
	return m.acCheckSend(tx, d, now, &acDeliveryProofs{})
}
func (m *Monitor) acCheckSend(tx *gorm.DB, d acDelivery, now int64, proofs *acDeliveryProofs) (AlertConfig, acEvent, string, error) {
	var cfg AlertConfig
	var e acEvent
	env := m.cfg.AlertCenter.Environment
	if err := tx.Table("ac_event").Where("env=? AND id=? AND rule=?", env, d.Event, d.Rule).Take(&e).Error; err != nil {
		return cfg, e, "", err
	}
	r, err := acReadRule(tx, env, d.Rule)
	if err != nil {
		return cfg, e, "", err
	}
	if !m.acNotifyAllowed() || !r.Enabled || !r.Notify || r.Receiver != d.Receiver || r.Condition != e.Condition || r.Kind != e.Kind || e.Kind == "token" && r.Zone == "" || validateRule(r) != nil {
		return cfg, e, "changed", nil
	}
	if e.Kind == "balance" {
		p, err := acBalancePolicy(tx, e.Subject)
		if err != nil || p.MonthlyCard {
			return cfg, e, "changed", err
		}
	}
	var subject acState
	if err := tx.Table("ac_subject_state").Where("rule=? AND condition=? AND subject=?", e.Rule, e.Condition, e.Subject).Limit(1).Find(&subject).Error; err != nil {
		return cfg, e, "", err
	}
	if subject.Rule == "" || subject.Cycle != e.Cycle {
		return cfg, e, "changed", nil
	}
	if d.Kind == "recovery" {
		if !r.Recovery || e.Status != "recovered" || subject.Active != "" || subject.Hits != 0 || subject.Stamp < e.Through {
			return cfg, e, "changed", nil
		}
	} else if e.Status != "active" || subject.Active != e.ID || (d.Kind != "open" && d.Kind != "remind") || d.Kind == "remind" && r.Reminder == 0 {
		return cfg, e, "changed", nil
	}
	rec, err := acReceiverFor(tx, env, d.Receiver)
	if errors.Is(err, gorm.ErrRecordNotFound) || err == nil && d.Revision != rec.Version {
		return cfg, e, "changed", nil
	}
	if err != nil {
		return cfg, e, "", err
	}
	cursor, err := acCursorFor(tx, r)
	if err != nil {
		return cfg, e, "", err
	}
	if d.Kind == "open" && r.Kind == "spend" && subject.Hits < int64(r.Confirm) {
		return cfg, e, "waiting", nil
	}
	if d.Kind == "remind" && (subject.LastSent == 0 || subject.Hits == 0 || now < acReminderDue(r, subject.LastSent, d.NotBefore)) {
		return cfg, e, "waiting", nil
	}
	if r.Zone == "troubleshoot" && cursor.Epoch != acProblemEpoch(m) {
		return cfg, e, "waiting", nil
	}
	if !acCoveredForSend(tx, r, cursor, e, now, proofs) || acSilent(r, now) || r.Kind == "pause" && !m.cfg.GroupGovernanceEnabled {
		return cfg, e, "waiting", nil
	}
	if r.Zone == "maintenance" || r.Zone == "governance" {
		if why := m.acCheckCurrent(tx, &proofs.acSendProof, r, &e, now); why != "" {
			return cfg, e, why, nil
		}
	}
	if err = tx.First(&cfg, 1).Error; err != nil {
		return cfg, e, "", err
	}
	if d.Receiver != "global" {
		cfg.Recipients = rec.Recipients
	}
	if !cfg.Enabled || cfg.SMTPHost == "" || cfg.SMTPPort <= 0 || !acRecipients(cfg.Recipients) {
		return cfg, e, "waiting", nil
	}
	if r.Zone == "token" {
		if reason, err := m.acClaimCandidate(tx, e, r, now); err != nil || reason != "" {
			return cfg, e, reason, err
		}
	}
	if d.Kind == "open" && subject.LastSent > 0 && now < subject.LastSent+int64(r.Cooldown)*60 {
		return cfg, e, "waiting", nil
	}
	if d.Kind == "open" {
		var trigger struct {
			Through  int64
			Evidence string
		}
		err = tx.Table("ac_event_change").Select("through,evidence").Where("event=? AND at=? AND status='active'", e.ID, e.First).Order("rowid").Limit(1).Find(&trigger).Error
		if err != nil {
			return cfg, e, "", err
		}
		if r.Zone != "governance" || acSamePause(e.Evidence, trigger.Evidence) {
			e.Trigger, e.TriggerThrough, e.Misses = trigger.Evidence, trigger.Through, subject.Misses
		}
	}
	return cfg, e, "sending", nil
}

func (proofs *acDeliveryProofs) acCurrentNormal(tx *gorm.DB, r acRule, epoch, subject string, end int64) bool {
	if hits, ok := proofs.hits[r.ID]; ok {
		return !hits[subject]
	}
	var env string
	if err := tx.Table("ac_rule").Select("env").Where("id=?", r.ID).Take(&env).Error; err != nil {
		return false
	}
	rows, err := acProblemBuckets(tx, env, epoch, end, r.Window)
	if err != nil {
		return false
	}
	if proofs.hits == nil {
		proofs.hits = make(map[string]map[string]bool)
	}
	proofs.hits[r.ID] = acProblemHits(r, rows)
	return !proofs.hits[r.ID][subject]
}

// The journal and current facts must belong to the same evaluation. A
// restarted sender cannot use a previous tick's incomplete projection.
func (proofs *acDeliveryProofs) acCatchupHit(tx *gorm.DB, r acRule, c acCursor, e acEvent, now int64) bool {
	if c.Status != "ok" || c.Through != e.Through || now-e.Latest > int64(r.Aggregate)+300 {
		return false
	}
	var sample struct{ Body, Env string }
	err := tx.Raw(`SELECT j.body,j.env FROM ac_problem_scan j JOIN ac_rule r ON r.env=j.env
 JOIN ac_subject_sample x ON x.rule=r.id JOIN ac_subject_state s ON s.rule=x.rule AND s.condition=x.condition AND s.subject=x.subject
 WHERE j.epoch=? AND j.updated=? AND r.id=? AND x.condition=? AND x.subject=? AND x.complete=1
 AND x.at=? AND x.stamp=? AND x.stamp=s.stamp AND s.active=? AND s.cycle=? AND s.hits>0`,
		"observed/"+r.ID+"/"+c.Epoch, c.Attempt, r.ID, r.Condition, e.Subject, c.Attempt, e.Through, e.ID, e.Cycle).Scan(&sample).Error
	var log acProblemJournal
	if err != nil || json.Unmarshal([]byte(sample.Body), &log) != nil || log.Condition != r.Condition || e.Through < log.HistoryBefore {
		return false
	}
	if log.Page == e.Through {
		return true
	}
	if log.Current != acMinute(now) || log.Current != acMinute(c.Attempt) {
		return false
	}
	if proofs.continuing == nil {
		proofs.continuing = make(map[string]map[string]bool)
	}
	hits, ok := proofs.continuing[r.ID]
	if !ok {
		hits, err = acContinuingHits(tx, sample.Env, c.Epoch, r, e.Through, log.Current)
		if err != nil {
			return false
		}
		proofs.continuing[r.ID] = hits
	}
	return hits[e.Subject]
}

func acCoveredForSend(tx *gorm.DB, r acRule, c acCursor, e acEvent, now int64, proofs *acDeliveryProofs) bool {
	if now-c.Attempt > 300 || c.Attempt < e.Latest {
		return false
	}
	if r.Zone == "token" {
		return (c.Status == "ok" || c.Status == "partial") && (c.Through > 0 || c.Status == "partial") && e.Through <= now
	}
	if r.Zone == "troubleshoot" && r.Group != "rank" && e.Status == "recovered" {
		// An incomplete catch-up opening for a different reason must not
		// invalidate this attempt's independently verified recovery. A
		// partial cursor cannot renew an older recovery or a retry.
		verifiedNow := c.Status == "partial" && e.Through == c.Through && e.Latest == c.Attempt
		if acMinute(c.Attempt) != acMinute(now) || (c.Status != "ok" && c.Status != acRecoveryPending && !verifiedNow) || !proofs.acCurrentNormal(tx, r, c.Epoch, e.Subject, acMinute(now)) {
			return false
		}
		var valid bool
		return tx.Raw(`SELECT EXISTS(SELECT 1 FROM ac_subject_sample x JOIN ac_subject_state s USING(rule,condition,subject)
 WHERE x.rule=? AND x.condition=? AND x.subject=? AND x.complete=1 AND x.at=? AND x.stamp>=? AND x.stamp=s.stamp
 AND s.cycle=? AND s.active='' AND s.hits=0)`, r.ID, r.Condition, e.Subject, c.Attempt, e.Through, e.Cycle).Scan(&valid).Error == nil && valid
	}
	if r.Zone == "troubleshoot" && r.Group != "rank" && c.Status == acRecoveryPending {
		// The global cursor is deliberately behind. A positive sample
		// must belong to this object and this attempt, never the object
		// still awaiting a negative decision or a previous evaluation.
		if e.Status != "active" || e.Through != acMinute(c.Attempt) {
			return false
		}
		var valid bool
		return tx.Raw(`SELECT EXISTS(SELECT 1 FROM ac_subject_sample x
 JOIN ac_subject_state s USING(rule,condition,subject)
 WHERE x.rule=? AND x.condition=? AND x.subject=? AND x.complete=1 AND x.at=? AND x.stamp=?
 AND s.stamp=x.stamp AND s.active=? AND s.hits>0)`, r.ID, r.Condition, e.Subject, c.Attempt, e.Through, e.ID).Scan(&valid).Error == nil && valid
	}
	if r.Zone == "troubleshoot" && r.Group != "rank" && e.Status == "active" && e.Through < acMinute(c.Attempt) {
		return proofs.acCatchupHit(tx, r, c, e, now)
	}
	if !acCompanyKind(r.Kind) {
		if c.Status != "ok" || c.Through < e.Through || c.Through > now {
			return false
		}
		if e.Status != "recovered" {
			return now-e.Latest <= int64(r.Aggregate)+300
		}
		var n int64
		return now-c.Through <= 300 && tx.Table("ac_subject_sample").Where("rule=? AND condition=? AND subject=? AND complete=1 AND stamp=? AND at=?", r.ID, r.Condition, e.Subject, c.Through, c.Attempt).Count(&n).Error == nil && n == 1
	}
	// A later complete, healthy observation confirms recovery in this cycle.
	// An opening or reminder still needs its own current observation.
	var sample struct{ Stamp int64 }
	if c.Status != "ok" && c.Status != "partial" || tx.Table("ac_subject_sample").Select("stamp").Where("rule=? AND condition=? AND subject=? AND complete=1 AND at=?", r.ID, r.Condition, e.Subject, c.Attempt).Take(&sample).Error != nil {
		return false
	}
	if e.Status == "recovered" {
		return sample.Stamp >= e.Through
	}
	return sample.Stamp == e.Through && (r.Zone != "" || now-e.Latest <= int64(r.Aggregate)+300)
}

type acEnvelope struct {
	cfg    AlertConfig
	events []acEvent
	rows   []acDelivery
}

func acCanCombine(receiver string, a, b acEvent) bool {
	if acPrivate(receiver) && acZoneOf(a.Kind) == acZoneOf(b.Kind) && !acCompanyKind(a.Kind) {
		return true
	}
	return acVisibility(a) == acVisibility(b)
}
func acVisibility(e acEvent) string {
	// Only customer-scoped error dimensions can be combined across subjects.
	if e.Kind == "errors" && strings.HasPrefix(e.Subject, "用户 ") {
		customer, _, _ := strings.Cut(e.Subject, " / ")
		return customer
	}
	return e.Subject
}
func (m *Monitor) acPrepareBatch(tx *gorm.DB, d acDelivery, now int64) (acEnvelope, error) {
	var out acEnvelope
	var rows []acDelivery
	env := m.cfg.AlertCenter.Environment
	if err := tx.Table("ac_delivery").Where("env=? AND lease=? AND state='leased' AND next_at>? AND (rule=? OR ?) AND kind=? AND receiver=? AND revision=?", env, d.Lease, now, d.Rule, acPrivate(d.Receiver), d.Kind, d.Receiver, d.Revision).Limit(acBatchLimit).Find(&rows).Error; err != nil {
		return out, err
	}
	var budget string
	var resume int64
	reserved := false
	proofs := &acDeliveryProofs{}
	for _, row := range rows {
		cfg, e, result, err := m.acCheckSend(tx, row, now, proofs)
		if err != nil {
			return out, err
		}
		if result == "sending" && e.Kind == "token" && !reserved {
			if budget == "" {
				budget, resume, err = reserveTokenAttempt(tx, now, "alert_center", d.ID)
				if err != nil {
					return out, err
				}
			}
			if budget != "" {
				result = budget
			} else {
				reserved = true
			}
		}
		state, next, inc := "sending", now+60, 1
		switch result {
		case "revised":
			// The withdrawal and its lease cancellation committed together.
			continue
		case "waiting", "facts_pending":
			state, next, inc = "pending", now+30, 0
		case "token_daily", "token_spacing":
			state, next, inc = "pending", resume, 0
		case "changed", "legacy_owner", "already_owned":
			state, inc = "suppressed", 0
		default:
			if len(out.events) > 0 && !acCanCombine(d.Receiver, e, out.events[0]) {
				return out, errWBConflict
			}
			out.cfg = cfg
			out.events = append(out.events, e)
			out.rows = append(out.rows, row)
		}
		if err := wbChanged(tx.Exec("UPDATE ac_delivery SET state=?,result=?,attempts=attempts+?,next_at=?,lease=CASE WHEN ?='pending' THEN '' ELSE lease END WHERE id=? AND lease=? AND state='leased'", state, result, inc, next, state, row.ID, d.Lease)); err != nil {
			return out, err
		}
		display := state
		if result == "legacy_owner" || result == "already_owned" || result == "token_daily" || result == "token_spacing" || result == "facts_pending" {
			display = result
		}
		if result == "changed" && row.Kind == "open" && row.Attempts == 0 && e.Kind == "spend" {
			display = result
		}
		if err := tx.Exec("UPDATE ac_event SET delivery=? WHERE id=?", display, row.Event).Error; err != nil {
			return out, err
		}
	}
	return out, nil
}

var acErrorCount = regexp.MustCompile("^[0-9]+ 分钟 ([0-9]+) 条正式错误日志")
var acPublicFacts = []*regexp.Regexp{
	regexp.MustCompile("^([0-9]+ 分钟 [0-9]+ 条正式错误日志，阈值 [0-9]+)"),
	regexp.MustCompile("^(余额 -?[0-9]+ quota，同类日中位数 [0-9/]+ quota，等于一天报警 (true|false))"),
	regexp.MustCompile("^(同期净消耗 -?[0-9.]+ USD，下限 [0-9.]+ USD)"),
}

func acMailBody(events []acEvent) string {
	var b strings.Builder
	for _, e := range events {
		// Never include a raw subject, rule text, channel/model or evidence blob.
		fact := "正式暂停建议，承接渠道已核验"
		switch e.Kind {
		case "errors", "balance", "spend":
			fact = "请登录查看阈值和事实"
			for _, allowed := range acPublicFacts {
				if safe := allowed.FindString(e.Evidence); safe != "" {
					fact = safe
					break
				}
			}
		}
		if e.TriggerThrough > 0 && e.Status == "active" {
			current := fact
			if e.Misses > 0 {
				current = fmt.Sprintf("本次未命中，恢复确认中（%d 次）", e.Misses)
				if matches := acErrorCount.FindStringSubmatch(e.Evidence); len(matches) == 2 {
					current += "，当前观测值 " + matches[1]
				}
			}
			fact = "请登录核对首次触发证据"
			if e.Kind == "pause" {
				fact = "正式暂停建议，承接渠道已核验"
			}
			for _, allowed := range acPublicFacts {
				if safe := allowed.FindString(e.Trigger); safe != "" {
					fact = safe
					break
				}
			}
			fact = fmt.Sprintf("首次触发窗口截止 %s · %s\n当前状态 %s", time.Unix(e.TriggerThrough, 0).UTC().Format(time.RFC3339), fact, current)
		}
		if e.Status == "recovered" {
			fact = "本期不再命中 · " + fact
		}
		fmt.Fprintf(&b, "对象 %s · 窗口截止 %s · 命中 %d 次\n判据与事实 %s\n事件 %s\n", wbDigest("ac", e.Subject)[:12], time.Unix(e.Through, 0).UTC().Format(time.RFC3339), e.Hits, fact, e.ID)
	}
	return b.String() + "请登录 Monitor 的「问题预警」页面核查。入口 /#tab=alert-center"
}
func (m *Monitor) sendDelivery(ctx context.Context, now int64) {
	if !m.acNotifyAllowed() {
		return
	}
	var n int64
	env := m.cfg.AlertCenter.Environment
	if m.storeDB.WithContext(ctx).Raw(`SELECT EXISTS(SELECT 1 FROM ac_delivery WHERE env=? AND state IN ('pending','sending','leased') AND next_at<=?)
 OR EXISTS(SELECT 1 FROM ac_delivery WHERE env=? AND `+acWaitingOpen+` AND next_at>0 AND next_at<=?)`, env, now, env, now).Scan(&n).Error != nil || n == 0 {
		return
	}
	d, err := m.claimDelivery(ctx, now)
	if err != nil || d.ID == "" {
		return
	}
	var batch acEnvelope
	err = m.wbWrite(ctx, func(tx *gorm.DB) error {
		var e error
		batch, e = m.acPrepareBatch(tx, d, now)
		return e
	})
	if err != nil || len(batch.rows) == 0 {
		return
	}
	send := m.acSender
	if send == nil {
		send = sendMailWithContext
	}
	work, stop := context.WithTimeout(ctx, 15*time.Second)
	defer stop()
	subject := "Monitor · " + batch.events[0].Kind + " · " + d.Kind
	body := acMailBody(batch.events)
	if acPrivate(d.Receiver) {
		subject = "Monitor · " + acSafeName(m.cfg.AlertCenter.Environment) + " · " + acZoneTitles[acZoneOf(batch.events[0].Kind)] + " · " + map[string]string{"open": "首次报警", "remind": "持续提醒", "recovery": "解除"}[d.Kind]
		body = subject + "\n" + acZoneBody(batch.events)
	}
	result := send(work, batch.cfg, subject, body, batch.rows[0].ID+"@monitor.local")
	if err = m.acFinishBatch(batch.rows, result, now); err != nil {
		m.acWriteFailed(now)
	}
}
func (m *Monitor) finishDelivery(d acDelivery, result error, now int64) error {
	return m.acFinishBatch([]acDelivery{d}, result, now)
}
func (m *Monitor) acFinishBatch(rows []acDelivery, result error, now int64) error {
	return m.wbWrite(context.Background(), func(tx *gorm.DB) error {
		for _, d := range rows {
			state, reason, next := "accepted", "accepted", now
			switch {
			case errors.Is(result, errACBeforeSend) || errors.Is(result, errACRetryRejected):
				state, reason = "failed", "before_send"
				if errors.Is(result, errACRetryRejected) {
					reason = "temporary_rejection"
				}
				if d.Attempts < 3 {
					state = "pending"
					next = now + []int64{60, 300, 900}[d.Attempts]
				}
			case errors.Is(result, errACRejected):
				state, reason = "failed", "rejected"
			case result != nil:
				state, reason = "unknown", "lost_ack"
			}
			if state == "pending" {
				var e acEvent
				if err := tx.Table("ac_event").Select("subject,status").Where("id=? AND kind='balance'", d.Event).Limit(1).Find(&e).Error; err != nil {
					return err
				}
				policy, err := acBalancePolicy(tx, e.Subject)
				if err != nil {
					return err
				}
				if e.Status == "changed" || policy.MonthlyCard {
					state, reason = "suppressed", "changed:"+reason
				}
			}
			if state == "pending" && d.Kind == "remind" {
				r, err := acReadRule(tx, m.cfg.AlertCenter.Environment, d.Rule)
				if err != nil {
					return err
				}
				if !r.Enabled || !r.Notify || r.Receiver != d.Receiver || r.Reminder == 0 {
					state, reason = "suppressed", "reminder_off:"+reason
				}
			}
			if err := wbChanged(tx.Exec("UPDATE ac_delivery SET state=?,result=?,next_at=?,not_before=? WHERE id=? AND lease=? AND state='sending'", state, reason, next, next, d.ID, d.Lease)); err != nil {
				return err
			}
			if state == "accepted" && d.Kind != "recovery" {
				if d.Receiver == "zone:token" {
					if err := tx.Exec(`INSERT OR REPLACE INTO ac_token_due SELECT id,rule,?,? FROM ac_event WHERE id=? AND status='active'`, now, now, d.Event).Error; err != nil {
						return err
					}
				}
				if err := tx.Exec("UPDATE ac_subject_state SET last_sent=MAX(last_sent,?) WHERE rule=? AND active=?", now, d.Rule, d.Event).Error; err != nil {
					return err
				}
			}
			if err := tx.Exec("UPDATE ac_event SET delivery=? WHERE id=?", state, d.Event).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

// Reuse an unattempted opening only with its original recipient grant.
// Acknowledged, uncertain and failed sends remain owned by the ledger.
func acReopenSlot(tx *gorm.DB, r acRule, s acState) (string, error) {
	var eligible bool
	err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM ac_delivery d JOIN ac_receiver_group g ON d.env=g.env AND d.receiver=g.id AND d.revision=g.version
	WHERE d.event=? AND d.rule=? AND d.receiver=? AND d.kind='open' AND d.state='suppressed' AND d.result='queue_full' AND d.attempts=0 AND g.active=1)
	AND NOT EXISTS(SELECT 1 FROM ac_delivery WHERE event=? AND (attempts>0 OR state IN ('accepted','pending','leased','sending','unknown','failed')))`, s.Active, r.ID, r.Receiver, s.Active).Scan(&eligible).Error
	if err != nil || !eligible {
		return "", err
	}
	return "open", nil
}
