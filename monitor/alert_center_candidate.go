package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"gorm.io/gorm"
)

// Only a publication serial crosses the split-store boundary. Never hold a
// meter transaction while waiting for a main-store write.
func (m *Monitor) acMeter(db *gorm.DB) *gorm.DB {
	if m.tokenMeterDB != nil && m.tokenMeterDB != m.storeDB {
		return m.tokenMeterDB.WithContext(db.Statement.Context)
	}
	return db
}
func (m *Monitor) acWatchReady(db *gorm.DB) bool {
	if m.tokenMeterMigrating.Load() {
		return false
	}
	meter := m.acMeter(db)
	if meter == db {
		return true
	}
	var n int64
	return meter.Table("ac_token_watch").Where("id=1").Count(&n).Error == nil && n == 1
}
func (m *Monitor) acReconcileWatch(ctx context.Context) error {
	if m.tokenMeterMigrating.Load() {
		return errWBConflict
	}
	return m.wbWrite(ctx, func(tx *gorm.DB) error {
		meter := m.acMeter(tx)
		if meter == tx {
			return nil
		}
		return acSyncWatch(tx, meter)
	})
}

type acCandidate struct {
	Epoch, Cluster, Detail               string
	LogID, Revision, Occurred, Published int64
}

func acAmount(f TokenMeterFinding, n *int64) string {
	if n == nil {
		return "未知"
	}
	if amount := tokenMeterWallet(f, n); amount != nil {
		return amount.FloatString(8) + " USD"
	}
	return fmt.Sprintf("%d quota（未折算）", *n)
}
func acCandidateFact(row acTokenRevision, hits []string, f acFact) acFact {
	v := row.TokenMeterFinding
	label := "异常候选消费，疑似计量或计费结构异常，需核查，不代表已确认损失"
	if !f.Hit {
		label = "当前修订已撤销候选"
	}
	rules := acLabels(hits)
	if rules == "" {
		rules = "明细缺失"
	}
	lines := []string{
		fmt.Sprintf("渠道 %d · 模型 %s · 修订 %d", v.ChannelID, acSafeName(v.Model), v.Revision),
		fmt.Sprintf("命中规则 %s · 证据等级 %s", rules, acSafeName(v.EvidenceGrade)),
		"实际扣费 " + acAmount(v, v.ActualQuota) + " · 公式偏离 " + acAmount(v, v.FormulaDelta),
	}
	if len(hits) == 0 || v.EvidenceGrade == "" || v.ActualQuota == nil || v.FormulaDelta == nil {
		lines = append(lines, "证据有缺口，未知项请在异常报告核对")
	}
	id := acCandidate{v.SourceEpoch, tokenMeterNoticeWindow(v).EventKey, v.EventKey, v.LogID, v.Revision, v.OccurredAt, v.PublishedAt}
	f.publication = row.Seq
	f.candidate = &id
	f.Evidence = wbJSON(acSummary{Label: label, From: v.OccurredAt, Lines: lines, Token: &id})
	return f
}

// A frozen legacy summary is not a per-log receipt. If an old attempt might
// contain this candidate, leave ownership with that channel.
func acLegacyOverlap(db *gorm.DB, c acCandidate) (bool, error) {
	var overlap bool
	// Match only overlapping frozen receipts, even for a busy channel with
	// many older windows. An unreadable window cannot disprove ownership.
	keys := []string{c.Cluster}
	if c.Detail != "" {
		keys = append(keys, c.Detail)
	}
	err := db.Raw(`SELECT EXISTS(SELECT 1 FROM token_meter_notices WHERE event_key IN ?
 AND kind<>'telemetry_gap' AND (attempts>0 OR status IN ('pending','retry','sent','sending','uncertain'))
 AND CASE WHEN NOT json_valid(payload_json) THEN 1
 WHEN json_type(payload_json,'$.WindowFrom') IS NOT 'integer' OR json_type(payload_json,'$.WindowTo') IS NOT 'integer' THEN 1
 WHEN json_extract(payload_json,'$.WindowFrom')>=json_extract(payload_json,'$.WindowTo') THEN 1
 ELSE json_extract(payload_json,'$.WindowFrom')<=? AND json_extract(payload_json,'$.WindowTo')>? END)`, keys, c.Occurred, c.Occurred).Scan(&overlap).Error
	return overlap, err
}

func acOwnedWindow(main *gorm.DB, n TokenMeterNotice) (bool, error) {
	if n.Kind == "telemetry_gap" {
		return false, nil
	}
	var exists bool
	if err := main.Raw("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ac_token_owner')").Scan(&exists).Error; err != nil || !exists {
		return false, err
	}
	var v TokenMeterEvent
	q := main.Table("ac_token_owner").Where("cluster=?", n.EventKey)
	if json.Unmarshal([]byte(n.PayloadJSON), &v) == nil && v.WindowFrom < v.WindowTo {
		q = q.Where("occurred>=? AND occurred<?", v.WindowFrom, v.WindowTo)
	}
	var rows []struct{ Event string }
	err := q.Select("event").Limit(1).Find(&rows).Error
	return len(rows) != 0, err
}

func (m *Monitor) acClaimCandidate(tx *gorm.DB, e acEvent, r acRule, now int64) (string, error) {
	if m.cfg.TokenMeterEmailEnabled {
		return "legacy_owner", nil
	}
	if !m.cfg.TokenMeterEnabled || !m.acWatchReady(tx) {
		return "waiting", nil
	}
	var data acSummary
	if json.Unmarshal([]byte(e.Evidence), &data) != nil || data.Token == nil {
		return "changed", nil
	}
	c := *data.Token
	if c.Epoch != m.cfg.UsageFactsHistorySourceEpoch || c.Epoch != r.BaselineEpoch || c.Published != e.Through || c.Occurred < r.Effective || c.Published > now {
		return "changed", nil
	}
	meter := m.acMeter(tx)
	var state TokenMeterState
	if err := meter.Where("source_epoch=? AND task='assess'", c.Epoch).Take(&state).Error; err != nil || !acTokenPageReady(state, now) || state.Through <= c.Occurred {
		return "waiting", nil
	}
	if gaps, err := tokenMeterReportRepairGaps(meter, c.Epoch, c.Occurred, c.Occurred+1); err != nil || len(gaps) > 0 {
		return "waiting", err
	}
	var current bool
	err := meter.Raw("SELECT EXISTS(SELECT 1 FROM token_meter_findings WHERE source_epoch=? AND log_id=? AND revision=? AND occurred_at=? AND published_at=? AND current=1 AND risk=1)", c.Epoch, c.LogID, c.Revision, c.Occurred, c.Published).Scan(&current).Error
	if err != nil {
		return "", err
	}
	if !current {
		// Read-only probes cannot update the event and its delivery atomically.
		if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
			return "waiting", nil
		}
		return m.acRefreshCandidate(tx, meter, r, e, c, now)
	}
	if overlap, err := acLegacyOverlap(meter, c); err != nil || overlap {
		return "legacy_owner", err
	}
	scope := wbDigest("ac/owner", m.cfg.AlertCenter.Environment, c.Epoch)
	if err = tx.Exec("INSERT OR IGNORE INTO ac_token_owner VALUES(?,?,?,?,?)", scope, c.LogID, c.Cluster, c.Occurred, e.ID).Error; err != nil {
		return "", err
	}
	var owner string
	if err = tx.Raw("SELECT event FROM ac_token_owner WHERE epoch=? AND log_id=?", scope, c.LogID).Scan(&owner).Error; err != nil {
		return "", err
	}
	if owner != e.ID {
		return "already_owned", nil
	}
	return "", nil
}

func acTokenPageReady(state TokenMeterState, now int64) bool {
	return state.Error == "" && state.Through > 0 && state.Through <= now && state.Through >= acMinute(now)-tokenMeterSealDelay
}

// A journal page is bounded to 100 publications. A saturated queue must not
// undo earlier admissions or prevent a fresh coverage check on queued mail.
// Any other failure still rolls back the entire page with its cursor.
func (m *Monitor) acCommitCandidates(tx *gorm.DB, r acRule, prior acCursor, b acBatch, now int64) error {
	if len(b.Facts) > 100 {
		return errWBLimit
	}
	position, status := b.Position, b.Status
	if b.scan != nil {
		if err := b.scan.claim(tx, r, b.Epoch); err != nil {
			return err
		}
	}
	for _, f := range b.Facts {
		if f.deferred {
			c := f.candidate
			if err := tx.Exec(`INSERT INTO ac_token_wait VALUES(?,?,?,?,?,?,?,0)
				ON CONFLICT(rule,condition,epoch,log_id) DO UPDATE SET revision=excluded.revision,occurred=excluded.occurred WHERE revision<=excluded.revision`, r.ID, r.Condition, b.Epoch, c.LogID, f.publication, c.Revision, c.Occurred).Error; err != nil {
				return err
			}
			continue
		}
		if !f.Hit || f.Historical || !r.Notify {
			if err := m.acResolveCandidate(tx, r, f, now); err != nil {
				return err
			}
			continue
		}
		if err := tx.Exec("SAVEPOINT ac_candidate").Error; err != nil {
			return err
		}
		err := m.acResolveCandidate(tx, r, f, now)
		if errors.Is(err, errACQueueFull) {
			if b.scan == nil || f.publication <= max(prior.Position, r.Baseline) || f.publication > b.Position {
				return errWBConflict
			}
			if e := tx.Exec("ROLLBACK TO ac_candidate").Error; e != nil {
				return e
			}
			position, status = max(b.scan.start, f.publication-1), "partial"
		} else if err != nil {
			return err
		}
		if e := tx.Exec("RELEASE ac_candidate").Error; e != nil {
			return e
		}
		if errors.Is(err, errACQueueFull) {
			break
		}
	}
	if b.scan != nil {
		if err := tx.Exec("INSERT OR REPLACE INTO ac_token_scan VALUES(?,?,?,?)", r.ID, r.Condition, b.Epoch, position).Error; err != nil {
			return err
		}
		var floor int64
		if err := tx.Raw("SELECT coalesce(min(seq),0) FROM ac_token_wait WHERE rule=? AND condition=? AND epoch=?", r.ID, r.Condition, b.Epoch).Scan(&floor).Error; err != nil {
			return err
		}
		if floor > 0 {
			position, status, b.Through = floor-1, "partial", prior.Through
		}
	}
	return tx.Exec("INSERT OR REPLACE INTO ac_source_cursor VALUES(?,?,?,?,?,?,?)", r.ID, r.Condition, b.Epoch, position, b.Through, now, status).Error
}

// A replacement may be behind a blocked head of the publication journal.
// Reconcile only this already active identity and keep its delivery lease,
// retry counters, recipient version and original queue position. Never move
// the reader past unrelated publications or send the old evidence.
func (m *Monitor) acRefreshCandidate(tx, meter *gorm.DB, r acRule, e acEvent, c acCandidate, now int64) (string, error) {
	var row acTokenRevision
	q := meter.Raw("SELECT "+acFindingFields+" FROM token_meter_findings f WHERE f.source_epoch=? AND f.log_id=? AND f.current=1 AND f.revision>? AND f.occurred_at=? AND f.published_at<=?", c.Epoch, c.LogID, c.Revision, c.Occurred, now).Scan(&row)
	if q.Error != nil || q.RowsAffected != 1 {
		return "waiting", q.Error
	}
	hits, err := acFindingHits(row.RulesJSON, "")
	if err != nil {
		return "waiting", err
	}
	f := acCandidateFact(row, hits, acFact{Subject: e.Subject, Stamp: row.Revision, Through: row.PublishedAt, Hit: row.Risk, Revised: !row.Risk})
	if err = m.applyTransition(tx, r, f, now); err != nil {
		return "", err
	}
	if !f.Hit {
		// acCycleStatus invalidated every still pending or leased opening.
		return "revised", nil
	}
	return "waiting", nil
}
