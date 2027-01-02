package monitor

import (
	"context"
	"slices"

	"github.com/yl0711-coder/newapi-monitor/internal/metering"
	"gorm.io/gorm"
)

type tokenMeterRulePolicy struct {
	RuleVersion    string `json:"rule_version"`
	PricingVersion string `json:"pricing_version"`
	MinInput       int64  `json:"min_input"`
	InputMultiple  int64  `json:"input_multiple"`
	MinHistorical  int    `json:"min_historical"`
	Fingerprint    string `json:"policy_fingerprint,omitempty"`
}

func (m *Monitor) tokenMeterRulePolicy(epoch string) tokenMeterRulePolicy {
	cfg := (metering.RuleConfig{MinInput: int64(m.cfg.TokenMeterMinInput), InputMultiple: int64(m.cfg.TokenMeterMultiple), MinHistorical: m.cfg.TokenMeterHistoricalSamples}).EffectiveThresholds()
	p := tokenMeterRulePolicy{RuleVersion: metering.RuleVersion, PricingVersion: metering.PricingVersion, MinInput: cfg.MinInput, InputMultiple: cfg.InputMultiple, MinHistorical: cfg.MinHistorical}
	var identities []string
	for _, s := range m.cfg.TokenMeterVerifiedSources {
		if s.Epoch == epoch {
			identities = append(identities, tokenMeterProjectionJSON(s))
		}
	}
	slices.Sort(identities)
	p.Fingerprint = tokenMeterProjectionHash([]any{p, slices.Compact(identities)})
	return p
}

const tokenMeterRuleDue = 2 // 1 is reserved for reference changes.
const tokenMeterRuleBatch = 32

// Keep exactly one rule cursor per source epoch. The high ID is frozen when
// the policy changes. New input runs under the new policy in the ordinary
// assessor. Scanning primary keys, including unchecked rows, bounds each
// visit even on upgrades with many as-yet unassessed observations.
func (m *Monitor) advanceTokenMeterRuleChanges(ctx context.Context, state TokenMeterState, p tokenMeterRulePolicy, now int64) (bool, error) {
	db := m.tokenMeterStore().WithContext(ctx)
	task := "rules/" + p.Fingerprint
	var found []TokenMeterState
	if err := db.Where("source_epoch=? AND task=?", state.SourceEpoch, task).Limit(1).Find(&found).Error; err != nil {
		return false, err
	}
	if len(found) > 0 && found[0].Through == 1 {
		return false, nil
	}
	var more bool
	err := m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
		owned := tokenMeterOwned(tx, state).UpdateColumn("lease_generation", state.LeaseGeneration)
		if owned.Error != nil {
			return owned.Error
		}
		if owned.RowsAffected != 1 {
			return errTokenMeterLease
		}
		job := TokenMeterState{SourceEpoch: state.SourceEpoch, Task: task}
		if len(found) > 0 {
			job = found[0]
		} else {
			if err := tx.Where("source_epoch=? AND task GLOB 'rules/*'", state.SourceEpoch).Delete(&TokenMeterState{}).Error; err != nil {
				return err
			}
			// Only previously assessed observations can carry an old rule.
			// An initial backlog without a decision runs once in the normal
			// first-assessment queue under the already active fingerprint.
			if err := tx.Model(&TokenMeterObservation{}).Select("COALESCE(MAX(log_id),0)").Where("source_epoch=? AND checked_at>0", state.SourceEpoch).Scan(&job.WindowTo).Error; err != nil {
				return err
			}
		}
		var ids []int64
		var queued, ordinary bool
		if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM token_meter_observations WHERE source_epoch=? AND next_check_at=?)", state.SourceEpoch, tokenMeterRuleDue).Scan(&queued).Error; err != nil {
			return err
		}
		if queued && len(found) > 0 {
			more = true
			return nil
		}
		if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM token_meter_observations WHERE source_epoch=? AND next_check_at>? AND next_check_at<=?)", state.SourceEpoch, tokenMeterRuleDue, now).Scan(&ordinary).Error; err != nil {
			return err
		}
		limit := tokenMeterRuleBatch
		if ordinary {
			limit /= 2
		} // Leave half of this assessment batch for ordinary due work.
		if err := tx.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id>? AND log_id<=?", state.SourceEpoch, job.CursorID, job.WindowTo).Order("log_id").Limit(limit+1).Pluck("log_id", &ids).Error; err != nil {
			return err
		}
		more = len(ids) > limit
		if more {
			ids = ids[:limit]
		} else {
			job.Through = 1
		}
		if len(ids) > 0 {
			job.CursorID = ids[len(ids)-1]
			if err := tx.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id IN ? AND checked_at>0", state.SourceEpoch, ids).Updates(tokenWake(tokenWakeRule)).Error; err != nil {
				return err
			}
			if err := tokenMeterOwned(tx, state).UpdateColumn("through", gorm.Expr("MIN(through,coverage_from)")).Error; err != nil {
				return err
			}
		}
		return tx.Save(&job).Error
	})
	return more, err
}

// Return the earliest retained checked fact awaiting this policy, and the
// earliest frozen older judgment without a retained source fact. These are
// separate gaps: only the former can be repaired from normal local facts.
type tokenMeterRuleCoverage struct {
	Pending, Frozen, Unverified int64
	HistoryTruncated            bool
}

func tokenMeterRuleReadCoverage(db *gorm.DB, epoch string, from, to int64, p tokenMeterRulePolicy, job TokenMeterState, historyLimit int) (coverage tokenMeterRuleCoverage, err error) {
	q := db.Model(&TokenMeterObservation{}).Where("source_epoch=? AND created_at>=? AND created_at<? AND checked_at>0", epoch, from, to)
	if job.Task == "rules/"+p.Fingerprint {
		if job.Through == 1 {
			q = q.Where("next_check_at=?", tokenMeterRuleDue)
		} else {
			q = q.Where("(next_check_at=? OR (log_id>? AND log_id<=?))", tokenMeterRuleDue, job.CursorID, job.WindowTo)
		}
	}
	var dates []int64
	if err = q.Order("created_at").Limit(1).Pluck("created_at", &dates).Error; err != nil {
		return
	}
	if len(dates) > 0 {
		coverage.Pending = dates[0]
	}
	// A failed dependency can leave a bounded wall-time retry instead
	// of the priority marker. It still belongs to this policy.
	var retry []int64
	if err = db.Table("token_meter_observations INDEXED BY idx_tm_wake_through").Where(tokenPendingWakeSQL+" AND source_epoch=? AND created_at>=? AND created_at<? AND (wake_reasons & ?)<>0", epoch, from, to, tokenWakeRule).Order("created_at,log_id").Limit(1).Pluck("created_at", &retry).Error; err != nil {
		return
	}
	if len(retry) > 0 && (coverage.Pending == 0 || coverage.Pending > retry[0]) {
		coverage.Pending = retry[0]
	}
	const fp = "COALESCE(CASE WHEN json_valid(evidence_json) THEN json_extract(evidence_json,'$.rule_config.policy_fingerprint') END,'')"
	history := db.Model(&TokenMeterFinding{}).Select("source_epoch,log_id,occurred_at,rule_version,evidence_json").Where("source_epoch=? AND current=1 AND revision>0 AND occurred_at>=? AND occurred_at<?", epoch, from, to)
	if historyLimit > 0 {
		history = history.Order("occurred_at").Limit(historyLimit + 1)
	}
	// Window reports inspect all matching historical versions. The regularly
	// polled health endpoint inspects a bounded prefix and reports an unknown
	// global negative when that prefix is incomplete.
	const grade = "CASE WHEN EXISTS(SELECT 1 FROM token_meter_observations o WHERE o.source_epoch=f.source_epoch AND o.log_id=f.log_id) THEN 0 WHEN (COALESCE(rule_version,'')<>'' AND rule_version<>?) OR (" + fp + "<>'' AND " + fp + "<>?) THEN 1 WHEN COALESCE(rule_version,'')=? AND " + fp + "=? THEN 0 ELSE 2 END"
	var rows []struct {
		Class int
		At    int64
		N     int
	}
	err = db.Table("(?) AS f", history).Select(grade+" AS class,MIN(occurred_at) AS at,count(*) AS n", p.RuleVersion, p.Fingerprint, p.RuleVersion, p.Fingerprint).Group("class").Scan(&rows).Error
	count := 0
	for _, r := range rows {
		count += r.N
		if r.Class == 1 {
			coverage.Frozen = r.At
		} else if r.Class == 2 {
			coverage.Unverified = r.At
		}
	}
	coverage.HistoryTruncated = historyLimit > 0 && count > historyLimit
	return
}

func tokenMeterRuleThrough(through int64, limits ...int64) int64 {
	for _, at := range limits {
		if at > 0 {
			through = min(through, at)
		}
	}
	return through
}
