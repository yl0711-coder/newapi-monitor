package monitor

import (
	"encoding/json"
	"gorm.io/gorm"
	"strings"
	"time"
)

// Only local data in the dispatch snapshot. At most one company per
// private company envelope, and a single publication per governance batch.
type acSendProof struct {
	Governance *acBatch
	Money      *CustomerHealthRow
}

func (m *Monitor) acCheckCurrent(tx *gorm.DB, p *acSendProof, r acRule, e *acEvent, now int64) string {
	// Use the exact same business readers against this transaction. Never
	// borrow the live Monitor's other connections or re-enter the scheduler.
	view := &Monitor{storeDB: tx, cfg: m.cfg}
	if r.Zone == "governance" {
		return view.acCheckPause(p, r, e, now)
	}
	return view.acCheckCompany(p, r, e, now)
}
func (m *Monitor) acCheckCompany(p *acSendProof, r acRule, e *acEvent, now int64) string {
	tx := m.storeDB
	group, err := acBalancePolicy(tx, e.Subject)
	if err != nil {
		return "facts_pending"
	}
	if group.ID == 0 || r.Kind == "balance" && group.MonthlyCard {
		return "changed"
	}
	var members []CustomerHealthMember
	if err := tx.Select("user_id,group_id,added_at").Where("group_id=?", group.ID).Order("user_id").Find(&members).Error; err != nil {
		return "facts_pending"
	}
	fingerprint := customerHealthMembershipFingerprint([]customerHealthCompany{{members: members}})
	var digest string
	q := tx.Raw("SELECT digest FROM ac_subject_sample WHERE rule=? AND condition=? AND subject=? AND complete=1", r.ID, r.Condition, e.Subject).Scan(&digest)
	if q.Error != nil || q.RowsAffected != 1 {
		return "facts_pending"
	}
	if len(members) == 0 || !strings.HasPrefix(digest, fingerprint+"/") {
		return "changed"
	}
	for _, member := range members {
		if member.AddedAt > e.Latest {
			return "changed"
		}
	}
	if err := tx.Model(&CustomerHealthGroup{}).Select("name").Where("id=?", group.ID).Scan(&group.Name).Error; err != nil {
		return "facts_pending"
	}
	row := CustomerHealthRow{Company: group.Name, GroupID: group.ID, Members: members, MonthlyCard: group.MonthlyCard, BalanceRevision: group.BalanceRevision}
	at := time.Unix(now, 0)
	var fact acFact
	if r.Kind == "stability" {
		fact = m.acCurrentStability(row, at)
	} else {
		from, to, _ := customerHealthDayRange(at)
		target := min(to, customerHealthSourceFinalizedThrough(at))
		if p.Money == nil || p.Money.GroupID != group.ID {
			rows := []CustomerHealthRow{row}
			m.attachCustomerHealthSpendBatch(tx.Statement.Context, rows, from, to, at)
			m.attachCustomerHealthMoney(tx.Statement.Context, rows, from, target, at)
			p.Money = &rows[0]
		}
		fact = acMoneyFact(r, *p.Money, target)
	}
	if fact.Unknown || fact.Membership != fingerprint || fact.Through < e.Through {
		return "facts_pending"
	}
	if !acSameCompany(e.Evidence, row, r.Kind) || fact.Removed || fact.Hit != (e.Status == "active") {
		return "changed"
	}
	e.Through, e.Evidence = fact.Through, fact.Evidence
	return ""
}

func (m *Monitor) acCurrentStability(row CustomerHealthRow, at time.Time) acFact {
	invalid := acFact{Unknown: true}
	from, target := customerHealthSourceRange(at)
	db := m.storeDB
	state := m.customerHealthCollectionStatusWithContext(db.Statement.Context, from, target)
	end := min(state.TargetTs, state.ThroughTs)
	if !state.MetricsAvailable || end <= from || target-end > 120 {
		return invalid
	}
	// Same totals and classification policy as customerHealthUsage, scoped
	// to the send-time roster instead of rebuilding every company.
	var sums struct{ Total, Anomaly, Failed, Invalid int64 }
	q := db.Model(&CapacityUserMinuteSample{}).Select(`COALESCE(SUM(success+anomaly+failed),0) AS total,
	COALESCE(SUM(customer_health_anomaly),0) AS anomaly, COALESCE(SUM(customer_health_failed),0) AS failed,
	COALESCE(MAX(CASE WHEN traffic_class_version=? AND customer_health_version=? THEN 0 ELSE 1 END),0) AS invalid`, stabilityTrafficClassificationVersion, customerHealthStabilityPolicyVersion).
		Where("user_id IN ? AND bucket_ts>=? AND bucket_ts<?", customerHealthMemberIDs(row.Members), from, end).Scan(&sums)
	if q.Error != nil || sums.Invalid != 0 {
		return invalid
	}
	row.MetricsReady, row.Total = true, sums.Total
	row.StabilityPct = customerHealthStability(sums.Total, sums.Anomaly, sums.Failed)
	return acStabilityFact(row, from, end)
}

func (m *Monitor) acCheckPause(p *acSendProof, r acRule, e *acEvent, now int64) string {
	if p.Governance == nil {
		report, err := m.loadGroupGovernanceRealtime(m.storeDB.Statement.Context)
		if err != nil || report == nil || report.Through > now {
			return "facts_pending"
		}
		b := acGovernance(r, report)
		p.Governance = &b
	}
	b := p.Governance
	if b.Status != "ok" || b.Through < e.Through {
		return "facts_pending"
	}
	for _, f := range b.Facts {
		if f.Subject != e.Subject {
			continue
		}
		if e.Status != "active" {
			return "changed"
		}
		// A different affected scope must pass evaluation before authorizing
		// a different message. Do not mix an old trigger into the new facts.
		if !acSamePause(f.Evidence, e.Evidence) {
			return "facts_pending"
		}
		e.Through, e.Evidence = f.Through, f.Evidence
		return ""
	}
	if e.Status == "active" {
		return "changed"
	}
	e.Through = b.Through
	return ""
}

func acSamePause(latest, saved string) bool {
	var a, b acSummary
	if json.Unmarshal([]byte(latest), &a) != nil || json.Unmarshal([]byte(saved), &b) != nil {
		return false
	}
	return a.Binding != "" && a.Binding == b.Binding || a.Binding == "" && latest == saved
}
func acSameCompany(saved string, row CustomerHealthRow, kind string) bool {
	var summary acSummary
	if json.Unmarshal([]byte(saved), &summary) != nil {
		return false
	}
	// Legacy and recovery evidence has only the checked membership digest.
	return summary.Binding == "" || summary.Binding == acRosterBinding(row, kind)
}
