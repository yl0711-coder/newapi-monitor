package monitor

import (
	"gorm.io/gorm"
	"strconv"
	"strings"
)

// The revision fences even a rapid on/off change between the source read
// and evaluation. Old callers without a company record use revision zero.
func acBalancePolicy(tx *gorm.DB, subject string) (CustomerHealthGroup, error) {
	var p CustomerHealthGroup
	name, _, _ := strings.Cut(subject, " / ")
	id, err := strconv.ParseInt(strings.TrimPrefix(name, "公司 "), 10, 64)
	if err != nil || id <= 0 || !strings.HasPrefix(name, "公司 ") {
		return p, nil
	}
	err = tx.Select("id", "monthly_card", "balance_revision").Where("id=?", id).Limit(1).Find(&p).Error
	return p, err
}

// Same transaction as the company edit. Preserve closed cycles, outstanding
// acknowledgements and the audit trail. Never synthesize a recovery.
func acRetireMonthly(tx *gorm.DB, id, now int64) error {
	subject := "公司 " + strconv.FormatInt(id, 10)
	var states []acState
	if err := tx.Table("ac_subject_state s").Select("s.*").Joins("JOIN ac_rule r ON r.id=s.rule").Where("r.kind='balance' AND (s.subject=? OR s.subject LIKE ?)", subject, subject+" / %").Find(&states).Error; err != nil {
		return err
	}
	for i := range states {
		if err := acRebaseCompany(tx, &states[i], acFact{Removed: true, Monthly: true}, now); err != nil {
			return err
		}
	}
	return tx.Exec("UPDATE ac_delivery SET state='suppressed',result='monthly_card' WHERE state IN ('pending','leased') AND EXISTS (SELECT 1 FROM ac_event e WHERE e.id=ac_delivery.event AND e.kind='balance' AND (e.subject=? OR e.subject LIKE ?))", subject, subject+" / %").Error
}
