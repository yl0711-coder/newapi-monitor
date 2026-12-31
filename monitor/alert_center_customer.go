package monitor

import (
	"context"
	"fmt"
	"gorm.io/gorm"
	"math/big"
	"strconv"
	"strings"
	"time"
)

func acMoneyFact(r acRule, row CustomerHealthRow, target int64) acFact {
	p := row.SpendPattern
	f := acFact{Subject: "公司 " + strconv.FormatInt(row.GroupID, 10), Membership: p.MembershipFingerprint, Through: p.AsOfTs, Stamp: p.AsOfTs, Unknown: true}
	if r.Kind == "balance" {
		f.BalanceRevision = row.BalanceRevision
		if row.MonthlyCard {
			f.Removed = true
			return f
		}
	}
	if p.AsOfTs <= 0 || p.AsOfTs < target || p.MembershipFingerprint == "" || len(row.Members) == 0 {
		return f
	}
	if r.Kind == "spend" {
		// Minute coverage certifies freshness, not a new comparison period.
		f.Stamp, f.Through = p.CutoffTs, p.CutoffTs
		if p.CutoffTs <= 0 || p.CutoffTs != target-target%customerMoneyStep || p.TodayUSD == nil || p.LowerUSD == nil || p.TypicalUSD == nil || *p.TypicalUSD <= 0 {
			return f
		}
		switch p.Decision {
		case "normal":
			f.Hit = false
		case "hit":
			f.Hit = true
		default:
			return f
		}
		f.Unknown = false
		if r.Zone != "" {
			return acZoneMoney(r, row, f)
		}
		f.Evidence = fmt.Sprintf("同期净消耗 %.4f USD，下限 %.4f USD，%s", *p.TodayUSD, *p.LowerUSD, p.Reason)
		return f
	}
	b := row.CompanyBalance
	if b.State != "low" && b.State != "sufficient" {
		return f
	}
	for _, v := range row.Members {
		if v.Balance.State != "current" || v.Balance.CapturedAt <= 0 {
			return f
		}
		f.Through = min(f.Through, v.Balance.CapturedAt)
	}
	median := customerDailyMedian(p)
	if median == nil || median.Sign() <= 0 {
		return f
	}
	f.Stamp = f.Through
	f.Unknown = false
	if r.Zone != "" {
		return acZoneMoney(r, row, f)
	}
	cmp := new(big.Rat).SetInt(&b.quota).Cmp(median)
	f.Stamp = f.Through
	f.Hit = cmp < 0 || r.Inclusive && cmp == 0
	f.Unknown = false
	f.Evidence = fmt.Sprintf("余额 %s quota，同类日中位数 %s quota，等于一天报警 %t", b.quota.String(), median.RatString(), r.Inclusive)
	return f
}

// Adopt the last v78 cycle only for an exact roster match. Leave archived
// cycles intact. Other legacy subjects are retired by the roster diff.
func acAdoptCompany(tx *gorm.DB, r acRule, f acFact, s *acState) error {
	if f.Membership == "" || s.Rule != "" {
		return nil
	}
	key := f.Subject + " / " + f.Membership
	args := []any{r.ID, r.Condition, key}
	if err := tx.Table("ac_subject_state").Where("rule=? AND condition=? AND subject=?", args...).Limit(1).Find(s).Error; err != nil || s.Rule == "" {
		return err
	}
	if err := tx.Exec("UPDATE ac_subject_state SET subject=? WHERE rule=? AND condition=? AND subject=?", f.Subject, r.ID, r.Condition, key).Error; err != nil {
		return err
	}
	if err := tx.Exec("UPDATE ac_subject_sample SET subject=?,digest=?||'/'||digest WHERE rule=? AND condition=? AND subject=?", f.Subject, f.Membership, r.ID, r.Condition, key).Error; err != nil {
		return err
	}
	s.Subject = f.Subject
	return tx.Exec("UPDATE ac_event SET subject=? WHERE rule=? AND condition=? AND subject=? AND cycle=?", f.Subject, r.ID, r.Condition, key, s.Cycle).Error
}

// Replacing the roster ends the old comparison, it cannot prove recovery.
// Keep its cycle number and audit trail, but never inherit confirmations,
// cooldowns or queued mail. A new complete sample can start the next cycle.
func acRebaseCompany(tx *gorm.DB, s *acState, f acFact, now int64) error {
	if s.Rule == "" {
		return nil
	}
	args := []any{s.Rule, s.Condition, s.Subject}
	if !f.Removed {
		if f.Membership == "" {
			return nil
		}
		var previous struct{ Digest string }
		if err := tx.Table("ac_subject_sample").Select("digest").Where("rule=? AND condition=? AND subject=?", args...).Limit(1).Find(&previous).Error; err != nil {
			return err
		}
		if strings.HasPrefix(previous.Digest, f.Membership+"/") {
			return nil
		}
	}
	reason, code := "公司名单变化，重新核验", "membership_changed"
	if f.Monthly {
		reason, code = "月卡用户，停止余额判断", "monthly_card"
	}
	if s.Active != "" {
		if err := tx.Exec("INSERT INTO ac_event_change SELECT ?,id,?,through,'changed',? FROM ac_event WHERE id=? AND status='active'", wbID(), now, reason, s.Active).Error; err != nil {
			return err
		}
		if err := tx.Exec("UPDATE ac_event SET status='changed',latest=? WHERE id=? AND status='active'", now, s.Active).Error; err != nil {
			return err
		}
	}
	if s.Cycle > 0 {
		event := []any{s.Rule, s.Condition, s.Subject, s.Cycle}
		if err := tx.Exec("UPDATE ac_delivery SET state='suppressed',result=? WHERE event IN (SELECT id FROM ac_event WHERE rule=? AND condition=? AND subject=? AND cycle=?) AND state IN ('pending','leased')", append([]any{code}, event...)...).Error; err != nil {
			return err
		}
		if err := tx.Exec("UPDATE ac_event SET delivery='changed' WHERE rule=? AND condition=? AND subject=? AND cycle=? AND delivery='pending'", event...).Error; err != nil {
			return err
		}
	}
	s.Stamp, s.Hits, s.Misses, s.LastSent, s.Active = 0, 0, 0, 0, ""
	if f.Removed {
		if err := tx.Exec("UPDATE ac_subject_sample SET digest='',complete=0,at=? WHERE rule=? AND condition=? AND subject=?", now, s.Rule, s.Condition, s.Subject).Error; err != nil {
			return err
		}
		return acWriteState(tx, *s)
	}
	return nil
}
func (m *Monitor) acMoneyRows(ctx context.Context, now time.Time) ([]CustomerHealthRow, int64, error) {
	var rows []CustomerHealthRow
	// Page by the company primary key, then fetch only those members in the
	// same snapshot. Do not materialize email, notes or unrelated account data.
	err := m.storeDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var after int64
		for {
			var groups []CustomerHealthGroup
			if err := tx.Model(&CustomerHealthGroup{}).Where("id>?", after).Order("id").Limit(100).Select("id", "name", "monthly_card", "balance_revision").Find(&groups).Error; err != nil {
				return err
			}
			if len(groups) == 0 {
				return nil
			}
			ids := make([]int64, 0, len(groups))
			for _, g := range groups {
				ids = append(ids, g.ID)
			}
			members := map[int64][]CustomerHealthMember{}
			var lastGroup, lastUser int64
			for {
				var page []CustomerHealthMember
				if err := tx.Select("group_id", "user_id", "added_at").Where("group_id IN ? AND (group_id,user_id)>(?,?)", ids, lastGroup, lastUser).Order("group_id,user_id").Limit(200).Find(&page).Error; err != nil {
					return err
				}
				for _, v := range page {
					members[v.GroupID] = append(members[v.GroupID], v)
					lastGroup, lastUser = v.GroupID, v.UserID
				}
				if len(page) < 200 {
					break
				}
			}
			for _, g := range groups {
				id := g.ID
				if len(members[id]) > 0 {
					rows = append(rows, CustomerHealthRow{GroupID: id, Company: g.Name, MonthlyCard: g.MonthlyCard, BalanceRevision: g.BalanceRevision, Members: members[id]})
				}
				after = id
			}
			if len(groups) < 100 {
				return nil
			}
		}
	})
	if err != nil {
		return nil, 0, err
	}
	from, to, _ := customerHealthDayRange(now)
	target := min(to, customerHealthSourceFinalizedThrough(now))
	for i := 0; i < len(rows); i += 100 {
		if ctx.Err() != nil {
			return nil, 0, ctx.Err()
		}
		page := rows[i:min(i+100, len(rows))]
		m.attachCustomerHealthSpendBatch(ctx, page, from, to, now)
		m.attachCustomerHealthMoney(ctx, page, from, target, now)
	}
	return rows, target, nil
}
func acMoney(r acRule, rows []CustomerHealthRow, target int64) acBatch {
	b := acBatch{Status: "金额或余额覆盖不足"}
	if r.Zone != "" && target > 0 && len(rows) == 0 {
		return acBatch{Status: "ok", Through: target}
	}
	for _, row := range rows {
		if r.Kind == "balance" && row.MonthlyCard || !acAllowed(r.Scope, strconv.FormatInt(row.GroupID, 10)) {
			continue
		}
		f := acMoneyFact(r, row, target)
		b.Facts = append(b.Facts, f)
		if !f.Unknown {
			b.Through = max(b.Through, f.Through)
			b.Status = "ok"
		}
	}
	if r.Zone != "" && len(b.Facts) == 0 && target > 0 {
		return acBatch{Status: "ok", Through: target}
	}
	for _, f := range b.Facts {
		if f.Unknown && b.Status == "ok" {
			b.Status = "partial"
		}
	}
	return b
}
