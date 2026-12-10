package monitor

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"slices"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	customerMoneyStep       = int64(900)
	customerMoneyDays       = 14
	customerMoneyBatch      = 32
	customerBalanceInterval = int64(300)
	// A completed day is re-read from the replica one hour slice at a time.
	// Re-checking each day every 5 minutes kept a source query running on
	// every 5-second turn (14 days x every member batch, around the clock);
	// hourly keeps the same repair coverage at a twelfth of the replica load.
	customerMoneyRepairInterval = int64(3600)
	// Older sums could retain replaced source groups or miss a refund while
	// a member was off the roster. Rebuild them with the bounded money worker.
	customerMoneyVersion = 200 + stabilityTrafficClassificationVersion
)

type CustomerHealthBalance struct {
	UserID        int64 `gorm:"primaryKey;autoIncrement:false"`
	Quota         *int64
	State         string
	CapturedAt    int64
	AttemptedAt   int64
	ActiveChecked bool // The last successful lookup excluded soft-deleted accounts.
}

type CustomerHealthMoneyBucket struct {
	UserID       int64 `gorm:"primaryKey;autoIncrement:false"`
	BucketTs     int64 `gorm:"primaryKey;autoIncrement:false;index"`
	SpendQuota   int64
	RefundQuota  int64
	UnknownQuota int64
	FromMinutes  bool
	NeedsCheck   bool `gorm:"index:idx_customer_money_needs_check,where:needs_check = 1"`
	SeenMinutes  int64
}

type CustomerHealthMoneyDay struct {
	UserID       int64 `gorm:"primaryKey;autoIncrement:false"`
	DayTs        int64 `gorm:"primaryKey;autoIncrement:false;index"`
	Version      int
	ThroughTs    int64
	RepairNextTs int64
	CheckedAt    int64
	RetryAt      int64
}

type CustomerHealthMemberBalance struct {
	State      string   `json:"state"`
	USD        *float64 `json:"usd"`
	Quota      *int64   `json:"quota"`
	CapturedAt int64    `json:"captured_at"`
	Unit       string   `json:"unit"`
}

// A busy WAL snapshot must restart the entire local transaction. Callers
// finish any source I/O and release its shared slot before entering here.
func (m *Monitor) writeCustomerHealthMoney(ctx context.Context, write func(*gorm.DB) error) error {
	local, cancel := context.WithTimeout(ctx, customerHealthQueryTimeout)
	defer cancel()
	return retryUpstreamLocalStore(local, func() error {
		return m.storeDB.WithContext(local).Transaction(write)
	})
}

func (m *Monitor) runCustomerHealthBalanceTurn(ctx context.Context, now time.Time) error {
	var ids []int64
	err := m.storeDB.WithContext(ctx).Raw(`SELECT m.user_id FROM customer_health_members m
 LEFT JOIN customer_health_balances b ON b.user_id=m.user_id
 WHERE COALESCE(b.attempted_at,0)<=? OR (b.state='current' AND COALESCE(b.active_checked,0)=0)
 ORDER BY COALESCE(b.attempted_at,0),m.user_id LIMIT ?`,
		now.Unix()-customerBalanceInterval, customerMoneyBatch).Scan(&ids).Error
	if err != nil || len(ids) == 0 {
		return err
	}
	accounts := make(map[int64]sql.NullInt64, len(ids))
	_, readErr := m.withBackgroundSourceLowRead(ctx, backgroundSourceLowWaitTimeout, 2*time.Second, func(qctx context.Context) error {
		pred, args := usageIn("id", ids)
		rows, err := m.prodDB.QueryContext(qctx, "SELECT id,quota FROM users WHERE deleted_at IS NULL AND "+pred, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id int64
			var quota sql.NullInt64
			if err := rows.Scan(&id, &quota); err != nil {
				return err
			}
			accounts[id] = quota
		}
		return rows.Err()
	})
	records := make([]CustomerHealthBalance, 0, len(ids))
	for _, id := range ids {
		record := CustomerHealthBalance{UserID: id, AttemptedAt: now.Unix(), State: "failed"}
		if readErr == nil {
			record.ActiveChecked = true
			record.CapturedAt = now.Unix()
			switch value, found := accounts[id]; {
			case !found:
				record.State = "not_found"
			case !value.Valid:
				record.State = "missing"
			default:
				record.State = "current"
				record.Quota = &value.Int64
			}
		}
		records = append(records, record)
	}
	columns := []string{"attempted_at", "state"}
	if readErr == nil {
		columns = append(columns, "captured_at", "quota", "active_checked")
	}
	err = m.writeCustomerHealthMoney(ctx, func(tx *gorm.DB) error {
		return tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "user_id"}}, DoUpdates: clause.AssignmentColumns(columns),
			Where: clause.Where{Exprs: []clause.Expression{gorm.Expr(`excluded.attempted_at>customer_health_balances.attempted_at OR
 (excluded.attempted_at=customer_health_balances.attempted_at AND excluded.state<>'failed')`)}}}).Create(&records).Error
	})
	if err != nil {
		return err
	}
	return readErr
}

func customerBalanceView(saved CustomerHealthBalance, now int64) CustomerHealthMemberBalance {
	b := CustomerHealthMemberBalance{State: saved.State, Unit: "USD", CapturedAt: saved.CapturedAt, Quota: saved.Quota}
	if b.State == "" {
		b.State = "missing"
	}
	if b.State == "not_found" {
		b.Quota = nil
		if !saved.ActiveChecked || saved.CapturedAt <= 0 || now-b.CapturedAt > 3*customerBalanceInterval {
			b.State = "stale"
		}
		return b
	}
	if b.Quota != nil {
		amount := float64(*b.Quota) / quotaPerUSD
		b.USD = &amount
		if !saved.ActiveChecked || b.State == "failed" || now-b.CapturedAt > 3*customerBalanceInterval {
			b.State = "stale"
		}
	}
	return b
}

type customerMoneySlice struct {
	day, from, to int64
	repair        bool
	ids           []int64
}

// The left join makes a newly added member eligible even when its company has
// already finished backfilling. A failed slice yields to other due members/days.
func (m *Monitor) nextCustomerMoneySlice(ctx context.Context, now time.Time) (customerMoneySlice, error) {
	day := customerHealthDayStart(now.Unix())
	target := customerHealthSourceFinalizedThrough(now)
	target -= target % customerMoneyStep
	var changed []CustomerHealthMoneyBucket
	if err := m.storeDB.WithContext(ctx).Raw(`SELECT b.user_id,b.bucket_ts FROM customer_health_money_buckets b
 JOIN customer_health_members m ON m.user_id=b.user_id
 JOIN customer_health_money_days d ON d.user_id=b.user_id AND d.day_ts=b.bucket_ts-(b.bucket_ts+28800)%86400
 WHERE b.needs_check=1 AND b.bucket_ts>=? AND b.bucket_ts<? AND d.version=? AND d.through_ts>=b.bucket_ts+900 AND d.retry_at<=?
 ORDER BY b.bucket_ts,b.user_id LIMIT ?`, day-(customerMoneyDays-1)*86400, target, customerMoneyVersion, now.Unix(), customerMoneyBatch).Scan(&changed).Error; err != nil {
		return customerMoneySlice{}, err
	}
	if len(changed) > 0 {
		start := changed[0].BucketTs
		slice := customerMoneySlice{day: customerHealthDayStart(start), from: start, to: start + customerMoneyStep, repair: true}
		for _, b := range changed {
			if b.BucketTs == start {
				slice.ids = append(slice.ids, b.UserID)
			}
		}
		return slice, nil
	}
	var pending []struct {
		UserID, DayTs, ThroughTs, RepairNextTs int64
		Repair                                 bool
	}
	err := m.storeDB.WithContext(ctx).Raw(`WITH RECURSIVE days(day_ts,age) AS (
 SELECT ?,0 UNION ALL SELECT day_ts-86400,age+1 FROM days WHERE age<13
 ), work AS (SELECT m.user_id,d.day_ts,d.age,
 CASE WHEN s.version=? THEN MAX(d.day_ts,s.through_ts) ELSE d.day_ts END AS through_ts,
 CASE WHEN s.version=? AND s.repair_next_ts>=d.day_ts AND s.repair_next_ts<s.through_ts THEN s.repair_next_ts ELSE d.day_ts END AS repair_next_ts,
 COALESCE(s.checked_at,0) AS checked_at,MIN(d.day_ts+86400,?) AS target
 FROM days d CROSS JOIN customer_health_members m LEFT JOIN customer_health_money_days s
 ON s.user_id=m.user_id AND s.day_ts=d.day_ts WHERE COALESCE(s.retry_at,0)<=?)
 SELECT user_id,day_ts,through_ts,repair_next_ts,(through_ts>=target) AS repair
 FROM work WHERE target>day_ts AND (through_ts<target OR checked_at<=?)
 ORDER BY (through_ts>=target), CASE WHEN through_ts<target THEN age ELSE checked_at END,
 day_ts,through_ts,user_id LIMIT ?`, day, customerMoneyVersion, customerMoneyVersion, target, now.Unix(), now.Unix()-customerMoneyRepairInterval, customerMoneyBatch).Scan(&pending).Error
	if err != nil || len(pending) == 0 {
		return customerMoneySlice{}, err
	}
	first := pending[0]
	start := first.ThroughTs
	if first.Repair {
		start = first.RepairNextTs
	}
	slice := customerMoneySlice{day: first.DayTs, from: start, to: min(target, first.DayTs+86400, start+3600), repair: first.Repair}
	for _, p := range pending {
		if p.DayTs == first.DayTs && p.ThroughTs == first.ThroughTs && p.Repair == first.Repair && (!p.Repair || p.RepairNextTs == start) {
			slice.ids = append(slice.ids, p.UserID)
		}
	}
	return slice, nil
}

func (m *Monitor) readCustomerMoneySource(ctx context.Context, slice customerMoneySlice) ([]CustomerHealthMoneyBucket, error) {
	in, args := usageIn("user_id", slice.ids)
	args = append([]any{slice.from, slice.to}, args...)
	// Same index as the portal member sums over user_id IN (...): without the
	// hint the optimizer may walk (created_at, type) and read every site-wide
	// row of the hour for at most 32 members.
	source := "logs"
	if m.usageLogsMySQL() {
		source = "logs FORCE INDEX (idx_user_created_type)"
	}
	rows, err := m.prodDB.QueryContext(ctx, `SELECT /*+ MAX_EXECUTION_TIME(1800) */ user_id,created_at-created_at%900 AS bucket,
 COALESCE(SUM(CASE WHEN type=2 THEN quota END),0),COALESCE(SUM(CASE WHEN type=6 THEN quota END),0),COUNT(*)-COUNT(quota)
 FROM `+source+` WHERE created_at>=? AND created_at<? AND type IN (2,6) AND `+in+" AND NOT ("+channelTestLogPredicateSQL()+") GROUP BY user_id,bucket", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []CustomerHealthMoneyBucket
	for rows.Next() {
		var b CustomerHealthMoneyBucket
		if err := rows.Scan(&b.UserID, &b.BucketTs, &b.SpendQuota, &b.RefundQuota, &b.UnknownQuota); err != nil {
			return nil, err
		}
		result = append(result, b)
	}
	return result, rows.Err()
}

func customerMoneyLocalRows(tx *gorm.DB, slice customerMoneySlice) ([]CustomerHealthMoneyBucket, bool, error) {
	proof, err := customerHealthSnapshotDayCoverage(tx, slice.day, slice.day)
	if err != nil || proof.ThroughTs < slice.to {
		return nil, false, err
	}
	covered, err := customerMoneyMinutesCovered(tx, slice.from, slice.to)
	if err != nil || !covered {
		return nil, false, err
	}
	// A partial replay cannot replace the rest of a newer independent read.
	if slice.repair {
		var unverifiable bool
		err = tx.Raw(`SELECT EXISTS(SELECT 1 FROM customer_health_money_buckets
 WHERE bucket_ts>=? AND bucket_ts<? AND user_id IN ? AND COALESCE(from_minutes,0)=0 AND COALESCE(seen_minutes,0)<>32767)`, slice.from, slice.to, slice.ids).Scan(&unverifiable).Error
		if err != nil || unverifiable {
			return nil, false, err
		}
	}
	var old bool
	if err = tx.Raw(`SELECT EXISTS(SELECT 1 FROM capacity_user_minute_samples WHERE bucket_ts>=? AND bucket_ts<? AND user_id IN ? AND COALESCE(traffic_class_version,0)<>?)`, slice.from, slice.to, slice.ids, stabilityTrafficClassificationVersion).Scan(&old).Error; err != nil || old {
		return nil, false, err
	}
	var rows []CustomerHealthMoneyBucket
	err = tx.Raw(`SELECT user_id,bucket_ts-bucket_ts%900 AS bucket_ts,SUM(quota) AS spend_quota,SUM(refund_quota) AS refund_quota,
 SUM(`+customerMoneyMinuteUnknownSQL+`) AS unknown_quota
 FROM capacity_user_minute_samples s WHERE bucket_ts>=? AND bucket_ts<? AND user_id IN ? GROUP BY user_id,(bucket_ts-bucket_ts%900)`, slice.from, slice.to, slice.ids).Scan(&rows).Error
	for i := range rows {
		rows[i].FromMinutes = true
	}
	return rows, err == nil, err
}

func publishCustomerMoney(tx *gorm.DB, slice customerMoneySlice, rows []CustomerHealthMoneyBucket, now int64) error {
	// Check every previous prefix before replacing any buckets. A stale query
	// cannot certify a hole or mix results from a previous classification rule.
	var old []CustomerHealthMoneyDay
	if err := tx.Where("day_ts=? AND user_id IN ?", slice.day, slice.ids).Find(&old).Error; err != nil {
		return err
	}
	byID := map[int64]CustomerHealthMoneyDay{}
	for _, d := range old {
		byID[d.UserID] = d
	}
	days := make([]CustomerHealthMoneyDay, 0, len(slice.ids))
	var reset []int64
	for _, id := range slice.ids {
		d := byID[id]
		if d.CheckedAt > now {
			return nil
		}
		if d.Version != customerMoneyVersion {
			if slice.from != slice.day || slice.repair {
				return nil
			}
			reset = append(reset, id)
			d = CustomerHealthMoneyDay{UserID: id, DayTs: slice.day, Version: customerMoneyVersion, ThroughTs: slice.day}
		}
		if !slice.repair && d.ThroughTs != slice.from || slice.repair && d.ThroughTs < slice.to {
			return nil
		}
		if slice.repair {
			d.RepairNextTs = slice.to
			if d.RepairNextTs >= d.ThroughTs {
				d.RepairNextTs = slice.day
			}
		} else {
			d.ThroughTs = slice.to
		}
		d.CheckedAt, d.RetryAt = now, 0
		days = append(days, d)
	}
	if len(reset) > 0 {
		if err := tx.Where("user_id IN ? AND bucket_ts>=? AND bucket_ts<?", reset, slice.day, slice.day+86400).Delete(&CustomerHealthMoneyBucket{}).Error; err != nil {
			return err
		}
	}
	if err := tx.Where("user_id IN ? AND bucket_ts>=? AND bucket_ts<?", slice.ids, slice.from, slice.to).Delete(&CustomerHealthMoneyBucket{}).Error; err != nil {
		return err
	}
	if len(rows) > 0 {
		if err := tx.CreateInBatches(rows, 100).Error; err != nil {
			return err
		}
	}
	return tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&days).Error
}

var errCustomerMoneyMinutePending = errors.New("earlier minute read awaiting publication")

func (m *Monitor) runCustomerHealthMoneyTurn(ctx context.Context, now time.Time) (bool, error) {
	slice, err := m.nextCustomerMoneySlice(ctx, now)
	if err != nil || len(slice.ids) == 0 {
		return false, err
	}
	localOnly := m.cfg.LocalSnapshotOnly || m.cfg.CustomerHealthSourceShortWindow || m.prodDB == nil
	minuteFloor := metricMinuteRetentionCutoff(now.Unix(), m.cfg.RetentionDays)
	if (!slice.repair || localOnly) && (m.cfg.CustomerHealthSourceEnabled || slice.from >= minuteFloor) {
		var published bool
		err = m.writeCustomerHealthMoney(ctx, func(tx *gorm.DB) error {
			published = false
			rows, available, err := customerMoneyLocalRows(tx, slice)
			if err != nil || !available {
				return err
			}
			published = true
			return publishCustomerMoney(tx, slice, rows, now.Unix())
		})
		if published || err != nil {
			return published && err == nil, err
		}
	}
	var rows []CustomerHealthMoneyBucket
	if !localOnly {
		proofs, proofErr := customerMoneyMinuteProofs(m.storeDB.WithContext(ctx), slice.from, slice.to)
		if proofErr != nil {
			return false, proofErr
		}
		_, err = m.withBackgroundSourceLowRead(ctx, backgroundSourceLowWaitTimeout, 2*time.Second, func(qctx context.Context) error {
			// While holding the source slot we can see every earlier sampler
			// read. Retry when one can still replace this window's facts.
			if m.pendingUserMinutes(slice.from, slice.to) {
				return errCustomerMoneyMinutePending
			}
			var e error
			rows, e = m.readCustomerMoneySource(qctx, slice)
			return e
		})
		if errors.Is(err, errCustomerMoneyMinutePending) {
			return false, nil
		}
		if err == nil {
			var published bool
			writeErr := m.writeCustomerHealthMoney(ctx, func(tx *gorm.DB) error {
				current, err := customerMoneyMinuteProofs(tx, slice.from, slice.to)
				published = err == nil && slices.Equal(proofs, current)
				if !published {
					return err // A new minute replay owns this window. Retry the source next turn.
				}
				return publishCustomerMoney(tx, slice, rows, now.Unix())
			})
			return published && writeErr == nil, writeErr
		}
	}
	// Preserve a previously certified prefix during a retry. The holdoff also
	// permits older locally certified days to progress in short-window mode.
	paused := make([]CustomerHealthMoneyDay, 0, len(slice.ids))
	for _, id := range slice.ids {
		paused = append(paused, CustomerHealthMoneyDay{UserID: id, DayTs: slice.day, RetryAt: now.Unix() + customerBalanceInterval})
	}
	writeErr := m.writeCustomerHealthMoney(ctx, func(tx *gorm.DB) error {
		return tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "user_id"}, {Name: "day_ts"}}, DoUpdates: clause.AssignmentColumns([]string{"retry_at"}), Where: clause.Where{Exprs: []clause.Expression{gorm.Expr("customer_health_money_days.checked_at < ?", now.Unix())}}}).Create(&paused).Error
	})
	if writeErr != nil {
		return false, writeErr
	}
	return false, err
}

func pruneCustomerMoney(tx *gorm.DB, now int64) error {
	oldest := customerHealthDayStart(now) - (customerMoneyDays-1)*86400
	if err := tx.Where("bucket_ts<?", oldest).Delete(&CustomerHealthMoneyMinuteCoverage{}).Error; err != nil {
		return err
	}
	if err := tx.Where("bucket_ts<?", oldest).Delete(&CustomerHealthMoneyBucket{}).Error; err != nil {
		return err
	}
	if err := tx.Where("day_ts<?", oldest).Delete(&CustomerHealthMoneyDay{}).Error; err != nil {
		return err
	}
	return tx.Where("NOT EXISTS(SELECT 1 FROM customer_health_members WHERE user_id=customer_health_balances.user_id)").Delete(&CustomerHealthBalance{}).Error
}

func (m *Monitor) runCustomerHealthMoney(ctx context.Context) {
	if m.storeDB == nil || m.prodDB == nil {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	var prunedDay int64
	for {
		now := time.Now()
		if err := m.runCustomerHealthBalanceTurn(ctx, now); err != nil && ctx.Err() == nil {
			slog.Warn("客户维护余额来源暂不可用")
		}
		if _, err := m.runCustomerHealthMoneyTurn(ctx, now); err != nil && ctx.Err() == nil {
			slog.Warn("客户维护金额窗口推迟重试")
		}
		if day := customerHealthDayStart(now.Unix()); day != prunedDay {
			if m.writeCustomerHealthMoney(ctx, func(tx *gorm.DB) error { return pruneCustomerMoney(tx, now.Unix()) }) == nil {
				prunedDay = day
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
