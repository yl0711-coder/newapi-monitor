package monitor

import (
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type customerMoneyBucketKey struct{ user, bucket int64 }
type customerMoneyParts struct{ spend, refund, unknown int64 }

const customerMoneyMinuteUnknownSQL = `CASE WHEN s.quota IS NULL OR s.refund_quota IS NULL OR s.money_unknown_quota IS NULL THEN 1 ELSE s.money_unknown_quota END`

// Called before the user-minute upsert, in the same transaction. Compare the
// observed portion with its previous minute facts. Never splice old local
// minutes into an independent full-bucket read. Partial changes to such a
// bucket withhold the amount until the bounded reread or 15 fresh minutes.
func reconcileCustomerMoneyMinutes(tx *gorm.DB, from, to int64, samples []CapacityUserMinuteSample) error {
	if from >= to || from%60 != 0 || to%60 != 0 {
		return nil
	}
	var watches []int64
	// A member can rejoin before their certified days expire. A replay must
	// revise those retained amounts even while the member is off the roster.
	if err := tx.Raw(`SELECT DISTINCT user_id FROM customer_health_money_days
 WHERE day_ts BETWEEN ? AND ? AND version=? AND through_ts>?`, customerHealthDayStart(from), customerHealthDayStart(to-1), customerMoneyVersion, from).Scan(&watches).Error; err != nil || len(watches) == 0 {
		return err
	}
	selected := map[int64]bool{}
	for _, u := range watches {
		selected[u] = true
	}
	incoming := map[customerMoneyBucketKey]customerMoneyParts{}
	for _, s := range samples {
		if !selected[s.UserID] || s.BucketTs < from || s.BucketTs >= to {
			continue
		}
		key := customerMoneyBucketKey{s.UserID, s.BucketTs - s.BucketTs%customerMoneyStep}
		p := incoming[key]
		p.spend += s.Quota
		p.refund += s.RefundQuota
		p.unknown += s.MoneyUnknownQuota
		incoming[key] = p
	}
	// A slice with no matching source row can finish (or correct) an existing
	// sparse bucket too; its absence is observed, not inferred from old data.
	var saved []CustomerHealthMoneyBucket
	if err := tx.Select("user_id,bucket_ts").Where("bucket_ts>=? AND bucket_ts<?", from-from%customerMoneyStep, to).Find(&saved).Error; err != nil {
		return err
	}
	for _, s := range saved {
		key := customerMoneyBucketKey{s.UserID, s.BucketTs}
		if _, ok := incoming[key]; !ok && selected[s.UserID] {
			incoming[key] = customerMoneyParts{}
		}
	}
	var args []any
	for k := range incoming {
		args = append(args, k.user, k.bucket)
		if len(args) == 2*customerMoneyBatch {
			if err := reconcileCustomerMoneyBatch(tx, args, incoming, from, to); err != nil {
				return err
			}
			args = args[:0]
		}
	}
	if len(args) > 0 {
		return reconcileCustomerMoneyBatch(tx, args, incoming, from, to)
	}
	return nil
}

func reconcileCustomerMoneyBatch(tx *gorm.DB, args []any, incoming map[customerMoneyBucketKey]customerMoneyParts, from, to int64) error {
	values := strings.TrimSuffix(strings.Repeat("(?,?),", len(args)/2), ",")
	type previous struct {
		CustomerHealthMoneyBucket
		MinuteProof, OldSpend, OldRefund, OldUnknown, OtherSpend, OtherRefund, OtherUnknown int64
	}
	var rows []previous
	err := tx.Raw(`WITH keys(u,b) AS (VALUES `+values+`), bounds(l,r) AS (VALUES (?,?))
 SELECT k.u AS user_id,k.b AS bucket_ts,c.spend_quota,c.refund_quota,c.unknown_quota,c.needs_check,c.from_minutes,c.seen_minutes,
 p.minutes AS minute_proof,
 SUM(CASE WHEN s.bucket_ts>=l AND s.bucket_ts<r THEN s.quota ELSE 0 END) AS old_spend,
 SUM(CASE WHEN s.bucket_ts>=l AND s.bucket_ts<r THEN s.refund_quota ELSE 0 END) AS old_refund,
 SUM(CASE WHEN s.bucket_ts>=l AND s.bucket_ts<r THEN `+customerMoneyMinuteUnknownSQL+` ELSE 0 END) AS old_unknown,
 SUM(CASE WHEN s.bucket_ts<l OR s.bucket_ts>=r THEN s.quota ELSE 0 END) AS other_spend,
 SUM(CASE WHEN s.bucket_ts<l OR s.bucket_ts>=r THEN s.refund_quota ELSE 0 END) AS other_refund,
 SUM(CASE WHEN s.bucket_ts<l OR s.bucket_ts>=r THEN `+customerMoneyMinuteUnknownSQL+` ELSE 0 END) AS other_unknown
 FROM keys k CROSS JOIN bounds JOIN customer_health_money_days d ON d.user_id=k.u AND d.day_ts=k.b-(k.b+28800)%86400
 LEFT JOIN customer_health_money_buckets c ON c.user_id=k.u AND c.bucket_ts=k.b
 LEFT JOIN customer_health_money_minute_coverages p ON p.bucket_ts=k.b AND p.version=d.version
 LEFT JOIN capacity_user_minute_samples s ON s.user_id=k.u AND s.bucket_ts>=k.b AND s.bucket_ts<k.b+900
 WHERE d.version=? AND d.through_ts>=k.b+900 GROUP BY k.u,k.b`, append(args, from, to, customerMoneyVersion)...).Scan(&rows).Error
	if err != nil {
		return err
	}
	const whole = (1 << 15) - 1
	var changed []CustomerHealthMoneyBucket
	for _, r := range rows {
		next := r.CustomerHealthMoneyBucket
		p := incoming[customerMoneyBucketKey{r.UserID, r.BucketTs}]
		read := customerMoneyMinuteMask(r.BucketTs, from, to)
		coverage := r.MinuteProof | read
		fresh := r.SeenMinutes | read
		if coverage == whole && (r.FromMinutes || fresh == whole) {
			next.SpendQuota, next.RefundQuota, next.UnknownQuota = r.OtherSpend+p.spend, r.OtherRefund+p.refund, r.OtherUnknown+p.unknown
			next.FromMinutes, next.NeedsCheck, next.SeenMinutes = true, false, 0
		} else if r.NeedsCheck || p != (customerMoneyParts{r.OldSpend, r.OldRefund, r.OldUnknown}) || p.unknown > 0 && r.UnknownQuota == 0 {
			next.NeedsCheck, next.SeenMinutes = true, fresh
		}
		if next != r.CustomerHealthMoneyBucket {
			changed = append(changed, next)
		}
	}
	if len(changed) == 0 {
		return nil
	}
	return tx.Clauses(clause.OnConflict{UpdateAll: true}).CreateInBatches(changed, customerMoneyBatch).Error
}
