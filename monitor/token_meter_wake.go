package monitor

import "gorm.io/gorm"

// 1 and 2 are durable priority markers, not wall times. Rule work also
// covers peers and receipts, but only a decision on this version may clear
// the merged causes. Keep old stores with markers but no reason bits valid.
const (
	tokenWakeEntry int64 = 1 << iota
	tokenWakePeer
	tokenWakeRule
	tokenWakeVendor
	tokenWakeSource
	// Persist the deadline comparison at journal consumption, independently
	// of the due priority and any later retry. Only legacy evidence without
	// a receipt timestamp needs this upper bound on arrival.
	tokenWakeBeforeExpiry
	// A failed read alone does not prove that an event arrived.
	tokenWakeReadRetry
	// A dated, late receipt must not turn an earlier due time into a legacy receipt.
	tokenWakeLateReceipt
)

const tokenPendingReviewSQL = "COALESCE(checked_at,0)=0 OR next_check_at IN (1,2)"
const tokenPendingWakeSQL = "wake_reasons<>0"
const tokenPendingAnySQL = "(" + tokenPendingReviewSQL + " OR " + tokenPendingWakeSQL + ")"

// Existing v76 index is unchanged. An independent, normally empty partial
// index covers entries and failed reads waiting for their bounded retry.
func tokenPendingThrough(db *gorm.DB, epoch string, from, end int64) (int64, error) {
	return tokenThrough(db, epoch, from, end, tokenPendingReviewSQL)
}

// Legacy first checks with no due time are counted in the first queue.
// The committed assessor owns that boundary. Clamp immediately for a
// concurrent wake even when the assessor has yet to claim its next batch.
func tokenReviewThrough(db *gorm.DB, epoch string, from, end int64) (int64, error) {
	return tokenThrough(db, epoch, from, end, "("+tokenPendingReviewSQL+") AND next_check_at>0")
}
func tokenThrough(db *gorm.DB, epoch string, from, end int64, condition string) (int64, error) {
	for _, q := range []struct{ idx, predicate string }{
		{"idx_tm_pending_through", condition}, {"idx_tm_wake_through", tokenPendingWakeSQL},
	} {
		var first []int64
		query := tokenMeterFirstPendingSQL
		if q.predicate != tokenPendingReviewSQL {
			query = "SELECT created_at FROM token_meter_observations INDEXED BY " + q.idx + " WHERE source_epoch=? AND (" + q.predicate + ") AND created_at>=? AND created_at<? ORDER BY created_at,log_id LIMIT 1"
		}
		if err := db.Raw(query, epoch, from, end).Scan(&first).Error; err != nil {
			return 0, err
		}
		if len(first) > 0 {
			end = first[0]
		}
	}
	return end, nil
}

func tokenWake(reason int64) map[string]any {
	marker := "CASE WHEN next_check_at=2 THEN 2 ELSE 1 END"
	if reason == tokenWakeRule {
		marker = "2"
	}
	return map[string]any{"work_version": gorm.Expr("work_version+1"), "wake_reasons": gorm.Expr("wake_reasons | ?", reason), "next_check_at": gorm.Expr(marker)}
}

// Resolve both key generations through their identity indexes, then coalesce
// matching receipts before incrementing work_version. Each row has its own
// deadline. Only a legacy event without received_at uses the journal clock.
const tokenEntryWakeSQL = `WITH receipts AS MATERIALIZED (
 SELECT value->>0 AS kid,value->>1 AS digest,value->>2 AS received FROM json_each(?)
), matched AS (
 SELECT o.rowid AS rid,r.received FROM receipts r CROSS JOIN token_meter_observations o INDEXED BY idx_tm_obs_request
 WHERE o.key_id=r.kid AND o.request_hmac=r.digest AND o.source_epoch=?
 UNION ALL
 SELECT o.rowid AS rid,r.received FROM receipts r CROSS JOIN token_meter_observations o INDEXED BY idx_tm_obs_previous
 WHERE o.previous_key_id=r.kid AND o.previous_hmac=r.digest AND o.source_epoch=?
)
UPDATE token_meter_observations AS o SET work_version=o.work_version+1,
 wake_reasons=o.wake_reasons | ? | CASE WHEN o.created_at+?>=m.first_at THEN ?
 WHEN o.created_at+?>=? THEN ? ELSE 0 END,
 next_check_at=MIN(o.next_check_at,?)
FROM (SELECT rid,MIN(received) AS first_at FROM matched GROUP BY rid) AS m
WHERE o.rowid=m.rid`

func tokenEntryWake(tx *gorm.DB, epoch string, now int64, receipts [][3]any) error {
	if len(receipts) == 0 {
		return nil
	}
	return tx.Exec(tokenEntryWakeSQL, tokenMeterProjectionJSON(receipts), epoch, epoch, tokenWakeEntry,
		tokenEntryLifetime, tokenWakeBeforeExpiry, tokenEntryLifetime, now, tokenWakeLateReceipt, now).Error
}

func tokenWakeReceipt(value string, supplier ...string) map[string]any {
	fields := tokenWake(tokenWakeVendor)
	fields["vendor_json"] = value
	if len(supplier) > 0 {
		fields["supplier"] = supplier[0]
	}
	return fields
}

func (o TokenMeterObservation) tokenEntryTimely() bool {
	if o.WakeReasons&tokenWakeBeforeExpiry != 0 {
		return true
	}
	// A legacy phase-4 ticket normally waits until deadline+1. Only an
	// earlier entry wake can have advanced that timer. Earlier phases have
	// independent comparison timers and cannot date a receipt.
	return o.NextPhase == 4 && o.WakeReasons&tokenWakeEntry != 0 && o.WakeReasons&(tokenWakeReadRetry|tokenWakeLateReceipt) == 0 &&
		o.NextCheckAt > max(o.CreatedAt, int64(2)) && o.NextCheckAt <= o.CreatedAt+tokenEntryLifetime
}
