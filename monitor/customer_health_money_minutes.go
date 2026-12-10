package monitor

import (
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Old request/FRT coverage can include a refund with NULL quota that the
// former sampler omitted entirely. Certify the new projection even for empty
// minutes, in the same transaction as the user facts. One row covers 15 minutes.
type CustomerHealthMoneyMinuteCoverage struct {
	BucketTs int64 `gorm:"primaryKey;autoIncrement:false"`
	Minutes  int64
	Revision int64
	Version  int
}

func customerMoneyMinuteMask(bucket, from, to int64) int64 {
	first := (max(from, bucket) - bucket) / 60
	end := (min(to, bucket+customerMoneyStep) - bucket) / 60
	return (int64(1) << end) - (int64(1) << first)
}

func publishCustomerMoneyMinutes(tx *gorm.DB, from, to int64) error {
	from = (from + 59) / 60 * 60
	to -= to % 60
	if from >= to {
		return nil
	}
	var coverage []CustomerHealthMoneyMinuteCoverage
	revision := time.Now().UnixNano()
	for bucket := from - from%customerMoneyStep; bucket < to; bucket += customerMoneyStep {
		coverage = append(coverage, CustomerHealthMoneyMinuteCoverage{BucketTs: bucket, Minutes: customerMoneyMinuteMask(bucket, from, to), Revision: revision, Version: customerMoneyVersion})
	}
	return tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "bucket_ts"}}, DoUpdates: clause.Assignments(map[string]any{
		"minutes":  gorm.Expr("CASE WHEN version=excluded.version THEN minutes | excluded.minutes ELSE excluded.minutes END"),
		"revision": gorm.Expr("MAX(COALESCE(revision,0)+1,excluded.revision)"),
		"version":  gorm.Expr("excluded.version"),
	})}).CreateInBatches(coverage, 100).Error
}

func customerMoneyMinuteProofs(tx *gorm.DB, from, to int64) ([]CustomerHealthMoneyMinuteCoverage, error) {
	var proofs []CustomerHealthMoneyMinuteCoverage
	err := tx.Where("bucket_ts>=? AND bucket_ts<? AND version=?", from-from%customerMoneyStep, to, customerMoneyVersion).Order("bucket_ts").Find(&proofs).Error
	return proofs, err
}

func customerMoneyMinutesCovered(tx *gorm.DB, from, to int64) (bool, error) {
	if from >= to || from%60 != 0 || to%60 != 0 {
		return false, nil
	}
	first := from - from%customerMoneyStep
	proofs, err := customerMoneyMinuteProofs(tx, from, to)
	if err != nil {
		return false, err
	}
	for _, proof := range proofs {
		needed := customerMoneyMinuteMask(first, from, to)
		if proof.BucketTs != first || proof.Minutes&needed != needed {
			return false, nil
		}
		first += customerMoneyStep
	}
	return first >= to, nil
}
