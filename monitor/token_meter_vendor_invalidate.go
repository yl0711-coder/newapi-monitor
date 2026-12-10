package monitor

import (
	"encoding/json"
	"strings"
	"time"

	"gorm.io/gorm"
)

func tokenMeterPageHasReceipts(tx *gorm.DB, epoch string) (bool, error) {
	var hasReceipts bool
	err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM token_meter_observations INDEXED BY idx_tm_receipted_obs WHERE source_epoch=? AND vendor_json<>'')
 OR EXISTS(SELECT 1 FROM token_meter_findings INDEXED BY idx_tm_receipted_finding WHERE source_epoch=? AND current=1 AND vendor_json<>'' AND json_valid(evidence_json))`, epoch, epoch).Scan(&hasReceipts).Error
	return hasReceipts, err
}

func tokenMeterInvalidateSharedReceipts(tx *gorm.DB, epoch string, facts []TokenMeterObservation) error {
	var values []string
	var args []any
	for _, o := range facts {
		for _, k := range []tokenMeterKey{{o.KeyID, o.RequestHMAC}, {o.PreviousKeyID, o.PreviousHMAC}} {
			if k.id != "" && k.digest != "" {
				values = append(values, "(?,?,?)")
				args = append(args, o.LogID, k.id, k.digest)
			}
		}
	}
	if len(values) == 0 {
		return nil
	}
	const frozen = ` f.current=1 AND f.vendor_json<>'' AND json_valid(f.evidence_json) AND f.source_epoch=? AND f.log_id<>i.id `
	// During a rotation the source projection and published finding can
	// already be two keys apart. A hit on either still invalidates both
	// when their original document and binding references prove continuity.
	sql := `WITH incoming(id,k,h) AS (VALUES ` + strings.Join(values, ",") + `), matched(log_id,frozen) AS (
 SELECT o.log_id, 0 AS frozen FROM incoming i CROSS JOIN token_meter_observations o INDEXED BY idx_tm_receipted_obs
 WHERE o.vendor_json<>'' AND o.source_epoch=? AND o.key_id=i.k AND o.request_hmac=i.h AND o.log_id<>i.id
 UNION SELECT o.log_id, 0 FROM incoming i CROSS JOIN token_meter_observations o INDEXED BY idx_tm_receipted_obs_previous
 WHERE o.vendor_json<>'' AND o.source_epoch=? AND o.previous_key_id=i.k AND o.previous_hmac=i.h AND o.log_id<>i.id
 UNION SELECT f.log_id, 1 FROM incoming i CROSS JOIN token_meter_findings f INDEXED BY idx_tm_receipted_finding
 WHERE ` + frozen + ` AND json_extract(f.evidence_json,'$.identity.key_id')=i.k AND json_extract(f.evidence_json,'$.identity.request_hmac')=i.h
 UNION SELECT f.log_id, 1 FROM incoming i CROSS JOIN token_meter_findings f INDEXED BY idx_tm_receipted_finding_previous
 WHERE ` + frozen + ` AND json_extract(f.evidence_json,'$.identity.previous_key_id')=i.k AND json_extract(f.evidence_json,'$.identity.previous_request_hmac')=i.h),
 bridged AS (SELECT DISTINCT m.log_id FROM matched m CROSS JOIN token_meter_observations o CROSS JOIN token_meter_findings f
 WHERE o.source_epoch=? AND o.log_id=m.log_id AND o.vendor_json<>'' AND f.source_epoch=o.source_epoch AND f.log_id=m.log_id
 AND f.current=1 AND f.vendor_json<>'' AND f.supplier=o.supplier AND f.channel_id=o.channel_id AND f.occurred_at=o.created_at
 AND EXISTS (SELECT 1 FROM json_each(o.vendor_json) newer JOIN json_each(f.vendor_json) older
 ON json_extract(newer.value,'$.Kind')=json_extract(older.value,'$.Kind')
 AND json_extract(newer.value,'$.ReceiptSHA')=json_extract(older.value,'$.ReceiptSHA')
 AND json_extract(newer.value,'$.BindingSHA')=json_extract(older.value,'$.BindingSHA')))
 SELECT log_id,frozen FROM matched UNION SELECT log_id,0 FROM bridged UNION SELECT log_id,1 FROM bridged`
	var hits []struct {
		LogID  int64
		Frozen bool
	}
	if err := tx.Raw(sql, append(args, epoch, epoch, epoch, epoch, epoch)...).Scan(&hits).Error; err != nil {
		return err
	}
	for _, hit := range hits {
		if err := tokenMeterInvalidateOneReceipt(tx, epoch, hit.LogID, hit.Frozen); err != nil {
			return err
		}
	}
	return nil
}

func tokenMeterMarkAmbiguous(raw string) (string, bool, error) {
	var receipts []tokenMeterVendorReceipt
	if err := json.Unmarshal([]byte(raw), &receipts); err != nil {
		return "", false, err
	}
	changed := false
	for i := range receipts {
		if !receipts[i].Ambiguous {
			receipts[i].Ambiguous = true
			changed = true
		}
	}
	if !changed {
		return raw, false, nil
	}
	return tokenMeterProjectionJSON(receipts), true, nil
}

func tokenMeterInvalidateOneReceipt(tx *gorm.DB, epoch string, id int64, frozen bool) error {
	if !frozen {
		var o TokenMeterObservation
		if err := tx.Select("source_epoch,log_id,vendor_json").Where("source_epoch=? AND log_id=?", epoch, id).Take(&o).Error; err != nil {
			return err
		}
		v, changed, err := tokenMeterMarkAmbiguous(o.VendorJSON)
		if err != nil || !changed {
			return err
		}
		return tx.Model(&o).Updates(map[string]any{"vendor_json": v, "next_check_at": 1}).Error
	}
	var f TokenMeterFinding
	if err := tx.Where("source_epoch=? AND log_id=? AND current=1", epoch, id).Take(&f).Error; err != nil {
		return err
	}
	if f.OccurredAt < time.Now().Unix()-90*86400 {
		return nil
	}
	o, err := tokenMeterFrozenVendorIdentity(f)
	if err != nil {
		return err
	}
	v, changed, err := tokenMeterMarkAmbiguous(f.VendorJSON)
	if err != nil || !changed {
		return err
	}
	o.VendorJSON = v
	return tokenMeterPublishFrozenVendor(tx, f, o)
}
