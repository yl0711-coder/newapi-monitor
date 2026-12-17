package monitor

import (
	"context"
	"errors"
	"slices"

	"gorm.io/gorm"
)

// The ordinary assessor sets NextPhase to 1..4 after publishing. Source
// corrections reset it to zero. A proven rebind can preserve the published
// business decision. Other pending corrections need the ordinary assessor.
const (
	tokenMeterReceiptAwaitingFinding = -1
	tokenMeterReboundFacts           = -2
)

// Keep the receipt bridge in the same commit that removes its last short-lived
// witness. Return the number of observations handled in this bounded batch.
func (m *Monitor) expireTokenMeterObservations(ctx context.Context, cutoff int64) (int64, error) {
	const batch = `SELECT o.rowid FROM token_meter_observations o WHERE o.created_at<?
 AND (o.created_at<? OR o.next_phase IS NOT ?)
 ORDER BY o.created_at,o.rowid LIMIT 1000`
	evidenceCutoff := cutoff - (90-7)*86400
	var handled int64
	err := m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
		var witnesses []struct {
			RowID       int64
			HasFinding  bool
			SiteRecheck bool
			TokenMeterObservation
		}
		err := tx.Raw(`SELECT o.rowid AS row_id,o.source_epoch,o.log_id,o.created_at,o.user_id,o.group_name,o.channel_id,o.model,o.mapped_model,
 o.protocol,o.supplier,o.key_id,o.request_hmac,o.previous_key_id,o.previous_hmac,o.vendor_json,f.log_id IS NOT NULL AS has_finding,
 (COALESCE(o.checked_at,0)=0 AND o.next_phase IS NOT ? AND
 (f.log_id IS NOT NULL OR o.first_checked_at>0 OR COALESCE(o.check_hash,'')<>'')) AS site_recheck
 FROM (`+batch+`) b CROSS JOIN token_meter_observations o ON o.rowid=b.rowid
 LEFT JOIN token_meter_findings f ON f.source_epoch=o.source_epoch AND f.log_id=o.log_id AND f.current=1
 WHERE o.created_at>=? AND (site_recheck OR (COALESCE(o.vendor_json,'')<>'' AND o.vendor_json IS NOT f.vendor_json)
 OR (f.vendor_json<>'' AND json_valid(f.evidence_json) AND (o.key_id IS NOT json_extract(f.evidence_json,'$.identity.key_id')
 OR o.previous_key_id IS NOT COALESCE(json_extract(f.evidence_json,'$.identity.previous_key_id'),''))))`,
			tokenMeterReboundFacts, cutoff, evidenceCutoff, tokenMeterReceiptAwaitingFinding, evidenceCutoff).Scan(&witnesses).Error
		if err != nil {
			return err
		}
		var deferred []int64
		for _, w := range witnesses {
			if w.SiteRecheck {
				deferred = append(deferred, w.RowID)
				continue
			}
			if w.HasFinding {
				saved, err := freezeTokenMeterReceiptBridge(tx, m.tokenMeterMainTx(tx), w.TokenMeterObservation)
				if err != nil {
					return err
				}
				if saved {
					continue
				}
			}
			// A new consumption or corrected request may have precise receipts
			// but no matching published decision yet. The ordinary assessor
			// publishes those documents even for a non-candidate.
			if w.Supplier == "" && w.VendorJSON != "" {
				w.Supplier, err = tokenMeterSupplierAt(m.tokenMeterMainTx(tx), w.ChannelID, w.CreatedAt)
				if err != nil {
					return err
				}
			}
			live, err := tokenMeterVendorReceipts(w.TokenMeterObservation)
			if err != nil {
				return err
			}
			if len(live) > 0 {
				deferred = append(deferred, w.RowID)
			}
		}
		q := tx.Where("rowid IN ("+batch+")", cutoff, evidenceCutoff, tokenMeterReceiptAwaitingFinding)
		if len(deferred) > 0 {
			q = q.Where("rowid NOT IN ?", deferred)
		}
		q = q.Delete(&TokenMeterObservation{})
		if q.Error != nil {
			return q.Error
		}
		handled = q.RowsAffected + int64(len(deferred))
		if len(deferred) == 0 {
			return nil
		}
		return tx.Model(&TokenMeterObservation{}).Where("rowid IN ?", deferred).
			Updates(map[string]any{"next_phase": tokenMeterReceiptAwaitingFinding, "next_check_at": 1}).Error
	})
	return handled, err
}

func freezeTokenMeterReceiptBridge(tx, main *gorm.DB, o TokenMeterObservation) (bool, error) {
	var f TokenMeterFinding
	if err := tx.Where("source_epoch=? AND log_id=? AND current=1", o.SourceEpoch, o.LogID).Take(&f).Error; err != nil {
		return false, err
	}
	prior, err := tokenMeterFrozenVendorIdentity(f)
	if errors.Is(err, errTokenMeterVendorBinding) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	owner, err := tokenMeterSupplierAt(main, o.ChannelID, o.CreatedAt)
	if err != nil || owner == "" || owner != prior.Supplier || (o.Supplier != "" && o.Supplier != owner) ||
		prior.UserID != o.UserID || prior.GroupName != o.GroupName || prior.ChannelID != o.ChannelID ||
		prior.CreatedAt != o.CreatedAt || prior.Model != o.Model || prior.MappedModel != o.MappedModel || prior.Protocol != o.Protocol {
		return false, err
	}
	o.Supplier = owner
	receipts, err := tokenMeterRebindReceipts(prior, o)
	if err != nil {
		return false, err
	}
	live, err := tokenMeterVendorReceipts(o)
	if err != nil {
		return false, err
	}
	overlap := tokenMeterHasRequestDigest(o, prior.KeyID, prior.RequestHMAC) || tokenMeterHasRequestDigest(o, prior.PreviousKeyID, prior.PreviousHMAC)
	if !overlap {
		// Several exact source reads can complete before this expiry. In
		// that case require a surviving, independently bound receipt with
		// the original request digest and both original document references.
		archived, err := tokenMeterVendorReceipts(prior)
		if err != nil || !tokenMeterSharesReceiptOrigin(live, archived) {
			return false, err
		}
		// Once the request has been proven, carry every frozen document,
		// including conflicts the later projection may not contain.
		receipts = tokenMeterAdvanceReceiptKey(archived, o)
	}
	ambiguous := func(r tokenMeterVendorReceipt) bool { return r.Ambiguous }
	knownAmbiguity := slices.ContainsFunc(receipts, ambiguous) || slices.ContainsFunc(live, ambiguous)
	for _, r := range live {
		receipts, _ = tokenMeterMergeReceipt(receipts, r)
	}
	if len(receipts) == 0 {
		return false, nil
	}
	if knownAmbiguity {
		for i := range receipts {
			receipts[i].Ambiguous = true
		}
	}
	o.VendorJSON = tokenMeterProjectionJSON(receipts)
	if err := tokenMeterWriteVendorProof(&f, o); err != nil {
		return false, err
	}
	if err := tx.Raw(`SELECT json_set(?, '$.identity.key_id', ?, '$.identity.request_hmac', ?,
 '$.identity.previous_key_id', ?, '$.identity.previous_request_hmac', ?)`, f.EvidenceJSON, o.KeyID, o.RequestHMAC, o.PreviousKeyID, o.PreviousHMAC).Scan(&f.EvidenceJSON).Error; err != nil {
		return false, err
	}
	// Preserve the decision's publication time, amounts, rules and notice
	// state. Only the immutable evidence revision acquires the later pair.
	return true, tokenMeterInsertVendorRevision(tx, &f)
}

func tokenMeterSharesReceiptOrigin(live, published []tokenMeterVendorReceipt) bool {
	for _, prior := range published {
		key, digest := prior.OriginKeyID, prior.OriginRequestHMAC
		if key == "" {
			key, digest = prior.KeyID, prior.RequestHMAC
		}
		if slices.ContainsFunc(live, func(r tokenMeterVendorReceipt) bool {
			return r.OriginKeyID == key && r.OriginRequestHMAC == digest && r.Kind == prior.Kind &&
				r.ReceiptSHA == prior.ReceiptSHA && r.BindingSHA == prior.BindingSHA
		}) {
			return true
		}
	}
	return false
}
