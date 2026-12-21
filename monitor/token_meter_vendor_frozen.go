package monitor

import (
	"encoding/json"
	"time"

	"gorm.io/gorm"
)

// Late receipts can still bind after the 7-day observation expires. Require
// the immutable identity in the surviving finding; never recreate a source
// observation or rerun a statistical comparison with today's controls.
func tokenMeterFrozenVendorIdentity(f TokenMeterFinding) (TokenMeterObservation, error) {
	var proof struct {
		Identity struct {
			SourceEpoch   string `json:"source_epoch"`
			LogID         int64  `json:"log_id"`
			ChannelID     int64  `json:"channel_id"`
			OccurredAt    int64  `json:"occurred_at"`
			KeyID         string `json:"key_id"`
			RequestHMAC   string `json:"request_hmac"`
			PreviousKeyID string `json:"previous_key_id"`
			PreviousHMAC  string `json:"previous_request_hmac"`
			MappedModel   string `json:"mapped_model"`
			Protocol      string `json:"protocol"`
		} `json:"identity"`
	}
	if err := json.Unmarshal([]byte(f.EvidenceJSON), &proof); err != nil {
		return TokenMeterObservation{}, errTokenMeterVendorBinding
	}
	i := proof.Identity
	if !f.Current || f.OccurredAt < time.Now().Unix()-90*86400 || f.SourceEpoch != i.SourceEpoch || f.LogID != i.LogID ||
		f.OccurredAt != i.OccurredAt || f.ChannelID != i.ChannelID || !nginxEvidenceKeyIDPattern.MatchString(i.KeyID) ||
		!tokenMeterVendorHash.MatchString(i.RequestHMAC) {
		return TokenMeterObservation{}, errTokenMeterVendorBinding
	}
	return TokenMeterObservation{SourceEpoch: f.SourceEpoch, LogID: f.LogID, UserID: f.UserID, GroupName: f.GroupName, ChannelID: f.ChannelID, CreatedAt: f.OccurredAt,
		Model: f.Model, MappedModel: i.MappedModel, Protocol: i.Protocol, KeyID: i.KeyID, RequestHMAC: i.RequestHMAC, Supplier: f.Supplier,
		PreviousKeyID: i.PreviousKeyID, PreviousHMAC: i.PreviousHMAC, VendorJSON: f.VendorJSON}, nil
}

// Renew the private receipt binding in the source commit. A fast repair
// can observe two rotations before the evaluator gets its next turn.
func tokenMeterCarryPageReceipts(tx, main *gorm.DB, epoch string, ids []int64, facts []TokenMeterObservation) error {
	var existing []TokenMeterObservation
	const observationFields = "source_epoch,log_id,created_at,user_id,group_name,channel_id,model,mapped_model,protocol,supplier,key_id,request_hmac,previous_key_id,previous_hmac,input_hash,vendor_json"
	if err := tx.Select(observationFields).
		Where("source_epoch=? AND log_id IN ? AND vendor_json<>''", epoch, ids).Find(&existing).Error; err != nil {
		return err
	}
	old := make(map[int64]TokenMeterObservation, len(existing))
	for _, row := range existing {
		old[row.LogID] = row
	}
	var frozen []TokenMeterFinding
	if err := tx.Select("source_epoch,log_id,occurred_at,user_id,group_name,channel_id,model,supplier,current,evidence_json,vendor_json").
		Where(`source_epoch=? AND log_id IN ? AND current=1 AND vendor_json<>''
 AND NOT EXISTS (SELECT 1 FROM token_meter_observations o WHERE o.source_epoch=token_meter_findings.source_epoch AND o.log_id=token_meter_findings.log_id AND o.vendor_json<>'')`, epoch, ids).Find(&frozen).Error; err != nil {
		return err
	}
	var frozenIDs []int64
	for _, f := range frozen {
		if row, err := tokenMeterFrozenVendorIdentity(f); err == nil {
			old[row.LogID] = row
			frozenIDs = append(frozenIDs, row.LogID)
		}
	}
	if len(frozenIDs) > 0 {
		// In older stores the observation may still be present, carry the
		// intermediate pair, but have lost its private receipt. Verify the
		// frozen -> retained hop before considering retained -> incoming.
		var retained []TokenMeterObservation
		if err := tx.Select(observationFields).Where("source_epoch=? AND log_id IN ?", epoch, frozenIDs).Find(&retained).Error; err != nil {
			return err
		}
		for _, middle := range retained {
			owner, err := tokenMeterSupplierAt(main, middle.ChannelID, middle.CreatedAt)
			if err != nil {
				return err
			}
			if middle.Supplier == "" {
				middle.Supplier = owner
			}
			receipts, err := tokenMeterRebindReceipts(old[middle.LogID], middle)
			if err != nil {
				return err
			}
			delete(old, middle.LogID)
			if middle.Supplier == owner && len(receipts) > 0 {
				middle.VendorJSON = tokenMeterProjectionJSON(receipts)
				middle.InputHash = "" // Repair even if the source projection is unchanged.
				old[middle.LogID] = middle
			}
		}
	}
	for i := range facts {
		next := &facts[i]
		prior, ok := old[next.LogID]
		if !ok || prior.InputHash == next.InputHash {
			continue
		}
		owner, err := tokenMeterSupplierAt(main, next.ChannelID, next.CreatedAt)
		if err != nil {
			return err
		}
		if prior.Supplier == "" {
			// A receipt imported before the first assessment in an older
			// store has its supplier on the receipt itself.
			prior.Supplier = owner
		}
		next.Supplier = owner
		receipts, err := tokenMeterRebindReceipts(prior, *next)
		if err != nil {
			return err
		}
		if len(receipts) > 0 {
			next.VendorJSON = tokenMeterProjectionJSON(receipts)
		}
	}
	return nil
}

func tokenMeterReviseFrozenVendor(tx *gorm.DB, f TokenMeterFinding, r tokenMeterVendorReceipt) (bool, error) {
	o, err := tokenMeterFrozenVendorIdentity(f)
	if err != nil {
		return false, err
	}
	old, err := tokenMeterVendorReceipts(o)
	if err != nil {
		return false, err
	}
	merged, changed := tokenMeterMergeReceipt(old, r)
	if !changed {
		return false, nil
	}
	o.VendorJSON = tokenMeterProjectionJSON(merged)
	return true, tokenMeterPublishFrozenVendor(tx, f, o)
}

func tokenMeterWriteVendorProof(f *TokenMeterFinding, o TokenMeterObservation) error {
	var proof map[string]json.RawMessage
	if err := json.Unmarshal([]byte(f.EvidenceJSON), &proof); err != nil {
		return err
	}
	v := tokenMeterBoundVendor(o)
	if v == nil {
		return errTokenMeterVendorBinding
	}
	proof["vendor"] = json.RawMessage(tokenMeterProjectionJSON(v))
	f.EvidenceJSON, f.VendorJSON = tokenMeterProjectionJSON(proof), o.VendorJSON
	if f.VendorBaseHash == "" {
		f.VendorBaseHash = f.ResultHash
	}
	f.ResultHash = tokenMeterProjectionHash([]any{f.VendorBaseHash, v})
	return nil
}

func tokenMeterPublishFrozenVendor(tx *gorm.DB, f TokenMeterFinding, o TokenMeterObservation) error {
	if err := tokenMeterWriteVendorProof(&f, o); err != nil {
		return err
	}
	return tokenMeterSupersedeVendor(tx, f)
}

// An observed correction can disprove a verified external binding before
// the next business-rule assessment. Withdraw it with the source commit.
// The pending business outcome and all historical revisions remain readable.
func tokenMeterWithdrawUnboundReceipts(tx *gorm.DB, epoch string, ids []int64) error {
	var findings []TokenMeterFinding
	err := tx.Where(`source_epoch=? AND log_id IN ? AND current=1 AND vendor_json<>'' AND EXISTS
 (SELECT 1 FROM token_meter_observations o WHERE o.source_epoch=token_meter_findings.source_epoch
 AND o.log_id=token_meter_findings.log_id AND COALESCE(o.vendor_json,'')='')`, epoch, ids).Find(&findings).Error
	if err != nil {
		return err
	}
	for _, f := range findings {
		var proof map[string]json.RawMessage
		if err := json.Unmarshal([]byte(f.EvidenceJSON), &proof); err != nil {
			return err
		}
		delete(proof, "vendor")
		f.EvidenceJSON, f.VendorJSON = tokenMeterProjectionJSON(proof), ""
		f.ResultHash = f.VendorBaseHash
		if f.ResultHash == "" {
			f.ResultHash = tokenMeterHash([]byte(f.EvidenceJSON))
		}
		if err := tokenMeterSupersedeVendor(tx, f); err != nil {
			return err
		}
	}
	return nil
}

func tokenMeterSupersedeVendor(tx *gorm.DB, f TokenMeterFinding) error {
	f.PublishedAt = time.Now().Unix()
	if err := tokenMeterInsertVendorRevision(tx, &f); err != nil {
		return err
	}
	return markTokenMeterEvent(tx, f)
}

func tokenMeterInsertVendorRevision(tx *gorm.DB, f *TokenMeterFinding) error {
	updated := tx.Model(&TokenMeterFinding{}).Where("source_epoch=? AND log_id=? AND revision=? AND current=1",
		f.SourceEpoch, f.LogID, f.Revision).Update("current", false)
	if updated.Error != nil {
		return updated.Error
	}
	if updated.RowsAffected != 1 {
		return errTokenMeterVendorBinding
	}
	f.Revision++
	return tx.Create(f).Error
}

// A re-read can reinsert a previously expired observation. Reuse only
// receipts whose recorded binding still matches the newly read inputs.
func tokenMeterInheritVendor(previous TokenMeterFinding, o *TokenMeterObservation, f *TokenMeterFinding) error {
	if previous.Supplier != o.Supplier || previous.UserID != o.UserID || previous.GroupName != o.GroupName {
		return nil
	}
	prior, err := tokenMeterFrozenVendorIdentity(previous)
	if err != nil {
		return nil // No current, valid frozen identity can extend this receipt.
	}
	old, err := tokenMeterRebindReceipts(prior, *o)
	if err != nil || len(old) == 0 {
		return err
	}
	current, err := tokenMeterVendorReceipts(*o)
	if err != nil {
		return err
	}
	ambiguous := false
	for _, r := range old {
		ambiguous = ambiguous || r.Ambiguous
	}
	for _, r := range current {
		ambiguous = ambiguous || r.Ambiguous
		old, _ = tokenMeterMergeReceipt(old, r)
	}
	if ambiguous {
		for i := range old {
			old[i].Ambiguous = true
		}
	}
	o.VendorJSON = tokenMeterProjectionJSON(old)
	if err := tokenMeterWriteVendorProof(f, *o); err != nil {
		return err
	}
	o.CheckHash = f.ResultHash
	return nil
}
