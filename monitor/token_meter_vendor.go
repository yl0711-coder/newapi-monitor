package monitor

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/yl0711-coder/newapi-monitor/internal/metering"
	"gorm.io/gorm"
)

// An operator transcribes one authorized, per-request record and supplies the
// digest of the original receipt plus its binding evidence. The two hashes can
// coincide when the receipt itself carries the complete request binding.
// The site request ID is accepted only in the authenticated POST body.
type tokenMeterVendorRecord struct {
	Kind          string      `json:"kind"`
	SourceEpoch   string      `json:"source_epoch"`
	LogID         json.Number `json:"log_id"`
	OccurredAt    int64       `json:"occurred_at"`
	ChannelID     int64       `json:"channel_id"`
	Supplier      string      `json:"supplier"`
	Model         string      `json:"model"`
	Protocol      string      `json:"protocol,omitempty"`
	SiteRequestID string      `json:"site_request_id"`
	ReceiptSHA    string      `json:"receipt_sha256"`
	BindingSHA    string      `json:"binding_sha256"`
	Amount        *string     `json:"amount,omitempty"`
	Unit          string      `json:"unit,omitempty"`
	InputTokens   *string     `json:"input_tokens,omitempty"`
	FixedInputSHA string      `json:"fixed_input_sha256,omitempty"`
}

const (
	tokenMeterSupplierDebit = "supplier_debit"
	tokenMeterOfficialCount = "official_count"
)

var tokenMeterVendorHash = regexp.MustCompile(`^[a-f0-9]{64}$`)
var tokenMeterDebitDecimal = regexp.MustCompile(`^(0|[1-9][0-9]{0,37})(\.[0-9]{1,18})?$`)
var tokenMeterDebitUnit = regexp.MustCompile(`^([A-Z]{3}|credits)$`)

// Bounded private projection. A receipt is never transferred to a different
// supplier, consumption, model or request when the source row is corrected.
type tokenMeterVendorReceipt struct {
	Epoch, Supplier, Model, MappedModel, Protocol, KeyID, RequestHMAC string
	OriginKeyID, OriginRequestHMAC                                    string `json:",omitempty"`
	LogID, OccurredAt, ChannelID                                      int64
	Kind, ReceiptSHA, BindingSHA, Value, Unit, FixedInputSHA          string
	Ambiguous                                                         bool `json:",omitempty"`
}

type tokenMeterSupplierDebitEvidence struct {
	State      string   `json:"state"`
	Amount     *string  `json:"amount"`
	Unit       string   `json:"unit,omitempty"`
	References []string `json:"references,omitempty"`
	Bindings   []string `json:"binding_references,omitempty"`
}

type tokenMeterOfficialCountEvidence struct {
	State         string   `json:"state"`
	InputTokens   *string  `json:"input_tokens"`
	FixedInputSHA string   `json:"fixed_input_sha256,omitempty"`
	References    []string `json:"references,omitempty"`
	Bindings      []string `json:"binding_references,omitempty"`
}

// Only this projection may enter a finding, detail response or export. A
// receipt/bridge digest is safe to disclose within the supplier's own grant.
type tokenMeterVendorEvidence struct {
	SupplierDebit     tokenMeterSupplierDebitEvidence `json:"supplier_debit"`
	OfficialCount     tokenMeterOfficialCountEvidence `json:"official_count"`
	IdentityAmbiguous bool                            `json:"identity_ambiguous,omitempty"`
}

func (r tokenMeterVendorRecord) value() (string, bool) {
	switch r.Kind {
	case tokenMeterSupplierDebit:
		if r.Amount == nil || !tokenMeterDebitDecimal.MatchString(*r.Amount) || !tokenMeterDebitUnit.MatchString(r.Unit) || r.InputTokens != nil || r.FixedInputSHA != "" {
			return "", false
		}
		amount := *r.Amount
		if strings.Contains(amount, ".") {
			amount = strings.TrimSuffix(strings.TrimRight(amount, "0"), ".")
		}
		return amount, true
	case tokenMeterOfficialCount:
		if r.Amount != nil || r.Unit != "" || r.InputTokens == nil || (r.FixedInputSHA != "" && !tokenMeterVendorHash.MatchString(r.FixedInputSHA)) {
			return "", false
		}
		n, err := strconv.ParseInt(*r.InputTokens, 10, 64)
		return strconv.FormatInt(n, 10), err == nil && n >= 0 && strconv.FormatInt(n, 10) == *r.InputTokens
	}
	return "", false
}

func (r tokenMeterVendorReceipt) bound(o TokenMeterObservation) bool {
	if r.Epoch != o.SourceEpoch || r.LogID != o.LogID || r.ChannelID != o.ChannelID || r.OccurredAt != o.CreatedAt ||
		r.Supplier == "" || r.Supplier != o.Supplier || r.Model != o.Model || r.MappedModel != o.MappedModel || r.Protocol != o.Protocol ||
		r.KeyID == "" || !tokenMeterVendorHash.MatchString(r.RequestHMAC) {
		return false
	}
	return tokenMeterHasRequestDigest(o, r.KeyID, r.RequestHMAC)
}

func tokenMeterHasRequestDigest(o TokenMeterObservation, key, digest string) bool {
	return nginxEvidenceKeyIDPattern.MatchString(key) && tokenMeterVendorHash.MatchString(digest) &&
		((key == o.KeyID && digest == o.RequestHMAC) || (key == o.PreviousKeyID && digest == o.PreviousHMAC))
}

// An adjacent pair proves continuity even when the receipt was originally
// imported under a key that has since left the reader. Advance only its
// private comparison digest. Document hashes, amounts and conflicts survive.
func tokenMeterRebindReceipts(old, next TokenMeterObservation) ([]tokenMeterVendorReceipt, error) {
	if old.UserID != next.UserID || old.GroupName != next.GroupName ||
		(!tokenMeterHasRequestDigest(next, old.KeyID, old.RequestHMAC) && !tokenMeterHasRequestDigest(next, old.PreviousKeyID, old.PreviousHMAC)) {
		return nil, nil
	}
	receipts, err := tokenMeterVendorReceipts(old)
	if err != nil {
		return nil, err
	}
	return tokenMeterAdvanceReceiptKey(receipts, next), nil
}

func tokenMeterAdvanceReceiptKey(receipts []tokenMeterVendorReceipt, next TokenMeterObservation) []tokenMeterVendorReceipt {
	key, digest := next.KeyID, next.RequestHMAC
	if !tokenMeterHasRequestDigest(next, key, digest) {
		key, digest = next.PreviousKeyID, next.PreviousHMAC
	}
	for i := range receipts {
		// A scheduled comparison on the same key must leave the frozen
		// binding byte-identical. Capture the origin on the first actual
		// rotation only. The bound check below still runs for every receipt.
		if receipts[i].KeyID == key && receipts[i].RequestHMAC == digest {
			continue
		}
		if receipts[i].OriginKeyID == "" {
			receipts[i].OriginKeyID, receipts[i].OriginRequestHMAC = receipts[i].KeyID, receipts[i].RequestHMAC
		}
		receipts[i].KeyID, receipts[i].RequestHMAC = key, digest
	}
	return slices.DeleteFunc(receipts, func(r tokenMeterVendorReceipt) bool { return !r.bound(next) })
}

func tokenMeterVendorReceipts(o TokenMeterObservation) ([]tokenMeterVendorReceipt, error) {
	if o.VendorJSON == "" {
		return nil, nil
	}
	var receipts []tokenMeterVendorReceipt
	if err := json.Unmarshal([]byte(o.VendorJSON), &receipts); err != nil || len(receipts) > 4 {
		return nil, errors.New("invalid frozen metering receipts")
	}
	return slices.DeleteFunc(receipts, func(r tokenMeterVendorReceipt) bool { return !r.bound(o) }), nil
}

func tokenMeterBoundVendor(o TokenMeterObservation) *tokenMeterVendorEvidence {
	receipts, err := tokenMeterVendorReceipts(o)
	if err != nil || len(receipts) == 0 {
		return nil
	}
	v := tokenMeterVendorEvidence{SupplierDebit: tokenMeterSupplierDebitEvidence{State: "missing"}, OfficialCount: tokenMeterOfficialCountEvidence{State: "missing"}}
	for _, r := range receipts {
		v.add(r)
		v.IdentityAmbiguous = v.IdentityAmbiguous || r.Ambiguous
	}
	if v.IdentityAmbiguous {
		if v.SupplierDebit.State != "missing" {
			v.SupplierDebit.State, v.SupplierDebit.Amount, v.SupplierDebit.Unit = "ambiguous", nil, ""
		}
		if v.OfficialCount.State != "missing" {
			v.OfficialCount.State, v.OfficialCount.InputTokens, v.OfficialCount.FixedInputSHA = "ambiguous", nil, ""
		}
	}
	return &v
}

func (v *tokenMeterVendorEvidence) add(r tokenMeterVendorReceipt) bool {
	if v.SupplierDebit.State == "" {
		v.SupplierDebit.State = "missing"
	}
	if v.OfficialCount.State == "" {
		v.OfficialCount.State = "missing"
	}
	switch r.Kind {
	case tokenMeterSupplierDebit:
		d := &v.SupplierDebit
		if d.State == "conflict" || (d.Amount != nil && *d.Amount == r.Value && d.Unit == r.Unit) {
			return false
		}
		d.References, d.Bindings = append(d.References, r.ReceiptSHA), append(d.Bindings, r.BindingSHA)
		if d.State == "missing" {
			d.State, d.Amount, d.Unit = "verified", &r.Value, r.Unit
		} else {
			d.State, d.Amount, d.Unit = "conflict", nil, ""
		}
	case tokenMeterOfficialCount:
		c := &v.OfficialCount
		if c.State == "conflict" {
			return false
		}
		if c.InputTokens != nil && *c.InputTokens == r.Value {
			if r.FixedInputSHA == "" || c.FixedInputSHA == r.FixedInputSHA {
				return false
			}
			if c.FixedInputSHA == "" {
				c.FixedInputSHA = r.FixedInputSHA
				c.References, c.Bindings = []string{r.ReceiptSHA}, []string{r.BindingSHA}
				return true
			}
		}
		c.References, c.Bindings = append(c.References, r.ReceiptSHA), append(c.Bindings, r.BindingSHA)
		if c.State == "missing" {
			c.State, c.InputTokens, c.FixedInputSHA = "verified", &r.Value, r.FixedInputSHA
		} else {
			c.State, c.InputTokens, c.FixedInputSHA = "conflict", nil, ""
		}
	default:
		return false
	}
	return true
}

func tokenMeterMergeReceipt(current []tokenMeterVendorReceipt, r tokenMeterVendorReceipt) ([]tokenMeterVendorReceipt, bool) {
	count := 0
	for i, old := range current {
		if old.Kind != r.Kind {
			continue
		}
		count++
		if old.Value == r.Value && old.Unit == r.Unit {
			if r.FixedInputSHA == "" || old.FixedInputSHA == r.FixedInputSHA {
				return current, false
			}
			if old.FixedInputSHA == "" && !slices.ContainsFunc(current, func(other tokenMeterVendorReceipt) bool { return other != old && other.Kind == r.Kind }) {
				current[i] = r
				return current, true
			}
		}
	}
	// Two independent incompatible observations preserve the conflict even
	// when plenty of later copies agree with one side.
	if count >= 2 {
		return current, false
	}
	return append(current, r), true
}

var errTokenMeterVendorBinding = errors.New("request receipt is not precisely bound")

func (m *Monitor) tokenMeterVendorReceipt(o TokenMeterObservation, r tokenMeterVendorRecord, value string) (tokenMeterVendorReceipt, bool) {
	actualModel := o.MappedModel
	if actualModel == "" && r.Kind == tokenMeterSupplierDebit {
		actualModel = o.Model
	}
	if r.OccurredAt != o.CreatedAt || r.ChannelID != o.ChannelID || r.Model == "" || r.Model != actualModel || r.Supplier != o.Supplier || o.Supplier == "" {
		return tokenMeterVendorReceipt{}, false
	}
	if r.Protocol != "" && r.Protocol != o.Protocol {
		return tokenMeterVendorReceipt{}, false
	}
	b := tokenMeterVendorReceipt{Epoch: o.SourceEpoch, LogID: o.LogID, ChannelID: o.ChannelID, OccurredAt: o.CreatedAt, Supplier: o.Supplier,
		Model: o.Model, MappedModel: o.MappedModel, Protocol: o.Protocol, Kind: r.Kind, ReceiptSHA: r.ReceiptSHA, BindingSHA: r.BindingSHA, Value: value, Unit: r.Unit, FixedInputSHA: r.FixedInputSHA}
	for _, k := range [][2]string{{m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey}, {m.cfg.NginxEvidencePreviousHMACKeyID, m.cfg.NginxEvidencePreviousHMACKey}} {
		if !nginxEvidenceKeyIDPattern.MatchString(k[0]) || len(k[1]) < 32 {
			continue
		}
		b.KeyID, b.RequestHMAC = k[0], nginxEvidenceIDHMAC(k[1], "oneapi-request-id", r.SiteRequestID)
		if b.bound(o) {
			return b, true
		}
	}
	return tokenMeterVendorReceipt{}, false
}

// Query both overlap keys. A neighboring consumption may have been collected
// on the previous key even when the target already uses the new one.
func (m *Monitor) tokenMeterRejectSharedVendorID(tx *gorm.DB, o TokenMeterObservation, siteID string) error {
	// Once the record has exactly matched this consumption, its saved pair
	// bridges rotations beyond the two keys still configured on this reader.
	keys := map[tokenMeterKey]bool{}
	for _, k := range []tokenMeterKey{{o.KeyID, o.RequestHMAC}, {o.PreviousKeyID, o.PreviousHMAC}} {
		if nginxEvidenceKeyIDPattern.MatchString(k.id) && tokenMeterVendorHash.MatchString(k.digest) {
			keys[k] = true
		}
	}
	for _, k := range [][2]string{{m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey}, {m.cfg.NginxEvidencePreviousHMACKeyID, m.cfg.NginxEvidencePreviousHMACKey}} {
		if !nginxEvidenceKeyIDPattern.MatchString(k[0]) || len(k[1]) < 32 {
			continue
		}
		keys[tokenMeterKey{k[0], nginxEvidenceIDHMAC(k[1], "oneapi-request-id", siteID)}] = true
	}
	for k := range keys {
		var shared bool
		err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM token_meter_observations INDEXED BY idx_tm_obs_request
 WHERE key_id=? AND request_hmac=? AND source_epoch=? AND log_id<>?)
 OR EXISTS(SELECT 1 FROM token_meter_observations INDEXED BY idx_tm_obs_previous
 WHERE previous_key_id=? AND previous_hmac=? AND source_epoch=? AND log_id<>?)
 OR EXISTS(SELECT 1 FROM token_meter_findings INDEXED BY idx_tm_current_receipt_identity WHERE current=1 AND json_valid(evidence_json) AND source_epoch=? AND log_id<>?
 AND json_extract(evidence_json,'$.identity.key_id')=? AND json_extract(evidence_json,'$.identity.request_hmac')=?)
 OR EXISTS(SELECT 1 FROM token_meter_findings INDEXED BY idx_tm_current_receipt_previous WHERE current=1 AND json_valid(evidence_json) AND source_epoch=? AND log_id<>?
 AND json_extract(evidence_json,'$.identity.previous_key_id')<>'' AND json_extract(evidence_json,'$.identity.previous_key_id')=? AND json_extract(evidence_json,'$.identity.previous_request_hmac')=?)`,
			k.id, k.digest, o.SourceEpoch, o.LogID, k.id, k.digest, o.SourceEpoch, o.LogID, o.SourceEpoch, o.LogID, k.id, k.digest, o.SourceEpoch, o.LogID, k.id, k.digest).Scan(&shared).Error
		if err != nil {
			return err
		}
		if shared {
			return errTokenMeterVendorBinding
		}
	}
	return nil
}

func tokenMeterVendorIdentityIndex(tx *gorm.DB) error {
	if err := tx.Exec(`CREATE INDEX IF NOT EXISTS idx_tm_current_receipt_identity ON token_meter_findings
 (source_epoch,json_extract(evidence_json,'$.identity.key_id'),json_extract(evidence_json,'$.identity.request_hmac'))
 WHERE current=1 AND json_valid(evidence_json)`).Error; err != nil {
		return err
	}
	for _, sql := range []string{
		`CREATE INDEX IF NOT EXISTS idx_tm_current_receipt_previous ON token_meter_findings(source_epoch,json_extract(evidence_json,'$.identity.previous_key_id'),json_extract(evidence_json,'$.identity.previous_request_hmac'))
WHERE current=1 AND json_valid(evidence_json) AND json_extract(evidence_json,'$.identity.previous_key_id')<>''`,
		`CREATE INDEX IF NOT EXISTS idx_tm_receipted_obs ON token_meter_observations(source_epoch,key_id,request_hmac) WHERE vendor_json<>''`,
		`CREATE INDEX IF NOT EXISTS idx_tm_receipted_obs_previous ON token_meter_observations(source_epoch,previous_key_id,previous_hmac) WHERE vendor_json<>''`,
		`CREATE INDEX IF NOT EXISTS idx_tm_receipted_finding ON token_meter_findings(source_epoch,json_extract(evidence_json,'$.identity.key_id'),json_extract(evidence_json,'$.identity.request_hmac'))
WHERE current=1 AND vendor_json<>'' AND json_valid(evidence_json)`,
		`CREATE INDEX IF NOT EXISTS idx_tm_receipted_finding_previous ON token_meter_findings(source_epoch,json_extract(evidence_json,'$.identity.previous_key_id'),json_extract(evidence_json,'$.identity.previous_request_hmac'))
WHERE current=1 AND vendor_json<>'' AND json_valid(evidence_json)`,
	} {
		if err := tx.Exec(sql).Error; err != nil {
			return err
		}
	}
	return nil
}

func (m *Monitor) saveTokenMeterVendor(tx *gorm.DB, r tokenMeterVendorRecord, value, actor string) (bool, error) {
	var o TokenMeterObservation
	var frozen *TokenMeterFinding
	id, _ := tokenMeterPositiveID(r.LogID)
	err := tx.Where("source_epoch=? AND log_id=?", r.SourceEpoch, id).Take(&o).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		frozen = &TokenMeterFinding{}
		if err := tx.Where("source_epoch=? AND log_id=? AND current=1", r.SourceEpoch, id).Take(frozen).Error; err != nil {
			return false, err
		}
		o, err = tokenMeterFrozenVendorIdentity(*frozen)
	}
	if err != nil {
		return false, err
	}
	// Independently look up the effective owner in this write snapshot. A
	// changed directory must not leave the old observation's supplier trusted.
	owner, err := tokenMeterSupplierAt(m.tokenMeterMainTx(tx), o.ChannelID, o.CreatedAt)
	if err != nil {
		return false, err
	}
	if owner == "" || owner != r.Supplier || (frozen != nil && frozen.Supplier != owner) {
		return false, errTokenMeterVendorBinding
	}
	o.Supplier = owner
	if old := tokenMeterBoundVendor(o); old != nil && old.IdentityAmbiguous {
		return false, errTokenMeterVendorBinding
	}
	receipt, ok := m.tokenMeterVendorReceipt(o, r, value)
	if !ok {
		return false, errTokenMeterVendorBinding
	}
	if err := m.tokenMeterRejectSharedVendorID(tx, o, r.SiteRequestID); err != nil {
		return false, err
	}
	var changed bool
	if frozen != nil {
		changed, err = tokenMeterReviseFrozenVendor(tx, *frozen, receipt)
	} else {
		current, err := tokenMeterVendorReceipts(o)
		if err != nil {
			return false, err
		}
		var newReceipts []tokenMeterVendorReceipt
		newReceipts, changed = tokenMeterMergeReceipt(current, receipt)
		if changed {
			if err := tx.Model(&o).Updates(tokenWakeReceipt(tokenMeterProjectionJSON(newReceipts), owner)).Error; err != nil {
				return false, err
			}
		}
	}
	if err != nil {
		return false, err
	}
	status := "already_recorded"
	if changed {
		status = "queued"
	}
	return changed, tokenMeterAudit(tx, "vendor_import", actor, r.Supplier, r.ReceiptSHA, status)
}

func (m *Monitor) tokenMeterImportVendor(c *gin.Context) {
	if !tokenMeterWritePermit(m, c) {
		return
	}
	if c.ContentType() != "application/json" {
		c.JSON(http.StatusUnsupportedMediaType, gin.H{"error": "请提交单笔凭证 JSON"})
		return
	}
	raw, err := io.ReadAll(io.LimitReader(c.Request.Body, 4097))
	if err != nil || len(raw) > 4096 {
		c.JSON(400, gin.H{"error": "单笔凭证超出读取范围"})
		return
	}
	var r tokenMeterVendorRecord
	fields, shapeErr := metering.Object(raw, 4096, 2)
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if shapeErr != nil || dec.Decode(&r) != nil {
		c.JSON(400, gin.H{"error": "凭证字段无效或重复"})
		return
	}
	for k := range fields {
		if k != strings.ToLower(k) { // encoding/json also accepts case-insensitive aliases.
			c.JSON(400, gin.H{"error": "凭证字段无效或重复"})
			return
		}
	}
	value, valid := r.value()
	_, idOK := tokenMeterPositiveID(r.LogID)
	if !valid || !idOK || r.SourceEpoch == "" || r.SourceEpoch != m.cfg.UsageFactsHistorySourceEpoch || r.ChannelID <= 0 || r.OccurredAt <= 0 ||
		r.SiteRequestID != strings.TrimSpace(r.SiteRequestID) || !validNginxEvidenceLookupID(r.SiteRequestID) ||
		r.Supplier == "" || normalizeChannelBaseDomain("https://"+r.Supplier) != r.Supplier ||
		!tokenMeterVendorHash.MatchString(r.ReceiptSHA) || !tokenMeterVendorHash.MatchString(r.BindingSHA) {
		c.JSON(400, gin.H{"error": "需提供已核对的逐请求凭证、精确身份和有效数值"})
		return
	}
	db, cancel, ok := m.tokenMeterReadDB(c)
	if !ok {
		return
	}
	defer cancel()
	actor := tokenMeterActor(m, c)
	var changed bool
	var rejected bool
	err = m.tokenMeterLocalWrite(db.Statement.Context, func(tx *gorm.DB) error {
		var count int64
		if err := tx.Model(&TokenMeterAudit{}).Where("actor_digest=? AND action='vendor_import' AND created_at>=?", actor, time.Now().Unix()-60).Count(&count).Error; err != nil {
			return err
		}
		if count >= 20 {
			return errTokenRate
		}
		var saveErr error
		changed, saveErr = m.saveTokenMeterVendor(tx, r, value, actor)
		rejected = errors.Is(saveErr, errTokenMeterVendorBinding) || errors.Is(saveErr, gorm.ErrRecordNotFound)
		if rejected {
			return tokenMeterAudit(tx, "vendor_import", actor, "", "", "unbound")
		}
		return saveErr
	})
	switch {
	case errors.Is(err, errTokenRate):
		c.JSON(429, gin.H{"error": "本分钟凭证导入已达上限"})
	case err != nil:
		tokenMeterLocalError(c)
	case rejected:
		c.JSON(409, gin.H{"error": "未能按同一消费、请求身份、模型和历史供应商唯一绑定"})
	default:
		c.JSON(200, gin.H{"changed": changed})
	}
}
