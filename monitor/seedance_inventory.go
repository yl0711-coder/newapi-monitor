package monitor

import (
	"gorm.io/gorm"
	"time"
)

// Inventory has its own revision stream. The execution gate only accepts
// create, lookup and probe, so these receipts can never admit Monitor traffic.
func (m *Monitor) sdInventoryView(db *gorm.DB, d sdDelivery, x *sdNetCheck) error {
	action := "customer." + x.Action
	var p sdIPPolicy
	if err := m.sdPolicyQuery(db, d, action).Order("revision DESC").Limit(1).Find(&p).Error; err != nil || p.Revision == 0 {
		return err
	}
	x.CustomerPolicy, x.CustomerExpires, x.CustomerConfirmed, x.CustomerState = p.Revision, p.Expires, p.Confirmed, p.State
	if p.Expires <= time.Now().Unix() {
		x.CustomerState = "expired"
	}
	return db.Table("sd_ip_address").Select("owner,mask AS ip").Where("delivery=? AND version=? AND action=? AND revision=? AND owner='customer'", d.ID, d.Version, action, p.Revision).Order("mask").Limit(64).Scan(&x.CustomerEntries).Error
}
func (m *Monitor) sdInventoryWrite(tx *gorm.DB, u sdUser, d sdDelivery, in sdIPInput, verb string) (int64, error) {
	if d.Protocol != "ark-v3" || !in.CustomerOnly || verb != "submit" && len(in.Addresses) != 0 {
		return 0, errWBInvalid
	}
	in.Action = "customer." + in.Action
	var p sdIPPolicy
	if err := m.sdPolicyQuery(tx, d, in.Action).Order("revision DESC").Limit(1).Find(&p).Error; err != nil {
		return 0, err
	}
	if p.Revision != in.Expected {
		return 0, errWBConflict
	}
	now := time.Now().Unix()
	rev := p.Revision
	var err error
	if verb == "revoke" {
		err = wbChanged(m.sdPolicyQuery(tx, d, in.Action).Where("revision=? AND state IN ('pending','confirmed')", rev).Update("state", "revoked"))
	} else {
		s := m.cfg.Seedance
		var cipher string
		if err = tx.Raw("SELECT cipher FROM sd_credential_version WHERE delivery=? AND version=? AND purpose='model' AND key_version=? AND revoked=0", d.ID, d.Version, s.KeyVersion).Scan(&cipher).Error; err != nil {
			return 0, err
		}
		if cipher == "" {
			return 0, errWBForbidden
		}
		key := wbDigest(s.Secret, "customer-inventory", u.Env, d.Customer, d.ID, wbJSON(d.Version), s.KeyVersion, cipher, in.Action)
		if verb == "submit" {
			rev++
			err = m.sdSubmitPolicy(tx, u, d, sdNetCheck{binding: key, credential: key}, in, now)
		} else {
			if !sdSafeLabel(in.Receipt) || in.Outcome != "confirmed" && in.Outcome != "rejected" {
				return 0, errWBInvalid
			}
			// The immutable address set is keyed by delivery, version, action
			// and revision. A receipt must not attest another revision.
			receipt := wbDigest(s.Secret, "customer-receipt", key, wbJSON(rev), in.Outcome, in.Receipt)
			err = wbChanged(m.sdPolicyQuery(tx, d, in.Action).Where("revision=? AND binding=? AND state='pending' AND expires>?", rev, key, now).Updates(map[string]any{"confirmed": now, "reviewer": u.Actor, "receipt": receipt, "state": in.Outcome}))
		}
	}
	if err != nil {
		return 0, err
	}
	return rev, sdAudit(tx, u, d.Customer, "inventory:"+verb+":"+in.Action+":"+in.Outcome, d.ID+":"+wbJSON(d.Version), rev)
}
