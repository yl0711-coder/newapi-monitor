package monitor

import (
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"slices"
	"strings"
	"time"
)

type SDDelivery struct {
	ID, Customer, Alias, Provider, Account, Project, Model, Origin, Protocol, Identifier, Subject, Pool string
	Concurrency                                                                                         int
	Version, Created, Start, End                                                                        int64
	Paused, Verified, HasKey                                                                            bool
}
type sdDelivery = SDDelivery
type sdDeliveryInput struct {
	Customer, Alias, Provider, Account, Project, Model, Identifier, Subject, Pool, ExternalRef, Key string
	Version                                                                                         int64
	Concurrency                                                                                     int
	Verified                                                                                        bool
}

const sdDeliverySQL = "SELECT d.id,d.customer,d.alias,d.paused,d.created,r.version,r.provider,r.account,r.project,r.model,r.origin,r.protocol,r.identifier,r.concurrency,b.subject,b.pool,b.start,b.end,b.verified,(k.cipher<>'' AND k.revoked=0) has_key FROM sd_delivery d JOIN sd_route_version r ON r.delivery=d.id JOIN sd_binding b ON b.delivery=d.id AND b.version=r.version JOIN sd_credential_version k ON k.delivery=d.id AND k.version=r.version AND k.purpose='model' "

func (m *Monitor) sdGet(db *gorm.DB, u sdUser, id string, version int64, action string) (sdDelivery, error) {
	var d sdDelivery
	err := db.Raw(sdDeliverySQL+" WHERE d.env=? AND d.id=? AND r.version=CASE WHEN ?=0 THEN d.version ELSE ? END", u.Env, id, version, version).Scan(&d).Error
	if err != nil {
		return d, err
	}
	if d.ID == "" {
		return d, gorm.ErrRecordNotFound
	}
	if !u.Root {
		d.Pool = ""
		d.Subject = ""
	}
	return d, m.authorizeSeedance(db, u, d.Customer, action)
}
func sdSafeLabel(v string) bool {
	s := strings.ToLower(v)
	return sdLabel.MatchString(v) && !strings.HasPrefix(s, "sk-") && !strings.HasPrefix(s, "bearer") && !strings.HasPrefix(s, "aklt") && !strings.HasPrefix(s, "akia")
}
func sdValidateDelivery(in sdDeliveryInput) error {
	for _, v := range []string{in.Customer, in.Alias, in.Provider, in.Account, in.Project, in.Model} {
		if !sdSafeLabel(v) {
			return errWBInvalid
		}
	}
	for _, v := range []string{in.Subject, in.Pool, in.ExternalRef} {
		if v != "" && !sdSafeLabel(v) {
			return errWBInvalid
		}
	}
	if in.Verified && (in.Subject == "" || in.Pool == "" || in.ExternalRef == "") || !slices.Contains([]string{"unknown", "gateway", "server", "none"}, in.Identifier) || in.Concurrency < 0 || in.Concurrency > 10000 || len(in.Key) > 4096 {
		return errWBInvalid
	}
	return nil
}
func (m *Monitor) sdSaveDelivery(c *gin.Context) {
	var in sdDeliveryInput
	if !wbDecode(c, &in) {
		return
	}
	if err := sdValidateDelivery(in); err != nil {
		wbError(c, err)
		return
	}
	u := m.sdUser(c)
	id := c.Param("id")
	create := id == ""
	if create {
		id = wbID()
	}
	if create != (in.Version == 0) || in.Version < 0 {
		wbError(c, errWBConflict)
		return
	}
	var d sdDelivery
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		if err := m.authorizeSeedance(tx, u, in.Customer, "manage"); err != nil {
			return err
		}
		if in.Key != "" || !create {
			if err := m.authorizeSeedance(tx, u, in.Customer, "credential"); err != nil {
				return err
			}
		}
		now := time.Now().Unix()
		if create {
			if err := tx.Exec("INSERT OR IGNORE INTO sd_customer VALUES(?,?,?,?)", u.Env, in.Customer, u.Actor, now).Error; err != nil {
				return err
			}
			if err := wbChanged(tx.Exec("INSERT OR IGNORE INTO sd_delivery VALUES(?,?,?,?,1,0,?)", id, u.Env, in.Customer, in.Alias, now)); err != nil {
				return err
			}
		} else {
			if err := wbChanged(tx.Exec("UPDATE sd_delivery SET version=version+1,paused=0 WHERE id=? AND version=? AND customer=? AND env=? AND alias=?", id, in.Version, in.Customer, u.Env, in.Alias)); err != nil {
				return err
			}
			if err := tx.Exec("UPDATE sd_binding SET end=? WHERE delivery=? AND end=0", now, id).Error; err != nil {
				return err
			}
			if err := tx.Exec("UPDATE sd_credential_version SET revoked=? WHERE delivery=? AND revoked=0", now, id).Error; err != nil {
				return err
			}
		}
		if err := m.sdAddVersion(tx, u, in, id, now); err != nil {
			return err
		}
		var e error
		d, e = m.sdGet(tx, u, id, 0, "view")
		return e
	})
	wbResult(c, d, err)
}
func (m *Monitor) sdAddVersion(tx *gorm.DB, u sdUser, in sdDeliveryInput, id string, now int64) error {
	v := in.Version + 1
	origin, protocol := "未批准", "gateway-unverified"
	if in.Provider == "ark" {
		origin, protocol = "https://ark.cn-beijing.volces.com", "ark-v3"
	}
	if in.Provider == "simulation" {
		origin, protocol = "本地模拟", "mock-v1"
	}
	d := sdDelivery{ID: id, Customer: in.Customer, Version: v, Provider: in.Provider, Account: in.Account, Project: in.Project, Origin: origin, Model: in.Model, Protocol: protocol}
	cipher, err := m.sdSeal(d, "model", in.Key)
	if err != nil {
		return err
	}
	if err = tx.Exec("INSERT INTO sd_route_version VALUES(?,?,?,?,?,?,?,?,?,?)", id, v, in.Provider, in.Account, in.Project, in.Model, origin, protocol, in.Identifier, in.Concurrency).Error; err != nil {
		return err
	}
	ref := ""
	if in.ExternalRef != "" {
		if !m.sdSecure() {
			return errWBForbidden
		}
		ref = wbDigest(m.cfg.Seedance.Secret, "sd/external/v1", u.Env, in.Provider, in.Account, in.Project, in.ExternalRef)
		var n int64
		if err = tx.Table("sd_binding").Where("external_ref=? AND end=0 AND verified=1", ref).Count(&n).Error; err != nil {
			return err
		}
		if n > 0 && in.Verified {
			return errWBConflict
		}
	}
	if err = tx.Exec("INSERT INTO sd_binding VALUES(?,?,?,?,?,?,0,?)", id, v, ref, in.Subject, in.Pool, now, in.Verified).Error; err != nil {
		return err
	}
	if err = tx.Exec("INSERT INTO sd_credential_version VALUES(?,?,?,?,?,0)", id, v, "model", m.cfg.Seedance.KeyVersion, cipher).Error; err != nil {
		return err
	}
	return sdAudit(tx, u, in.Customer, "version", id, v)
}
func (m *Monitor) sdPause(c *gin.Context) {
	var in struct {
		Version int64
		Reason  string
	}
	if !wbDecode(c, &in) {
		return
	}
	if !sdSafeLabel(in.Reason) {
		wbError(c, errWBInvalid)
		return
	}
	u := m.sdUser(c)
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		d, err := m.sdGet(tx, u, c.Param("id"), 0, "credential")
		if err != nil {
			return err
		}
		if err = wbChanged(tx.Exec("UPDATE sd_delivery SET paused=1 WHERE id=? AND version=? AND paused=0", d.ID, in.Version)); err != nil {
			return err
		}
		return sdAudit(tx, u, d.Customer, "pause:"+in.Reason, d.ID, d.Version)
	})
	wbResult(c, gin.H{"status": "paused"}, err)
}
