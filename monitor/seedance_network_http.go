package monitor

import (
	"errors"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"strconv"
	"strings"
	"time"
)

type sdIPInput struct {
	CustomerOnly               bool
	Version, Expected, Expires int64
	Action, Receipt, Outcome   string
	Addresses                  []sdAddress
}

func (m *Monitor) sdNetworkView(c *gin.Context) {
	db := m.storeDB.WithContext(c.Request.Context())
	u := m.sdUser(c)
	d, err := m.sdGet(db, u, c.Param("id"), 0, "view")
	if err != nil {
		wbError(c, err)
		return
	}
	var items []sdNetCheck
	for _, a := range []string{"create", "lookup", "probe"} {
		x, e := m.sdCheckNetwork(db, d, a)
		if e != nil && !errors.Is(e, errSDNetwork) {
			wbError(c, e)
			return
		}
		if d.Protocol == "mock-v1" {
			x.Reason = "仅本地模拟，未验证网络"
		}
		if x.Policy > 0 {
			// Return masked values only, even to Root. The inventory is
			// separate from the deployment proof (which can have changed).
			if err = db.Table("sd_ip_address").Select("owner,mask AS ip").Where("delivery=? AND version=? AND action=? AND revision=?", d.ID, d.Version, a, x.Policy).Order("owner,mask").Limit(64).Scan(&x.Entries).Error; err != nil {
				wbError(c, err)
				return
			}
		}
		if x.Allowed {
			if err = db.Raw(`SELECT EXISTS(SELECT 1 FROM sd_network_evidence n
 JOIN sd_run r ON r.id=n.run
 WHERE n.binding=? AND n.policy=? AND n.action=? AND n.decision='verified'
 AND `+sdVerifiedMode+`)`, x.binding, x.Policy, a, sdOnceMode).Scan(&x.Verified).Error; err != nil {
				wbError(c, err)
				return
			}
		}
		if err = m.sdInventoryView(db, d, &x); err != nil {
			wbError(c, err)
			return
		}
		items = append(items, x)
	}
	c.JSON(200, gin.H{"delivery": d.ID, "version": d.Version, "items": items})
}

func (m *Monitor) sdNetworkWrite(c *gin.Context) {
	var in sdIPInput
	if !wbDecode(c, &in) {
		return
	}
	u := m.sdUser(c)
	verb := "submit"
	permission := "network_manage"
	if strings.HasSuffix(c.FullPath(), "/confirm") {
		verb = "confirm"
		permission = "network_confirm"
	}
	if strings.HasSuffix(c.FullPath(), "/revoke") {
		verb = "revoke"
	}
	if !u.Root || !m.sdSecure() {
		wbError(c, errWBForbidden)
		return
	}
	if verb != "confirm" && in.Outcome != "" || in.Version < 1 || in.Expected < 0 || in.Action != "lookup" && in.Action != "create" && in.Action != "probe" {
		wbError(c, errWBInvalid)
		return
	}
	if verb != "submit" && (in.Expected <= 0 || strconv.FormatInt(in.Expected, 10) != c.Param("revision")) {
		wbError(c, errWBConflict)
		return
	}
	var revision int64
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		d, err := m.sdGet(tx, u, c.Param("id"), 0, permission)
		if err != nil {
			return err
		}
		if d.Version != in.Version {
			return errWBConflict
		}
		if verb == "submit" && len(in.Addresses) > 0 {
			only := true
			for _, v := range in.Addresses {
				only = only && v.Owner == "customer"
			}
			if in.CustomerOnly && !only {
				return errWBInvalid
			}
			in.CustomerOnly = only
		}
		if in.CustomerOnly {
			revision, err = m.sdInventoryWrite(tx, u, d, in, verb)
			return err
		}
		check, e := m.sdCheckNetwork(tx, d, in.Action)
		if e != nil && !errors.Is(e, errSDNetwork) {
			return e
		}
		if check.Policy != in.Expected {
			return errWBConflict
		}
		if verb != "revoke" && !check.Proof {
			return errSDNetwork
		}
		revision = check.Policy
		now := time.Now().Unix()
		switch verb {
		case "submit":
			revision++
			err = m.sdSubmitPolicy(tx, u, d, check, in, now)
		case "confirm":
			if !sdSafeLabel(in.Receipt) || in.Outcome != "confirmed" && in.Outcome != "rejected" {
				return errWBInvalid
			}
			receipt := wbDigest(m.cfg.Seedance.Secret, "receipt", check.binding, in.Receipt)
			err = wbChanged(m.sdPolicyQuery(tx, d, in.Action).Where("revision=? AND binding=? AND credential=? AND state='pending' AND expires>?", revision, check.binding, check.credential, now).Updates(map[string]any{"confirmed": now, "state": in.Outcome, "reviewer": u.Actor, "receipt": receipt, "boot": m.sdBoot()}))
		case "revoke":
			err = wbChanged(m.sdPolicyQuery(tx, d, in.Action).Where("revision=? AND state IN ('confirmed','pending')", revision).Update("state", "revoked"))
		}
		if err != nil {
			return err
		}
		return sdAudit(tx, u, d.Customer, "network:"+verb+":"+in.Action+":"+in.Outcome, d.ID+":"+wbJSON(d.Version), revision)
	})
	wbResult(c, gin.H{"revision": revision}, err)
}

func (m *Monitor) sdSubmitPolicy(tx *gorm.DB, u sdUser, d sdDelivery, x sdNetCheck, in sdIPInput, now int64) error {
	if in.Expires <= now || in.Outcome != "" || in.Receipt != "" {
		return errWBInvalid
	}
	items, err := sdNormalizeAddresses(in.Addresses)
	if err != nil {
		return err
	}
	rev := in.Expected + 1
	// Monitor revisions replace just the exit scope. Independent customer
	// revisions are complete snapshots, including when an address is removed.
	if !in.CustomerOnly && in.Expected > 0 {
		if err = tx.Exec("INSERT INTO sd_ip_address SELECT delivery,version,action,?,owner,digest,mask,cipher FROM sd_ip_address WHERE delivery=? AND version=? AND action=? AND revision=? AND owner<>'monitor'", rev, d.ID, d.Version, in.Action, in.Expected).Error; err != nil {
			return err
		}
	}
	for _, v := range items {
		digest := m.sdIPDigest(d, v.Owner, v.IP)
		cipher, err := m.sdSeal(d, "ip:"+digest, v.IP)
		if err != nil {
			return err
		}
		if err = tx.Exec("INSERT OR IGNORE INTO sd_ip_address VALUES(?,?,?,?,?,?,?,?)", d.ID, d.Version, in.Action, rev, v.Owner, digest, sdMask(v.IP), cipher).Error; err != nil {
			return err
		}
	}
	var entries int64
	if err = tx.Table("sd_ip_address").Where("delivery=? AND version=? AND action=? AND revision=?", d.ID, d.Version, in.Action, rev).Count(&entries).Error; err != nil {
		return err
	}
	if entries > 64 {
		return errWBLimit
	}
	if !in.CustomerOnly {
		route, err := m.sdRoute(d, in.Action)
		if err != nil || in.Expires > route.Expires {
			return errSDNetwork
		}
		sealed, err := m.sdSeal(d, "egress:"+x.binding, wbJSON(route.Addresses))
		if err != nil {
			return err
		}
		if err = tx.Exec("INSERT OR IGNORE INTO sd_egress_revision VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", x.binding, u.Env, route.Role, route.Revision, x.Route, x.Checkpoint, x.Target, in.Action, x.Observed, route.Expires, route.Proof, route.Actor, sealed).Error; err != nil {
			return err
		}
	}
	return tx.Exec("INSERT INTO sd_ip_policy VALUES(?,?,?,?,?,?,?,?,?,?,'pending',?,0,'','','')", u.Env, d.Customer, d.ID, d.Version, in.Action, rev, x.binding, x.credential, now, in.Expires, u.Actor).Error
}
