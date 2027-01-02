package monitor

import (
	"encoding/json"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"regexp"
	"slices"
	"time"
)

var sdLabel = regexp.MustCompile("^[a-zA-Z0-9一-龥][a-zA-Z0-9一-龥_.-]{0,62}$")

type sdGrant struct {
	Actor, Customer  string
	Actions          []string
	Expires, Version int64
}
type sdUser struct {
	Actor, Env string
	Root       bool
}

func (m *Monitor) sdUser(c *gin.Context) sdUser {
	return sdUser{c.GetString("uname"), m.cfg.Seedance.Environment, c.GetInt("urole") >= roleRoot}
}
func sdRootOnly(a string) bool {
	return slices.Contains([]string{"grant", "manage", "credential", "create", "trace", "network_manage", "network_confirm"}, a)
}
func (g sdGrant) valid(now int64) bool {
	return g.Actor != "" && sdLabel.MatchString(g.Customer) && g.Expires > now
}
func (m *Monitor) sdGrants(db *gorm.DB, u sdUser) (map[string][]string, error) {
	var boot []sdGrant
	if m.cfg.Seedance.Grants != "" && json.Unmarshal([]byte(m.cfg.Seedance.Grants), &boot) != nil {
		return nil, errWBForbidden
	}
	now := time.Now().Unix()
	out := map[string][]string{}
	for _, g := range boot {
		if g.Actor == u.Actor && g.valid(now) {
			out[g.Customer] = g.Actions
		}
	}
	var rows []struct {
		Customer, Actions string
		Expires           int64
	}
	if err := db.Table("sd_grant").Where("env=? and actor=?", u.Env, u.Actor).Limit(501).Find(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) > 500 {
		return nil, errWBLimit
	}
	for _, r := range rows {
		delete(out, r.Customer)
		var a []string
		if r.Expires > now && json.Unmarshal([]byte(r.Actions), &a) == nil {
			out[r.Customer] = a
		}
	}
	for customer, a := range out {
		if !slices.Contains(a, "view") {
			delete(out, customer)
			continue
		}
		out[customer] = slices.DeleteFunc(a, func(v string) bool { return sdRootOnly(v) && !u.Root || !m.cfg.Seedance.Enabled && v != "view" })
	}
	return out, nil
}
func (m *Monitor) authorizeSeedance(db *gorm.DB, u sdUser, customer, action string) error {
	scopes, err := m.sdGrants(db, u)
	if err != nil {
		return err
	}
	if !slices.Contains(scopes[customer], "view") {
		return gorm.ErrRecordNotFound
	}
	if !slices.Contains(scopes[customer], action) || action != "view" && (m.cfg.LocalSnapshotOnly || m.cfg.LogChainOnDemandOnly || m.cfg.LocalAuthBypass) {
		return errWBForbidden
	}
	return nil
}
func sdAudit(tx *gorm.DB, u sdUser, customer, action, object string, v int64) error {
	return tx.Exec("INSERT INTO sd_audit VALUES(?,?,?,?,?,?,?,?,?)", wbID(), u.Env, customer, u.Actor, action, object, v, time.Now().Unix(), "ok").Error
}
func (m *Monitor) sdGrantAction(c *gin.Context) {
	var g sdGrant
	if !wbDecode(c, &g) {
		return
	}
	if g.Actor == "" || len(g.Actor) > 128 || !sdLabel.MatchString(g.Customer) || g.Version < 0 || len(g.Actions) > 0 && !g.valid(time.Now().Unix()) {
		wbError(c, errWBInvalid)
		return
	}
	for _, a := range g.Actions {
		if !slices.Contains([]string{"view", "case", "query", "probe", "manage", "credential", "create", "trace", "network_manage", "network_confirm", "export"}, a) {
			wbError(c, errWBInvalid)
			return
		}
	}
	u := m.sdUser(c)
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		if err := m.authorizeSeedance(tx, u, g.Customer, "grant"); err != nil {
			return err
		}
		for _, action := range g.Actions {
			if err := m.authorizeSeedance(tx, u, g.Customer, action); err != nil {
				return errWBForbidden
			}
		}
		if g.Actor == u.Actor {
			return errWBForbidden
		}
		var v int64
		if err := tx.Raw("SELECT coalesce(max(version),0) FROM sd_grant WHERE env=? AND actor=? AND customer=?", u.Env, g.Actor, g.Customer).Scan(&v).Error; err != nil {
			return err
		}
		if v != g.Version {
			return errWBConflict
		}
		if err := tx.Exec("INSERT OR REPLACE INTO sd_grant VALUES(?,?,?,?,?,?)", u.Env, g.Actor, g.Customer, wbJSON(g.Actions), g.Expires, v+1).Error; err != nil {
			return err
		}
		return sdAudit(tx, u, g.Customer, "grant", wbDigest(m.cfg.SessionSecret, g.Actor), v+1)
	})
	wbResult(c, gin.H{"version": g.Version + 1}, err)
}
func (m *Monitor) sdAccess(c *gin.Context) {
	scopes, err := m.sdGrants(m.storeDB.WithContext(c.Request.Context()), m.sdUser(c))
	if err != nil {
		wbError(c, err)
		return
	}
	cfg := m.cfg.Seedance
	c.JSON(200, gin.H{"root": m.sdUser(c).Root, "enabled": cfg.Enabled, "simulation": m.sdSimulation(), "allowed_actions": scopes, "environment": cfg.Environment, "csrf": m.wbProof(c, "seedance"), "secure_storage": m.sdSecure(), "as_of": time.Now().Unix(), "query": cfg.Query && (m.sdSimulation() || m.sdLive()), "create": cfg.Create && (m.sdSimulation() || m.sdLive()), "online": m.sdLive(), "probe": m.sdSimulation() || m.sdLive() && cfg.Probe, "source": "local"})
}
