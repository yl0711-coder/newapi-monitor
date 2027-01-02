package monitor

import (
	"context"
	"encoding/json"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"time"
)

type sdRun struct {
	ID, CaseID, Mode, State, Summary                   string
	Actor                                              string `json:"-"`
	Task                                               string `json:"-"`
	Intent                                             string `json:"-"`
	Digest                                             string `json:"-"`
	Nonce                                              string `json:"-"`
	Lease                                              string `json:"-"`
	Version, Created, Expires, NextPoll, Deadline, Seq int64
	Artifact                                           bool
}

func (m *Monitor) sdRunByID(db *gorm.DB, u sdUser, id, a string) (sdRun, sdDelivery, error) {
	var r sdRun
	if err := db.Table("sd_run").Where("id=?", id).Take(&r).Error; err != nil {
		return r, sdDelivery{}, err
	}
	var delivery string
	if err := db.Raw("SELECT delivery FROM sd_case WHERE id=?", r.CaseID).Scan(&delivery).Error; err != nil {
		return r, sdDelivery{}, err
	}
	d, err := m.sdGet(db, u, delivery, r.Version, a)
	if err == nil && a != "view" && a != "export" {
		current, e := m.sdGet(db, u, delivery, 0, a)
		if e != nil {
			return r, d, e
		}
		if current.Version != d.Version || !m.sdCanRun(current) {
			err = errWBForbidden
		}
	}
	return r, d, err
}
func (m *Monitor) sdPreview(c *gin.Context) {
	var in struct {
		After, Delivery string
		Version         int64
		Spec            sdSpec
	}
	if !wbDecode(c, &in) {
		return
	}
	if sdValidateSpec(in.Spec) != nil {
		wbError(c, errWBInvalid)
		return
	}
	u := m.sdUser(c)
	now := time.Now().Unix()
	id := c.Param("id")
	var r sdRun
	var d sdDelivery
	var changes []string
	var quote sdQuote
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		k, _, err := m.sdCaseByID(tx, u, id, "case")
		if err != nil {
			return err
		}
		d, err = m.sdGet(tx, u, k.Delivery, 0, "view")
		if err != nil {
			return err
		}
		if d.Version != in.Version || in.Delivery != "" && in.Delivery != d.ID {
			return errWBConflict
		}
		quote, err = m.sdQuoteFor(tx, d, in.Spec, u.Actor, now)
		if err != nil {
			return err
		}
		if in.Spec.Parent != "" {
			old, _, e := m.sdRunByID(tx, u, in.Spec.Parent, "view")
			if e != nil || old.CaseID != id {
				return errWBInvalid
			}
			changes = sdDiff(old, sdRun{Version: d.Version, Summary: wbJSON(in.Spec)})
			if len(changes) > 1 {
				return errWBInvalid
			}
		} else if in.Spec.Mode == "retest" {
			return errWBInvalid
		}
		// A new intent must reference an explicit predecessor. Parallel pages
		// opening the same case therefore address a single creation.
		if in.After != "" {
			var prev sdRun
			if err := tx.Table("sd_run").Where("id=? AND case_id=? AND actor=?", in.After, id, u.Actor).Take(&prev).Error; err != nil {
				return err
			}
			if prev.State == "dispatching" || prev.State == "unknown" {
				return errWBConflict
			}
			if prev.State == "prepared" {
				if err := wbChanged(tx.Exec("UPDATE sd_run SET state='superseded' WHERE id=? AND state='prepared'", prev.ID)); err != nil {
					return err
				}
			}
		}
		intent := wbDigest("seedance-intent-v1", id, u.Actor, in.After)
		summary := wbJSON(in.Spec)
		dg := wbDigest(m.cfg.SessionSecret, u.Actor, id, intent, wbJSON(d), summary, d.Protocol, wbJSON(quote))
		r = sdRun{}
		res := tx.Table("sd_run").Where("case_id=? AND intent=?", id, intent).Limit(1).Find(&r)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 0 {
			if r.Digest != dg {
				return errWBConflict
			}
			return nil
		}
		r = sdRun{ID: wbID(), CaseID: id, Version: d.Version, Mode: in.Spec.Mode, Digest: dg, Nonce: wbID(), Created: now, Expires: now + 300, State: "prepared", Summary: summary}
		if quote.Expires > 0 {
			r.Expires = min(r.Expires, quote.Expires)
		}
		if err = tx.Exec("INSERT INTO sd_run VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,0,0,'',0,0)", r.ID, id, d.Version, u.Actor, intent, r.Mode, summary, dg, r.Nonce, now, r.Expires, r.State, "").Error; err != nil {
			return err
		}
		if err = sdBindNetwork(tx, r.ID, quote.Network); err != nil {
			return err
		}
		return sdAudit(tx, u, d.Customer, "preview", r.ID, d.Version)
	})
	var remaining int64
	if err == nil {
		remaining, err = m.sdRemaining(m.storeDB.WithContext(c.Request.Context()), quote, now)
	}
	can := m.sdCanRun(d) && m.cfg.Seedance.Create && m.cfg.Seedance.Query && remaining >= quote.Upper && u.Root && r.State == "prepared" && r.Expires > now
	if err == nil && can {
		can = m.authorizeSeedance(m.storeDB, u, d.Customer, "create") == nil && m.authorizeSeedance(m.storeDB, u, d.Customer, "query") == nil
	}
	wbResult(c, gin.H{"run": r, "target": d, "digest": r.Digest, "nonce": r.Nonce, "changes": changes, "can_confirm": can, "network": quote.Network, "quote": quote.Label, "upper": quote.Upper, "budget": quote.Budget, "remaining": remaining, "quantity": 1}, err)
}
func sdPrice(s sdSpec) int64 {
	amount := int64(s.Duration)
	if s.Resolution == "720p" {
		amount *= 2
	}
	return amount
}
func (m *Monitor) sdConfirm(c *gin.Context) {
	var in struct {
		Version                         int64
		Digest, Nonce, CaseID, Delivery string
		Consent                         bool
	}
	if !wbDecode(c, &in) {
		return
	}
	u := m.sdUser(c)
	cfg := m.cfg.Seedance
	if !in.Consent || !cfg.Create || !cfg.Query || !u.Root || !m.sdSimulation() && !m.sdLive() {
		wbError(c, errWBForbidden)
		return
	}
	var r sdRun
	var d sdDelivery
	var s sdSpec
	var send bool
	var adapter seedanceProvider
	now := time.Now().Unix()
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		send = false
		var err error
		r, d, err = m.sdRunByID(tx, u, c.Param("id"), "create")
		if err != nil {
			return err
		}
		if err = m.authorizeSeedance(tx, u, d.Customer, "query"); err != nil {
			return err
		}
		if in.Delivery != "" && d.ID != in.Delivery || in.CaseID != "" && in.CaseID != r.CaseID || r.Version != in.Version || r.Actor != u.Actor || r.Nonce != in.Nonce || r.Digest != in.Digest {
			return errWBConflict
		}
		if r.Mode == sdOnceMode || r.Mode == "external" || r.State == "superseded" {
			return errWBConflict
		}
		if r.State != "prepared" {
			return nil
		}
		if r.Expires <= now || json.Unmarshal([]byte(r.Summary), &s) != nil || sdValidateSpec(s) != nil {
			return errWBConflict
		}
		quote, err := m.sdQuoteFor(tx, d, s, u.Actor, now)
		if err != nil {
			return err
		}
		if r.Digest != wbDigest(m.cfg.SessionSecret, u.Actor, r.CaseID, r.Intent, wbJSON(d), r.Summary, d.Protocol, wbJSON(quote)) {
			return errWBConflict
		}
		adapter, err = m.sdExecution(tx, d, r, "", false)
		if err != nil {
			return err
		}
		if err = m.reserveBudget(tx, r, d, quote, now); err != nil {
			return err
		}
		if err = wbChanged(tx.Exec("UPDATE sd_run SET state='dispatching',next_poll=? WHERE id=? AND state='prepared'", now+30, r.ID)); err != nil {
			return err
		}
		send = true
		return sdAudit(tx, u, d.Customer, "confirm", r.ID, d.Version)
	})
	if err != nil {
		wbError(c, err)
		return
	}
	if send {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
		defer cancel()
		start := time.Now()
		result := adapter.CreateOnce(ctx, d, s, m.sdIdentifier(d))
		if result.Status != "network_blocked" && result.Status != "rejected" && (result.Status != "accepted" || result.Task == "") {
			result.Status = "unknown"
			result.Task = ""
		}
		r.State = "dispatching"
		if err = m.sdFinish(r, d, "create", result, start); err != nil {
			result.Status = "unknown"
		}
		r.State = result.Status
	}
	c.JSON(202, gin.H{"id": r.ID, "status": r.State})
}
func (m *Monitor) reserveBudget(tx *gorm.DB, r sdRun, d sdDelivery, q sdQuote, now int64) error {
	remaining, err := m.sdRemaining(tx, q, now)
	if err != nil {
		return err
	}
	if remaining < q.Upper || q.Upper <= 0 {
		return errWBLimit
	}
	if d.Protocol == "ark-v3" {
		// The transaction may have waited behind another writer. Use the
		// current clock and the actual deployment, not a cached preview.
		current := time.Now().Unix()
		var spec sdSpec
		if r.State != "prepared" || r.Expires <= current || r.Version != d.Version || json.Unmarshal([]byte(r.Summary), &spec) != nil {
			return errWBConflict
		}
		live, e := m.sdQuoteFor(tx, d, spec, r.Actor, current)
		if e != nil {
			return e
		}
		if live.Expires <= current || wbJSON(live) != wbJSON(q) || r.Digest != wbDigest(m.cfg.SessionSecret, r.Actor, r.CaseID, r.Intent, wbJSON(d), r.Summary, d.Protocol, wbJSON(live)) || current/86400 != now/86400 {
			return errWBConflict
		}
		var n int
		if err = tx.Raw("SELECT count(*) FROM sd_case c JOIN sd_run r ON c.id=r.case_id WHERE c.delivery=? AND r.version=? AND r.mode NOT IN ('external','verify_once') AND r.state IN ('dispatching','unknown','pending_lookup','accepted','running','queued','limited','query_unknown','query_error','wait_timeout','paused','stopped')", d.ID, d.Version).Scan(&n).Error; err != nil {
			return err
		}
		if n >= d.Concurrency {
			return errWBLimit
		}
	}
	return tx.Exec("INSERT INTO sd_budget_hold VALUES(?,?,?,?,?,?,'held',?)", r.ID, m.cfg.Seedance.Environment, q.Payer, now/86400, q.Currency, q.Upper, q.Proof).Error
}
func (m *Monitor) sdRemaining(tx *gorm.DB, q sdQuote, now int64) (int64, error) {
	var used int64
	query := tx.Table("sd_budget_hold").Select("coalesce(sum(amount),0)").Where("env=? AND period=? AND state<>'released'", m.cfg.Seedance.Environment, now/86400)
	if q.Currency != "POINT" {
		query = query.Where("payer=? AND currency=?", q.Payer, q.Currency)
	}
	if err := query.Scan(&used).Error; err != nil {
		return 0, err
	}
	return max(0, q.Budget-used), nil
}
