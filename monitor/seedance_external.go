package monitor

import (
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"time"
)

// Resolve exactly one operator-authorized task by alias. Raw provider IDs
// never cross the UI boundary, including after a restart.
func (m *Monitor) sdExternal(c *gin.Context, delivery, alias string, v int64, verify bool) {
	u := m.sdUser(c)
	id := c.Param("id")
	now := time.Now().Unix()
	var run string
	var once sdRun
	var deliveryRow sdDelivery
	var task string
	var adapter seedanceProvider
	err := m.wbWrite(c.Request.Context(), func(tx *gorm.DB) error {
		adapter = nil
		k, d, err := m.sdCaseByID(tx, u, id, "query")
		if err != nil {
			return err
		}
		if !m.cfg.Seedance.Query || !sdSafeLabel(alias) || k.Delivery != delivery || d.Version != v || k.Version != v {
			return errWBForbidden
		}
		p, ok := m.sdContractFor(d)
		permit := p.Tasks[alias]
		if !ok || permit.CaseID != id || permit.Expires <= now || !sdTaskApproved(p, id, permit.ID) {
			return errWBForbidden
		}
		if (p.VerifyOnce != "") != verify || verify && (p.VerifyOnce != alias || !u.Root || u.Actor != p.Owner) {
			return errWBForbidden
		}
		checks, err := m.sdNetworkSet(tx, d, "lookup")
		if err != nil {
			return err
		}
		intent := wbDigest(m.cfg.Seedance.Secret, "external", d.ID, wbJSON(v), id, permit.ID, u.Actor)
		mode, lease, next, state := "external", "", now, "pending_lookup"
		if p.VerifyOnce != "" {
			// One claim across processes and aliases. An interrupted run
			// is never put on the poll queue or implicitly retried.
			mode, lease, next, state = sdOnceMode, wbID(), 0, "query_unknown"
			intent = wbDigest(m.cfg.Seedance.Secret, sdOnceMode, d.ID, wbJSON(v), id, permit.ID)
		}
		var prev sdRun
		if err = tx.Table("sd_run").Where("case_id=? AND intent=?", id, intent).Limit(1).Find(&prev).Error; err != nil {
			return err
		}
		if prev.ID != "" {
			if prev.Mode != mode || prev.Actor != u.Actor {
				return errWBForbidden
			}
			run = prev.ID
			return nil
		}
		run = wbID()
		sealed, err := m.sdSeal(d, "task:"+run, permit.ID)
		if err != nil {
			return err
		}
		if err = tx.Exec("INSERT INTO sd_run VALUES(?,?,?,?,?,?,'{}','','',?,?,?,?,?,?,?,0,0)", run, id, v, u.Actor, intent, mode, now, permit.Expires, state, sealed, next, min(now+900, permit.Expires), lease).Error; err != nil {
			return err
		}
		if err = sdBindNetwork(tx, run, checks); err != nil {
			return err
		}
		if mode == sdOnceMode {
			if err = tx.Table("sd_run").Where("id=?", run).Take(&once).Error; err != nil {
				return err
			}
			deliveryRow, task = d, permit.ID
			adapter, err = m.sdExecution(tx, d, once, task, false)
			if err != nil {
				return err
			}
			return sdAudit(tx, u, d.Customer, sdOnceMode, run, v)
		}
		return sdAudit(tx, u, d.Customer, "external-query", run, v)
	})
	if err == nil && adapter != nil {
		err = m.sdLookupTask(c.Request.Context(), once, deliveryRow, task, adapter)
	}
	if err != nil {
		wbError(c, err)
		return
	}
	c.JSON(202, gin.H{"id": run})
}

const sdOnceMode = "verify_once"

// A one-shot contract cannot also authorize polling, creation or probing.
// The persisted mode prevents later contract changes from resuming this run.
func sdAllowedTask(p sdContract, r sdRun, task string) bool {
	if p.VerifyOnce != "" || r.Mode == sdOnceMode {
		a, ok := p.Tasks[p.VerifyOnce]
		return ok && p.VerifyOnce != "" && r.Mode == sdOnceMode && r.Actor == p.Owner && r.Seq == 0 && r.Lease != "" &&
			a.ID == task && a.CaseID == r.CaseID && a.Expires > time.Now().Unix() && sdTaskApproved(p, r.CaseID, task)
	}
	return r.Mode != "external" || sdTaskApproved(p, r.CaseID, task)
}
